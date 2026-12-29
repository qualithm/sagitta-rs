//! Arrow Flight server entry point.

use std::path::{Path, PathBuf};

use anyhow::Context as _;
use clap::Parser;
use sagitta::{Config, Sagitta, TicketKey};
use serde::Deserialize;
use tracing::info;
use tracing_subscriber::{EnvFilter, fmt, layer::SubscriberExt, util::SubscriberInitExt};

/// The secret replicas share so that each redeems the others' statement tickets.
const TICKET_KEY_ENV: &str = "SAGITTA_TICKET_KEY";

/// Arrow Flight SQL server for data infrastructure.
#[derive(Debug, Parser)]
#[command(version, about, long_about = None)]
struct Args {
  /// Path to the configuration file (TOML format).
  #[arg(short, long, value_name = "FILE")]
  config: Option<PathBuf>,
}

/// The `[logging]` table of the config file.
#[derive(Debug, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct LoggingConfig {
  /// The log filter, such as `info` or `info,sagitta=debug`. `RUST_LOG` overrides it.
  level: String,
  format: LogFormat,
}

impl Default for LoggingConfig {
  fn default() -> Self {
    Self {
      level: "info".to_string(),
      format: LogFormat::Pretty,
    }
  }
}

#[derive(Debug, Clone, Copy, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
enum LogFormat {
  Pretty,
  Json,
}

impl LoggingConfig {
  /// The logging settings of the config file `content`, whose other settings [`Config`] reads.
  fn parse_toml(content: &str) -> anyhow::Result<Self> {
    #[derive(Deserialize)]
    struct File {
      #[serde(default)]
      logging: LoggingConfig,
    }
    let File { logging } = toml::from_str(content)?;
    if let Err(e) = EnvFilter::builder().parse(&logging.level) {
      anyhow::bail!(
        "logging.level `{}` is not a valid filter: {e}",
        logging.level
      );
    }
    Ok(logging)
  }
}

/// Every setting in the config file at `path`, or the defaults without one.
fn load(path: Option<&Path>) -> anyhow::Result<(Config, LoggingConfig)> {
  let Some(path) = path else {
    return Ok((Config::default(), LoggingConfig::default()));
  };
  let content = std::fs::read_to_string(path)
    .with_context(|| format!("failed to read config file {}", path.display()))?;
  let parse = || -> anyhow::Result<_> {
    let config = Config::parse_toml(&content)?;
    Ok((config, LoggingConfig::parse_toml(&content)?))
  };
  parse().with_context(|| format!("invalid config file {}", path.display()))
}

fn init_logging(config: &LoggingConfig) {
  let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new(&config.level));

  let registry = tracing_subscriber::registry().with(filter);

  match config.format {
    LogFormat::Json => registry.with(fmt::layer().json()).init(),
    LogFormat::Pretty => registry.with(fmt::layer()).init(),
  }
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
  let args = Args::parse();

  let path = match args.config {
    Some(path) => Some(path),
    None => Config::resolve_path()?,
  };
  let (config, logging) = load(path.as_deref())?;

  let ticket_key = std::env::var(TICKET_KEY_ENV)
    .ok()
    .filter(|secret| !secret.is_empty())
    .map(|secret| TicketKey::new(secret.as_bytes()))
    .transpose()
    .with_context(|| format!("invalid {TICKET_KEY_ENV}"))?;

  init_logging(&logging);
  info!(
    config_path = %path
      .as_deref()
      .map_or_else(|| "none (defaults)".to_string(), |p| p.display().to_string()),
    listen_addr = %config.listen_addr,
    tls = config.tls.is_some(),
    mtls = config.tls.as_ref().is_some_and(|tls| tls.ca_path.is_some()),
    ticket_key = ticket_key.is_some(),
    "config_loaded"
  );

  let mut server = Sagitta::builder().config(config);
  if let Some(key) = ticket_key {
    server = server.ticket_key(key);
  }
  server.serve().await
}

#[cfg(test)]
mod tests {
  use super::*;

  #[test]
  fn the_shipped_files_load() {
    let shipped = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    for name in ["sagitta.example.toml", "docker/config/sagitta.toml"] {
      let (_, logging) = load(Some(&shipped.join(name))).unwrap();
      assert_eq!(logging.level, "info", "{name}");
      assert_eq!(logging.format, LogFormat::Pretty, "{name}");
    }
  }

  #[test]
  fn logging_settings_are_read() {
    let toml = "[logging]\nlevel = \"info,sagitta=debug\"\nformat = \"json\"\n";
    let logging = LoggingConfig::parse_toml(toml).unwrap();
    assert_eq!(logging.level, "info,sagitta=debug");
    assert_eq!(logging.format, LogFormat::Json);
  }

  #[test]
  fn bad_logging_settings_are_refused_by_name() {
    for (setting, name) in [
      ("format = \"text\"", "format"),
      ("level = \"sagitta=loud\"", "logging.level"),
      ("levl = \"debug\"", "levl"),
    ] {
      let error = LoggingConfig::parse_toml(&format!("[logging]\n{setting}\n")).unwrap_err();
      assert!(error.to_string().contains(name), "{name}: {error}");
    }
  }
}
