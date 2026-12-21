//! Arrow Flight server entry point.

use std::path::PathBuf;

use anyhow::Context as _;
use clap::Parser;
use sagitta::{Config, LoggingConfig, Sagitta, TicketKey};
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
  config: Option<String>,
}

fn init_logging(config: &LoggingConfig) {
  let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new(&config.level));

  let registry = tracing_subscriber::registry().with(filter);

  if config.format == "json" {
    registry.with(fmt::layer().json()).init();
  } else {
    registry.with(fmt::layer()).init();
  }
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
  let args = Args::parse();

  let path = match args.config {
    Some(path) => Some(PathBuf::from(path)),
    None => Config::resolve_path()?,
  };
  let config = match &path {
    Some(path) => Config::from_file(&path.to_string_lossy())?,
    None => Config::default(),
  };

  let ticket_key = std::env::var(TICKET_KEY_ENV)
    .ok()
    .filter(|secret| !secret.is_empty())
    .map(|secret| TicketKey::new(secret.as_bytes()))
    .transpose()
    .with_context(|| format!("invalid {TICKET_KEY_ENV}"))?;

  init_logging(&config.logging);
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
