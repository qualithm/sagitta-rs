//! Configuration for Sagitta.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};

use anyhow::Context as _;
use serde::Deserialize;

use crate::ipc_guard::{DEFAULT_MAX_DECOMPRESSED_MESSAGE_BYTES, IpcLimits};
use crate::sql::{
  DEFAULT_HANDLE_IDLE_TIMEOUT, DEFAULT_MAX_PREPARED_STATEMENTS_PER_PRINCIPAL,
  DEFAULT_QUERY_MEMORY_BYTES, HandleLimits, QueryLimits,
};

/// Arrow Flight server configuration.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct Config {
  /// Address to listen on (e.g., "0.0.0.0:50051").
  #[serde(default = "default_listen_addr")]
  pub listen_addr: String,

  /// TLS configuration (optional).
  pub tls: Option<TlsConfig>,

  /// Logging configuration.
  #[serde(default)]
  pub logging: LoggingConfig,

  /// Server configuration.
  #[serde(default)]
  pub server: ServerConfig,

  /// Limits on the prepared statements each principal may hold open.
  #[serde(default)]
  pub sessions: SessionConfig,

  /// Catalog name for SQL queries.
  #[serde(default = "default_catalog_name")]
  pub catalog_name: String,

  /// Default schema name for SQL queries.
  #[serde(default = "default_schema_name")]
  pub default_schema: String,

  /// Whether to load the test datasets on startup. Installs no users.
  #[serde(default)]
  pub enable_test_fixtures: bool,

  /// Whether to install the insecure test users `admin` (full access) and `reader` (read-only),
  /// with passwords from `SAGITTA_TEST_ADMIN_PASSWORD` and `SAGITTA_TEST_READER_PASSWORD`, when
  /// the builder gives no user store. Logs a warning at startup. Only for tests and local
  /// development.
  #[serde(default)]
  pub enable_test_users: bool,

  /// Whether to serve the demo RPCs: DoExchange `exchange/echo` and `exchange/store/...` and the
  /// `echo` and `error` actions. Off by default; only for examples and tests.
  #[serde(default)]
  pub enable_demo_rpcs: bool,

  /// The users the server signs in when the builder gives no user store, each with an Argon2
  /// password hash.
  #[serde(default)]
  pub users: Vec<UserConfig>,

  /// Arbitrary key-value options forwarded to the storage backend.
  ///
  /// The meaning of each key is backend-specific; unknown keys are ignored.
  #[serde(default)]
  pub store_options: HashMap<String, String>,
}

/// TLS configuration.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct TlsConfig {
  /// Path to the server certificate.
  pub cert_path: String,
  /// Path to the server private key.
  pub key_path: String,
  /// Path to the CA certificate for client verification (mTLS).
  pub ca_path: Option<String>,
  /// Whether client certificate is optional when mTLS is enabled.
  /// Defaults to false (client cert required when ca_path is set).
  #[serde(default)]
  pub client_auth_optional: bool,

  /// How often (seconds) the certificate, key and client CA files are checked
  /// for changes and reloaded; new connections present the new certificate, and
  /// are verified against the new CA, without a restart. 0 disables reloading.
  /// Defaults to 300.
  #[serde(default = "default_cert_reload_interval_secs")]
  pub cert_reload_interval_secs: u64,

  /// Milliseconds an accepted connection has to complete its TLS handshake before it is closed.
  /// Must be greater than 0. Defaults to 10000.
  #[serde(default = "default_tls_handshake_timeout_ms")]
  pub tls_handshake_timeout_ms: u64,

  /// Most TLS handshakes in flight at once; at the cap the server stops accepting until one
  /// finishes. Must be greater than 0. Defaults to 256.
  #[serde(default = "default_tls_max_pending_handshakes")]
  pub tls_max_pending_handshakes: usize,
}

impl TlsConfig {
  /// Serve the certificate at `cert_path` with the key at `key_path`, with every other setting at
  /// its default.
  pub fn new(cert_path: impl Into<String>, key_path: impl Into<String>) -> Self {
    Self {
      cert_path: cert_path.into(),
      key_path: key_path.into(),
      ca_path: None,
      client_auth_optional: false,
      cert_reload_interval_secs: default_cert_reload_interval_secs(),
      tls_handshake_timeout_ms: default_tls_handshake_timeout_ms(),
      tls_max_pending_handshakes: default_tls_max_pending_handshakes(),
    }
  }

  /// Require a client certificate signed by the CA at `ca_path` (mTLS).
  #[must_use]
  pub fn with_client_ca(mut self, ca_path: impl Into<String>) -> Self {
    self.ca_path = Some(ca_path.into());
    self
  }
}

fn default_cert_reload_interval_secs() -> u64 {
  300
}

fn default_tls_handshake_timeout_ms() -> u64 {
  10_000
}

fn default_tls_max_pending_handshakes() -> usize {
  256
}

/// Logging configuration.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct LoggingConfig {
  /// Log level filter (e.g., "info", "debug", "trace").
  #[serde(default = "default_log_level")]
  pub level: String,

  /// Log format: "json" or "pretty". Any other value is refused.
  #[serde(default = "default_log_format")]
  pub format: String,
}

impl Default for LoggingConfig {
  fn default() -> Self {
    Self {
      level: default_log_level(),
      format: default_log_format(),
    }
  }
}

fn default_log_level() -> String {
  "info".to_string()
}

fn default_log_format() -> String {
  "pretty".to_string()
}

/// Server configuration.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct ServerConfig {
  /// Longest wait, in seconds, for in-flight calls to finish once shutdown starts (0 = no wait).
  #[serde(default = "default_shutdown_timeout_secs")]
  pub shutdown_timeout_secs: u64,

  /// Seconds an accepted connection sits idle before the kernel starts TCP keepalive probes
  /// (0 to disable). Probes then go every 10 seconds, and 3 unanswered ones drop the connection.
  #[serde(default = "default_tcp_keepalive_secs")]
  pub tcp_keepalive_secs: u64,

  /// Seconds between the HTTP/2 PINGs the server sends on each connection, so it closes one whose
  /// peer stopped answering (0 to disable).
  #[serde(default = "default_http2_keepalive_interval_secs")]
  pub http2_keepalive_interval_secs: u64,

  /// Seconds the server waits for a PING answer before it closes the connection; above 0 while
  /// [`ServerConfig::http2_keepalive_interval_secs`] is.
  #[serde(default = "default_http2_keepalive_timeout_secs")]
  pub http2_keepalive_timeout_secs: u64,

  /// Maximum concurrent connections (0 for unlimited). Under TLS a connection counts from accept,
  /// so one still handshaking holds a slot until it finishes or times out.
  #[serde(default)]
  pub max_connections: usize,

  /// Seconds a client connection lives before the server sends GOAWAY, so the client reconnects
  /// and a per-connection balancer can place it on another replica; calls in flight finish first
  /// (0 to disable).
  #[serde(default = "default_max_connection_age_secs")]
  pub max_connection_age_secs: u64,

  /// Whether results send each string, binary or list view column as the plain type it views, which
  /// clients without view types, such as apache-arrow JS, can decode. Defaults to true.
  #[serde(default = "default_canonical_types")]
  pub canonical_types: bool,

  /// The most one compressed Arrow IPC message may declare it decompresses to, and the most the
  /// rows of any batch a client sends may take once each holds its own value, in bytes. Raise it
  /// with a larger gRPC message limit.
  #[serde(default = "default_max_decompressed_message_bytes")]
  pub max_decompressed_message_bytes: u64,

  /// The most one DoPut, DoExchange or parameter stream's messages may decode to in all, and their
  /// rows take once each holds its own value, in bytes. 0 sets no fixed limit: a stream may then
  /// take up to [`ServerConfig::max_decompressed_message_bytes`] and 64 times the bytes sent.
  #[serde(default)]
  pub max_decoded_stream_bytes: u64,

  /// The most handshakes that authenticate at once; the rest wait. Each runs the user store's
  /// password check on the blocking pool. Defaults to one per available CPU; `0` is treated as
  /// `1`.
  #[serde(default = "crate::service::default_max_concurrent_authentications")]
  pub max_concurrent_authentications: usize,

  /// The longest a handshake waits for one of those slots, in milliseconds; one that waits longer
  /// is refused with `RESOURCE_EXHAUSTED` (0 waits as long as it takes).
  #[serde(default = "default_max_authentication_wait_ms")]
  pub max_authentication_wait_ms: u64,

  /// The most HTTP/2 streams one connection may have open at once; a client holds further calls
  /// until a stream closes. Defaults to 200; `0` is treated as `1`.
  #[serde(default = "default_max_concurrent_streams")]
  pub max_concurrent_streams: u32,

  /// The most calls on one connection whose handler has not yet returned its response. A call
  /// holds its slot until then, not until its stream ends: a DoGet, ListFlights or DoAction
  /// result streams without one, while DoPut holds one for its whole upload, DoExchange while its
  /// handler runs, and Handshake for the whole handshake. Keep it at or above
  /// [`ServerConfig::max_concurrent_streams`] so calls past the limit wait for a stream rather
  /// than meet [`ServerConfig::load_shed`]. Defaults to 200; `0` is treated as `1`.
  #[serde(default = "default_max_concurrent_requests_per_connection")]
  pub max_concurrent_requests_per_connection: usize,

  /// Whether a call over [`ServerConfig::max_concurrent_requests_per_connection`] fails at once
  /// with `RESOURCE_EXHAUSTED`, which default gRPC and Flight clients do not retry, rather than
  /// waiting for a slot. Each shed call is counted in `sagitta_flight_rpc_shed_total` and logged.
  /// Defaults to `true`.
  #[serde(default = "default_load_shed")]
  pub load_shed: bool,

  /// The most streams a client may open and reset before the server accepts them, held at once,
  /// before the server closes the connection; guards against a reset flood. Defaults to 20; `0`
  /// is treated as `1`.
  #[serde(default = "default_http2_max_pending_accept_reset_streams")]
  pub http2_max_pending_accept_reset_streams: usize,

  /// The most streams the server may reset for a protocol error on one connection before it
  /// closes the connection. Defaults to 1024; `0` is treated as `1`.
  #[serde(default = "default_http2_max_local_error_reset_streams")]
  pub http2_max_local_error_reset_streams: usize,

  /// The largest gRPC message the server accepts, in bytes. A larger DoPut or DoExchange data
  /// message fails the call with `RESOURCE_EXHAUSTED` naming the limit; a larger request to any
  /// other call fails with tonic's `OUT_OF_RANGE`. Raise
  /// [`ServerConfig::max_decompressed_message_bytes`] with it. Defaults to 4 MiB; must be above 0.
  #[serde(default = "default_max_decoding_message_size_bytes")]
  pub max_decoding_message_size_bytes: u64,

  /// The largest gRPC message the server sends, in bytes; a response message over it fails the
  /// call (0 for no limit).
  #[serde(default)]
  pub max_encoding_message_size_bytes: u64,

  /// Whether HTTP/2 flow-control windows grow to fit each connection, so a fast link far away is
  /// not held to 64 KiB a round trip. While on, it overrides the two window sizes below. Defaults
  /// to `true`.
  #[serde(default = "default_http2_adaptive_window")]
  pub http2_adaptive_window: bool,

  /// The HTTP/2 flow-control window of each stream, in bytes, with
  /// [`ServerConfig::http2_adaptive_window`] off (0 for the protocol's 65,535).
  #[serde(default)]
  pub http2_stream_window_bytes: u32,

  /// The HTTP/2 flow-control window of each connection, in bytes, with
  /// [`ServerConfig::http2_adaptive_window`] off (0 for the protocol's 65,535).
  #[serde(default)]
  pub http2_connection_window_bytes: u32,

  /// Seconds a call has to return its response before it fails with `CANCELLED` (0 for no limit).
  /// A result stream may go on for longer; a DoPut has this long for its whole upload. A write
  /// already started still finishes.
  #[serde(default)]
  pub request_timeout_secs: u64,

  /// How the server compresses gRPC messages to a client that accepts it. Requests compressed with
  /// gzip or zstd are always accepted, within the decoding limit. Defaults to `none`.
  #[serde(default)]
  pub grpc_compression: GrpcCompression,

  /// How DoGet compresses the column buffers of each record batch, which every Arrow client must
  /// then be able to decompress. Defaults to `none`.
  #[serde(default)]
  pub ipc_compression: IpcCompression,

  /// The most memory the sorts, joins and aggregates of every query may hold at once, in bytes
  /// (0 for no limit). Past it one spills to disk, or fails with `RESOURCE_EXHAUSTED` if it
  /// cannot. A sort reserves 10 MiB for each partition it runs in. Defaults to 1 GiB.
  #[serde(default = "default_query_memory_limit_bytes")]
  pub query_memory_limit_bytes: u64,

  /// Seconds a query may take, its wait for a slot and its result stream included, before it is
  /// stopped with `DEADLINE_EXCEEDED` (0 for no limit). Writes are not stopped.
  #[serde(default)]
  pub query_timeout_secs: u64,

  /// The most queries that run at once; one more waits until a result stream ends (0 for no
  /// limit).
  #[serde(default)]
  pub max_concurrent_queries: usize,
}

/// How the server compresses gRPC messages.
#[derive(Debug, Clone, Copy, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
#[non_exhaustive]
pub enum GrpcCompression {
  /// Not at all.
  #[default]
  None,
  /// With gzip.
  Gzip,
  /// With zstd.
  Zstd,
}

/// How DoGet compresses the buffers of each record batch.
#[derive(Debug, Clone, Copy, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
#[non_exhaustive]
pub enum IpcCompression {
  /// Not at all.
  #[default]
  None,
  /// With LZ4, the cheaper to produce.
  Lz4,
  /// With zstd, the smaller.
  Zstd,
}

impl Default for ServerConfig {
  fn default() -> Self {
    Self {
      shutdown_timeout_secs: default_shutdown_timeout_secs(),
      tcp_keepalive_secs: default_tcp_keepalive_secs(),
      http2_keepalive_interval_secs: default_http2_keepalive_interval_secs(),
      http2_keepalive_timeout_secs: default_http2_keepalive_timeout_secs(),
      max_connections: 0,
      max_connection_age_secs: default_max_connection_age_secs(),
      canonical_types: default_canonical_types(),
      max_decompressed_message_bytes: default_max_decompressed_message_bytes(),
      max_decoded_stream_bytes: 0,
      max_concurrent_authentications: crate::service::default_max_concurrent_authentications(),
      max_authentication_wait_ms: default_max_authentication_wait_ms(),
      max_concurrent_streams: default_max_concurrent_streams(),
      max_concurrent_requests_per_connection: default_max_concurrent_requests_per_connection(),
      load_shed: default_load_shed(),
      http2_max_pending_accept_reset_streams: default_http2_max_pending_accept_reset_streams(),
      http2_max_local_error_reset_streams: default_http2_max_local_error_reset_streams(),
      max_decoding_message_size_bytes: default_max_decoding_message_size_bytes(),
      max_encoding_message_size_bytes: 0,
      http2_adaptive_window: default_http2_adaptive_window(),
      http2_stream_window_bytes: 0,
      http2_connection_window_bytes: 0,
      request_timeout_secs: 0,
      grpc_compression: GrpcCompression::None,
      ipc_compression: IpcCompression::None,
      query_memory_limit_bytes: default_query_memory_limit_bytes(),
      query_timeout_secs: 0,
      max_concurrent_queries: 0,
    }
  }
}

impl ServerConfig {
  /// The query limits these settings set.
  #[must_use]
  pub fn query_limits(&self) -> QueryLimits {
    QueryLimits {
      memory_bytes: usize::try_from(self.query_memory_limit_bytes).unwrap_or(usize::MAX),
      timeout: std::time::Duration::from_secs(self.query_timeout_secs),
      max_concurrent: self.max_concurrent_queries,
    }
  }

  /// The IPC decode limits these settings set.
  #[must_use]
  pub fn ipc_limits(&self) -> IpcLimits {
    IpcLimits {
      max_decompressed_message_bytes: self.max_decompressed_message_bytes,
      max_decoded_stream_bytes: self.max_decoded_stream_bytes,
    }
  }
}

fn default_query_memory_limit_bytes() -> u64 {
  DEFAULT_QUERY_MEMORY_BYTES as u64
}

fn default_http2_adaptive_window() -> bool {
  true
}

fn default_canonical_types() -> bool {
  true
}

fn default_max_authentication_wait_ms() -> u64 {
  crate::service::DEFAULT_MAX_AUTHENTICATION_WAIT_MS
}

fn default_max_concurrent_streams() -> u32 {
  200
}

fn default_max_concurrent_requests_per_connection() -> usize {
  200
}

fn default_load_shed() -> bool {
  true
}

fn default_http2_max_pending_accept_reset_streams() -> usize {
  20
}

fn default_http2_max_local_error_reset_streams() -> usize {
  1024
}

fn default_max_decoding_message_size_bytes() -> u64 {
  4 * 1024 * 1024
}

fn default_max_decompressed_message_bytes() -> u64 {
  DEFAULT_MAX_DECOMPRESSED_MESSAGE_BYTES
}

fn default_max_connection_age_secs() -> u64 {
  300
}

fn default_http2_keepalive_interval_secs() -> u64 {
  30
}

fn default_http2_keepalive_timeout_secs() -> u64 {
  10
}

fn default_shutdown_timeout_secs() -> u64 {
  30
}

fn default_tcp_keepalive_secs() -> u64 {
  60
}

/// Per-principal limits on open prepared statements.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct SessionConfig {
  /// The most prepared statements one principal may hold open (0 for no limit).
  #[serde(default = "default_max_prepared_statements_per_principal")]
  pub max_prepared_statements_per_principal: usize,

  /// Accepted so existing files still load, and ignored: transactions are not supported.
  #[serde(default, rename = "max_transactions_per_principal")]
  _max_transactions_per_principal: Option<serde::de::IgnoredAny>,

  /// Milliseconds a prepared statement may sit unused before it expires (0 for never).
  #[serde(default = "default_handle_idle_timeout_ms")]
  pub handle_idle_timeout_ms: u64,
}

impl Default for SessionConfig {
  fn default() -> Self {
    Self {
      max_prepared_statements_per_principal: default_max_prepared_statements_per_principal(),
      _max_transactions_per_principal: None,
      handle_idle_timeout_ms: default_handle_idle_timeout_ms(),
    }
  }
}

impl SessionConfig {
  /// The handle limits these settings set.
  #[must_use]
  pub fn handle_limits(&self) -> HandleLimits {
    HandleLimits {
      max_prepared_statements_per_principal: self.max_prepared_statements_per_principal,
      idle_timeout: std::time::Duration::from_millis(self.handle_idle_timeout_ms),
    }
  }
}

fn default_max_prepared_statements_per_principal() -> usize {
  DEFAULT_MAX_PREPARED_STATEMENTS_PER_PRINCIPAL
}

fn default_handle_idle_timeout_ms() -> u64 {
  u64::try_from(DEFAULT_HANDLE_IDLE_TIMEOUT.as_millis()).unwrap_or(u64::MAX)
}

fn default_listen_addr() -> String {
  "0.0.0.0:50051".to_string()
}

fn default_catalog_name() -> String {
  "default".to_string()
}

fn default_schema_name() -> String {
  "public".to_string()
}

/// A user the standalone server signs in, from a `[[users]]` table.
#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct UserConfig {
  /// The username.
  pub username: String,
  /// The password's Argon2 hash in PHC string format, such as `argon2 <salt> -id -e` prints.
  pub password_hash: String,
  /// What the user may do; read-only unless set.
  #[serde(default)]
  pub access: UserAccess,
}

/// A configured user's access level.
#[derive(Debug, Clone, Copy, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum UserAccess {
  /// Reads only.
  #[default]
  ReadOnly,
  /// Reads and writes.
  FullAccess,
}

impl From<UserAccess> for crate::AccessLevel {
  fn from(access: UserAccess) -> Self {
    match access {
      UserAccess::ReadOnly => Self::ReadOnly,
      UserAccess::FullAccess => Self::FullAccess,
    }
  }
}

impl Default for Config {
  fn default() -> Self {
    Self {
      listen_addr: default_listen_addr(),
      tls: None,
      logging: LoggingConfig::default(),
      server: ServerConfig::default(),
      sessions: SessionConfig::default(),
      catalog_name: default_catalog_name(),
      default_schema: default_schema_name(),
      enable_test_fixtures: false,
      enable_test_users: false,
      enable_demo_rpcs: false,
      users: Vec::new(),
      store_options: HashMap::new(),
    }
  }
}

impl Config {
  /// Set the address to listen on, such as `0.0.0.0:50051`.
  #[must_use]
  pub fn with_listen_addr(mut self, listen_addr: impl Into<String>) -> Self {
    self.listen_addr = listen_addr.into();
    self
  }

  /// Serve over TLS.
  #[must_use]
  pub fn with_tls(mut self, tls: TlsConfig) -> Self {
    self.tls = Some(tls);
    self
  }

  /// Set the server settings.
  #[must_use]
  pub fn with_server(mut self, server: ServerConfig) -> Self {
    self.server = server;
    self
  }

  /// Load configuration from file or environment.
  ///
  /// Looks for config in the following order:
  /// 1. The file `SAGITTA_CONFIG` names, which must exist when the variable is set
  /// 2. `sagitta.toml` in current directory (if file exists)
  /// 3. Default configuration
  ///
  /// # Errors
  ///
  /// Returns an error if `SAGITTA_CONFIG` names a missing file, or a config file is found but
  /// cannot be read, parsed or validated.
  pub fn load() -> anyhow::Result<Self> {
    match Self::resolve_path()? {
      Some(path) => Self::from_file(&path.to_string_lossy()),
      None => Ok(Self::default()),
    }
  }

  /// The config file [`Config::load`] reads, or `None` when it falls back to the defaults.
  ///
  /// # Errors
  ///
  /// Returns an error naming the path if `SAGITTA_CONFIG` is set and no file exists there.
  pub fn resolve_path() -> anyhow::Result<Option<PathBuf>> {
    let env_path = std::env::var_os("SAGITTA_CONFIG").map(PathBuf::from);
    Self::resolve_path_from(env_path, Path::new(""))
  }

  /// [`Self::resolve_path`] for a process in `directory` whose `SAGITTA_CONFIG` is `env_path`.
  fn resolve_path_from(
    env_path: Option<PathBuf>,
    directory: &Path,
  ) -> anyhow::Result<Option<PathBuf>> {
    if let Some(path) = env_path {
      if !path.is_file() {
        anyhow::bail!(
          "SAGITTA_CONFIG names {}, but no config file exists there",
          path.display()
        );
      }
      return Ok(Some(path));
    }

    let default_path = directory.join("sagitta.toml");
    Ok(default_path.is_file().then_some(default_path))
  }

  /// Load configuration from a TOML file.
  ///
  /// # Errors
  ///
  /// Returns an error naming the path if the file cannot be read, or contains invalid TOML, an
  /// unknown key or an invalid setting.
  pub fn from_file(path: &str) -> anyhow::Result<Self> {
    let content = std::fs::read_to_string(path)
      .with_context(|| format!("failed to read config file {path}"))?;
    Self::parse_toml(&content).with_context(|| format!("invalid config file {path}"))
  }

  /// Parse configuration from a TOML string.
  ///
  /// # Errors
  ///
  /// Returns an error if the string contains invalid TOML, an unknown key or an invalid setting.
  pub fn parse_toml(content: &str) -> anyhow::Result<Self> {
    let config: Config = toml::from_str(content)?;
    config.validate()?;
    Ok(config)
  }

  /// Check settings that parse but cannot work.
  ///
  /// # Errors
  ///
  /// Returns an error if `listen_addr` is not a socket address, `logging.format` is neither
  /// `json` nor `pretty`, `logging.level` is not a valid filter (checked with the `cli` feature),
  /// `server.max_decoding_message_size_bytes` is 0,
  /// `server.http2_keepalive_timeout_secs` is 0 while `server.http2_keepalive_interval_secs` is
  /// not, `tls.tls_handshake_timeout_ms` or `tls.tls_max_pending_handshakes` is 0, or a `[[users]]`
  /// entry has an empty or repeated username or a password hash that is not a usable Argon2 PHC
  /// string.
  pub fn validate(&self) -> anyhow::Result<()> {
    if let Err(e) = self.listen_addr.parse::<SocketAddr>() {
      anyhow::bail!(
        "listen_addr `{}` is not a socket address: {e}",
        self.listen_addr
      );
    }
    if !matches!(self.logging.format.as_str(), "json" | "pretty") {
      anyhow::bail!(
        "logging.format `{}` must be `json` or `pretty`",
        self.logging.format
      );
    }
    #[cfg(feature = "cli")]
    if let Err(e) = tracing_subscriber::EnvFilter::builder().parse(&self.logging.level) {
      anyhow::bail!(
        "logging.level `{}` is not a valid filter: {e}",
        self.logging.level
      );
    }
    let mut usernames = std::collections::HashSet::new();
    for user in &self.users {
      if user.username.is_empty() {
        anyhow::bail!("users: a user has an empty username");
      }
      if !usernames.insert(user.username.as_str()) {
        anyhow::bail!("users: `{}` is listed twice", user.username);
      }
      if let Err(e) = crate::auth::check_password_hash(&user.password_hash) {
        anyhow::bail!("users: `{}` has a bad password_hash: {e}", user.username);
      }
    }
    if self.server.max_decoding_message_size_bytes == 0 {
      anyhow::bail!("server.max_decoding_message_size_bytes must be greater than 0");
    }
    if self.server.http2_keepalive_interval_secs > 0
      && self.server.http2_keepalive_timeout_secs == 0
    {
      anyhow::bail!(
        "server.http2_keepalive_timeout_secs must be greater than 0 while http2_keepalive_interval_secs is set"
      );
    }
    if let Some(tls) = &self.tls {
      if tls.tls_handshake_timeout_ms == 0 {
        anyhow::bail!("tls.tls_handshake_timeout_ms must be greater than 0");
      }
      if tls.tls_max_pending_handshakes == 0 {
        anyhow::bail!("tls.tls_max_pending_handshakes must be greater than 0");
      }
    }
    Ok(())
  }
}

#[cfg(test)]
mod tests {
  use super::*;

  #[test]
  fn test_shipped_configs_parse_and_validate() {
    for (name, text) in [
      (
        "sagitta.example.toml",
        include_str!("../../../sagitta.example.toml"),
      ),
      (
        "docker/config/sagitta.toml",
        include_str!("../../../docker/config/sagitta.toml"),
      ),
    ] {
      let config: Config = toml::from_str(text).unwrap_or_else(|e| panic!("{name}: {e}"));
      config.validate().unwrap_or_else(|e| panic!("{name}: {e}"));
      assert!(config.users.is_empty(), "{name}");
    }
  }

  #[test]
  fn test_validate_refuses_bad_users() {
    let user = |username: &str, password_hash: &str| UserConfig {
      username: username.to_string(),
      password_hash: password_hash.to_string(),
      access: UserAccess::ReadOnly,
    };
    let hash =
      "$argon2id$v=19$m=19456,t=2,p=1$c29tZXNhbHQ$2fOVMTVVwAbUr2KlVkw5wYXXU4nc3sTXl3w2Q3dtaQc";
    let with = |users: Vec<UserConfig>| Config {
      users,
      ..Config::default()
    };
    with(vec![user("ops", hash)]).validate().unwrap();
    for (users, message) in [
      (vec![user("", hash)], "empty username"),
      (vec![user("ops", hash), user("ops", hash)], "listed twice"),
      (vec![user("ops", "plaintext")], "bad password_hash"),
      (
        vec![user("ops", "$pbkdf2-sha256$i=1000$c29tZXNhbHQ$AAAA")],
        "bad password_hash",
      ),
      (
        vec![user("ops", "$argon2id$v=19$m=19456,t=2,p=1$c29tZXNhbHQ")],
        "no salt or no output",
      ),
    ] {
      let err = with(users).validate().unwrap_err().to_string();
      assert!(err.contains(message), "{err}");
    }
  }

  #[test]
  fn test_session_limits_default_and_parse() {
    let config = Config::default();
    assert_eq!(config.sessions.handle_limits(), HandleLimits::default());

    let toml = r#"
[sessions]
max_prepared_statements_per_principal = 4
# Retired: still loads, and is ignored.
max_transactions_per_principal = 2
handle_idle_timeout_ms = 1500
"#;
    let limits = Config::parse_toml(toml).unwrap().sessions.handle_limits();
    assert_eq!(limits.max_prepared_statements_per_principal, 4);
    assert_eq!(limits.idle_timeout, std::time::Duration::from_millis(1500));
  }

  #[test]
  fn test_validate_refuses_zero_decoding_limit() {
    let mut config = Config::default();
    config.server.max_decoding_message_size_bytes = 0;
    let error = config.validate().unwrap_err();
    assert!(
      error
        .to_string()
        .contains("max_decoding_message_size_bytes")
    );
  }

  #[test]
  fn test_validate_refuses_zero_ping_timeout() {
    let mut config = Config::default();
    config.server.http2_keepalive_timeout_secs = 0;
    let error = config.validate().unwrap_err();
    assert!(error.to_string().contains("http2_keepalive_timeout_secs"));

    config.server.http2_keepalive_interval_secs = 0;
    config.validate().unwrap();
  }

  #[test]
  fn test_default_config() {
    let config = Config::default();
    assert_eq!(config.listen_addr, "0.0.0.0:50051");
    assert!(config.tls.is_none());
    assert_eq!(config.logging.level, "info");
    assert_eq!(config.logging.format, "pretty");
    assert_eq!(config.server.shutdown_timeout_secs, 30);
    assert_eq!(config.server.tcp_keepalive_secs, 60);
    assert_eq!(config.server.http2_keepalive_interval_secs, 30);
    assert_eq!(config.server.http2_keepalive_timeout_secs, 10);
    assert_eq!(
      config.server.max_decoding_message_size_bytes,
      4 * 1024 * 1024
    );
    assert_eq!(config.server.max_encoding_message_size_bytes, 0);
    assert!(config.server.http2_adaptive_window);
    assert_eq!(config.server.http2_stream_window_bytes, 0);
    assert_eq!(config.server.http2_connection_window_bytes, 0);
    assert_eq!(config.server.request_timeout_secs, 0);
    assert_eq!(config.server.grpc_compression, GrpcCompression::None);
    assert_eq!(config.server.ipc_compression, IpcCompression::None);
    assert_eq!(config.server.query_limits(), QueryLimits::default());
    assert!(config.server.canonical_types);
    assert_eq!(config.server.max_connection_age_secs, 300);
    assert_eq!(config.server.ipc_limits(), IpcLimits::default());
    assert_eq!(
      config.server.max_decompressed_message_bytes,
      DEFAULT_MAX_DECOMPRESSED_MESSAGE_BYTES
    );
    assert_eq!(config.server.max_decoded_stream_bytes, 0);
    assert_eq!(config.server.max_concurrent_streams, 200);
    assert_eq!(config.server.max_concurrent_requests_per_connection, 200);
    assert!(config.server.load_shed);
    assert_eq!(config.server.http2_max_pending_accept_reset_streams, 20);
    assert_eq!(config.server.http2_max_local_error_reset_streams, 1024);
  }

  #[test]
  fn test_parse_admission_limits() {
    let toml = r#"
            [server]
            max_concurrent_streams = 50
            max_concurrent_requests_per_connection = 10
            load_shed = false
            http2_max_pending_accept_reset_streams = 5
            http2_max_local_error_reset_streams = 64
        "#;

    let server = Config::parse_toml(toml).unwrap().server;
    assert_eq!(server.max_concurrent_streams, 50);
    assert_eq!(server.max_concurrent_requests_per_connection, 10);
    assert!(!server.load_shed);
    assert_eq!(server.http2_max_pending_accept_reset_streams, 5);
    assert_eq!(server.http2_max_local_error_reset_streams, 64);

    // An empty [server] table takes the same values as ServerConfig::default.
    let parsed = Config::parse_toml("[server]\n").unwrap().server;
    let default = ServerConfig::default();
    assert_eq!(
      parsed.max_concurrent_streams,
      default.max_concurrent_streams
    );
    assert_eq!(
      parsed.max_concurrent_requests_per_connection,
      default.max_concurrent_requests_per_connection
    );
    assert_eq!(parsed.load_shed, default.load_shed);
    assert_eq!(
      parsed.http2_max_pending_accept_reset_streams,
      default.http2_max_pending_accept_reset_streams
    );
    assert_eq!(
      parsed.http2_max_local_error_reset_streams,
      default.http2_max_local_error_reset_streams
    );
  }

  #[test]
  fn test_parse_ipc_limits() {
    let toml = r#"
            [server]
            max_decompressed_message_bytes = 1073741824
            max_decoded_stream_bytes = 4294967296
        "#;

    let limits = Config::parse_toml(toml).unwrap().server.ipc_limits();
    assert_eq!(limits.max_decompressed_message_bytes, 1 << 30);
    assert_eq!(limits.max_decoded_stream_bytes, 1 << 32);
  }

  #[test]
  fn test_parse_minimal_config() {
    let toml = r#"
            listen_addr = "127.0.0.1:8080"
        "#;

    let config = Config::parse_toml(toml).unwrap();
    assert_eq!(config.listen_addr, "127.0.0.1:8080");
    assert!(config.tls.is_none());
  }

  #[test]
  fn test_parse_tls_config() {
    let toml = r#"
            listen_addr = "0.0.0.0:50051"

            [tls]
            cert_path = "/path/to/cert.pem"
            key_path = "/path/to/key.pem"
        "#;

    let config = Config::parse_toml(toml).unwrap();
    assert!(config.tls.is_some());

    let tls = config.tls.unwrap();
    assert_eq!(tls.cert_path, "/path/to/cert.pem");
    assert_eq!(tls.key_path, "/path/to/key.pem");
    assert!(tls.ca_path.is_none());
    assert_eq!(tls.tls_handshake_timeout_ms, 10_000);
    assert_eq!(tls.tls_max_pending_handshakes, 256);
  }

  #[test]
  fn test_zero_tls_handshake_settings_are_rejected() {
    for setting in ["tls_handshake_timeout_ms", "tls_max_pending_handshakes"] {
      let toml = format!(
        r#"
            [tls]
            cert_path = "/path/to/cert.pem"
            key_path = "/path/to/key.pem"
            {setting} = 0
        "#
      );
      let error = Config::parse_toml(&toml).unwrap_err().to_string();
      assert!(error.contains(setting), "{error}");
    }
  }

  #[test]
  fn test_set_config_path_must_exist() {
    let dir = tempfile::tempdir().unwrap();
    let missing = dir.path().join("config.toml");
    // A `sagitta.toml` beside the process is no fallback for one that was asked for by name.
    std::fs::write(dir.path().join("sagitta.toml"), "").unwrap();
    let error = Config::resolve_path_from(Some(missing.clone()), dir.path())
      .unwrap_err()
      .to_string();
    assert!(error.contains(&missing.display().to_string()), "{error}");

    std::fs::write(&missing, "").unwrap();
    assert_eq!(
      Config::resolve_path_from(Some(missing.clone()), dir.path()).unwrap(),
      Some(missing)
    );
  }

  #[test]
  fn test_unset_config_path_falls_back() {
    let dir = tempfile::tempdir().unwrap();
    let resolve = || Config::resolve_path_from(None, dir.path()).unwrap();
    assert_eq!(resolve(), None);
    let path = dir.path().join("sagitta.toml");
    std::fs::write(&path, "").unwrap();
    assert_eq!(resolve(), Some(path));
  }

  #[test]
  fn test_from_file_names_the_path() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("absent.toml");
    let path = path.to_str().unwrap();
    let error = format!("{:#}", Config::from_file(path).unwrap_err());
    assert!(error.contains(path), "{error}");
  }

  #[test]
  fn test_transport_settings_parse() {
    let config = Config::parse_toml(
      r#"
        [server]
        http2_adaptive_window = false
        http2_stream_window_bytes = 1048576
        http2_connection_window_bytes = 4194304
        request_timeout_secs = 60
        grpc_compression = "gzip"
        ipc_compression = "lz4"
        query_memory_limit_bytes = 1048576
        query_timeout_secs = 30
        max_concurrent_queries = 8
      "#,
    )
    .unwrap();
    let server = config.server;
    assert!(!server.http2_adaptive_window);
    assert_eq!(server.http2_stream_window_bytes, 1_048_576);
    assert_eq!(server.http2_connection_window_bytes, 4_194_304);
    assert_eq!(server.request_timeout_secs, 60);
    assert_eq!(server.grpc_compression, GrpcCompression::Gzip);
    assert_eq!(server.ipc_compression, IpcCompression::Lz4);
    let limits = server.query_limits();
    assert_eq!(limits.memory_bytes, 1_048_576);
    assert_eq!(limits.timeout, std::time::Duration::from_secs(30));
    assert_eq!(limits.max_concurrent, 8);
    assert!(Config::parse_toml("[server]\nipc_compression = \"snappy\"\n").is_err());
  }

  #[test]
  fn test_unknown_keys_are_rejected() {
    let cases = [
      ("cert_path = \"/c.pem\"\n", "cert_path"),
      (
        "[tls]\ncert_path = \"c\"\nkey_path = \"k\"\nca_pth = \"a\"\n",
        "ca_pth",
      ),
      ("[server]\nmax_conections = 100\n", "max_conections"),
      ("[logging]\nlevl = \"debug\"\n", "levl"),
      ("[sessions]\nmax_transactions = 1\n", "max_transactions"),
    ];
    for (toml, key) in cases {
      let error = Config::parse_toml(toml).unwrap_err().to_string();
      assert!(error.contains(key), "{key}: {error}");
    }
  }

  /// The keys a section of the config file takes, read from what refusing an unknown one lists.
  fn keys_of(section: &str) -> Vec<String> {
    let error = toml::from_str::<Config>(&format!("{section}\nno_such_key = 1\n")).unwrap_err();
    let message = error.message().to_string();
    let (_, expected) = message
      .split_once("expected")
      .unwrap_or_else(|| panic!("{section}: {message}"));
    let keys = expected.split('`').skip(1).step_by(2).map(str::to_string);
    // Accepted from old files and ignored.
    keys
      .filter(|key| key != "max_transactions_per_principal")
      .collect()
  }

  #[test]
  fn test_readme_and_example_list_every_config_key() {
    let readme = include_str!("../../../README.md");
    let example = include_str!("../../../sagitta.example.toml");
    let sections = [
      "",
      "[logging]",
      "[server]",
      "[sessions]",
      "[tls]",
      "[[users]]",
    ];
    let mut listed = 0;
    for section in sections {
      let row = match section {
        "" => "_(root)_".to_string(),
        section => format!("`{section}`"),
      };
      for key in keys_of(section) {
        // A table's own keys are checked under its section.
        let headers = [format!("[{key}]"), format!("[[{key}]]")];
        let is_table = headers.iter().any(|header| {
          example
            .lines()
            .any(|line| line.trim_start_matches(['#', ' ']) == header)
        });
        let in_readme = readme.lines().any(|line| {
          let mut cells = line.split('|').skip(1).map(str::trim);
          let (first, second) = (cells.next(), cells.next());
          if is_table {
            headers
              .iter()
              .any(|h| first == Some(format!("`{h}`").as_str()))
          } else {
            first == Some(row.as_str()) && second == Some(format!("`{key}`").as_str())
          }
        });
        let in_example = is_table
          || example.lines().any(|line| {
            let line = line.trim_start_matches(['#', ' ']);
            line.starts_with(&format!("{key} = "))
          });
        assert!(in_readme, "README.md does not list {section} {key}");
        assert!(
          in_example,
          "sagitta.example.toml does not show {section} {key}"
        );
        listed += 1;
      }
    }
    assert!(listed > 40, "only {listed} keys found");
  }

  #[test]
  fn test_example_config_loads() {
    let example = include_str!("../../../sagitta.example.toml");
    Config::parse_toml(example).unwrap();
  }

  #[test]
  fn test_store_options_stay_open() {
    let config = Config::parse_toml("[store_options]\nany_backend_key = \"v\"\n").unwrap();
    assert_eq!(config.store_options["any_backend_key"], "v");
  }

  #[test]
  fn test_invalid_settings_are_rejected() {
    let cases = [
      ("listen_addr = \"localhost\"\n", "listen_addr"),
      ("[logging]\nformat = \"text\"\n", "logging.format"),
      #[cfg(feature = "cli")]
      ("[logging]\nlevel = \"sagitta=loud\"\n", "logging.level"),
    ];
    for (toml, setting) in cases {
      let error = Config::parse_toml(toml).unwrap_err().to_string();
      assert!(error.contains(setting), "{setting}: {error}");
    }
    assert!(
      Config::parse_toml("[logging]\nformat = \"pretty\"\nlevel = \"info,sagitta=debug\"\n")
        .is_ok()
    );
  }

  #[test]
  fn test_from_file_validates() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("sagitta.toml");
    std::fs::write(
      &path,
      "[tls]\ncert_path = \"c\"\nkey_path = \"k\"\ntls_handshake_timeout_ms = 0\n",
    )
    .unwrap();
    assert!(Config::from_file(path.to_str().unwrap()).is_err());
  }

  #[test]
  fn test_parse_mtls_config() {
    let toml = r#"
            listen_addr = "0.0.0.0:50051"

            [tls]
            cert_path = "/path/to/cert.pem"
            key_path = "/path/to/key.pem"
            ca_path = "/path/to/ca.pem"
        "#;

    let config = Config::parse_toml(toml).unwrap();
    assert!(config.tls.is_some());

    let tls = config.tls.unwrap();
    assert_eq!(tls.cert_path, "/path/to/cert.pem");
    assert_eq!(tls.key_path, "/path/to/key.pem");
    assert_eq!(tls.ca_path, Some("/path/to/ca.pem".to_string()));
  }

  #[test]
  fn test_default_listen_addr_when_omitted() {
    let toml = r#"
            [tls]
            cert_path = "/path/to/cert.pem"
            key_path = "/path/to/key.pem"
        "#;

    let config = Config::parse_toml(toml).unwrap();
    assert_eq!(config.listen_addr, "0.0.0.0:50051");
  }

  #[test]
  fn test_parse_logging_config() {
    let toml = r#"
            [logging]
            level = "debug"
            format = "json"
        "#;

    let config = Config::parse_toml(toml).unwrap();
    assert_eq!(config.logging.level, "debug");
    assert_eq!(config.logging.format, "json");
  }

  #[test]
  fn test_parse_server_config() {
    let toml = r#"
            [server]
            shutdown_timeout_secs = 60
            tcp_keepalive_secs = 120
            http2_keepalive_interval_secs = 45
            http2_keepalive_timeout_secs = 5
            max_decoding_message_size_bytes = 16777216
            max_encoding_message_size_bytes = 8388608
            max_connections = 1000
            max_connection_age_secs = 600
        "#;

    let config = Config::parse_toml(toml).unwrap();
    assert_eq!(config.server.shutdown_timeout_secs, 60);
    assert_eq!(config.server.tcp_keepalive_secs, 120);
    assert_eq!(config.server.http2_keepalive_interval_secs, 45);
    assert_eq!(config.server.http2_keepalive_timeout_secs, 5);
    assert_eq!(
      config.server.max_decoding_message_size_bytes,
      16 * 1024 * 1024
    );
    assert_eq!(
      config.server.max_encoding_message_size_bytes,
      8 * 1024 * 1024
    );
    assert_eq!(config.server.max_connections, 1000);
    assert_eq!(config.server.max_connection_age_secs, 600);
  }

  #[test]
  fn test_parse_server_config_keeps_connection_age_defaults() {
    let toml = r#"
            [server]
            max_connections = 10
        "#;

    let config = Config::parse_toml(toml).unwrap();
    assert_eq!(config.server.max_connection_age_secs, 300);
  }

  #[test]
  fn test_max_authentication_wait_default_and_parse() {
    let config = Config::parse_toml("[server]\nmax_connections = 10\n").unwrap();
    assert_eq!(config.server.max_authentication_wait_ms, 10_000);
    let config = Config::parse_toml("[server]\nmax_authentication_wait_ms = 0\n").unwrap();
    assert_eq!(config.server.max_authentication_wait_ms, 0);
  }

  #[test]
  fn test_parse_full_config() {
    let toml = r#"
            listen_addr = "127.0.0.1:9999"

            [logging]
            level = "trace"
            format = "json"

            [server]
            shutdown_timeout_secs = 10
            tcp_keepalive_secs = 30
            max_connections = 500

            [tls]
            cert_path = "/certs/server.pem"
            key_path = "/certs/key.pem"
            ca_path = "/certs/ca.pem"
            client_auth_optional = true
            tls_handshake_timeout_ms = 2500
            tls_max_pending_handshakes = 64
        "#;

    let config = Config::parse_toml(toml).unwrap();
    assert_eq!(config.listen_addr, "127.0.0.1:9999");
    assert_eq!(config.logging.level, "trace");
    assert_eq!(config.logging.format, "json");
    assert_eq!(config.server.shutdown_timeout_secs, 10);
    assert_eq!(config.server.tcp_keepalive_secs, 30);
    assert_eq!(config.server.max_connections, 500);

    let tls = config.tls.unwrap();
    assert_eq!(tls.cert_path, "/certs/server.pem");
    assert!(tls.client_auth_optional);
    assert_eq!(tls.tls_handshake_timeout_ms, 2500);
    assert_eq!(tls.tls_max_pending_handshakes, 64);
  }
}
