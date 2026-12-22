//! Arrow Flight service implementation.

use std::collections::HashMap;
use std::pin::Pin;
use std::sync::Arc;
use std::time::{Duration, Instant};

use crate::{AuthToken, DataPath, FlightDescriptorExt, InMemoryUserStore, User, UserStore};
use crate::{Dataset, Store};
use arrow_flight::{
  Action, ActionType, BasicAuth, CancelFlightInfoRequest, CancelFlightInfoResult, CancelStatus,
  Criteria, Empty, FlightData, FlightDescriptor, FlightEndpoint, FlightInfo, HandshakeRequest,
  HandshakeResponse, PollInfo, PutResult, RenewFlightEndpointRequest, SchemaAsIpc, SchemaResult,
  Ticket,
  decode::FlightRecordBatchStream,
  encode::FlightDataEncoderBuilder,
  error::FlightError,
  flight_service_server::FlightService as FlightServiceTrait,
  sql::{
    ActionClosePreparedStatementRequest, ActionCreatePreparedStatementRequest, Any, Command,
    CommandPreparedStatementQuery, CommandPreparedStatementUpdate, DoPutPreparedStatementResult,
    DoPutUpdateResult, ProstMessageExt, TicketStatementQuery,
  },
};
use arrow_ipc::writer::IpcWriteOptions;
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64_STANDARD;
use datafusion::execution::runtime_env::RuntimeEnv;
use futures::{FutureExt, Stream, StreamExt, TryStreamExt};
use prost::Message;
use tonic::{Request, Response, Status, Streaming};
use tracing::{debug, info, trace, warn};

use crate::config::IpcCompression;
use crate::extension::SharedSessionExtension;
use crate::interceptor::{InterceptContext, SharedInterceptor};
use crate::ipc_guard::IpcLimits;
use crate::metadata::{DEFAULT_CATALOG, DEFAULT_SCHEMA, MetadataEngine, MetadataQuery};
use crate::session::{
  CLOSED, CloseSessionResult, GetSessionOptionsResult, INVALID_NAME, INVALID_VALUE, OptionValue,
  SessionOptionError, SessionOptionValue, SessionRef, SessionUpdate, Sessions,
  SetSessionOptionsRequest, SetSessionOptionsResult, cleared_cookie,
};
use crate::sql::{
  HandleLimits, SqlEngine, SqlError, create_prepared_statement_result, status_from_flight_error,
};
use crate::ticket::{PathTicket, TicketKind, decode_ticket, ticket};

type BoxedFlightStream<T> = Pin<Box<dyn Stream<Item = Result<T, Status>> + Send + 'static>>;

/// Record batches on their way to the FlightData encoder.
type BoxedRecordBatchStream =
  Pin<Box<dyn Stream<Item = Result<arrow_array::RecordBatch, FlightError>> + Send + 'static>>;

/// The action types sagitta answers itself, served or not, so none can be registered: the handler
/// would never run, and `ListActions` would list the name twice.
const BUILT_IN_ACTIONS: [&str; 14] = [
  "healthcheck",
  "echo",
  "error",
  "CreatePreparedStatement",
  "ClosePreparedStatement",
  "BeginTransaction",
  "EndTransaction",
  "BeginSavepoint",
  "EndSavepoint",
  "CancelFlightInfo",
  "RenewFlightEndpoint",
  "SetSessionOptions",
  "GetSessionOptions",
  "CloseSession",
];

/// Add `action` to `actions`.
///
/// # Panics
///
/// Panics when its type is a built-in action's or is in `actions` already.
pub(crate) fn add_action(actions: &mut Vec<Arc<dyn CustomAction>>, action: Arc<dyn CustomAction>) {
  let name = action.action_type();
  assert!(
    !BUILT_IN_ACTIONS.contains(&name),
    "custom action {name} has the name of a built-in action"
  );
  assert!(
    actions.iter().all(|a| a.action_type() != name),
    "custom action {name} is registered twice"
  );
  actions.push(action);
}

/// Custom action handler for extending the server with application-specific
/// DoAction RPCs.
///
/// # Lifecycle
///
/// 1. **Registration** — wrap the implementation in `Arc` and pass it to
///    [`SagittaServiceBuilder::action`] or [`SagittaService::register_action`].
///    Multiple actions can be chained:
///    ```no_run
///    # use std::sync::Arc;
///    # use sagitta::{CustomAction, MemoryStore, SagittaService};
///    struct Reindex;
///
///    impl CustomAction for Reindex {
///      fn action_type(&self) -> &str {
///        "reindex"
///      }
///
///      fn description(&self) -> &str {
///        "Rebuild the index."
///      }
///    }
///
///    # async fn build() {
///    let service = SagittaService::builder(Arc::new(MemoryStore::new()))
///      .action(Arc::new(Reindex))
///      .build()
///      .await;
///    # }
///    ```
/// 2. **Discovery** — the server exposes every registered action to
///    authenticated callers through the `ListActions` RPC. [`action_type`](CustomAction::action_type) becomes the
///    `ActionType.type` field and [`description`](CustomAction::description)
///    becomes its description.
/// 3. **Execution** — when a `DoAction` request arrives whose type string does
///    not match a built-in action, the server authenticates the caller, finds
///    the first registered handler with that type and awaits its
///    [`execute_with_context`](CustomAction::execute_with_context).
///
/// # Caller context and the write check
///
/// [`execute_with_context`](CustomAction::execute_with_context) receives an
/// [`InterceptContext`] naming the authenticated principal and whether it is
/// read-only, so a handler can make its own per-caller checks. An action that
/// changes state returns `true` from
/// [`requires_write`](CustomAction::requires_write); the server then refuses
/// read-only callers with `PERMISSION_DENIED` before the handler runs. Actions
/// default to `false`, so a read-only caller can run them.
///
/// The handler runs on the async runtime: offload blocking work with
/// `tokio::task::spawn_blocking`.
///
/// # Action type naming
///
/// Action types share a flat namespace with the built-in actions
/// (`healthcheck`, `echo`, `error`, `CreatePreparedStatement`,
/// `ClosePreparedStatement`, `BeginTransaction`, `EndTransaction`,
/// `BeginSavepoint`, `EndSavepoint`, `CancelFlightInfo`,
/// `RenewFlightEndpoint`, `SetSessionOptions`, `GetSessionOptions`,
/// `CloseSession`). Use a
/// distinctive, lowercase, snake_case name (e.g. `"reindex_table"`):
/// registering a built-in name or one already registered panics.
///
/// # Errors
///
/// [`execute_with_context`](CustomAction::execute_with_context) returns
/// `Result<Vec<Bytes>, Status>`. Return a [`tonic::Status`] with an
/// appropriate gRPC code on failure — the server forwards it directly to the
/// client. Use lowercase error messages with no trailing punctuation.
#[tonic::async_trait]
pub trait CustomAction: Send + Sync {
  /// Unique identifier for this action.
  ///
  /// Returned as the `ActionType.type` field in `ListActions` and matched
  /// against the incoming `DoAction` request type.
  fn action_type(&self) -> &str;

  /// Human-readable description returned in `ListActions` responses.
  fn description(&self) -> &str;

  /// Whether the action changes state, so read-only callers are refused it.
  ///
  /// Defaults to `false`.
  fn requires_write(&self) -> bool {
    false
  }

  /// Execute the action without the caller.
  ///
  /// The default [`execute_with_context`](CustomAction::execute_with_context)
  /// calls this method. The default implementation returns `UNIMPLEMENTED`.
  ///
  /// # Errors
  ///
  /// Returns [`tonic::Status`] on failure. The status code and message are
  /// forwarded to the client unchanged.
  #[deprecated(
    since = "0.6.0",
    note = "implement `execute_with_context`, which receives the caller and runs async"
  )]
  fn execute(&self, body: bytes::Bytes) -> Result<Vec<bytes::Bytes>, Status> {
    let _ = body;
    Err(Status::unimplemented(format!(
      "action {} has no handler",
      self.action_type()
    )))
  }

  /// Execute the action for the caller in `ctx`.
  ///
  /// `ctx` names the authenticated principal and whether it is read-only.
  /// `body` contains the raw bytes sent by the client in the `Action.body`
  /// field. Returns one or more result chunks that are streamed back as
  /// individual `FlightResult` messages. The default implementation ignores
  /// `ctx` and calls [`execute`](CustomAction::execute).
  ///
  /// # Errors
  ///
  /// Returns [`tonic::Status`] on failure. The status code and message are
  /// forwarded to the client unchanged.
  async fn execute_with_context(
    &self,
    ctx: &InterceptContext,
    body: bytes::Bytes,
  ) -> Result<Vec<bytes::Bytes>, Status> {
    let _ = ctx;
    #[allow(deprecated)]
    self.execute(body)
  }
}

/// What an [`ExchangeHandler`] streams back to the client.
pub type ExchangeOutput = BoxedFlightStream<FlightData>;

/// The client's DoExchange messages, starting with the one that carries the descriptor.
pub type ExchangeInput = futures::stream::BoxStream<'static, Result<FlightData, Status>>;

/// A DoExchange endpoint, registered with
/// [`SagittaServiceBuilder::exchange_handler`] like a [`CustomAction`].
///
/// DoExchange dispatches on the first segment of the request's PATH descriptor:
/// the handler whose [`path`](Self::path) matches it receives the caller and the
/// client's message stream, and its response stream goes back as it is produced,
/// so a handler can answer before the client half-closes. With no matching
/// handler, DoExchange returns `UNIMPLEMENTED`.
#[tonic::async_trait]
pub trait ExchangeHandler: Send + Sync {
  /// The first descriptor path segment this handler serves.
  fn path(&self) -> &str;

  /// Whether read-only callers are refused. Defaults to `true`.
  fn requires_write(&self) -> bool {
    true
  }

  /// Serve one exchange for the caller in `ctx`.
  ///
  /// `descriptor` is the first message's descriptor; `input` yields every
  /// client message, that first one included.
  ///
  /// # Errors
  ///
  /// Returns [`tonic::Status`] to refuse the exchange; it reaches the client
  /// unchanged.
  async fn exchange(
    &self,
    ctx: &InterceptContext,
    descriptor: FlightDescriptor,
    input: ExchangeInput,
  ) -> Result<ExchangeOutput, Status>;
}

/// A request carried more than one `authorization` value.
#[derive(Debug)]
struct RepeatedAuthorization;

/// Split an `authorization` value into its scheme and credential.
///
/// The scheme ends at the first run of whitespace (RFC 9110 section 11.1); the credential is
/// trimmed. Returns `None` when either part is empty.
fn split_authorization(value: &str) -> Option<(&str, &str)> {
  let (scheme, credential) = value.trim().split_once(char::is_whitespace)?;
  let credential = credential.trim();
  (!scheme.is_empty() && !credential.is_empty()).then_some((scheme, credential))
}

/// Arrow Flight service implementation for Sagitta.
///
/// Handles all Flight and Flight SQL RPCs with pluggable storage,
/// authentication, and custom action handlers.
///
/// Handshake accepts Basic credentials, in the payload or an
/// `authorization: Basic` header, and a valid `authorization: Bearer` token,
/// which it answers with a fresh token. A malformed header, another scheme, an
/// invalid or expired token and missing credentials are refused with
/// `UNAUTHENTICATED`; a handshake with no credentials succeeds without a token
/// only after [`with_anonymous_handshake`](Self::with_anonymous_handshake).
///
/// # Anonymous access
///
/// Every other RPC and action authenticates the caller by its `authorization`
/// header, which must be a valid `Bearer` token from Handshake. A request with
/// no such header may instead present an mTLS client certificate, which
/// authenticates it only when [`UserStore::user_for_certificate`] returns a
/// user. Anything else is refused with `UNAUTHENTICATED`. Only two take no
/// credentials: Handshake, which issues tokens, and the `healthcheck` action,
/// for liveness and readiness probes.
pub struct SagittaService {
  store: Arc<dyn Store>,
  user_store: Arc<dyn UserStore>,
  sql_engine: Arc<SqlEngine>,
  metadata_engine: MetadataEngine,
  sessions: Sessions,
  custom_actions: Vec<Arc<dyn CustomAction>>,
  exchange_handlers: Vec<Arc<dyn ExchangeHandler>>,
  demo_rpcs: bool,
  canonical_types: bool,
  ipc_compression: IpcCompression,
  ipc_limits: IpcLimits,
  anonymous_handshake: bool,
  auth_permits: Arc<tokio::sync::Semaphore>,
  auth_wait: Option<Duration>,
}

/// The default most handshakes authenticated at once: one per available CPU, since each runs a
/// blocking [`UserStore::authenticate`] (a password hash, say) on the blocking pool.
#[must_use]
pub fn default_max_concurrent_authentications() -> usize {
  std::thread::available_parallelism().map_or(4, std::num::NonZeroUsize::get)
}

/// The default longest a handshake waits for an authentication slot, in milliseconds.
pub const DEFAULT_MAX_AUTHENTICATION_WAIT_MS: u64 = 10_000;

/// What a Handshake's `authorization` header presents.
#[derive(Debug, PartialEq, Eq)]
enum HandshakeHeader {
  /// No `authorization` header.
  Absent,
  /// `Basic <base64 username:password>`.
  Basic(String, String),
  /// `Bearer <token>`, as arrow-rs's `FlightSqlServiceClient` sends once it holds a token.
  Bearer(AuthToken),
}

/// How a Handshake ended, the `outcome` label of `sagitta_flight_rpc_handshakes_total`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum HandshakeOutcome {
  /// Basic credentials were accepted and a token issued.
  Authenticated,
  /// A valid bearer token was exchanged for a fresh one.
  Refreshed,
  /// No credentials, with anonymous handshake enabled; no token issued.
  Anonymous,
  /// No credentials, with anonymous handshake disabled.
  MissingCredentials,
  /// An `authorization` header or payload that could not be read.
  MalformedCredentials,
  /// An `authorization` header with a scheme other than Basic or Bearer.
  UnsupportedScheme,
  /// Basic credentials the user store refused.
  InvalidCredentials,
  /// A bearer token the user store does not know or has expired.
  InvalidToken,
  /// The user store refused the handshake for a reason other than the credentials.
  Refused,
  /// No authentication slot came free within the wait bound.
  Busy,
}

impl HandshakeOutcome {
  fn label(self) -> &'static str {
    match self {
      Self::Authenticated => "authenticated",
      Self::Refreshed => "refreshed",
      Self::Anonymous => "anonymous",
      Self::MissingCredentials => "missing_credentials",
      Self::MalformedCredentials => "malformed_credentials",
      Self::UnsupportedScheme => "unsupported_scheme",
      Self::InvalidCredentials => "invalid_credentials",
      Self::InvalidToken => "invalid_token",
      Self::Refused => "refused",
      Self::Busy => "busy",
    }
  }
}

/// Builder for a [`SagittaService`] to mount in your own tonic `Server`.
///
/// Start one with [`SagittaService::builder`]. With no [`user_store`](Self::user_store) it
/// uses an empty [`InMemoryUserStore`], so no caller can sign in.
pub struct SagittaServiceBuilder {
  store: Arc<dyn Store>,
  user_store: Option<Arc<dyn UserStore>>,
  catalog_name: String,
  default_schema: String,
  interceptor: Option<SharedInterceptor>,
  session_extension: Option<SharedSessionExtension>,
  query_limits: crate::QueryLimits,
  runtime_env: Option<Arc<RuntimeEnv>>,
  custom_actions: Vec<Arc<dyn CustomAction>>,
  exchange_handlers: Vec<Arc<dyn ExchangeHandler>>,
  interception_limits: crate::InterceptionLimits,
  ticket_key: Option<crate::TicketKey>,
}

impl SagittaServiceBuilder {
  fn new(store: Arc<dyn Store>) -> Self {
    Self {
      store,
      user_store: None,
      catalog_name: DEFAULT_CATALOG.to_string(),
      default_schema: DEFAULT_SCHEMA.to_string(),
      interceptor: None,
      session_extension: None,
      query_limits: crate::QueryLimits::default(),
      runtime_env: None,
      custom_actions: Vec::new(),
      exchange_handlers: Vec::new(),
      interception_limits: crate::InterceptionLimits::default(),
      ticket_key: None,
    }
  }

  /// Set the user store that authenticates handshakes and tokens.
  #[must_use]
  pub fn user_store(mut self, user_store: Arc<dyn UserStore>) -> Self {
    self.user_store = Some(user_store);
    self
  }

  /// Set the catalog name SQL queries and metadata RPCs report.
  #[must_use]
  pub fn catalog_name(mut self, catalog_name: impl Into<String>) -> Self {
    self.catalog_name = catalog_name.into();
    self
  }

  /// Set the default schema name.
  #[must_use]
  pub fn default_schema(mut self, default_schema: impl Into<String>) -> Self {
    self.default_schema = default_schema.into();
    self
  }

  /// Register a [`StatementInterceptor`](crate::StatementInterceptor) consulted by the SQL
  /// engine before its default statement handling.
  #[must_use]
  pub fn interceptor(mut self, interceptor: SharedInterceptor) -> Self {
    self.interceptor = Some(interceptor);
    self
  }

  /// Register a [`SessionExtension`](crate::SessionExtension) applied to the SQL engine's
  /// DataFusion session.
  #[must_use]
  pub fn session_extension(mut self, extension: SharedSessionExtension) -> Self {
    self.session_extension = Some(extension);
    self
  }

  /// Set the limits on interceptor results held between `GetFlightInfo` and `DoGet`.
  #[must_use]
  pub fn interception_limits(mut self, limits: crate::InterceptionLimits) -> Self {
    self.interception_limits = limits;
    self
  }

  /// Let every replica built with the same `key` redeem this one's statement tickets. See
  /// [`TicketKey`](crate::TicketKey).
  #[must_use]
  pub fn ticket_key(mut self, key: crate::TicketKey) -> Self {
    self.ticket_key = Some(key);
    self
  }

  /// Register a custom action handler, discoverable via `ListActions` and invocable via
  /// `DoAction`.
  ///
  /// # Panics
  ///
  /// Panics when its [`action_type`](CustomAction::action_type) is a built-in action's or one
  /// already registered.
  #[must_use]
  pub fn action(mut self, action: Arc<dyn CustomAction>) -> Self {
    add_action(&mut self.custom_actions, action);
    self
  }

  /// Set the limits on queries. Defaults to [`QueryLimits::default`](crate::QueryLimits).
  #[must_use]
  pub fn query_limits(mut self, limits: crate::QueryLimits) -> Self {
    self.query_limits = limits;
    self
  }

  /// Run SQL in `runtime`, with its memory pool, disk manager and object stores, instead of one
  /// sagitta builds from [`query_limits`](Self::query_limits). SQL can read whatever an object
  /// store in it reaches.
  #[must_use]
  pub fn runtime_env(mut self, runtime: Arc<RuntimeEnv>) -> Self {
    self.runtime_env = Some(runtime);
    self
  }

  /// Register an [`ExchangeHandler`] that DoExchange dispatches to by its path.
  #[must_use]
  pub fn exchange_handler(mut self, handler: Arc<dyn ExchangeHandler>) -> Self {
    self.exchange_handlers.push(handler);
    self
  }

  /// Build the service.
  pub async fn build(self) -> SagittaService {
    let store = self.store;
    let mut sql_engine =
      SqlEngine::new(store.clone(), &self.catalog_name, &self.default_schema).await;
    sql_engine.set_query_limits(self.query_limits, self.runtime_env);
    if let Some(interceptor) = self.interceptor {
      sql_engine.set_interceptor(interceptor);
    }
    if let Some(extension) = self.session_extension {
      sql_engine.set_session_extension(extension);
    }
    sql_engine.set_interception_limits(self.interception_limits);
    if let Some(key) = self.ticket_key {
      sql_engine.set_ticket_key(key);
    }
    SagittaService {
      metadata_engine: MetadataEngine::new(store.clone(), &self.catalog_name, &self.default_schema)
        .with_views(sql_engine.catalog()),
      sql_engine: Arc::new(sql_engine),
      sessions: Sessions::default(),
      store,
      user_store: self
        .user_store
        .unwrap_or_else(|| Arc::new(InMemoryUserStore::new())),
      custom_actions: self.custom_actions,
      exchange_handlers: self.exchange_handlers,
      demo_rpcs: false,
      canonical_types: true,
      ipc_compression: IpcCompression::None,
      ipc_limits: IpcLimits::default(),
      anonymous_handshake: false,
      auth_permits: Arc::new(tokio::sync::Semaphore::new(
        default_max_concurrent_authentications(),
      )),
      auth_wait: Some(Duration::from_millis(DEFAULT_MAX_AUTHENTICATION_WAIT_MS)),
    }
  }
}

impl SagittaService {
  /// Start a [`SagittaServiceBuilder`] over `store`.
  ///
  /// The builder installs no users: until it is given a user store, every handshake with
  /// credentials is refused with `UNAUTHENTICATED`.
  pub fn builder(store: Arc<dyn Store>) -> SagittaServiceBuilder {
    SagittaServiceBuilder::new(store)
  }

  /// Create a service whose users are the insecure test users `admin` and `reader`.
  ///
  /// Their passwords come from [`TEST_ADMIN_PASSWORD_ENV`](crate::TEST_ADMIN_PASSWORD_ENV) and
  /// [`TEST_READER_PASSWORD_ENV`](crate::TEST_READER_PASSWORD_ENV); a user whose variable is
  /// unset or empty is not installed. The service logs a warning that test users are
  /// installed. Only for tests and local development, behind the `test-fixtures` feature.
  #[cfg(any(test, feature = "test-fixtures"))]
  pub async fn new_with_insecure_test_users(store: Arc<dyn Store>) -> Self {
    Self::with_insecure_test_users(store, InMemoryUserStore::with_insecure_test_users()).await
  }

  /// The service behind [`new_with_insecure_test_users`](Self::new_with_insecure_test_users),
  /// over an already built store of test users.
  #[cfg(any(test, feature = "test-fixtures"))]
  async fn with_insecure_test_users(store: Arc<dyn Store>, users: InMemoryUserStore) -> Self {
    warn!(
      installed = users.user_count(),
      "sagitta_service_test_users_installed"
    );
    Self::builder(store)
      .user_store(Arc::new(users))
      .build()
      .await
  }

  /// Create a service with `user_store` and the default catalog and schema names.
  pub async fn with_user_store(store: Arc<dyn Store>, user_store: Arc<dyn UserStore>) -> Self {
    Self::builder(store).user_store(user_store).build().await
  }

  /// Let a Handshake with no `authorization` header and an empty payload succeed without
  /// issuing a token. Off by default, so such a handshake is refused with `UNAUTHENTICATED`.
  /// Every other RPC still requires a token. Returns `self` for chaining.
  #[must_use]
  pub fn with_anonymous_handshake(mut self, enabled: bool) -> Self {
    self.anonymous_handshake = enabled;
    self
  }
  /// Set the most handshakes that authenticate at once. Each runs the user store's
  /// [`authenticate`](UserStore::authenticate) or token refresh on Tokio's blocking pool; the
  /// rest wait for a slot, so slow password hashing never runs unbounded or stalls the async
  /// workers serving other RPCs. Defaults to
  /// [`default_max_concurrent_authentications`]; `0` is treated as `1`.
  #[must_use]
  pub fn with_max_concurrent_authentications(mut self, max: usize) -> Self {
    self.auth_permits = Arc::new(tokio::sync::Semaphore::new(max.max(1)));
    self
  }

  /// Set the longest a handshake waits for an authentication slot (see
  /// [`with_max_concurrent_authentications`](Self::with_max_concurrent_authentications)). One
  /// that waits longer is refused with `RESOURCE_EXHAUSTED` and the reason `TOO_MANY_HANDSHAKES`,
  /// so the client can back off and retry. Defaults to
  /// [`DEFAULT_MAX_AUTHENTICATION_WAIT_MS`]; zero waits as long as it takes.
  #[must_use]
  pub fn with_max_authentication_wait(mut self, wait: Duration) -> Self {
    self.auth_wait = (!wait.is_zero()).then_some(wait);
    self
  }

  /// Apply the handshake limits in `server`.
  pub(crate) fn with_authentication_config(self, server: &crate::config::ServerConfig) -> Self {
    self
      .with_max_concurrent_authentications(server.max_concurrent_authentications)
      .with_max_authentication_wait(Duration::from_millis(server.max_authentication_wait_ms))
  }

  /// Turn on the demo RPCs: DoExchange `exchange/echo` and `exchange/store/...`
  /// and the `echo` and `error` actions. Off by default; for examples and tests.
  #[must_use]
  pub fn with_demo_rpcs(mut self, enabled: bool) -> Self {
    self.demo_rpcs = enabled;
    self
  }

  /// Whether results send each string, binary or list view column as the plain type it views, for
  /// clients that cannot decode view types. On by default. Returns `self` for chaining.
  #[must_use]
  pub fn with_canonical_types(mut self, enabled: bool) -> Self {
    self.canonical_types = enabled;
    self
  }

  /// How DoGet compresses the column buffers of each record batch. Off by default. Returns `self`
  /// for chaining.
  #[must_use]
  pub fn with_ipc_compression(mut self, compression: IpcCompression) -> Self {
    self.ipc_compression = compression;
    self
  }

  /// The encoder every DoGet result goes through, for batches of `schema`.
  #[allow(clippy::result_large_err)]
  fn result_encoder(
    &self,
    schema: arrow_schema::SchemaRef,
  ) -> Result<FlightDataEncoderBuilder, Status> {
    let codec = match self.ipc_compression {
      IpcCompression::None => None,
      IpcCompression::Lz4 => Some(arrow_ipc::CompressionType::LZ4_FRAME),
      IpcCompression::Zstd => Some(arrow_ipc::CompressionType::ZSTD),
    };
    let options = IpcWriteOptions::default()
      .try_with_compression(codec)
      .map_err(crate::error::internal_status)?;
    Ok(
      FlightDataEncoderBuilder::new()
        .with_options(options)
        .with_schema(schema),
    )
  }

  /// `schema` as `DoGet` streams it, which is how every call advertises it.
  fn wire_schema(&self, schema: &arrow_schema::SchemaRef) -> arrow_schema::SchemaRef {
    crate::wire::wire_schema(schema, self.canonical_types)
  }

  /// The engine, to configure it before the service serves.
  fn engine_mut(&mut self) -> &mut SqlEngine {
    Arc::get_mut(&mut self.sql_engine).expect("a service is configured before it runs a write")
  }

  /// Set the decode limits for the Arrow IPC that DoPut, the demo DoExchange modes and parameter
  /// streams send. An [`ExchangeHandler`] receives raw messages and applies its own limits.
  /// Returns `self` for chaining.
  #[must_use]
  pub fn with_ipc_limits(mut self, limits: IpcLimits) -> Self {
    self.ipc_limits = limits;
    self
  }

  /// Set the per-principal limits on open prepared statements.
  /// Returns `self` for chaining.
  #[must_use]
  pub fn with_handle_limits(mut self, limits: HandleLimits) -> Self {
    self.engine_mut().set_handle_limits(limits);
    self
  }

  /// Set the limits on interceptor results held between `GetFlightInfo` and
  /// `DoGet`. Set them before serving. Returns `self` for chaining.
  #[must_use]
  pub fn with_interception_limits(mut self, limits: crate::InterceptionLimits) -> Self {
    self.engine_mut().set_interception_limits(limits);
    self
  }

  /// Register a custom action handler.
  ///
  /// The action is discoverable via `ListActions` and invocable via
  /// `DoAction`. Returns `self` for chaining.
  ///
  /// # Panics
  ///
  /// Panics when its [`action_type`](CustomAction::action_type) is a built-in action's or one
  /// already registered.
  pub fn register_action(mut self, action: Arc<dyn CustomAction>) -> Self {
    add_action(&mut self.custom_actions, action);
    self
  }

  /// Register an [`ExchangeHandler`] on a built service. Returns `self` for chaining.
  #[must_use]
  pub fn register_exchange_handler(mut self, handler: Arc<dyn ExchangeHandler>) -> Self {
    self.exchange_handlers.push(handler);
    self
  }

  /// Register a [`StatementInterceptor`](crate::StatementInterceptor) consulted
  /// by the SQL engine before its default statement handling. Returns `self`
  /// for chaining.
  pub fn with_interceptor(mut self, interceptor: SharedInterceptor) -> Self {
    self.engine_mut().set_interceptor(interceptor);
    self
  }

  /// Register a [`SessionExtension`](crate::SessionExtension) applied to the
  /// SQL engine's [`SessionContext`](datafusion::prelude::SessionContext).
  /// Returns `self` for chaining.
  pub fn with_session_extension(mut self, extension: SharedSessionExtension) -> Self {
    self.engine_mut().set_session_extension(extension);
    self
  }

  /// Extract the bearer token from a request's single `authorization` value.
  ///
  /// The scheme is matched without regard to case. Returns `None` when the header is absent,
  /// repeated, not a bearer token or has no credential.
  fn extract_bearer_token<T>(request: &Request<T>) -> Option<AuthToken> {
    let value = Self::single_authorization(request.metadata()).ok()??;
    let (scheme, credential) = split_authorization(value.to_str().ok()?)?;
    scheme
      .eq_ignore_ascii_case("bearer")
      .then(|| AuthToken::new(credential))
  }

  /// The request's `authorization` value, `None` when absent, or an error when it is repeated.
  fn single_authorization(
    metadata: &tonic::metadata::MetadataMap,
  ) -> Result<Option<&tonic::metadata::AsciiMetadataValue>, RepeatedAuthorization> {
    let mut values = metadata.get_all("authorization").iter();
    let first = values.next();
    if values.next().is_some() {
      return Err(RepeatedAuthorization);
    }
    Ok(first)
  }

  /// Read the `authorization` header a Handshake carries.
  ///
  /// arrow-rs's `FlightSqlServiceClient::handshake` sends an empty payload with
  /// `Basic <base64>` credentials in this header, replaced by `Bearer <token>`
  /// once the client holds a token. Anything else is refused.
  fn handshake_header(
    metadata: &tonic::metadata::MetadataMap,
  ) -> Result<HandshakeHeader, HandshakeOutcome> {
    let value =
      Self::single_authorization(metadata).map_err(|_| HandshakeOutcome::MalformedCredentials)?;
    let Some(value) = value else {
      return Ok(HandshakeHeader::Absent);
    };
    let value = value
      .to_str()
      .map_err(|_| HandshakeOutcome::MalformedCredentials)?;
    let (scheme, credential) =
      split_authorization(value).ok_or(HandshakeOutcome::MalformedCredentials)?;
    if scheme.eq_ignore_ascii_case("bearer") {
      return Ok(HandshakeHeader::Bearer(AuthToken::new(credential)));
    }
    if !scheme.eq_ignore_ascii_case("basic") {
      return Err(HandshakeOutcome::UnsupportedScheme);
    }
    let encoded = credential;
    let malformed = |_| HandshakeOutcome::MalformedCredentials;
    let decoded = BASE64_STANDARD.decode(encoded).map_err(malformed)?;
    let decoded = String::from_utf8(decoded).map_err(|_| HandshakeOutcome::MalformedCredentials)?;
    let (username, password) = decoded
      .split_once(':')
      .ok_or(HandshakeOutcome::MalformedCredentials)?;
    Ok(HandshakeHeader::Basic(
      username.to_string(),
      password.to_string(),
    ))
  }

  /// Decide a Handshake from its `authorization` header and first payload, and
  /// count the outcome.
  ///
  /// Returns the token to hand the client, or `None` for an anonymous handshake.
  async fn authorize_handshake(
    &self,
    peer: Option<std::net::SocketAddr>,
    metadata: &tonic::metadata::MetadataMap,
    payload: &[u8],
  ) -> Result<Option<AuthToken>, Status> {
    // The user store may block (a password hash, a directory lookup), so the decision runs on the
    // blocking pool, and the semaphore bounds how many run at once. A client that drops
    // mid-handshake lets the decision finish, so a dropped refresh has still replaced its token,
    // but its outcome goes unrecorded.
    let acquire = Arc::clone(&self.auth_permits).acquire_owned();
    let acquired = match self.auth_wait {
      Some(wait) => tokio::time::timeout(wait, acquire).await,
      None => Ok(acquire.await),
    };
    let permit = match acquired {
      Ok(permit) => permit.map_err(|_| Status::unavailable("authentication is unavailable"))?,
      Err(_) => {
        let outcome = HandshakeOutcome::Busy;
        crate::rpc_metrics::record_handshake(outcome.label());
        warn!(outcome = outcome.label(), "handshake_refused");
        let error = crate::error::limit_error("TOO_MANY_HANDSHAKES", "too many handshakes waiting");
        return Err(error.into());
      }
    };
    let user_store = Arc::clone(&self.user_store);
    let anonymous_handshake = self.anonymous_handshake;
    let metadata = metadata.clone();
    let payload = payload.to_vec();
    let decided = tokio::task::spawn_blocking(move || {
      let _permit = permit;
      Self::decide_handshake(
        user_store.as_ref(),
        peer,
        anonymous_handshake,
        &metadata,
        &payload,
      )
    })
    .await;
    match decided {
      Ok((outcome, result)) => {
        crate::rpc_metrics::record_handshake(outcome.label());
        match &result {
          Ok(_) => debug!(outcome = outcome.label(), "handshake_accepted"),
          Err(_) => warn!(outcome = outcome.label(), "handshake_refused"),
        }
        result
      }
      // A panicking user store panics the handshake, as it did before the blocking pool.
      Err(error) if error.is_panic() => std::panic::resume_unwind(error.into_panic()),
      Err(_) => Err(Status::unavailable("authentication was cancelled")),
    }
  }

  #[allow(clippy::result_large_err)]
  fn decide_handshake(
    user_store: &dyn UserStore,
    peer: Option<std::net::SocketAddr>,
    anonymous_handshake: bool,
    metadata: &tonic::metadata::MetadataMap,
    payload: &[u8],
  ) -> (HandshakeOutcome, Result<Option<AuthToken>, Status>) {
    let header = match Self::handshake_header(metadata) {
      Ok(header) => header,
      Err(outcome) => {
        let message = match outcome {
          HandshakeOutcome::UnsupportedScheme => "unsupported authorization scheme",
          _ => "malformed credentials in authorization header",
        };
        return (outcome, Err(Status::unauthenticated(message)));
      }
    };

    // Credentials in the payload, as BasicAuth, take precedence over the header.
    if !payload.is_empty() {
      return match BasicAuth::decode(payload) {
        Ok(basic) => Self::authenticate_basic(user_store, peer, &basic.username, &basic.password),
        Err(e) => (
          HandshakeOutcome::MalformedCredentials,
          Err(Status::invalid_argument(format!(
            "invalid BasicAuth payload: {e}"
          ))),
        ),
      };
    }

    match header {
      HandshakeHeader::Basic(username, password) => {
        Self::authenticate_basic(user_store, peer, &username, &password)
      }
      HandshakeHeader::Bearer(token) => match user_store.user_for_token(&token) {
        Some(user) => {
          // A refresh replaces the token, so repeated refreshes never fill the user's token cap.
          let fresh = user_store.create_token(&user);
          user_store.revoke_token(&token);
          (HandshakeOutcome::Refreshed, Ok(Some(fresh)))
        }
        None => (
          HandshakeOutcome::InvalidToken,
          Err(Status::unauthenticated("invalid or expired token")),
        ),
      },
      HandshakeHeader::Absent if anonymous_handshake => (HandshakeOutcome::Anonymous, Ok(None)),
      HandshakeHeader::Absent => (
        HandshakeOutcome::MissingCredentials,
        Err(Status::unauthenticated("missing credentials")),
      ),
    }
  }

  /// Check Basic credentials from `peer` against the user store and issue a token.
  #[allow(clippy::result_large_err)]
  fn authenticate_basic(
    user_store: &dyn UserStore,
    peer: Option<std::net::SocketAddr>,
    username: &str,
    password: &str,
  ) -> (HandshakeOutcome, Result<Option<AuthToken>, Status>) {
    match user_store.try_authenticate_from(peer, username, password) {
      Err(error) => {
        let outcome = match error.kind() {
          crate::Error::Unauthenticated(_) => HandshakeOutcome::InvalidCredentials,
          _ => HandshakeOutcome::Refused,
        };
        warn!(username = %username, error = %error, "authentication_refused");
        (outcome, Err(error.into()))
      }
      Ok(Some(user)) => {
        info!(username = %user.username, access = ?user.access, "user_authenticated");
        (
          HandshakeOutcome::Authenticated,
          Ok(Some(user_store.create_token(&user))),
        )
      }
      Ok(None) => {
        warn!(username = %username, "authentication_failed");
        (
          HandshakeOutcome::InvalidCredentials,
          Err(Status::unauthenticated("invalid credentials")),
        )
      }
    }
  }

  /// Read the first Handshake message and answer it with a token, in the
  /// payload and an `authorization: Bearer` response header.
  async fn handshake_impl(
    &self,
    request: Request<Streaming<HandshakeRequest>>,
  ) -> Result<Response<BoxedFlightStream<HandshakeResponse>>, Status> {
    let metadata = request.metadata().clone();
    // `None` when the transport has no socket address, such as a Unix socket.
    let peer = request.remote_addr();
    let mut stream = request.into_inner();
    let handshake_request = stream
      .next()
      .await
      .ok_or_else(|| Status::invalid_argument("empty handshake stream"))?
      .map_err(|e| Status::invalid_argument(format!("failed to read handshake: {e}")))?;

    let token = self
      .authorize_handshake(peer, &metadata, &handshake_request.payload)
      .await?;
    Self::handshake_response(handshake_request.protocol_version, token)
  }

  /// Build a Handshake response carrying `token`, or an empty one without.
  #[allow(clippy::result_large_err)]
  fn handshake_response(
    protocol_version: u64,
    token: Option<AuthToken>,
  ) -> Result<Response<BoxedFlightStream<HandshakeResponse>>, Status> {
    let payload = token
      .as_ref()
      .map(|token| bytes::Bytes::from(token.as_str().to_string()))
      .unwrap_or_default();
    let message = HandshakeResponse {
      protocol_version,
      payload,
    };
    let stream: BoxedFlightStream<HandshakeResponse> =
      Box::pin(futures::stream::once(async { Ok(message) }));
    let mut response = Response::new(stream);
    if let Some(token) = token {
      response.metadata_mut().insert(
        "authorization",
        format!("Bearer {token}")
          .parse()
          .map_err(|_| crate::error::internal_status("failed to create authorization header"))?,
      );
    }
    Ok(response)
  }

  /// Authenticate a request by its bearer token or, without one, by its client certificate.
  ///
  /// An `authorization` header always decides when present: a valid `Bearer <token>` is looked
  /// up and anything else is refused. Without one, the leaf certificate the client presented
  /// over mTLS goes to [`UserStore::user_for_certificate`], which assigns the access.
  #[allow(clippy::result_large_err)]
  fn authenticate_request<T>(&self, request: &Request<T>) -> Result<User, Status> {
    let user = self.authenticated_user(request)?;
    crate::observed::record_user(&user.username);
    Ok(user)
  }

  #[allow(clippy::result_large_err)]
  fn authenticated_user<T>(&self, request: &Request<T>) -> Result<User, Status> {
    if request.metadata().contains_key("authorization") {
      if Self::single_authorization(request.metadata()).is_err() {
        return Err(Status::unauthenticated(
          "more than one authorization header",
        ));
      }
      let token = Self::extract_bearer_token(request)
        .ok_or_else(|| Status::unauthenticated("authorization header is not a bearer token"))?;
      return self
        .user_store
        .user_for_token(&token)
        .ok_or_else(|| Status::unauthenticated("invalid or expired token"));
    }

    let peer_certs = request.peer_certs();
    let Some(leaf) = peer_certs.as_deref().and_then(|certs| certs.first()) else {
      return Err(Status::unauthenticated("missing authorization header"));
    };
    let user = self
      .user_store
      .user_for_certificate(leaf)
      .ok_or_else(|| Status::unauthenticated("client certificate not recognised"))?;
    debug!("authenticated_via_client_certificate");
    Ok(user)
  }

  /// Convert an authenticated user into an [`InterceptContext`].
  fn intercept_context(user: &User) -> InterceptContext {
    InterceptContext {
      principal: Some(user.username.clone()),
      read_only: !user.can_write(),
      ..InterceptContext::default()
    }
  }

  /// What names the Flight session of `request`.
  fn session_ref<T>(request: &Request<T>) -> SessionRef {
    SessionRef::new(request.metadata(), Self::extract_bearer_token(request))
  }

  /// [`Self::intercept_context`] for a call that may plan a statement, with the default schema
  /// `user` set for `session`.
  ///
  /// # Errors
  ///
  /// Returns `NOT_FOUND` when the request's cookie names a session `user` does not have, rather
  /// than read the tables of another schema.
  #[allow(clippy::result_large_err)]
  fn statement_context(
    &self,
    user: &User,
    session: &SessionRef,
  ) -> Result<InterceptContext, Status> {
    let mut ctx = Self::intercept_context(user);
    ctx.default_schema = self.sessions.options(session, &ctx.principal)?.schema;
    Ok(ctx)
  }

  /// Set the options of the caller's session, each on its own: one that cannot be set is reported
  /// in the result and leaves the rest to apply.
  async fn set_session_options(
    &self,
    action: &Action,
    session: &SessionRef,
    ctx: &InterceptContext,
  ) -> Result<Response<BoxedFlightStream<arrow_flight::Result>>, Status> {
    let request = SetSessionOptionsRequest::decode(action.body.as_ref())
      .map_err(|_| Status::invalid_argument("SetSessionOptions body does not decode"))?;

    let mut update = SessionUpdate::default();
    let mut errors = HashMap::new();
    for (name, value) in request.session_options {
      let (option, known) = match (name.as_str(), &value.option_value) {
        ("catalog", Some(OptionValue::String(catalog))) => (
          &mut update.catalog,
          catalog == self.sql_engine.catalog_name(),
        ),
        ("schema", Some(OptionValue::String(schema))) => {
          let known = self.sql_engine.has_schema(ctx, schema).await?;
          (&mut update.schema, known)
        }
        ("catalog", value) => (&mut update.catalog, value.is_none()),
        ("schema", value) => (&mut update.schema, value.is_none()),
        _ => {
          let value = INVALID_NAME;
          errors.insert(name, SessionOptionError { value });
          continue;
        }
      };
      if !known {
        let value = INVALID_VALUE;
        errors.insert(name, SessionOptionError { value });
        continue;
      }
      *option = Some(match value.option_value {
        Some(OptionValue::String(value)) => Some(value),
        _ => None,
      });
    }
    debug!(refused = errors.len(), "session_options_set");

    let mut response = action_result(&SetSessionOptionsResult { errors });
    if update != SessionUpdate::default()
      && let Some(cookie) = self.sessions.update(session, &ctx.principal, update)
    {
      response.metadata_mut().insert(
        "set-cookie",
        cookie
          .parse()
          .map_err(|_| crate::error::internal_status("failed to create session cookie"))?,
      );
    }
    Ok(response)
  }

  /// The options the caller has set for its session: none once it is closed, or before it has one.
  fn session_options(
    &self,
    session: &SessionRef,
    ctx: &InterceptContext,
  ) -> GetSessionOptionsResult {
    let options = self
      .sessions
      .options(session, &ctx.principal)
      .unwrap_or_default();
    let set = [("catalog", options.catalog), ("schema", options.schema)];
    let session_options = set.into_iter().filter_map(|(name, value)| {
      let option_value = Some(OptionValue::String(value?));
      Some((name.to_string(), SessionOptionValue { option_value }))
    });
    GetSessionOptionsResult {
      session_options: session_options.collect(),
    }
  }

  /// The store `ctx`'s caller reads and writes through ([`Store::for_caller`]).
  #[allow(clippy::result_large_err)]
  async fn caller_store(&self, ctx: &InterceptContext) -> Result<Arc<dyn Store>, Status> {
    crate::store::store_for_caller(&self.store, ctx)
      .await
      .map_err(Status::from)
  }

  /// Run a Flight SQL metadata command as `ctx`'s caller. `GetTables` and `GetDbSchemas` read
  /// through the caller's store ([`Store::for_caller`]), so they list only what it lists; the
  /// rest read no stored data and never ask for it.
  async fn run_metadata_query(
    &self,
    query: &MetadataQuery,
    ctx: &InterceptContext,
  ) -> Result<(arrow_schema::SchemaRef, Vec<Arc<arrow_array::RecordBatch>>), Status> {
    let result = if MetadataEngine::reads_store(query) {
      let store = self.caller_store(ctx).await?;
      self
        .metadata_engine
        .with_store(store)
        .execute_metadata_query(query)
        .await?
    } else {
      self.metadata_engine.execute_metadata_query(query).await?
    };
    Ok(result)
  }

  /// Convert a stored dataset to a FlightInfo.
  #[allow(clippy::result_large_err)]
  fn dataset_to_info(&self, stored: Dataset) -> Result<FlightInfo, Status> {
    // Create flight descriptor from path
    let descriptor = FlightDescriptor::new_path(stored.path.segments().to_vec());

    let ticket = ticket(TicketKind::Path(PathTicket {
      segments: stored.path.segments().to_vec(),
    }));

    // Create endpoint (empty location = same server)
    let endpoint = FlightEndpoint::new().with_ticket(ticket);

    let info = FlightInfo::new()
      .try_with_schema(&self.wire_schema(&stored.schema))
      .map_err(|e| crate::error::internal_status(format!("failed to encode schema: {e}")))?
      .with_descriptor(descriptor)
      .with_endpoint(endpoint)
      .with_total_records(flight_total(stored.total_records))
      .with_total_bytes(flight_total(stored.total_bytes));

    Ok(info)
  }

  /// Inner implementation of do_exchange that works with any stream.
  /// This allows testing without tonic's Streaming type.
  ///
  /// The demo modes, by the second path segment after `exchange/`, which
  /// DoExchange serves only under [`with_demo_rpcs`](Self::with_demo_rpcs):
  ///
  /// - `echo` — round-trip data back to the caller unchanged.
  /// - `store` — write incoming data to a store path
  ///   (`exchange/store/<segment1>/<segment2>/...`). Returns a single-row
  ///   batch with a `rows_written: i64` column.
  #[allow(clippy::result_large_err)]
  async fn do_exchange_inner<S>(
    &self,
    stream: S,
    ctx: &InterceptContext,
  ) -> Result<Vec<FlightData>, Status>
  where
    S: Stream<Item = Result<FlightData, Status>> + Unpin + Send + 'static,
  {
    self.do_exchange_impl(stream, ctx).await
  }

  #[allow(clippy::result_large_err)]
  async fn do_exchange_impl<S>(
    &self,
    mut stream: S,
    ctx: &InterceptContext,
  ) -> Result<Vec<FlightData>, Status>
  where
    S: Stream<Item = Result<FlightData, Status>> + Unpin + Send + 'static,
  {
    // First message must contain the FlightDescriptor
    let first = stream
      .next()
      .await
      .ok_or_else(|| Status::invalid_argument("empty do_exchange stream"))?
      .map_err(|e| stream_read_status("failed to read first message", &e))?;

    let descriptor = first
      .flight_descriptor
      .clone()
      .ok_or_else(|| Status::invalid_argument("first message must contain descriptor"))?;

    let path = descriptor
      .to_data_path()?
      .ok_or_else(|| Status::invalid_argument("only PATH descriptors are supported"))?;

    debug!(path = %path, "do_exchange");

    // Check exchange mode based on path
    let segments = path.segments();
    if segments.first().map(|s| s.as_str()) != Some("exchange") {
      return Err(Status::invalid_argument(
        "do_exchange requires path starting with 'exchange'",
      ));
    }

    let mode = segments.get(1).map(|s| s.as_str()).unwrap_or("echo");

    match mode {
      "echo" => {
        // Echo mode: decode incoming data and return it back
        info!(path = %path, "echo exchange");

        let (schema, batches) = self
          .decode_flight_stream(first, stream, "flight data")
          .await?;
        let schema = schema
          .ok_or_else(|| Status::invalid_argument("no schema received in flight data stream"))?;

        info!(
            path = %path,
            batch_count = batches.len(),
            "echoing data"
        );

        // Re-encode as FlightData
        let batch_stream = futures::stream::iter(batches.into_iter().map(Ok::<_, FlightError>));

        let flight_data: Vec<FlightData> = FlightDataEncoderBuilder::new()
          .with_schema(schema.clone())
          .build(batch_stream)
          .try_collect()
          .await
          .map_err(|e| {
            crate::error::internal_status(format!("failed to encode flight data: {e}"))
          })?;

        Ok(flight_data)
      }
      "store" => {
        // Store mode: write incoming data to the path and return row count.
        //
        // Path format: exchange/store/<segment1>/<segment2>/...
        // The data path is segments[2..].
        let data_path = if segments.len() > 2 {
          DataPath::new(segments[2..].to_vec())
        } else {
          return Err(Status::invalid_argument(
            "store exchange requires path: exchange/store/<data_path...>",
          ));
        };

        info!(path = %path, data_path = %data_path, "store exchange");

        let store = self.caller_store(ctx).await?;
        store
          .authorize_put(ctx, &data_path)
          .await
          .map_err(Status::from)?;

        let (schema, batches) = self
          .decode_flight_stream(first, stream, "flight data")
          .await?;
        let schema = schema
          .ok_or_else(|| Status::invalid_argument("no schema received in flight data stream"))?;

        if batches.is_empty() {
          return Err(Status::invalid_argument(
            "store exchange contained a schema but no record batches",
          ));
        }
        let total_records: usize = batches.iter().map(|b| b.num_rows()).sum();

        // Through ingest_with_context, so the store checks the caller as it does for DoPut.
        ingest_to_completion(
          &store,
          ctx,
          &data_path,
          schema,
          batches,
          bytes::Bytes::new(),
        )
        .await?;

        info!(
            data_path = %data_path,
            total_records,
            "store exchange: data written"
        );

        // Return a single-batch result with the row count.
        use arrow_array::{Int64Array, RecordBatch as RB};
        use arrow_schema::{DataType, Field, Schema};
        let result_schema = Arc::new(Schema::new(vec![Field::new(
          "rows_written",
          DataType::Int64,
          false,
        )]));
        let count_batch = RB::try_new(
          result_schema.clone(),
          vec![Arc::new(Int64Array::from(vec![total_records as i64]))],
        )
        .map_err(|e| crate::error::internal_status(format!("failed to build result batch: {e}")))?;

        let batch_stream = futures::stream::iter(vec![Ok::<_, FlightError>(count_batch)]);
        let flight_data: Vec<FlightData> = FlightDataEncoderBuilder::new()
          .with_schema(result_schema)
          .build(batch_stream)
          .try_collect()
          .await
          .map_err(|e| crate::error::internal_status(format!("failed to encode result: {e}")))?;

        Ok(flight_data)
      }
      other => Err(Status::invalid_argument(format!(
        "unknown exchange mode: {other}"
      ))),
    }
  }

  /// Decode a Flight data stream whose first message the caller already read: the schema, if
  /// one arrived, and every record batch. Every decode site goes through here, so each gets the
  /// decompressed-size guard and the panic guard. `what` names the data in errors.
  #[allow(clippy::result_large_err)]
  async fn decode_flight_stream<S>(
    &self,
    first: FlightData,
    rest: S,
    what: &str,
  ) -> Result<
    (
      Option<arrow_schema::SchemaRef>,
      Vec<arrow_array::RecordBatch>,
    ),
    Status,
  >
  where
    S: Stream<Item = Result<FlightData, Status>> + Unpin + Send + 'static,
  {
    let combined = futures::stream::once(async { Ok(first) })
      .chain(rest)
      .map(|r| r.map_err(|e| FlightError::Tonic(Box::new(e))));
    let combined = crate::ipc_guard::guard_decompressed_size(combined, self.ipc_limits);
    let mut decoder = std::pin::pin!(FlightRecordBatchStream::new_from_flight_data(combined));
    let mut batches = Vec::new();
    // arrow-ipc panics on some malformed messages instead of returning an error, so a panic
    // while decoding is refused like any other malformed stream (qualithm/pm#3352).
    while let Some(batch) = std::panic::AssertUnwindSafe(decoder.as_mut().try_next())
      .catch_unwind()
      .await
      .map_err(|_| {
        Status::invalid_argument(format!("failed to decode {what}: malformed ipc message"))
      })?
      .map_err(|e| match e {
        FlightError::Tonic(status) => {
          stream_read_status(&format!("failed to decode {what}"), &status)
        }
        other => Status::invalid_argument(format!("failed to decode {what}: {other}")),
      })?
    {
      batches.push(batch);
    }
    Ok((decoder.schema().cloned(), batches))
  }

  /// Inner implementation of do_put that works with any stream.
  /// This allows testing without tonic's Streaming type.
  #[allow(clippy::result_large_err)]
  async fn do_put_inner<S>(&self, stream: S, ctx: &InterceptContext) -> Result<PutResult, Status>
  where
    S: Stream<Item = Result<FlightData, Status>> + Unpin + Send + 'static,
  {
    self.do_put_impl(stream, ctx).await
  }

  #[allow(clippy::result_large_err)]
  async fn do_put_impl<S>(&self, mut stream: S, ctx: &InterceptContext) -> Result<PutResult, Status>
  where
    S: Stream<Item = Result<FlightData, Status>> + Unpin + Send + 'static,
  {
    // First message must contain the FlightDescriptor
    let first = stream
      .next()
      .await
      .ok_or_else(|| Status::invalid_argument("empty do_put stream"))?
      .map_err(|e| stream_read_status("failed to read first message", &e))?;

    let descriptor = first
      .flight_descriptor
      .clone()
      .ok_or_else(|| Status::invalid_argument("first message must contain descriptor"))?;

    // Check if this is a CMD descriptor (Flight SQL command)
    if let Some(cmd) = descriptor.command_bytes() {
      // Check if this command includes parameter data
      return self
        .do_put_cmd_with_stream(cmd.clone(), first, stream, ctx)
        .await;
    }

    let path = descriptor
      .to_data_path()?
      .ok_or_else(|| Status::invalid_argument("descriptor must be PATH or CMD type"))?;
    require_write(ctx)?;
    // Before any batch is read, so a refused caller's stream is never decoded.
    self
      .store
      .authorize_put(ctx, &path)
      .await
      .map_err(Status::from)?;

    debug!(path = %path, "do_put");

    // Capture the first message's app_metadata to forward to the store as
    // opaque request metadata before the message is consumed by the decoder.
    let request_metadata = first.app_metadata.clone();

    let (schema, batches) = self
      .decode_flight_stream(first, stream, "flight data")
      .await?;
    // A stream must at least have carried a schema message.
    let schema =
      schema.ok_or_else(|| Status::invalid_argument("no schema received in flight data stream"))?;

    // A stream that decodes to a schema but no record batches is a malformed
    // client (a mis-framed IPC stream), not a legitimate empty write:
    // accepting it would report success for an ingest that persists nothing.
    if batches.is_empty() {
      return Err(Status::invalid_argument(format!(
        "do_put stream for {} contained a schema but no record batches; refusing a zero-row ingest",
        path
      )));
    }

    let batch_count = batches.len();
    let total_records: usize = batches.iter().map(|b| b.num_rows()).sum();

    // Ingest the batches, forwarding opaque request metadata and returning the
    // store's opaque response metadata to the client.
    let response_metadata =
      ingest_to_completion(&self.store, ctx, &path, schema, batches, request_metadata).await?;

    info!(
        path = %path,
        batch_count,
        total_records,
        "ingested dataset"
    );

    Ok(PutResult {
      app_metadata: response_metadata,
    })
  }

  /// Handle Flight SQL commands via CMD descriptor with the remaining stream.
  ///
  /// `CommandPreparedStatementQuery` binds parameters, which any authenticated
  /// caller may do. Every other command, including one this server does not
  /// recognise, requires write access.
  #[allow(clippy::result_large_err)]
  async fn do_put_cmd_with_stream<S>(
    &self,
    cmd: bytes::Bytes,
    first: FlightData,
    stream: S,
    ctx: &InterceptContext,
  ) -> Result<PutResult, Status>
  where
    S: Stream<Item = Result<FlightData, Status>> + Unpin + Send + 'static,
  {
    let command = SqlEngine::parse_command(&cmd)?;

    match command {
      Command::CommandPreparedStatementQuery(prepared_cmd) => {
        // Parameter binding: client sends parameter values in the stream
        self
          .do_put_prepared_statement_parameters(prepared_cmd, first, stream, ctx)
          .await
      }
      Command::CommandPreparedStatementUpdate(prepared_cmd) => {
        require_write(ctx)?;
        self
          .do_put_prepared_statement_update(prepared_cmd, first, stream, ctx)
          .await
      }
      _ => {
        require_write(ctx)?;
        self.do_put_cmd(cmd, ctx).await
      }
    }
  }

  /// Handle parameter binding via DoPut for prepared statement queries.
  ///
  /// The client sends parameter values as Arrow IPC data to bind to the statement.
  #[allow(clippy::result_large_err)]
  async fn do_put_prepared_statement_parameters<S>(
    &self,
    cmd: CommandPreparedStatementQuery,
    first: FlightData,
    stream: S,
    ctx: &InterceptContext,
  ) -> Result<PutResult, Status>
  where
    S: Stream<Item = Result<FlightData, Status>> + Unpin + Send + 'static,
  {
    let handle = &cmd.prepared_statement_handle;
    debug!(handle = %String::from_utf8_lossy(handle), "binding parameters via DoPut");
    self.sql_engine.check_prepared_statement(handle, ctx)?;

    let batches = self.decode_parameters(first, stream).await?;

    // Each binding gets its own handle, which the client executes with.
    let bound = if batches.is_empty() {
      handle.clone()
    } else {
      let batches = batches.into_iter().map(Arc::new).collect();
      self
        .sql_engine
        .bind_parameters_with_context(handle, batches, ctx)?
    };

    let result = DoPutPreparedStatementResult {
      prepared_statement_handle: Some(bound.clone()),
    };
    let app_metadata = result.encode_to_vec().into();

    info!(
        handle = %String::from_utf8_lossy(&bound),
        "parameters bound to prepared statement"
    );

    Ok(PutResult { app_metadata })
  }

  /// Run a prepared update once per parameter row the client streams with
  /// it, or, with none, with the binding its handle names.
  #[allow(clippy::result_large_err)]
  async fn do_put_prepared_statement_update<S>(
    &self,
    cmd: CommandPreparedStatementUpdate,
    first: FlightData,
    stream: S,
    ctx: &InterceptContext,
  ) -> Result<PutResult, Status>
  where
    S: Stream<Item = Result<FlightData, Status>> + Unpin + Send + 'static,
  {
    let handle = cmd.prepared_statement_handle.clone();
    debug!(handle = %String::from_utf8_lossy(&handle), "CommandPreparedStatementUpdate");
    self.sql_engine.check_prepared_statement(&handle, ctx)?;

    // Decoded in full before anything runs, so a malformed stream writes nothing.
    let batches = self.decode_parameters(first, stream).await?;
    let (engine, caller) = (self.sql_engine.clone(), ctx.clone());
    let result = to_completion(async move {
      let update =
        engine.execute_prepared_statement_update_with_parameters(&cmd, &batches, &caller);
      update.await.map_err(Status::from)
    })
    .await?;

    let update_result = DoPutUpdateResult {
      record_count: result.record_count,
    };
    info!(
        handle = %String::from_utf8_lossy(&handle),
        record_count = result.record_count,
        "prepared_statement_update_completed"
    );
    Ok(PutResult {
      app_metadata: update_result.encode_to_vec().into(),
    })
  }

  /// Decode the parameter batches a prepared-statement `DoPut` carries, if
  /// any: in the first message with the descriptor, or in the messages after.
  #[allow(clippy::result_large_err)]
  async fn decode_parameters<S>(
    &self,
    first: FlightData,
    mut rest: S,
  ) -> Result<Vec<arrow_array::RecordBatch>, Status>
  where
    S: Stream<Item = Result<FlightData, Status>> + Unpin + Send + 'static,
  {
    let first = if !first.data_header.is_empty() || !first.data_body.is_empty() {
      first
    } else {
      match rest.next().await {
        None => return Ok(Vec::new()),
        Some(message) => {
          message.map_err(|e| stream_read_status("failed to read parameter data", &e))?
        }
      }
    };
    let (_, batches) = self
      .decode_flight_stream(first, rest, "parameter data")
      .await?;
    Ok(batches)
  }

  /// Handle Flight SQL commands via CMD descriptor.
  #[allow(clippy::result_large_err)]
  async fn get_flight_info_cmd(
    &self,
    cmd: bytes::Bytes,
    ctx: &InterceptContext,
  ) -> Result<Response<FlightInfo>, Status> {
    let command = SqlEngine::parse_command(&cmd)?;

    if let Some(query) = MetadataQuery::from_command(&command) {
      debug!(type_url = %command.type_url(), "metadata command");
      let (schema, batches) = self.run_metadata_query(&query, ctx).await?;
      let total_records: i64 = batches.iter().map(|b| b.num_rows() as i64).sum();

      // DoGet runs the command again from the ticket, so it keeps every filter.
      let ticket = ticket(TicketKind::MetadataCmd(cmd.clone()));
      let info = FlightInfo::new()
        .try_with_schema(&self.wire_schema(&schema))
        .map_err(|e| crate::error::internal_status(format!("failed to encode schema: {e}")))?
        .with_descriptor(FlightDescriptor::new_cmd(cmd))
        .with_endpoint(FlightEndpoint::new().with_ticket(ticket))
        .with_total_records(total_records)
        .with_total_bytes(-1);

      info!(total_records, "returning metadata info");
      return Ok(Response::new(info));
    }

    match command {
      Command::CommandStatementQuery(query_cmd) => {
        debug!("statement_query_info_requested");

        let result = self
          .sql_engine
          .execute_statement_query_with_context(&query_cmd, ctx)
          .await?;

        let ticket = ticket(TicketKind::Statement(result.handle));
        let endpoint = FlightEndpoint::new().with_ticket(ticket);

        let mut info = FlightInfo::new()
          .try_with_schema(&self.wire_schema(&result.schema))
          .map_err(|e| crate::error::internal_status(format!("failed to encode schema: {e}")))?
          .with_endpoint(endpoint)
          .with_total_records(result.total_records)
          .with_total_bytes(-1);
        // The descriptor is optional: echoing a long query would double the answer's size and
        // push it past a client's decode limit.
        if cmd.len() <= MAX_ECHOED_COMMAND_BYTES {
          info = info.with_descriptor(FlightDescriptor::new_cmd(cmd));
        }

        info!(
          total_records = result.total_records,
          "statement_query_info_returned"
        );

        Ok(Response::new(info))
      }
      Command::CommandPreparedStatementQuery(prepared_cmd) => {
        let handle = &prepared_cmd.prepared_statement_handle;
        debug!(handle = %String::from_utf8_lossy(handle), "CommandPreparedStatementQuery");

        let result = self
          .sql_engine
          .execute_prepared_statement_query_with_context(&prepared_cmd, ctx)
          .await?;

        let ticket = ticket(TicketKind::Prepared(result.handle.clone()));

        // Create CMD descriptor for the response
        let response_descriptor = FlightDescriptor::new_cmd(cmd);

        let endpoint = FlightEndpoint::new().with_ticket(ticket);

        let info = FlightInfo::new()
          .try_with_schema(&self.wire_schema(&result.schema))
          .map_err(|e| crate::error::internal_status(format!("failed to encode schema: {e}")))?
          .with_descriptor(response_descriptor)
          .with_endpoint(endpoint)
          .with_total_records(result.total_records)
          .with_total_bytes(-1);

        info!(
            handle = %String::from_utf8_lossy(handle),
            total_records = result.total_records,
            "returning prepared statement query info"
        );

        Ok(Response::new(info))
      }
      Command::Unknown(any) => {
        warn!(type_url = %any.type_url, "unknown Flight SQL command");
        Err(Status::unimplemented(format!(
          "unsupported command: {}",
          any.type_url
        )))
      }
      other => {
        let type_url = other.type_url();
        warn!(type_url = %type_url, "unimplemented Flight SQL command");
        Err(Status::unimplemented(format!(
          "command not yet implemented: {type_url}"
        )))
      }
    }
  }

  /// Handle Flight SQL commands via CMD descriptor in DoPut.
  #[allow(clippy::result_large_err)]
  async fn do_put_cmd(
    &self,
    cmd: bytes::Bytes,
    ctx: &InterceptContext,
  ) -> Result<PutResult, Status> {
    let command = SqlEngine::parse_command(&cmd)?;

    match command {
      Command::CommandStatementUpdate(update_cmd) => {
        let started = Instant::now();
        let statement_fingerprint = crate::statement_log::statement_fingerprint(&update_cmd.query);
        debug!(statement_fingerprint, "statement_update_received");

        let (engine, caller) = (self.sql_engine.clone(), ctx.clone());
        let result = to_completion(async move {
          let update = engine.execute_statement_update_with_context(&update_cmd, &caller);
          update.await.map_err(Status::from)
        })
        .await?;

        // Return DoPutUpdateResult in app_metadata
        let update_result = DoPutUpdateResult {
          record_count: result.record_count,
        };
        let app_metadata = update_result.encode_to_vec().into();

        info!(
          statement_fingerprint,
          record_count = result.record_count,
          duration_ms = started.elapsed().as_millis(),
          "statement_update_completed"
        );

        Ok(PutResult { app_metadata })
      }
      Command::CommandPreparedStatementUpdate(prepared_cmd) => {
        let handle = prepared_cmd.prepared_statement_handle.clone();
        debug!(handle = %String::from_utf8_lossy(&handle), "CommandPreparedStatementUpdate");

        let (engine, caller) = (self.sql_engine.clone(), ctx.clone());
        let result = to_completion(async move {
          let update =
            engine.execute_prepared_statement_update_with_context(&prepared_cmd, &caller);
          update.await.map_err(Status::from)
        })
        .await?;

        // Return DoPutUpdateResult in app_metadata
        let update_result = DoPutUpdateResult {
          record_count: result.record_count,
        };
        let app_metadata = update_result.encode_to_vec().into();

        info!(
            handle = %String::from_utf8_lossy(&handle),
            record_count = result.record_count,
            "prepared_statement_update_completed"
        );

        Ok(PutResult { app_metadata })
      }
      Command::Unknown(any) => {
        warn!(type_url = %any.type_url, "unknown Flight SQL command in DoPut");
        Err(Status::unimplemented(format!(
          "unsupported command: {}",
          any.type_url
        )))
      }
      other => {
        let type_url = other.type_url();
        warn!(type_url = %type_url, "unimplemented Flight SQL command in DoPut");
        Err(Status::unimplemented(format!(
          "command not yet implemented for DoPut: {type_url}"
        )))
      }
    }
  }

  /// Stream what a `DoGet` ticket names.
  async fn do_get_ticket(
    &self,
    kind: TicketKind,
    ctx: &InterceptContext,
  ) -> Result<BoxedFlightStream<FlightData>, Status> {
    let (schema, stream): (_, BoxedRecordBatchStream) = match kind {
      TicketKind::Statement(handle) => {
        debug!("do_get: statement");
        let ticket = TicketStatementQuery {
          statement_handle: handle,
        };
        let (schema, stream) = self
          .sql_engine
          .get_statement_query_data_stream_with_context(&ticket, ctx)
          .await?;
        (schema, Box::pin(stream))
      }
      TicketKind::Prepared(handle) => {
        debug!(handle = %String::from_utf8_lossy(&handle), "do_get: prepared statement");
        let (schema, stream) = self
          .sql_engine
          .get_prepared_statement_data_stream_with_context(&handle, ctx)
          .await?;
        (schema, Box::pin(stream))
      }
      TicketKind::MetadataCmd(cmd) => {
        let command = SqlEngine::parse_command(&cmd)?;
        let query = MetadataQuery::from_command(&command)
          .ok_or_else(|| Status::invalid_argument("invalid ticket"))?;
        debug!(type_url = %command.type_url(), "do_get: metadata");
        // Metadata results are small, so they are materialised.
        let (schema, batches) = self.run_metadata_query(&query, ctx).await?;
        let batches = batches.into_iter().map(|b| Ok(b.as_ref().clone()));
        (schema, Box::pin(futures::stream::iter(batches)))
      }
      TicketKind::Path(path) => {
        let path = DataPath::try_new(path.segments)?;
        debug!(path = %path, "do_get: path");
        let store = self.caller_store(ctx).await?;
        let schema = store.get_schema(&path).await.map_err(Status::from)?;
        let batches = store.get_batches(&path).await.map_err(Status::from)?;
        let batches = batches.map_err(|e| FlightError::ExternalError(Box::new(e)));
        (schema, Box::pin(batches))
      }
    };

    info!("streaming data");

    // Encode as FlightData with the schema first. Every batch is put in that schema here, so the
    // encoder never has to make one fit.
    let schema = self.wire_schema(&schema);
    let wire = schema.clone();
    let stream = stream.and_then(move |batch| {
      let conformed = crate::wire::conform_to_wire(&batch, &wire).map_err(|reason| {
        let status = crate::error::internal_status(format!("batch does not fit: {reason}"));
        FlightError::Tonic(Box::new(status))
      });
      std::future::ready(conformed)
    });
    let flight_stream = self
      .result_encoder(schema)?
      .build(stream)
      .map_err(status_from_flight_error);

    Ok(Box::pin(flight_stream))
  }
}

/// The Flight SQL message `action` carries in its `Any` body.
///
/// # Errors
///
/// Returns `INVALID_ARGUMENT` naming the action when its body is not an `Any`, or holds another
/// message.
#[allow(clippy::result_large_err)]
fn unpack_action<M: ProstMessageExt>(action: &Action) -> Result<M, Status> {
  let message = Any::decode(action.body.as_ref())
    .map_err(|e| arrow_schema::ArrowError::from_external_error(Box::new(e)))
    .and_then(|any| any.unpack());
  let name = &action.r#type;
  match message {
    Ok(Some(message)) => Ok(message),
    Ok(None) => Err(Status::invalid_argument(format!(
      "{name} body holds another message"
    ))),
    Err(_) => Err(Status::invalid_argument(format!(
      "{name} body does not decode"
    ))),
  }
}

/// A DoAction response of the one result `message`.
fn action_result(message: &impl Message) -> Response<BoxedFlightStream<arrow_flight::Result>> {
  let result = arrow_flight::Result {
    body: message.encode_to_vec().into(),
  };
  Response::new(Box::pin(futures::stream::once(async { Ok(result) })))
}

/// Run `write` in a task of its own, so a client that cancels, times out or disconnects stops only
/// its answer, never a write between two steps.
///
/// # Errors
///
/// Returns the write's own error, or `INTERNAL` when it panics.
#[allow(clippy::result_large_err)]
async fn to_completion<T: Send + 'static>(
  write: impl Future<Output = Result<T, Status>> + Send + 'static,
) -> Result<T, Status> {
  let written = tokio::spawn(crate::observed::carry_request(write)).await;
  written.unwrap_or_else(|e| {
    Err(crate::error::internal_status(format!(
      "write did not finish: {e}"
    )))
  })
}

/// [`Store::ingest_with_context`](crate::Store::ingest_with_context), [`to_completion`].
#[allow(clippy::result_large_err)]
async fn ingest_to_completion(
  store: &Arc<dyn Store>,
  ctx: &InterceptContext,
  path: &DataPath,
  schema: arrow_schema::SchemaRef,
  batches: Vec<arrow_array::RecordBatch>,
  metadata: bytes::Bytes,
) -> Result<bytes::Bytes, Status> {
  let (store, ctx, path) = (store.clone(), ctx.clone(), path.clone());
  to_completion(async move {
    let ingest = store.ingest_with_context(&ctx, &path, schema, batches, metadata);
    ingest.await.map_err(Status::from)
  })
  .await
}

/// The status for a call whose inbound stream failed with `error` while `context`: a message over
/// the gRPC decode limit, which tonic reports as `OUT_OF_RANGE` naming the limit, is
/// `RESOURCE_EXHAUSTED` with that text; any other failure is `INVALID_ARGUMENT`.
fn stream_read_status(context: &str, error: &Status) -> Status {
  match error.code() {
    tonic::Code::OutOfRange | tonic::Code::ResourceExhausted => {
      let message = format!("{context}: {}", error.message());
      crate::error::limit_error("MESSAGE_TOO_LARGE", message).into()
    }
    _ => Status::invalid_argument(format!("{context}: {error}")),
  }
}

/// The leading path segments a ListFlights criteria expression names.
///
/// The expression is a `/`-separated path prefix matched on whole segments: `sales` lists
/// `sales/orders` and `sales/eu/orders` but not `wholesales/x`. Surrounding whitespace and slashes
/// are ignored, and an empty expression lists every dataset.
fn criteria_prefix(expression: &str) -> Vec<&str> {
  expression
    .trim()
    .trim_matches('/')
    .split('/')
    .filter(|segment| !segment.is_empty())
    .collect()
}

/// The largest statement command a FlightInfo echoes back as its descriptor.
const MAX_ECHOED_COMMAND_BYTES: usize = 64 * 1024;

/// A dataset's total as `FlightInfo` carries it: `-1` for one the store does not know.
fn flight_total(total: Option<u64>) -> i64 {
  total.map_or(-1, |total| i64::try_from(total).unwrap_or(i64::MAX))
}

/// Refuse a read-only caller with `PERMISSION_DENIED`.
#[allow(clippy::result_large_err)]
fn require_write(ctx: &InterceptContext) -> Result<(), Status> {
  if ctx.read_only {
    return Err(Status::permission_denied("write access required"));
  }
  Ok(())
}

#[tonic::async_trait]
impl FlightServiceTrait for SagittaService {
  type HandshakeStream = BoxedFlightStream<HandshakeResponse>;

  async fn handshake(
    &self,
    request: Request<Streaming<HandshakeRequest>>,
  ) -> Result<Response<Self::HandshakeStream>, Status> {
    self.handshake_impl(request).await
  }

  type ListFlightsStream = BoxedFlightStream<FlightInfo>;

  async fn list_flights(
    &self,
    request: Request<Criteria>,
  ) -> Result<Response<Self::ListFlightsStream>, Status> {
    let user = self.authenticate_request(&request)?;
    let criteria = request.into_inner();
    debug!(expression_len = criteria.expression.len(), "list_flights");

    let filter = std::str::from_utf8(&criteria.expression)
      .map_err(|_| Status::invalid_argument("criteria expression is not valid UTF-8"))?;
    let prefix = criteria_prefix(filter);

    // The store narrows the listing by the first segment; the rest of the prefix is matched here
    let store = self.caller_store(&Self::intercept_context(&user)).await?;
    let stored_datasets = store
      .list(prefix.first().copied())
      .await
      .map_err(Status::from)?;
    let filtered_datasets: Vec<Dataset> = stored_datasets
      .into_iter()
      .filter(|dataset| {
        let segments = dataset.path.segments();
        segments.len() >= prefix.len() && segments.iter().zip(&prefix).all(|(s, p)| s == p)
      })
      .collect();

    // Convert to FlightInfo
    let flight_infos: Vec<FlightInfo> = filtered_datasets
      .into_iter()
      .map(|f| self.dataset_to_info(f))
      .collect::<Result<Vec<_>, _>>()?;

    info!(count = flight_infos.len(), "returning dataset list");

    let stream = futures::stream::iter(flight_infos.into_iter().map(Ok));
    Ok(Response::new(Box::pin(stream)))
  }

  async fn get_flight_info(
    &self,
    request: Request<FlightDescriptor>,
  ) -> Result<Response<FlightInfo>, Status> {
    let user = self.authenticate_request(&request)?;
    let session = Self::session_ref(&request);
    let descriptor = request.into_inner();

    // Handle CMD descriptors (Flight SQL commands)
    if let Some(cmd_bytes) = descriptor.command_bytes() {
      let ctx = self.statement_context(&user, &session)?;
      return self.get_flight_info_cmd(cmd_bytes.clone(), &ctx).await;
    }

    // Handle PATH descriptors (regular datasets)
    let path = descriptor
      .to_data_path()?
      .ok_or_else(|| Status::invalid_argument("descriptor must have path or cmd"))?;

    debug!(path = %path, "get_flight_info");

    // Look up dataset in the caller's store
    let store = self.caller_store(&Self::intercept_context(&user)).await?;
    let stored = store.get(&path).await.map_err(Status::from)?;

    let info = self.dataset_to_info(stored)?;

    info!(path = %path, "returning dataset info");

    Ok(Response::new(info))
  }

  async fn poll_flight_info(
    &self,
    request: Request<FlightDescriptor>,
  ) -> Result<Response<PollInfo>, Status> {
    let user = self.authenticate_request(&request)?;
    let session = Self::session_ref(&request);
    let descriptor = request.into_inner();

    // Handle CMD descriptors (Flight SQL commands)
    let info = if let Some(cmd_bytes) = descriptor.command_bytes() {
      let ctx = self.statement_context(&user, &session)?;
      self
        .get_flight_info_cmd(cmd_bytes.clone(), &ctx)
        .await?
        .into_inner()
    } else {
      // Handle PATH descriptors (regular datasets)
      let path = descriptor
        .to_data_path()?
        .ok_or_else(|| Status::invalid_argument("descriptor must have path or cmd"))?;

      debug!(path = %path, "poll_flight_info");

      let store = self.caller_store(&Self::intercept_context(&user)).await?;
      let stored = store.get(&path).await.map_err(Status::from)?;
      self.dataset_to_info(stored)?
    };

    // Since all queries in Sagitta are synchronous, return completed results.
    // No flight_descriptor means the query is complete.
    let poll_info = PollInfo::new()
      .with_info(info)
      .try_with_progress(1.0)
      .map_err(|e| crate::error::internal_status(format!("failed to set progress: {e}")))?;

    info!("poll_flight_info returning completed result");

    Ok(Response::new(poll_info))
  }

  async fn get_schema(
    &self,
    request: Request<FlightDescriptor>,
  ) -> Result<Response<SchemaResult>, Status> {
    let user = self.authenticate_request(&request)?;
    let descriptor = request.into_inner();

    // Extract path from descriptor
    let path = descriptor
      .to_data_path()?
      .ok_or_else(|| Status::invalid_argument("only PATH descriptors are supported"))?;

    debug!(path = %path, "get_schema");

    // Look up schema in the caller's store
    let store = self.caller_store(&Self::intercept_context(&user)).await?;
    let schema = store.get_schema(&path).await.map_err(Status::from)?;
    let schema = self.wire_schema(&schema);

    // Convert to IPC format
    let options = IpcWriteOptions::default();
    let schema_ipc = SchemaAsIpc::new(&schema, &options);
    let result: SchemaResult = schema_ipc
      .try_into()
      .map_err(|e: arrow_schema::ArrowError| {
        crate::error::internal_status(format!("failed to encode schema: {e}"))
      })?;

    info!(path = %path, "returning schema");

    Ok(Response::new(result))
  }

  type DoGetStream = BoxedFlightStream<FlightData>;

  async fn do_get(&self, request: Request<Ticket>) -> Result<Response<Self::DoGetStream>, Status> {
    let user = self.authenticate_request(&request)?;
    let ticket = request.into_inner();

    let kind = decode_ticket(&ticket.ticket)?;
    let ctx = Self::intercept_context(&user);
    let stream = self.do_get_ticket(kind, &ctx).await?;
    Ok(Response::new(stream))
  }

  type DoPutStream = BoxedFlightStream<PutResult>;

  async fn do_put(
    &self,
    request: Request<Streaming<FlightData>>,
  ) -> Result<Response<Self::DoPutStream>, Status> {
    // Write access is checked per descriptor in `do_put_impl`: binding
    // parameters to a prepared query writes nothing.
    let user = self.authenticate_request(&request)?;
    let ctx = self.statement_context(&user, &Self::session_ref(&request))?;
    let stream = request.into_inner();
    let result = self.do_put_inner(stream, &ctx).await?;
    self.sql_engine.release_held(&ctx);
    let stream = futures::stream::once(async { Ok(result) });
    Ok(Response::new(Box::pin(stream)))
  }

  type DoExchangeStream = BoxedFlightStream<FlightData>;

  async fn do_exchange(
    &self,
    request: Request<Streaming<FlightData>>,
  ) -> Result<Response<Self::DoExchangeStream>, Status> {
    let user = self.authenticate_request(&request)?;
    let ctx = Self::intercept_context(&user);
    let mut stream = request.into_inner();

    // The first message's descriptor picks the handler. A transport error keeps its own code,
    // but an over-limit message is RESOURCE_EXHAUSTED as on every other read.
    let first = stream
      .next()
      .await
      .ok_or_else(|| Status::invalid_argument("empty do_exchange stream"))?
      .map_err(|e| match e.code() {
        tonic::Code::OutOfRange => stream_read_status("failed to read first message", &e),
        _ => e,
      })?;
    let descriptor = first
      .flight_descriptor
      .clone()
      .ok_or_else(|| Status::invalid_argument("first message must contain descriptor"))?;
    let route = descriptor
      .to_data_path()?
      .and_then(|path| path.segments().first().cloned())
      .ok_or_else(|| Status::invalid_argument("only PATH descriptors are supported"))?;
    let input: ExchangeInput = Box::pin(futures::stream::once(async { Ok(first) }).chain(stream));

    if let Some(handler) = self.exchange_handlers.iter().find(|h| h.path() == route) {
      if handler.requires_write() && !user.can_write() {
        return Err(Status::permission_denied("write access required"));
      }
      let output = handler.exchange(&ctx, descriptor, input).await?;
      return Ok(Response::new(output));
    }

    if self.demo_rpcs && route == "exchange" {
      if !user.can_write() {
        return Err(Status::permission_denied("write access required"));
      }
      let flight_data = self.do_exchange_inner(input, &ctx).await?;
      let stream = futures::stream::iter(flight_data.into_iter().map(Ok));
      return Ok(Response::new(Box::pin(stream)));
    }

    Err(Status::unimplemented(format!(
      "no exchange handler for {route}"
    )))
  }

  type DoActionStream = BoxedFlightStream<arrow_flight::Result>;

  async fn do_action(
    &self,
    request: Request<Action>,
  ) -> Result<Response<Self::DoActionStream>, Status> {
    let session = Self::session_ref(&request);
    let ctx = match request.get_ref().r#type.as_str() {
      // healthcheck is intentionally unauthenticated for liveness/readiness probes
      "healthcheck" => InterceptContext::default(),
      "CreatePreparedStatement" => {
        self.statement_context(&self.authenticate_request(&request)?, &session)?
      }
      _ => Self::intercept_context(&self.authenticate_request(&request)?),
    };
    let action = request.into_inner();

    debug!(action_type = %action.r#type, body_len = action.body.len(), "do_action");

    match action.r#type.as_str() {
      "healthcheck" => {
        trace!("healthcheck");
        let result = arrow_flight::Result {
          body: bytes::Bytes::from(r#"{"status": "ok"}"#),
        };
        let stream = futures::stream::once(async { Ok(result) });
        Ok(Response::new(Box::pin(stream)))
      }
      "echo" if self.demo_rpcs => {
        info!(body_len = action.body.len(), "echo action");
        let result = arrow_flight::Result { body: action.body };
        let stream = futures::stream::once(async { Ok(result) });
        Ok(Response::new(Box::pin(stream)))
      }
      "error" if self.demo_rpcs => {
        info!("error action (intentional)");
        Err(Status::internal("intentional error for testing"))
      }
      "CreatePreparedStatement" => {
        debug!("CreatePreparedStatement action");

        let request: ActionCreatePreparedStatementRequest = unpack_action(&action)?;

        // Create the prepared statement
        let mut result = self
          .sql_engine
          .create_prepared_statement_with_context(&request, &ctx)
          .await?;
        result.dataset_schema = result.dataset_schema.map(|s| self.wire_schema(&s));

        // Encode the response
        let response = create_prepared_statement_result(&result)?;
        let response_any = Any::pack(&response)
          .map_err(|e| crate::error::internal_status(format!("failed to encode response: {e}")))?;

        info!(
            handle = %String::from_utf8_lossy(&result.handle),
            "prepared statement created"
        );

        let result = arrow_flight::Result {
          body: response_any.encode_to_vec().into(),
        };
        let stream = futures::stream::once(async { Ok(result) });
        Ok(Response::new(Box::pin(stream)))
      }
      "ClosePreparedStatement" => {
        debug!("ClosePreparedStatement action");

        let request: ActionClosePreparedStatementRequest = unpack_action(&action)?;

        // Close the prepared statement
        self
          .sql_engine
          .close_prepared_statement_with_context(&request, &ctx)?;

        info!(
            handle = %String::from_utf8_lossy(&request.prepared_statement_handle),
            "prepared statement closed"
        );

        // Return empty result per Flight SQL spec
        let stream = futures::stream::empty();
        Ok(Response::new(Box::pin(stream)))
      }
      "BeginTransaction" | "EndTransaction" | "BeginSavepoint" | "EndSavepoint" => {
        // Every statement commits on its own, so a transaction could not undo it.
        debug!(action_type = %action.r#type, "transaction_action_refused");
        Err(SqlError::TransactionsUnsupported.into())
      }
      "CancelFlightInfo" => {
        debug!("CancelFlightInfo action");

        // Decode the request
        let request = CancelFlightInfoRequest::decode(action.body.as_ref()).map_err(|e| {
          Status::invalid_argument(format!("failed to decode CancelFlightInfoRequest: {e}"))
        })?;

        // Log the cancellation request
        if let Some(ref flight_info) = request.info {
          let descriptor_str = flight_info
            .flight_descriptor
            .as_ref()
            .map(|d| format!("{:?}", d))
            .unwrap_or_else(|| "none".to_string());
          debug!(descriptor = %descriptor_str, "cancellation requested");
        }

        // For now, we don't have long-running queries to cancel,
        // so return NOT_CANCELLABLE for any request.
        // In a real implementation, we'd track running queries and cancel them.
        let result = CancelFlightInfoResult::new(CancelStatus::NotCancellable);

        info!("cancel request: operation not cancellable");

        let flight_result = arrow_flight::Result {
          body: result.encode_to_vec().into(),
        };
        let stream = futures::stream::once(async { Ok(flight_result) });
        Ok(Response::new(Box::pin(stream)))
      }
      "RenewFlightEndpoint" => {
        // A path ticket never expires and a statement's is not extended, so the endpoint stays as
        // it is.
        let request = RenewFlightEndpointRequest::decode(action.body.as_ref())
          .map_err(|_| Status::invalid_argument("RenewFlightEndpoint body does not decode"))?;
        let endpoint = request
          .endpoint
          .ok_or_else(|| Status::invalid_argument("RenewFlightEndpoint body has no endpoint"))?;
        Ok(action_result(&endpoint))
      }
      "SetSessionOptions" => self.set_session_options(&action, &session, &ctx).await,
      "GetSessionOptions" => Ok(action_result(&self.session_options(&session, &ctx))),
      "CloseSession" => {
        self.sessions.close(&session, &ctx.principal)?;
        let mut response = action_result(&CloseSessionResult { status: CLOSED });
        response
          .metadata_mut()
          .insert("set-cookie", cleared_cookie());
        Ok(response)
      }
      other => {
        // Check custom actions
        for action_handler in &self.custom_actions {
          if action_handler.action_type() == other {
            debug!(action_type = %other, "executing custom action");
            if action_handler.requires_write() {
              require_write(&ctx)?;
            }
            let results = action_handler
              .execute_with_context(&ctx, action.body)
              .await?;
            let flight_results: Vec<arrow_flight::Result> = results
              .into_iter()
              .map(|body| arrow_flight::Result { body })
              .collect();
            let stream = futures::stream::iter(flight_results.into_iter().map(Ok));
            return Ok(Response::new(Box::pin(stream)));
          }
        }

        warn!(action_type = %other, "unknown action type");
        Err(Status::unimplemented(format!(
          "unknown action type: {other}"
        )))
      }
    }
  }

  type ListActionsStream = BoxedFlightStream<ActionType>;

  async fn list_actions(
    &self,
    request: Request<Empty>,
  ) -> Result<Response<Self::ListActionsStream>, Status> {
    self.authenticate_request(&request)?;
    debug!("list_actions");

    let mut actions = vec![
      ActionType {
        r#type: "healthcheck".to_string(),
        description: "Check server health. Returns {\"status\": \"ok\"}.".to_string(),
      },
      ActionType {
        r#type: "CreatePreparedStatement".to_string(),
        description: "Create a prepared statement. Body: ActionCreatePreparedStatementRequest."
          .to_string(),
      },
      ActionType {
        r#type: "ClosePreparedStatement".to_string(),
        description: "Close a prepared statement. Body: ActionClosePreparedStatementRequest."
          .to_string(),
      },
      ActionType {
        r#type: "CancelFlightInfo".to_string(),
        description: "Cancel a running query. Body: CancelFlightInfoRequest.".to_string(),
      },
      ActionType {
        r#type: "RenewFlightEndpoint".to_string(),
        description: "Return the endpoint as it is. Body: RenewFlightEndpointRequest.".to_string(),
      },
      ActionType {
        r#type: "SetSessionOptions".to_string(),
        description: "Set the session's catalog or schema. Body: SetSessionOptionsRequest."
          .to_string(),
      },
      ActionType {
        r#type: "GetSessionOptions".to_string(),
        description: "Get the options set for the session. Body: GetSessionOptionsRequest."
          .to_string(),
      },
      ActionType {
        r#type: "CloseSession".to_string(),
        description: "Forget the session. Body: CloseSessionRequest.".to_string(),
      },
    ];
    if self.demo_rpcs {
      actions.push(ActionType {
        r#type: "echo".to_string(),
        description: "Echo back the request body.".to_string(),
      });
      actions.push(ActionType {
        r#type: "error".to_string(),
        description: "Return an INTERNAL error for testing.".to_string(),
      });
    }

    // Add custom actions
    for action in &self.custom_actions {
      actions.push(ActionType {
        r#type: action.action_type().to_string(),
        description: action.description().to_string(),
      });
    }

    info!(count = actions.len(), "returning available actions");

    let stream = futures::stream::iter(actions.into_iter().map(Ok));
    Ok(Response::new(Box::pin(stream)))
  }
}

#[cfg(test)]
mod tests {
  use super::*;
  use crate::AccessLevel;
  use crate::auth::{TestUsers, random_password};
  use arrow_flight::BasicAuth;
  use arrow_flight::sql::{
    ActionBeginSavepointRequest, ActionBeginSavepointResult, ActionBeginTransactionRequest,
    ActionBeginTransactionResult, ActionEndSavepointRequest, ActionEndTransactionRequest,
    EndTransaction,
  };
  use prost::Message;

  /// The ticket that streams the dataset at `segments`.
  fn path_ticket(segments: &[&str]) -> Ticket {
    ticket(TicketKind::Path(PathTicket {
      segments: segments.iter().map(|s| s.to_string()).collect(),
    }))
  }

  fn encode_basic_auth(username: &str, password: &str) -> bytes::Bytes {
    let auth = BasicAuth {
      username: username.to_string(),
      password: password.to_string(),
    };
    bytes::Bytes::from(auth.encode_to_vec())
  }

  /// Add a bearer token to an existing request.
  fn add_token<T>(mut request: Request<T>, token: &crate::AuthToken) -> Request<T> {
    use tonic::metadata::MetadataValue;
    request.metadata_mut().insert(
      "authorization",
      MetadataValue::try_from(format!("Bearer {token}")).unwrap(),
    );
    request
  }

  /// Create a `SagittaService` backed by the given store and a test user store with random
  /// passwords, and return both with a valid admin token for that service.
  async fn service_with_auth(
    store: Arc<dyn crate::Store>,
  ) -> (SagittaService, Arc<InMemoryUserStore>, crate::AuthToken) {
    let (service, user_store, token, _) = service_with_admin(store).await;
    (service, user_store, token)
  }

  /// As [`service_with_auth`], also returning the admin password.
  async fn service_with_admin(
    store: Arc<dyn crate::Store>,
  ) -> (
    SagittaService,
    Arc<InMemoryUserStore>,
    crate::AuthToken,
    String,
  ) {
    let users = TestUsers::new();
    let user_store = Arc::new(users.store);
    let admin = user_store
      .authenticate("admin", &users.admin_password)
      .unwrap();
    let token = user_store.create_token(&admin);
    let service = SagittaService::with_user_store(store, user_store.clone()).await;
    (service, user_store, token, users.admin_password)
  }

  /// Create an authenticated `Request` wrapping `inner` using `token`.
  fn token_request<T>(inner: T, token: &crate::AuthToken) -> Request<T> {
    add_token(Request::new(inner), token)
  }

  #[tokio::test]
  async fn test_with_interceptor_wires_sql_engine() {
    use crate::interceptor::{QueryInterception, StatementInterceptor};
    use crate::sql::SqlResult;

    struct ClaimDeletes;

    #[async_trait::async_trait]
    impl StatementInterceptor for ClaimDeletes {
      async fn intercept_update(&self, sql: &str) -> SqlResult<Option<i64>> {
        if sql.contains("DELETE") {
          Ok(Some(5))
        } else {
          Ok(None)
        }
      }
      async fn intercept_query(&self, _sql: &str) -> SqlResult<Option<QueryInterception>> {
        Ok(None)
      }
    }

    let store: Arc<dyn crate::Store> = Arc::new(crate::MemoryStore::new());
    let service = SagittaService::with_user_store(store, Arc::new(TestUsers::new().store))
      .await
      .with_interceptor(Arc::new(ClaimDeletes));

    let cmd = arrow_flight::sql::CommandStatementUpdate {
      query: "DELETE FROM whatever".to_string(),
      transaction_id: None,
    };
    let result = service
      .sql_engine
      .execute_statement_update(&cmd)
      .await
      .unwrap();
    assert_eq!(result.record_count, 5);
  }

  #[tokio::test]
  async fn test_with_session_extension_wires_sql_engine() {
    use std::sync::atomic::{AtomicBool, Ordering};

    use datafusion::prelude::SessionContext;

    let applied = Arc::new(AtomicBool::new(false));
    let applied_cb = applied.clone();

    let store: Arc<dyn crate::Store> = Arc::new(crate::MemoryStore::new());
    let service = SagittaService::with_user_store(store, Arc::new(TestUsers::new().store))
      .await
      .with_session_extension(Arc::new(move |_ctx: &SessionContext| {
        applied_cb.store(true, Ordering::SeqCst);
      }));

    // The callback runs against the engine's live SessionContext at registration.
    assert!(
      applied.load(Ordering::SeqCst),
      "session extension callback should run when registered"
    );

    // Engine remains usable afterwards.
    let batches = service
      .sql_engine
      .session_ctx()
      .sql("SELECT 1 AS n")
      .await
      .unwrap()
      .collect()
      .await
      .unwrap();
    assert_eq!(batches[0].num_rows(), 1);
  }

  #[test]
  fn test_intercept_context_from_user() {
    let full = User::new("alice", AccessLevel::FullAccess);
    let ctx = SagittaService::intercept_context(&full);
    assert_eq!(ctx.principal.as_deref(), Some("alice"));
    assert!(!ctx.read_only);

    let reader = User::new("bob", AccessLevel::ReadOnly);
    let ctx = SagittaService::intercept_context(&reader);
    assert_eq!(ctx.principal.as_deref(), Some("bob"));
    assert!(ctx.read_only);
  }

  #[tokio::test]
  async fn test_do_put_cmd_threads_principal_to_interceptor() {
    use crate::interceptor::{QueryInterception, StatementInterceptor};
    use crate::sql::SqlResult;
    use arrow_flight::sql::{CommandStatementUpdate, ProstMessageExt};

    #[derive(Default)]
    struct RecordingInterceptor {
      seen: std::sync::Mutex<Vec<Option<String>>>,
    }

    #[async_trait::async_trait]
    impl StatementInterceptor for RecordingInterceptor {
      async fn intercept_update(&self, _sql: &str) -> SqlResult<Option<i64>> {
        Ok(None)
      }
      async fn intercept_query(&self, _sql: &str) -> SqlResult<Option<QueryInterception>> {
        Ok(None)
      }
      async fn intercept_update_with_context(
        &self,
        ctx: &InterceptContext,
        sql: &str,
      ) -> SqlResult<Option<i64>> {
        if sql.contains("DELETE") {
          self.seen.lock().unwrap().push(ctx.principal.clone());
          return Ok(Some(3));
        }
        Ok(None)
      }
    }

    let interceptor = Arc::new(RecordingInterceptor::default());
    let store: Arc<dyn crate::Store> = Arc::new(crate::MemoryStore::new());
    let service = SagittaService::with_user_store(store, Arc::new(TestUsers::new().store))
      .await
      .with_interceptor(interceptor.clone());

    let cmd = CommandStatementUpdate {
      query: "DELETE FROM whatever".to_string(),
      transaction_id: None,
    };
    let cmd_bytes: bytes::Bytes = cmd.as_any().encode_to_vec().into();
    let ctx = InterceptContext {
      principal: Some("carol".to_string()),
      read_only: false,
      ..InterceptContext::default()
    };
    let result = service.do_put_cmd(cmd_bytes, &ctx).await.unwrap();

    let update = DoPutUpdateResult::decode(result.app_metadata.as_ref()).unwrap();
    assert_eq!(update.record_count, 3);
    assert_eq!(
      interceptor.seen.lock().unwrap().as_slice(),
      &[Some("carol".to_string())]
    );
  }

  #[test]
  fn test_basic_auth_encoding() {
    let password = random_password();
    let payload = encode_basic_auth("admin", &password);
    let decoded = BasicAuth::decode(payload.as_ref()).unwrap();
    assert_eq!(decoded.username, "admin");
    assert_eq!(decoded.password, password);
  }

  #[test]
  fn test_user_store_authentication() {
    let TestUsers {
      store,
      admin_password,
      reader_password,
    } = TestUsers::new();

    // Valid admin
    let user = store.authenticate("admin", &admin_password);
    assert!(user.is_some());
    let user = user.unwrap();
    assert!(user.can_write());

    // Valid reader
    let user = store.authenticate("reader", &reader_password);
    assert!(user.is_some());
    let user = user.unwrap();
    assert!(!user.can_write());

    // Invalid credentials
    assert!(store.authenticate("admin", &reader_password).is_none());
    assert!(store.authenticate("unknown", &admin_password).is_none());
  }

  #[test]
  fn test_token_generation_and_lookup() {
    let users = TestUsers::new();
    let store = users.store;
    let user = store.authenticate("admin", &users.admin_password).unwrap();
    let token = store.create_token(&user);

    // Token should look up the user
    let looked_up = store.user_for_token(&token);
    assert!(looked_up.is_some());
    assert_eq!(looked_up.unwrap().username, "admin");

    // Invalid token should fail
    let bad_token = crate::AuthToken::new("invalid");
    assert!(store.user_for_token(&bad_token).is_none());
  }

  #[test]
  fn test_unauthenticated_error_code() {
    use crate::Error;

    // Verify the Unauthenticated error maps to the correct gRPC status
    let err = Error::Unauthenticated("invalid credentials".to_string());
    let status: Status = err.into();

    assert_eq!(status.code(), tonic::Code::Unauthenticated);
    assert!(status.message().contains("invalid credentials"));
  }

  #[tokio::test]
  async fn test_extract_bearer_token_valid() {
    use crate::MemoryStore;
    use tonic::metadata::MetadataValue;

    let store = Arc::new(MemoryStore::new());
    let service = SagittaService::builder(store).build().await;

    // Create request with valid Bearer token
    let mut request = Request::new(());
    request.metadata_mut().insert(
      "authorization",
      MetadataValue::try_from("Bearer test-token-123").unwrap(),
    );

    let token = SagittaService::extract_bearer_token(&request);
    assert!(token.is_some());
    assert_eq!(token.unwrap().as_str(), "test-token-123");

    // Verify service is created (silence unused variable warning)
    let _ = service;
  }

  #[test]
  fn test_extract_bearer_token_missing() {
    // Request without authorization header
    let request: Request<()> = Request::new(());

    let token = SagittaService::extract_bearer_token(&request);
    assert!(token.is_none());
  }

  #[test]
  fn test_extract_bearer_token_wrong_scheme() {
    use tonic::metadata::MetadataValue;

    // Request with Basic auth instead of Bearer
    let mut request = Request::new(());
    request.metadata_mut().insert(
      "authorization",
      MetadataValue::try_from(basic_header(&format!("user:{}", random_password()))).unwrap(),
    );

    let token = SagittaService::extract_bearer_token(&request);
    assert!(token.is_none());
  }

  #[tokio::test]
  async fn test_authenticate_request_valid_token() {
    use crate::MemoryStore;
    use tonic::metadata::MetadataValue;

    let store = Arc::new(MemoryStore::new());
    let users = TestUsers::new();
    let user_store = Arc::new(users.store);

    // Create a token for admin user
    let admin = user_store
      .authenticate("admin", &users.admin_password)
      .unwrap();
    let token = user_store.create_token(&admin);

    let service = SagittaService::with_user_store(store, user_store).await;

    // Create request with the valid token
    let mut request = Request::new(());
    request.metadata_mut().insert(
      "authorization",
      MetadataValue::try_from(format!("Bearer {token}")).unwrap(),
    );

    let result = service.authenticate_request(&request);
    assert!(result.is_ok());
    let user = result.unwrap();
    assert_eq!(user.username, "admin");
    assert!(user.can_write());
  }

  #[tokio::test]
  async fn test_authenticate_request_invalid_token() {
    use crate::MemoryStore;
    use tonic::metadata::MetadataValue;

    let store = Arc::new(MemoryStore::new());
    let service = SagittaService::builder(store).build().await;

    // Create request with invalid token
    let mut request = Request::new(());
    request.metadata_mut().insert(
      "authorization",
      MetadataValue::try_from("Bearer invalid-token").unwrap(),
    );

    let result = service.authenticate_request(&request);
    assert!(result.is_err());
    let status = result.unwrap_err();
    assert_eq!(status.code(), tonic::Code::Unauthenticated);
  }

  #[test]
  fn test_extract_bearer_token_reads_any_case_and_spacing() {
    use tonic::metadata::MetadataValue;

    for value in [
      "bearer test-token",
      "BEARER test-token",
      "Bearer  test-token",
      "Bearer\ttest-token ",
    ] {
      let mut request = Request::new(());
      request
        .metadata_mut()
        .insert("authorization", MetadataValue::try_from(value).unwrap());
      let token = SagittaService::extract_bearer_token(&request);
      assert_eq!(
        token.as_ref().map(AuthToken::as_str),
        Some("test-token"),
        "{value:?}"
      );
    }
  }

  #[tokio::test]
  async fn test_authenticate_request_reads_a_lowercase_scheme() {
    use crate::MemoryStore;
    use tonic::metadata::MetadataValue;

    let store = Arc::new(MemoryStore::new());
    let users = TestUsers::new();
    let user_store = Arc::new(users.store);
    let admin = user_store
      .authenticate("admin", &users.admin_password)
      .unwrap();
    let token = user_store.create_token(&admin);
    let service = SagittaService::with_user_store(store, user_store).await;

    let mut request = Request::new(());
    request.metadata_mut().insert(
      "authorization",
      MetadataValue::try_from(format!("bearer  {token}")).unwrap(),
    );
    assert_eq!(
      service.authenticate_request(&request).unwrap().username,
      "admin"
    );
  }

  #[tokio::test]
  async fn test_authenticate_request_refusals_say_why() {
    use crate::MemoryStore;
    use tonic::metadata::MetadataValue;

    let store = Arc::new(MemoryStore::new());
    let service = SagittaService::builder(store).build().await;
    let refusal = |values: &[&str]| {
      let mut request = Request::new(());
      for value in values {
        request
          .metadata_mut()
          .append("authorization", MetadataValue::try_from(*value).unwrap());
      }
      let status = service.authenticate_request(&request).unwrap_err();
      assert_eq!(status.code(), tonic::Code::Unauthenticated);
      status.message().to_string()
    };

    let messages = [
      refusal(&[]),
      refusal(&["Digest abc"]),
      refusal(&["Bearer unknown-token"]),
      refusal(&["Bearer a", "Bearer b"]),
    ];
    assert_eq!(
      messages,
      [
        "missing authorization header",
        "authorization header is not a bearer token",
        "invalid or expired token",
        "more than one authorization header",
      ]
    );
  }

  #[tokio::test]
  async fn test_authenticate_request_missing_header() {
    use crate::MemoryStore;

    let store = Arc::new(MemoryStore::new());
    let service = SagittaService::builder(store).build().await;

    let request: Request<()> = Request::new(());

    let result = service.authenticate_request(&request);
    assert!(result.is_err());
    let status = result.unwrap_err();
    assert_eq!(status.code(), tonic::Code::Unauthenticated);
  }

  #[tokio::test]
  async fn test_list_flights_returns_test_fixtures() {
    use crate::MemoryStore;
    use futures::StreamExt;

    let store = Arc::new(MemoryStore::with_test_fixtures());
    let (service, _, token) = service_with_auth(store).await;

    let request = token_request(Criteria::default(), &token);

    let response = service.list_flights(request).await.unwrap();
    let flights: Vec<FlightInfo> = response
      .into_inner()
      .collect::<Vec<_>>()
      .await
      .into_iter()
      .map(|r| r.unwrap())
      .collect();

    // Should have 9 test fixtures (6 original + 3 join test fixtures)
    assert_eq!(flights.len(), 9);

    // Verify paths are correct
    let mut paths: Vec<String> = flights
      .iter()
      .filter_map(|f| f.flight_descriptor.as_ref())
      .map(|d| d.path.join("/"))
      .collect();
    paths.sort();

    assert_eq!(
      paths,
      vec![
        "test/all_types",
        "test/customers",
        "test/empty",
        "test/integers",
        "test/large",
        "test/nested",
        "test/orders",
        "test/products",
        "test/strings"
      ]
    );
  }

  #[tokio::test]
  async fn test_list_flights_integer_fixture_metadata() {
    use crate::MemoryStore;
    use futures::StreamExt;

    let store = Arc::new(MemoryStore::with_test_fixtures());
    let (service, _, token) = service_with_auth(store).await;

    let request = token_request(Criteria::default(), &token);

    let response = service.list_flights(request).await.unwrap();
    let flights: Vec<FlightInfo> = response
      .into_inner()
      .collect::<Vec<_>>()
      .await
      .into_iter()
      .map(|r| r.unwrap())
      .collect();

    // Find integers flight
    let integers = flights
      .iter()
      .find(|f| {
        f.flight_descriptor
          .as_ref()
          .is_some_and(|d| d.path == vec!["test", "integers"])
      })
      .expect("integers fixture not found");

    // Should have 100 records
    assert_eq!(integers.total_records, 100);

    // Should have an endpoint with a ticket
    assert_eq!(integers.endpoint.len(), 1);
    assert!(integers.endpoint[0].ticket.is_some());
  }

  #[tokio::test]
  async fn test_list_flights_with_criteria_filter() {
    use crate::MemoryStore;
    use futures::StreamExt;

    let store = Arc::new(MemoryStore::with_test_fixtures());
    let (service, _, token) = service_with_auth(store).await;

    // Filter for "test/integers"
    let request = token_request(
      Criteria {
        expression: bytes::Bytes::from("test/integers"),
      },
      &token,
    );

    let response = service.list_flights(request).await.unwrap();
    let flights: Vec<FlightInfo> = response
      .into_inner()
      .collect::<Vec<_>>()
      .await
      .into_iter()
      .map(|r| r.unwrap())
      .collect();

    // Should only return the integers flight
    assert_eq!(flights.len(), 1);
    let path = &flights[0].flight_descriptor.as_ref().unwrap().path;
    assert_eq!(path, &["test", "integers"]);
  }

  #[tokio::test]
  async fn test_list_flights_with_prefix_filter() {
    use crate::MemoryStore;
    use futures::StreamExt;

    let store = Arc::new(MemoryStore::with_test_fixtures());
    let (service, _, token) = service_with_auth(store).await;

    // Filter for "test/" prefix to get all test fixtures
    let request = token_request(
      Criteria {
        expression: bytes::Bytes::from("test/"),
      },
      &token,
    );

    let response = service.list_flights(request).await.unwrap();
    let flights: Vec<FlightInfo> = response
      .into_inner()
      .collect::<Vec<_>>()
      .await
      .into_iter()
      .map(|r| r.unwrap())
      .collect();

    // Should return all 9 test fixtures
    assert_eq!(flights.len(), 9);
  }

  #[tokio::test]
  async fn test_list_flights_criteria_match_whole_leading_segments() {
    use crate::MemoryStore;
    use futures::StreamExt;

    use arrow_schema::{DataType, Field, Schema};

    let store = Arc::new(MemoryStore::new());
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    for path in [
      vec!["test", "a"],
      vec!["test", "b", "c"],
      vec!["contest", "x"],
      vec!["metrics", "latest_test"],
    ] {
      let path = DataPath::new(path.into_iter().map(String::from).collect());
      store.put(path, schema.clone(), vec![]).await.unwrap();
    }
    let (service, _, token) = service_with_auth(store).await;

    for (expression, expected) in [
      ("test", vec!["test/a", "test/b/c"]),
      (" /test/ ", vec!["test/a", "test/b/c"]),
      ("test/b", vec!["test/b/c"]),
      ("tes", vec![]),
      ("latest_test", vec![]),
      (
        "",
        vec!["contest/x", "metrics/latest_test", "test/a", "test/b/c"],
      ),
    ] {
      let request = token_request(
        Criteria {
          expression: bytes::Bytes::from(expression),
        },
        &token,
      );
      let mut paths: Vec<String> = service
        .list_flights(request)
        .await
        .unwrap()
        .into_inner()
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .map(|info| info.unwrap().flight_descriptor.unwrap().path.join("/"))
        .collect();
      paths.sort();
      assert_eq!(paths, expected, "{expression:?}");
    }
  }

  #[tokio::test]
  async fn test_list_flights_with_no_match_filter() {
    use crate::MemoryStore;
    use futures::StreamExt;

    let store = Arc::new(MemoryStore::with_test_fixtures());
    let (service, _, token) = service_with_auth(store).await;

    // Filter for something that doesn't exist
    let request = token_request(
      Criteria {
        expression: bytes::Bytes::from("nonexistent"),
      },
      &token,
    );

    let response = service.list_flights(request).await.unwrap();
    let flights: Vec<FlightInfo> = response
      .into_inner()
      .collect::<Vec<_>>()
      .await
      .into_iter()
      .map(|r| r.unwrap())
      .collect();

    // Should return empty
    assert!(flights.is_empty());
  }

  #[tokio::test]
  async fn test_unknown_totals_are_minus_one_on_the_wire() {
    let store = Arc::new(crate::hook_store::HookStore::default());
    let path = DataPath::from(vec!["test", "integers"]);
    let fixture = crate::MemoryStore::with_test_fixtures();
    let schema = fixture.get_schema(&path).await.unwrap();
    store.inner.put(path, schema, vec![]).await.unwrap();
    let (service, _, token) = service_with_auth(store.clone()).await;
    let descriptor = || {
      let path = vec!["test".to_string(), "integers".to_string()];
      token_request(FlightDescriptor::new_path(path), &token)
    };

    // A store that knows its table is empty says so.
    let known = service.get_flight_info(descriptor()).await.unwrap();
    let known = known.into_inner();
    assert_eq!((known.total_records, known.total_bytes), (0, 0));

    store.forget_totals();
    let info = service.get_flight_info(descriptor()).await.unwrap();
    let listed = service
      .list_flights(token_request(Criteria::default(), &token))
      .await
      .unwrap();
    let mut infos: Vec<FlightInfo> = listed.into_inner().try_collect().await.unwrap();
    assert_eq!(infos.len(), 1);
    infos.push(info.into_inner());
    for info in infos {
      assert_eq!((info.total_records, info.total_bytes), (-1, -1));
    }
  }

  #[tokio::test]
  async fn test_get_flight_info_existing_path() {
    use crate::MemoryStore;

    let store = Arc::new(MemoryStore::with_test_fixtures());
    let (service, _, token) = service_with_auth(store).await;

    let descriptor = FlightDescriptor::new_path(vec!["test".to_string(), "integers".to_string()]);
    let response = service
      .get_flight_info(token_request(descriptor, &token))
      .await
      .unwrap();
    let info = response.into_inner();

    // Verify descriptor matches
    let desc = info.flight_descriptor.as_ref().unwrap();
    assert_eq!(desc.path, vec!["test", "integers"]);

    // Verify metadata
    assert_eq!(info.total_records, 100);

    // Verify endpoint with ticket
    assert_eq!(info.endpoint.len(), 1);
    assert!(info.endpoint[0].ticket.is_some());
  }

  #[tokio::test]
  async fn test_get_flight_info_not_found() {
    use crate::MemoryStore;

    let store = Arc::new(MemoryStore::with_test_fixtures());
    let (service, _, token) = service_with_auth(store).await;

    let descriptor =
      FlightDescriptor::new_path(vec!["nonexistent".to_string(), "path".to_string()]);
    let result = service
      .get_flight_info(token_request(descriptor, &token))
      .await;
    assert!(result.is_err());

    let status = result.unwrap_err();
    assert_eq!(status.code(), tonic::Code::NotFound);
  }

  /// Segments every client-sent path is refused for, one per rule.
  const INVALID_PATH_SEGMENTS: &[&str] = &[
    "",
    ".",
    "..",
    "sales/2024",
    "a\\b",
    "a\0b",
    "a\nb",
    "\u{202e}b",
    "a\u{200b}b",
  ];

  /// A descriptor whose second segment is `bad`.
  fn bad_descriptor(bad: &str) -> FlightDescriptor {
    FlightDescriptor::new_path(vec!["test".to_string(), bad.to_string()])
  }

  #[tokio::test]
  async fn test_get_flight_info_refuses_invalid_segments() {
    let store = Arc::new(crate::MemoryStore::with_test_fixtures());
    let (service, _, token) = service_with_auth(store).await;

    for bad in INVALID_PATH_SEGMENTS {
      let status = service
        .get_flight_info(token_request(bad_descriptor(bad), &token))
        .await
        .unwrap_err();
      assert_eq!(status.code(), tonic::Code::InvalidArgument, "{bad:?}");
      assert!(
        status.message().contains("path segment 1"),
        "{bad:?}: {status}"
      );
    }
  }

  #[tokio::test]
  async fn test_poll_flight_info_and_get_schema_refuse_invalid_segments() {
    let store = Arc::new(crate::MemoryStore::with_test_fixtures());
    let (service, _, token) = service_with_auth(store).await;

    for bad in INVALID_PATH_SEGMENTS {
      let status = service
        .poll_flight_info(token_request(bad_descriptor(bad), &token))
        .await
        .unwrap_err();
      assert_eq!(status.code(), tonic::Code::InvalidArgument, "{bad:?}");
      let status = service
        .get_schema(token_request(bad_descriptor(bad), &token))
        .await
        .unwrap_err();
      assert_eq!(status.code(), tonic::Code::InvalidArgument, "{bad:?}");
    }
  }

  #[tokio::test]
  async fn test_do_put_refuses_invalid_segments() {
    use arrow_flight::encode::FlightDataEncoderBuilder;
    use arrow_schema::{DataType, Field, Schema};
    use futures::StreamExt;

    let store = Arc::new(crate::MemoryStore::new());
    let service = SagittaService::builder(store.clone()).build().await;
    let schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Int64, false)]));

    for bad in INVALID_PATH_SEGMENTS {
      let batch = arrow_array::RecordBatch::try_new(
        schema.clone(),
        vec![Arc::new(arrow_array::Int64Array::from(vec![1]))],
      )
      .unwrap();
      let flight_data: Vec<FlightData> = FlightDataEncoderBuilder::new()
        .with_schema(schema.clone())
        .with_flight_descriptor(Some(bad_descriptor(bad)))
        .build(futures::stream::once(async move { Ok(batch) }))
        .map(|r| r.unwrap())
        .collect()
        .await;
      let status = service
        .do_put_inner(
          futures::stream::iter(flight_data.into_iter().map(Ok)),
          &InterceptContext::default(),
        )
        .await
        .unwrap_err();
      assert_eq!(status.code(), tonic::Code::InvalidArgument, "{bad:?}");
      assert!(
        status.message().contains("path segment 1"),
        "{bad:?}: {status}"
      );
    }
    assert!(store.list(None).await.unwrap().is_empty());
  }

  #[tokio::test]
  async fn test_do_get_refuses_path_tickets_with_invalid_segments() {
    let store = Arc::new(crate::MemoryStore::with_test_fixtures());
    let (service, _, token) = service_with_auth(store).await;

    for bad in INVALID_PATH_SEGMENTS {
      let status = match service
        .do_get(token_request(path_ticket(&["test", bad]), &token))
        .await
      {
        Ok(_) => panic!("{bad:?}: a ticket with an invalid segment was served"),
        Err(status) => status,
      };
      assert_eq!(status.code(), tonic::Code::InvalidArgument, "{bad:?}");
      assert!(
        status.message().contains("path segment 1"),
        "{bad:?}: {status}"
      );
    }
  }

  #[tokio::test]
  async fn test_do_exchange_refuses_invalid_segments() {
    use arrow_flight::encode::FlightDataEncoderBuilder;
    use arrow_schema::{DataType, Field, Schema};
    use futures::StreamExt;

    let store = Arc::new(crate::MemoryStore::new());
    let service = SagittaService::builder(store.clone()).build().await;
    let schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Int64, false)]));

    for bad in INVALID_PATH_SEGMENTS {
      let descriptor = FlightDescriptor::new_path(vec![
        "exchange".to_string(),
        "store".to_string(),
        bad.to_string(),
      ]);
      let flight_data: Vec<FlightData> = FlightDataEncoderBuilder::new()
        .with_schema(schema.clone())
        .with_flight_descriptor(Some(descriptor))
        .build(futures::stream::empty::<
          Result<arrow_array::RecordBatch, FlightError>,
        >())
        .map(|r| r.unwrap())
        .collect()
        .await;
      let status = service
        .do_exchange_inner(
          futures::stream::iter(flight_data.into_iter().map(Ok)),
          &InterceptContext::default(),
        )
        .await
        .unwrap_err();
      assert_eq!(status.code(), tonic::Code::InvalidArgument, "{bad:?}");
      assert!(
        status.message().contains("path segment 2"),
        "{bad:?}: {status}"
      );
    }
    assert!(store.list(None).await.unwrap().is_empty());
  }

  #[tokio::test]
  async fn test_slash_segment_cannot_reach_the_split_dataset() {
    // `["sales/2024"]` would once share the `sales/2024` path ticket of
    // `["sales", "2024"]`; it is refused instead of resolving to it.
    let store = Arc::new(crate::MemoryStore::new());
    let schema = Arc::new(arrow_schema::Schema::empty());
    store
      .put(DataPath::from(vec!["sales", "2024"]), schema, vec![])
      .await
      .unwrap();
    let (service, _, token) = service_with_auth(store).await;

    let descriptor = FlightDescriptor::new_path(vec!["sales/2024".to_string()]);
    let status = service
      .get_flight_info(token_request(descriptor, &token))
      .await
      .unwrap_err();
    assert_eq!(status.code(), tonic::Code::InvalidArgument);

    let status = match service
      .do_get(token_request(path_ticket(&["sales/2024"]), &token))
      .await
    {
      Ok(_) => panic!("a crafted ticket with a '/' segment was served"),
      Err(status) => status,
    };
    assert_eq!(status.code(), tonic::Code::InvalidArgument);
  }

  #[tokio::test]
  async fn test_path_ticket_carries_segments_as_a_list() {
    let store = Arc::new(crate::MemoryStore::with_test_fixtures());
    let (service, _, token) = service_with_auth(store).await;

    let descriptor = FlightDescriptor::new_path(vec!["test".to_string(), "integers".to_string()]);
    let info = service
      .get_flight_info(token_request(descriptor, &token))
      .await
      .unwrap()
      .into_inner();
    let ticket = info.endpoint[0].ticket.as_ref().unwrap();
    assert_eq!(
      decode_ticket(&ticket.ticket).unwrap(),
      TicketKind::Path(PathTicket {
        segments: vec!["test".to_string(), "integers".to_string()],
      })
    );
  }

  #[tokio::test]
  async fn test_get_flight_info_cmd_not_supported() {
    use crate::MemoryStore;

    let store = Arc::new(MemoryStore::with_test_fixtures());
    let (service, _, token) = service_with_auth(store).await;

    let descriptor = FlightDescriptor::new_cmd("SELECT * FROM test");
    let result = service
      .get_flight_info(token_request(descriptor, &token))
      .await;
    assert!(result.is_err());

    let status = result.unwrap_err();
    assert_eq!(status.code(), tonic::Code::InvalidArgument);
  }

  #[tokio::test]
  async fn test_get_schema_existing_path() {
    use crate::MemoryStore;
    use arrow_schema::Schema;

    let store = Arc::new(MemoryStore::with_test_fixtures());
    let (service, _, token) = service_with_auth(store).await;

    let descriptor = FlightDescriptor::new_path(vec!["test".to_string(), "integers".to_string()]);
    let response = service
      .get_schema(token_request(descriptor, &token))
      .await
      .unwrap();
    let result = response.into_inner();

    // Verify schema can be decoded
    let schema: Schema = (&result).try_into().expect("valid Arrow IPC schema");
    assert_eq!(schema.fields().len(), 2);
    assert_eq!(schema.field(0).name(), "id");
    assert_eq!(schema.field(1).name(), "value");
  }

  #[tokio::test]
  async fn test_get_schema_matches_flight_info() {
    use crate::MemoryStore;

    let store = Arc::new(MemoryStore::with_test_fixtures());
    let (service, _, token) = service_with_auth(store).await;

    let descriptor = FlightDescriptor::new_path(vec!["test".to_string(), "integers".to_string()]);

    // Get schema via get_schema
    let schema_response = service
      .get_schema(token_request(descriptor.clone(), &token))
      .await
      .unwrap();
    let schema_result = schema_response.into_inner();

    // Get schema via get_flight_info
    let info_response = service
      .get_flight_info(token_request(descriptor, &token))
      .await
      .unwrap();
    let flight_info = info_response.into_inner();

    // Both should return the same schema bytes
    assert_eq!(schema_result.schema, flight_info.schema);
  }

  #[tokio::test]
  async fn test_get_schema_not_found() {
    use crate::MemoryStore;

    let store = Arc::new(MemoryStore::with_test_fixtures());
    let (service, _, token) = service_with_auth(store).await;

    let descriptor =
      FlightDescriptor::new_path(vec!["nonexistent".to_string(), "path".to_string()]);
    let result = service.get_schema(token_request(descriptor, &token)).await;
    assert!(result.is_err());

    let status = result.unwrap_err();
    assert_eq!(status.code(), tonic::Code::NotFound);
  }

  #[tokio::test]
  async fn test_do_get_simple() {
    use crate::MemoryStore;
    use arrow_flight::decode::FlightRecordBatchStream;
    use arrow_flight::error::FlightError;
    use futures::TryStreamExt;

    let store = Arc::new(MemoryStore::with_test_fixtures());
    let (service, _, token) = service_with_auth(store).await;

    // Create ticket from path
    let ticket = path_ticket(&["test", "integers"]);
    let response = service.do_get(token_request(ticket, &token)).await.unwrap();
    let stream = response.into_inner();

    // Map Status error to FlightError for decoder
    let stream = stream.map(|r| r.map_err(|e| FlightError::Tonic(Box::new(e))));

    // Wrap in FlightRecordBatchStream to decode
    let decoded = FlightRecordBatchStream::new_from_flight_data(stream);

    // Collect all batches
    let batches: Vec<_> = decoded.try_collect().await.unwrap();

    // integers fixture has 1 batch with 100 records
    assert_eq!(batches.len(), 1);
    assert_eq!(batches[0].num_rows(), 100);
  }

  #[tokio::test]
  async fn test_do_get_schema_first() {
    use crate::MemoryStore;

    let store = Arc::new(MemoryStore::with_test_fixtures());
    let (service, _, token) = service_with_auth(store).await;

    let ticket = path_ticket(&["test", "integers"]);
    let response = service.do_get(token_request(ticket, &token)).await.unwrap();
    let mut stream = response.into_inner();

    // First message should contain schema (non-empty data_header)
    let first = stream.next().await.unwrap().unwrap();
    assert!(
      !first.data_header.is_empty(),
      "first message must contain schema"
    );
  }

  #[tokio::test]
  async fn test_do_get_empty_table() {
    use crate::MemoryStore;
    use arrow_flight::decode::FlightRecordBatchStream;
    use arrow_flight::error::FlightError;
    use futures::TryStreamExt;

    let store = Arc::new(MemoryStore::with_test_fixtures());
    let (service, _, token) = service_with_auth(store).await;

    let ticket = path_ticket(&["test", "empty"]);
    let response = service.do_get(token_request(ticket, &token)).await.unwrap();
    let stream = response.into_inner();

    // Map Status error to FlightError for decoder
    let stream = stream.map(|r| r.map_err(|e| FlightError::Tonic(Box::new(e))));

    let decoded = FlightRecordBatchStream::new_from_flight_data(stream);
    let batches: Vec<_> = decoded.try_collect().await.unwrap();

    // Empty table should have 0 total rows (may have 0 or 1 empty batches)
    let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(total_rows, 0);
  }

  #[tokio::test]
  async fn test_do_get_invalid_ticket() {
    use crate::MemoryStore;

    let store = Arc::new(MemoryStore::with_test_fixtures());
    let (service, _, token) = service_with_auth(store).await;

    let ticket = path_ticket(&["nonexistent", "path"]);
    let result = service.do_get(token_request(ticket, &token)).await;

    // Should return error before stream creation
    match result {
      Ok(_) => panic!("expected NotFound error"),
      Err(status) => assert_eq!(status.code(), tonic::Code::NotFound),
    }
  }

  /// DoGet `ticket` and count the rows it streams.
  async fn do_get_rows(
    service: &SagittaService,
    ticket: Ticket,
    token: &crate::AuthToken,
  ) -> Result<usize, Status> {
    use arrow_flight::decode::FlightRecordBatchStream;
    use arrow_flight::error::FlightError;

    let stream = service
      .do_get(token_request(ticket, token))
      .await?
      .into_inner();
    let stream = stream.map(|r| r.map_err(|e| FlightError::Tonic(Box::new(e))));
    let batches: Vec<_> = FlightRecordBatchStream::new_from_flight_data(stream)
      .try_collect()
      .await
      .map_err(|e| Status::internal(e.to_string()))?;
    Ok(batches.iter().map(|b| b.num_rows()).sum())
  }

  #[tokio::test]
  async fn test_datasets_whose_names_decode_as_protobuf_stream_through_their_ticket() {
    use arrow_array::Int64Array;
    use arrow_schema::{DataType, Field, Schema};

    let store = Arc::new(crate::MemoryStore::new());
    let schema = Arc::new(Schema::new(vec![Field::new("n", DataType::Int64, false)]));
    let batch = arrow_array::RecordBatch::try_new(
      schema.clone(),
      vec![Arc::new(Int64Array::from(vec![1, 2, 3]))],
    )
    .unwrap();
    // Old routing: a raw path ticket for either of these decoded as an empty
    // TicketStatementQuery and ran as SQL. Path tickets now travel in the
    // envelope, dispatched by kind.
    let paths = [vec!["users"], vec!["x", "hp"]];
    for path in &paths {
      store
        .put(
          DataPath::from(path.clone()),
          schema.clone(),
          vec![batch.clone()],
        )
        .await
        .unwrap();
    }
    let (service, _, token) = service_with_auth(store).await;

    for path in paths {
      let segments = path.iter().map(|s| s.to_string()).collect();
      let info = service
        .get_flight_info(token_request(FlightDescriptor::new_path(segments), &token))
        .await
        .unwrap()
        .into_inner();
      let ticket = info.endpoint[0].ticket.clone().unwrap();
      let rows = do_get_rows(&service, ticket, &token).await.unwrap();
      assert_eq!(rows, 3, "{path:?}");
    }
  }

  #[tokio::test]
  async fn test_do_get_refuses_bytes_that_are_not_a_ticket() {
    let store = Arc::new(crate::MemoryStore::with_test_fixtures());
    let (service, _, token) = service_with_auth(store).await;

    for raw in ["test/integers", "users", "SELECT 1"] {
      let err = do_get_rows(&service, Ticket::new(raw.as_bytes().to_vec()), &token)
        .await
        .unwrap_err();
      assert_eq!(err.code(), tonic::Code::InvalidArgument, "{raw}");
    }
  }

  #[tokio::test]
  async fn test_metadata_ticket_keeps_the_commands_filters() {
    use arrow_flight::sql::{CommandGetSqlInfo, ProstMessageExt, SqlInfo};

    let store = Arc::new(crate::MemoryStore::with_test_fixtures());
    let (service, _, token) = service_with_auth(store).await;

    let mut rows = Vec::new();
    for info in [vec![], vec![SqlInfo::FlightSqlServerName as u32]] {
      let cmd = CommandGetSqlInfo { info };
      let descriptor = FlightDescriptor::new_cmd(cmd.as_any().encode_to_vec());
      let info = service
        .get_flight_info(token_request(descriptor, &token))
        .await
        .unwrap()
        .into_inner();
      let ticket = info.endpoint[0].ticket.clone().unwrap();
      let streamed = do_get_rows(&service, ticket, &token).await.unwrap();
      assert_eq!(streamed as i64, info.total_records);
      rows.push(streamed);
    }
    assert_eq!(rows[1], 1);
    assert!(rows[0] > rows[1]);
  }

  /// Run `cmd` through GetFlightInfo, check its ticket carries `cmd` unchanged, then DoGet the
  /// ticket and return the reported total and the streamed batches.
  async fn metadata_round_trip<C>(
    service: &SagittaService,
    token: &crate::AuthToken,
    cmd: C,
  ) -> (i64, Vec<arrow_array::RecordBatch>)
  where
    C: arrow_flight::sql::ProstMessageExt + Clone,
  {
    let info = service
      .get_flight_info(token_request(cmd_descriptor(cmd.clone()), token))
      .await
      .unwrap()
      .into_inner();
    let ticket = info.endpoint[0].ticket.clone().unwrap();
    let TicketKind::MetadataCmd(carried) = decode_ticket(&ticket.ticket).unwrap() else {
      panic!("not a metadata ticket");
    };
    assert_eq!(
      SqlEngine::parse_command(&carried).unwrap().into_any(),
      cmd.as_any()
    );
    let batches = do_get_batches(service, ticket, token).await;
    let streamed: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(streamed as i64, info.total_records);
    (info.total_records, batches)
  }

  #[tokio::test]
  async fn test_metadata_do_get_runs_the_request_get_flight_info_ran() {
    use arrow_flight::sql::{
      CommandGetCrossReference, CommandGetDbSchemas, CommandGetExportedKeys,
      CommandGetImportedKeys, CommandGetPrimaryKeys, CommandGetSqlInfo, CommandGetTables,
      CommandGetXdbcTypeInfo, XdbcDataType,
    };

    let store = Arc::new(crate::MemoryStore::with_test_fixtures());
    let (service, _, token) = service_with_auth(store).await;
    let tables = |catalog: Option<&str>, table_types: &[&str]| CommandGetTables {
      catalog: catalog.map(str::to_string),
      db_schema_filter_pattern: None,
      table_name_filter_pattern: None,
      table_types: table_types.iter().map(|t| t.to_string()).collect(),
      include_schema: false,
    };

    // GetTables: an unknown catalog and a type no dataset has stream nothing.
    let (total, _) = metadata_round_trip(&service, &token, tables(Some("nope"), &[])).await;
    assert_eq!(total, 0);
    let (total, _) = metadata_round_trip(&service, &token, tables(None, &["VIEW"])).await;
    assert_eq!(total, 0);
    let (all, _) = metadata_round_trip(&service, &token, tables(None, &[])).await;
    assert!(all > 0);
    let (total, batches) =
      metadata_round_trip(&service, &token, tables(Some(DEFAULT_CATALOG), &["TABLE"])).await;
    assert_eq!(total, all);
    assert!(
      string_column(&batches, 0)
        .iter()
        .all(|c| c == DEFAULT_CATALOG)
    );
    // The schema and table patterns reach DoGet in the ticket.
    let patterned = CommandGetTables {
      db_schema_filter_pattern: Some("test".to_string()),
      table_name_filter_pattern: Some("integers".to_string()),
      include_schema: true,
      ..tables(None, &[])
    };
    metadata_round_trip(&service, &token, patterned).await;

    // GetDbSchemas.
    let schemas = |catalog: &str| CommandGetDbSchemas {
      catalog: Some(catalog.to_string()),
      db_schema_filter_pattern: Some("test".to_string()),
    };
    let (total, _) = metadata_round_trip(&service, &token, schemas("nope")).await;
    assert_eq!(total, 0);
    let (total, _) = metadata_round_trip(&service, &token, schemas(DEFAULT_CATALOG)).await;
    assert!(total > 0);

    // GetSqlInfo: one code streams one row.
    let (total, _) =
      metadata_round_trip(&service, &token, CommandGetSqlInfo { info: vec![0] }).await;
    assert_eq!(total, 1);

    // GetXdbcTypeInfo: a data type streams only rows of that type.
    let (every, _) =
      metadata_round_trip(&service, &token, CommandGetXdbcTypeInfo { data_type: None }).await;
    let integer = XdbcDataType::XdbcInteger as i32;
    let (total, batches) = metadata_round_trip(
      &service,
      &token,
      CommandGetXdbcTypeInfo {
        data_type: Some(integer),
      },
    )
    .await;
    assert!(total > 0 && total < every, "{total} of {every}");
    for batch in &batches {
      let types = batch
        .column_by_name("data_type")
        .unwrap()
        .as_any()
        .downcast_ref::<arrow_array::Int32Array>()
        .unwrap();
      assert!(types.iter().all(|t| t == Some(integer)));
    }

    // Key commands: DoGet runs on the table the request names.
    let named = || (Some("test".to_string()), "integers".to_string());
    let (db_schema, table) = named();
    let primary = CommandGetPrimaryKeys {
      catalog: Some(DEFAULT_CATALOG.to_string()),
      db_schema,
      table,
    };
    metadata_round_trip(&service, &token, primary).await;
    let (db_schema, table) = named();
    let exported = CommandGetExportedKeys {
      catalog: Some(DEFAULT_CATALOG.to_string()),
      db_schema,
      table,
    };
    metadata_round_trip(&service, &token, exported).await;
    let (db_schema, table) = named();
    let imported = CommandGetImportedKeys {
      catalog: Some(DEFAULT_CATALOG.to_string()),
      db_schema,
      table,
    };
    metadata_round_trip(&service, &token, imported).await;
    let cross = CommandGetCrossReference {
      pk_catalog: Some(DEFAULT_CATALOG.to_string()),
      pk_db_schema: Some("test".to_string()),
      pk_table: "customers".to_string(),
      fk_catalog: Some(DEFAULT_CATALOG.to_string()),
      fk_db_schema: Some("test".to_string()),
      fk_table: "orders".to_string(),
    };
    metadata_round_trip(&service, &token, cross).await;
  }

  #[tokio::test]
  async fn test_malformed_metadata_ticket_is_invalid_argument() {
    use arrow_flight::sql::{CommandGetTables, CommandStatementQuery, ProstMessageExt};

    let store = Arc::new(crate::MemoryStore::with_test_fixtures());
    let (service, _, token) = service_with_auth(store).await;
    let full = CommandGetTables {
      catalog: Some("nope".to_string()),
      db_schema_filter_pattern: None,
      table_name_filter_pattern: None,
      table_types: vec![],
      include_schema: false,
    }
    .as_any()
    .encode_to_vec();
    let not_metadata = CommandStatementQuery {
      query: "SELECT 1".to_string(),
      transaction_id: None,
    }
    .as_any()
    .encode_to_vec();
    let bodies: [&[u8]; 4] = [
      &full[..full.len() / 2],
      &full[..1],
      &[0xff; 8],
      &not_metadata,
    ];
    for body in bodies {
      let ticket = ticket(TicketKind::MetadataCmd(bytes::Bytes::copy_from_slice(body)));
      let err = do_get_rows(&service, ticket, &token).await.unwrap_err();
      assert_eq!(err.code(), tonic::Code::InvalidArgument, "{body:?}");
    }
  }

  struct EchoIngestStore {
    inner: crate::MemoryStore,
  }

  #[async_trait::async_trait]
  impl crate::Store for EchoIngestStore {
    async fn list(&self, schema_filter: Option<&str>) -> crate::Result<Vec<crate::Dataset>> {
      self.inner.list(schema_filter).await
    }
    async fn get(&self, path: &DataPath) -> crate::Result<crate::Dataset> {
      self.inner.get(path).await
    }
    async fn get_schema(&self, path: &DataPath) -> crate::Result<arrow_schema::SchemaRef> {
      self.inner.get_schema(path).await
    }
    async fn get_batches(
      &self,
      path: &DataPath,
    ) -> crate::Result<datafusion::execution::SendableRecordBatchStream> {
      self.inner.get_batches(path).await
    }
    async fn put(
      &self,
      path: DataPath,
      schema: arrow_schema::SchemaRef,
      batches: Vec<arrow_array::RecordBatch>,
    ) -> crate::Result<()> {
      self.inner.put(path, schema, batches).await
    }
    async fn append_batches(
      &self,
      path: &DataPath,
      batches: Vec<arrow_array::RecordBatch>,
    ) -> crate::Result<()> {
      self.inner.append_batches(path, batches).await
    }
    async fn ingest(
      &self,
      path: &DataPath,
      schema: arrow_schema::SchemaRef,
      batches: Vec<arrow_array::RecordBatch>,
      request_metadata: bytes::Bytes,
    ) -> crate::Result<bytes::Bytes> {
      self.inner.put(path.clone(), schema, batches).await?;
      // Echo the request metadata back as the response metadata.
      Ok(request_metadata)
    }
    async fn truncate(&self, path: &DataPath) -> crate::Result<()> {
      self.inner.truncate(path).await
    }
    async fn update_schema(
      &self,
      path: &DataPath,
      schema: arrow_schema::SchemaRef,
    ) -> crate::Result<()> {
      self.inner.update_schema(path, schema).await
    }
    async fn contains(&self, path: &DataPath) -> crate::Result<bool> {
      self.inner.contains(path).await
    }
    async fn remove(&self, path: &DataPath) -> crate::Result<()> {
      self.inner.remove(path).await
    }
    async fn copy(&self, src: &DataPath, dst: DataPath) -> crate::Result<()> {
      self.inner.copy(src, dst).await
    }
    async fn rename(&self, src: &DataPath, dst: DataPath) -> crate::Result<()> {
      self.inner.rename(src, dst).await
    }
    async fn create_schema(&self, name: &str) -> crate::Result<()> {
      self.inner.create_schema(name).await
    }
    async fn schema_exists(&self, name: &str) -> crate::Result<bool> {
      self.inner.schema_exists(name).await
    }
    async fn drop_schema(&self, name: &str) -> crate::Result<bool> {
      self.inner.drop_schema(name).await
    }
    async fn list_schemas(&self) -> crate::Result<Vec<String>> {
      self.inner.list_schemas().await
    }
  }

  #[tokio::test]
  async fn echo_ingest_store_delegates_to_inner() {
    use arrow_array::builder::Int64Builder;
    use arrow_schema::{DataType, Field, Schema};
    use futures::TryStreamExt;

    use crate::Store;

    let store = EchoIngestStore {
      inner: crate::MemoryStore::new(),
    };

    let schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Int64, false)]));
    let make_batch = || {
      let mut builder = Int64Builder::new();
      builder.append_value(1);
      arrow_array::RecordBatch::try_new(schema.clone(), vec![Arc::new(builder.finish())]).unwrap()
    };

    let path = DataPath::from(vec!["deleg", "table"]);

    store
      .put(path.clone(), schema.clone(), vec![make_batch()])
      .await
      .unwrap();
    assert!(store.contains(&path).await.unwrap());
    assert_eq!(store.get(&path).await.unwrap().path, path);
    assert_eq!(store.get_schema(&path).await.unwrap().fields().len(), 1);

    let batches: Vec<_> = store
      .get_batches(&path)
      .await
      .unwrap()
      .try_collect()
      .await
      .unwrap();
    assert_eq!(batches.len(), 1);
    assert_eq!(store.list(None).await.unwrap().len(), 1);

    store
      .append_batches(&path, vec![make_batch()])
      .await
      .unwrap();

    let copy_path = DataPath::from(vec!["deleg", "copy"]);
    store.copy(&path, copy_path.clone()).await.unwrap();
    assert!(store.contains(&copy_path).await.unwrap());

    let rename_path = DataPath::from(vec!["deleg", "renamed"]);
    store.rename(&copy_path, rename_path.clone()).await.unwrap();
    assert!(store.contains(&rename_path).await.unwrap());

    store.update_schema(&path, schema.clone()).await.unwrap();
    store.truncate(&path).await.unwrap();
    store.remove(&path).await.unwrap();
    assert!(!store.contains(&path).await.unwrap());

    store.create_schema("deleg_schema").await.unwrap();
    assert!(store.schema_exists("deleg_schema").await.unwrap());
    assert!(
      store
        .list_schemas()
        .await
        .unwrap()
        .contains(&"deleg_schema".to_string())
    );
    assert!(store.drop_schema("deleg_schema").await.unwrap());
  }

  #[tokio::test]
  async fn do_put_forwards_and_returns_ingest_metadata() {
    use arrow_array::builder::Int64Builder;
    use arrow_flight::encode::FlightDataEncoderBuilder;
    use arrow_schema::{DataType, Field, Schema};
    use bytes::Bytes;
    use futures::StreamExt;

    use crate::Store;

    let store = Arc::new(EchoIngestStore {
      inner: crate::MemoryStore::new(),
    });
    let service = SagittaService::builder(store.clone()).build().await;

    let schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Int64, false)]));
    let mut builder = Int64Builder::new();
    builder.append_value(1);
    let batch =
      arrow_array::RecordBatch::try_new(schema.clone(), vec![Arc::new(builder.finish())]).unwrap();

    let descriptor = FlightDescriptor::new_path(vec!["ingest".to_string(), "echo".to_string()]);
    let batch_stream = futures::stream::once(async move { Ok(batch) });
    let flight_stream = FlightDataEncoderBuilder::new()
      .with_schema(schema.clone())
      .with_flight_descriptor(Some(descriptor))
      .build(batch_stream);
    let mut flight_data: Vec<FlightData> = flight_stream.map(|r| r.unwrap()).collect().await;
    // Attach opaque request metadata to the first (descriptor) message.
    flight_data[0].app_metadata = Bytes::from_static(b"req-meta-123");

    let stream = futures::stream::iter(flight_data.into_iter().map(Ok));
    let result = service
      .do_put_inner(stream, &InterceptContext::default())
      .await
      .unwrap();

    // The store's response metadata is returned to the client unchanged.
    assert_eq!(result.app_metadata, Bytes::from_static(b"req-meta-123"));

    let path = DataPath::from(vec!["ingest", "echo"]);
    assert!(store.contains(&path).await.unwrap());
  }

  /// Encode one two-row batch as DoExchange messages for a PATH descriptor.
  async fn exchange_messages(path: &[&str]) -> Vec<FlightData> {
    use arrow_array::builder::Int64Builder;
    let schema = Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
      "x",
      arrow_schema::DataType::Int64,
      false,
    )]));
    let mut column = Int64Builder::new();
    column.append_value(1);
    column.append_value(2);
    let batch =
      arrow_array::RecordBatch::try_new(schema.clone(), vec![Arc::new(column.finish())]).unwrap();
    let descriptor = FlightDescriptor::new_path(path.iter().map(|s| (*s).to_string()).collect());
    FlightDataEncoderBuilder::new()
      .with_schema(schema)
      .with_flight_descriptor(Some(descriptor))
      .build(futures::stream::once(async move { Ok(batch) }))
      .map(|r| r.unwrap())
      .collect()
      .await
  }

  /// Serve `service` on a loopback port and connect a client to it.
  async fn loopback_client(
    service: SagittaService,
  ) -> arrow_flight::flight_service_client::FlightServiceClient<tonic::transport::Channel> {
    use arrow_flight::flight_service_server::FlightServiceServer;
    let incoming =
      tonic::transport::server::TcpIncoming::bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let addr = incoming.local_addr().unwrap();
    tokio::spawn(
      tonic::transport::Server::builder()
        .add_service(FlightServiceServer::new(service))
        .serve_with_incoming(incoming),
    );
    let channel = tonic::transport::Channel::from_shared(format!("http://{addr}"))
      .unwrap()
      .connect()
      .await
      .unwrap();
    arrow_flight::flight_service_client::FlightServiceClient::new(channel)
  }

  /// With default settings the demo exchange modes and actions are off.
  #[tokio::test]
  async fn test_demo_rpcs_are_refused_by_default() {
    let (service, _, token) = service_with_auth(Arc::new(crate::MemoryStore::new())).await;
    let mut client = loopback_client(service).await;

    for path in [
      &["exchange", "echo"][..],
      &["exchange", "store", "t", "x"][..],
    ] {
      let messages = exchange_messages(path).await;
      let err = client
        .do_exchange(token_request(futures::stream::iter(messages), &token))
        .await
        .expect_err("demo exchange is off");
      assert_eq!(err.code(), tonic::Code::Unimplemented, "{path:?}: {err}");
    }

    let listed: Vec<String> = client
      .list_actions(token_request(Empty {}, &token))
      .await
      .unwrap()
      .into_inner()
      .map(|a| a.unwrap().r#type)
      .collect()
      .await;
    for demo in ["echo", "error"] {
      assert!(!listed.iter().any(|t| t == demo), "{demo} is listed");
      let action = Action {
        r#type: demo.to_string(),
        body: bytes::Bytes::new(),
      };
      let refused = client.do_action(token_request(action, &token)).await;
      assert!(refused.is_err(), "{demo} action ran");
      assert_ne!(refused.unwrap_err().code(), tonic::Code::Internal);
    }
  }

  /// Demo store mode writes through ingest_with_context with the caller, never put.
  #[tokio::test]
  async fn test_demo_store_exchange_ingests_with_the_caller_and_never_puts() {
    let store = Arc::new(CallerStore::refusing("mallory"));
    let service = SagittaService::builder(store.clone()).build().await;
    let path = DataPath::from(vec!["t", "x"]);
    let caller = |name: &str| InterceptContext {
      principal: Some(name.to_string()),
      ..InterceptContext::default()
    };

    let messages = exchange_messages(&["exchange", "store", "t", "x"]).await;
    let err = service
      .do_exchange_inner(
        futures::stream::iter(messages.clone().into_iter().map(Ok)),
        &caller("mallory"),
      )
      .await
      .expect_err("the store refuses mallory");
    assert_eq!(err.code(), tonic::Code::PermissionDenied);
    assert!(!store.inner.contains(&path).await.unwrap());

    service
      .do_exchange_inner(
        futures::stream::iter(messages.into_iter().map(Ok)),
        &caller("alice"),
      )
      .await
      .expect("alice may write");
    assert!(store.inner.contains(&path).await.unwrap());
    let seen: Vec<_> = store.seen().into_iter().map(|c| c.principal).collect();
    assert_eq!(
      seen,
      [Some("mallory".to_string()), Some("alice".to_string())]
    );
    assert_eq!(store.puts.load(std::sync::atomic::Ordering::SeqCst), 0);
  }

  /// A handler that answers the first message at once and echoes later ones, so a test can see a
  /// reply arrive while the client's stream is still open.
  struct ReplyFirst {
    seen: std::sync::Mutex<Option<InterceptContext>>,
  }

  #[tonic::async_trait]
  impl ExchangeHandler for ReplyFirst {
    fn path(&self) -> &str {
      "reply"
    }

    async fn exchange(
      &self,
      ctx: &InterceptContext,
      descriptor: FlightDescriptor,
      input: ExchangeInput,
    ) -> Result<ExchangeOutput, Status> {
      *self.seen.lock().unwrap() = Some(ctx.clone());
      assert_eq!(descriptor.path, vec!["reply".to_string()]);
      Ok(Box::pin(input.map(|message| {
        message.map(|m| FlightData {
          app_metadata: m.app_metadata,
          ..FlightData::default()
        })
      })))
    }
  }

  #[tokio::test]
  async fn test_exchange_handler_gets_the_caller_and_streams_before_half_close() {
    let handler = Arc::new(ReplyFirst {
      seen: std::sync::Mutex::new(None),
    });
    let (service, _, token) = service_with_auth(Arc::new(crate::MemoryStore::new())).await;
    let service = service.register_exchange_handler(handler.clone());
    let mut client = loopback_client(service).await;

    let (sender, receiver) = futures::channel::mpsc::unbounded::<FlightData>();
    sender
      .unbounded_send(FlightData {
        flight_descriptor: Some(FlightDescriptor::new_path(vec!["reply".to_string()])),
        app_metadata: bytes::Bytes::from_static(b"first"),
        ..FlightData::default()
      })
      .unwrap();
    let mut replies = client
      .do_exchange(token_request(receiver, &token))
      .await
      .expect("the handler serves the exchange")
      .into_inner();

    // The client has not half-closed: `sender` is still open.
    let first = tokio::time::timeout(std::time::Duration::from_secs(5), replies.next())
      .await
      .expect("a reply before the client half-closes")
      .unwrap()
      .unwrap();
    assert_eq!(first.app_metadata.as_ref(), b"first");
    assert_eq!(
      handler
        .seen
        .lock()
        .unwrap()
        .as_ref()
        .and_then(|c| c.principal.clone()),
      Some("admin".to_string())
    );
    drop(sender);
    assert!(replies.next().await.is_none());
  }

  /// A handler that reads only, served to a read-only caller.
  struct ReadOnlyReply;

  #[tonic::async_trait]
  impl ExchangeHandler for ReadOnlyReply {
    fn path(&self) -> &str {
      "lookup"
    }

    fn requires_write(&self) -> bool {
      false
    }

    async fn exchange(
      &self,
      _ctx: &InterceptContext,
      _descriptor: FlightDescriptor,
      _input: ExchangeInput,
    ) -> Result<ExchangeOutput, Status> {
      Ok(Box::pin(futures::stream::once(async {
        Ok(FlightData::default())
      })))
    }
  }

  /// A reader's service, with both handlers registered and the demo RPCs on.
  async fn reader_service() -> (SagittaService, crate::AuthToken) {
    let password = random_password();
    let mut users = InMemoryUserStore::new();
    users.add_user("reader", &password, AccessLevel::ReadOnly);
    let reader = users.authenticate("reader", &password).unwrap();
    let token = users.create_token(&reader);
    let service =
      SagittaService::with_user_store(Arc::new(crate::MemoryStore::new()), Arc::new(users))
        .await
        .with_demo_rpcs(true)
        .register_exchange_handler(Arc::new(ReadOnlyReply))
        .register_exchange_handler(Arc::new(ReplyFirst {
          seen: std::sync::Mutex::new(None),
        }));
    (service, token)
  }

  fn route_message(path: &[&str]) -> FlightData {
    FlightData {
      flight_descriptor: Some(FlightDescriptor::new_path(
        path.iter().map(|s| (*s).to_string()).collect(),
      )),
      ..FlightData::default()
    }
  }

  #[tokio::test]
  async fn test_exchange_routes_by_handler_access_and_refuses_unknown_routes() {
    let (service, token) = reader_service().await;
    let mut client = loopback_client(service).await;
    let send = |path: &'static [&'static str]| {
      token_request(futures::stream::iter(vec![route_message(path)]), &token)
    };

    // A read-only handler serves the reader.
    let replies: Vec<_> = client
      .do_exchange(send(&["lookup"]))
      .await
      .expect("a read-only handler serves a reader")
      .into_inner()
      .collect()
      .await;
    assert_eq!(replies.len(), 1);

    // The demo modes still need write access.
    let err = client
      .do_exchange(send(&["exchange", "echo"]))
      .await
      .expect_err("reader on the demo exchange");
    assert_eq!(err.code(), tonic::Code::PermissionDenied);

    // A route no handler serves is unimplemented, even with handlers registered.
    let err = client
      .do_exchange(send(&["nowhere"]))
      .await
      .expect_err("unknown route");
    assert_eq!(err.code(), tonic::Code::Unimplemented);
  }

  #[tokio::test]
  async fn test_demo_store_exchange_refuses_a_stream_with_no_batches() {
    let service = SagittaService::builder(Arc::new(crate::MemoryStore::new()))
      .build()
      .await;
    let schema = Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
      "x",
      arrow_schema::DataType::Int64,
      false,
    )]));
    let descriptor = FlightDescriptor::new_path(
      ["exchange", "store", "t", "empty"]
        .iter()
        .map(|s| (*s).to_string())
        .collect(),
    );
    let messages: Vec<FlightData> = FlightDataEncoderBuilder::new()
      .with_schema(schema)
      .with_flight_descriptor(Some(descriptor))
      .build(futures::stream::empty())
      .map(|r| r.unwrap())
      .collect()
      .await;
    let err = service
      .do_exchange_inner(
        futures::stream::iter(messages.into_iter().map(Ok)),
        &InterceptContext::default(),
      )
      .await
      .expect_err("no batches");
    assert_eq!(err.code(), tonic::Code::InvalidArgument);
  }

  /// Read-only callers are refused a handler that requires write.
  #[tokio::test]
  async fn test_exchange_handler_refuses_read_only_callers() {
    let password = random_password();
    let mut users = InMemoryUserStore::new();
    users.add_user("reader", &password, AccessLevel::ReadOnly);
    let reader = users.authenticate("reader", &password).unwrap();
    let token = users.create_token(&reader);
    let service =
      SagittaService::with_user_store(Arc::new(crate::MemoryStore::new()), Arc::new(users))
        .await
        .register_exchange_handler(Arc::new(ReplyFirst {
          seen: std::sync::Mutex::new(None),
        }));
    let mut client = loopback_client(service).await;
    let message = FlightData {
      flight_descriptor: Some(FlightDescriptor::new_path(vec!["reply".to_string()])),
      ..FlightData::default()
    };
    let err = client
      .do_exchange(token_request(futures::stream::iter(vec![message]), &token))
      .await
      .expect_err("read-only caller");
    assert_eq!(err.code(), tonic::Code::PermissionDenied);
  }

  /// A store that records the caller each ingest runs for and refuses one
  /// principal, the way a backend checking per-table permissions would.
  struct CallerStore {
    inner: crate::MemoryStore,
    refused: &'static str,
    refused_up_front: Option<&'static str>,
    seen: std::sync::Mutex<Vec<InterceptContext>>,
    puts: std::sync::atomic::AtomicUsize,
  }

  impl CallerStore {
    fn refusing(refused: &'static str) -> Self {
      Self {
        inner: crate::MemoryStore::new(),
        refused,
        refused_up_front: None,
        seen: std::sync::Mutex::new(Vec::new()),
        puts: std::sync::atomic::AtomicUsize::new(0),
      }
    }

    fn seen(&self) -> Vec<InterceptContext> {
      self.seen.lock().unwrap().clone()
    }
  }

  #[async_trait::async_trait]
  impl crate::Store for CallerStore {
    async fn list(&self, schema_filter: Option<&str>) -> crate::Result<Vec<crate::Dataset>> {
      self.inner.list(schema_filter).await
    }
    async fn get(&self, path: &DataPath) -> crate::Result<crate::Dataset> {
      self.inner.get(path).await
    }
    async fn get_schema(&self, path: &DataPath) -> crate::Result<arrow_schema::SchemaRef> {
      self.inner.get_schema(path).await
    }
    async fn get_batches(
      &self,
      path: &DataPath,
    ) -> crate::Result<datafusion::execution::SendableRecordBatchStream> {
      self.inner.get_batches(path).await
    }
    async fn put(
      &self,
      path: DataPath,
      schema: arrow_schema::SchemaRef,
      batches: Vec<arrow_array::RecordBatch>,
    ) -> crate::Result<()> {
      self.puts.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
      self.inner.put(path, schema, batches).await
    }
    async fn append_batches(
      &self,
      path: &DataPath,
      batches: Vec<arrow_array::RecordBatch>,
    ) -> crate::Result<()> {
      self.inner.append_batches(path, batches).await
    }
    async fn authorize_put(&self, ctx: &InterceptContext, path: &DataPath) -> crate::Result<()> {
      let principal = ctx.principal.as_deref().unwrap_or_default();
      if self.refused_up_front == Some(principal) {
        return Err(crate::Error::PermissionDenied(format!(
          "`{principal}` lacks `write:{path}`"
        )));
      }
      Ok(())
    }
    async fn ingest_with_context(
      &self,
      ctx: &InterceptContext,
      path: &DataPath,
      schema: arrow_schema::SchemaRef,
      batches: Vec<arrow_array::RecordBatch>,
      request_metadata: bytes::Bytes,
    ) -> crate::Result<bytes::Bytes> {
      self.seen.lock().unwrap().push(ctx.clone());
      let principal = ctx.principal.as_deref().unwrap_or_default();
      if principal == self.refused {
        return Err(crate::Error::PermissionDenied(format!(
          "`{principal}` lacks `write:{}`",
          path
        )));
      }
      self
        .inner
        .ingest(path, schema, batches, request_metadata)
        .await
    }
    async fn truncate(&self, path: &DataPath) -> crate::Result<()> {
      self.inner.truncate(path).await
    }
    async fn update_schema(
      &self,
      path: &DataPath,
      schema: arrow_schema::SchemaRef,
    ) -> crate::Result<()> {
      self.inner.update_schema(path, schema).await
    }
    async fn contains(&self, path: &DataPath) -> crate::Result<bool> {
      self.inner.contains(path).await
    }
    async fn remove(&self, path: &DataPath) -> crate::Result<()> {
      self.inner.remove(path).await
    }
    async fn copy(&self, src: &DataPath, dst: DataPath) -> crate::Result<()> {
      self.inner.copy(src, dst).await
    }
    async fn rename(&self, src: &DataPath, dst: DataPath) -> crate::Result<()> {
      self.inner.rename(src, dst).await
    }
    async fn create_schema(&self, name: &str) -> crate::Result<()> {
      self.inner.create_schema(name).await
    }
    async fn schema_exists(&self, name: &str) -> crate::Result<bool> {
      self.inner.schema_exists(name).await
    }
    async fn drop_schema(&self, name: &str) -> crate::Result<bool> {
      self.inner.drop_schema(name).await
    }
    async fn list_schemas(&self) -> crate::Result<Vec<String>> {
      self.inner.list_schemas().await
    }
  }

  /// Send one single-row batch to `path` over a real Flight `DoPut` as the
  /// caller holding `token`, returning the gRPC status code on failure.
  async fn flight_put(
    channel: tonic::transport::Channel,
    token: &str,
    path: &[&str],
  ) -> Result<(), Status> {
    use arrow_array::builder::Int64Builder;
    use arrow_flight::FlightClient;
    use arrow_flight::encode::FlightDataEncoderBuilder;
    use arrow_flight::error::FlightError;
    use arrow_schema::{DataType, Field, Schema};
    use futures::TryStreamExt;

    let schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Int64, false)]));
    let mut builder = Int64Builder::new();
    builder.append_value(1);
    let batch =
      arrow_array::RecordBatch::try_new(schema.clone(), vec![Arc::new(builder.finish())]).unwrap();
    let descriptor = FlightDescriptor::new_path(path.iter().map(|s| s.to_string()).collect());
    let flight_data = FlightDataEncoderBuilder::new()
      .with_schema(schema)
      .with_flight_descriptor(Some(descriptor))
      .build(futures::stream::once(async move { Ok(batch) }));

    let mut client = FlightClient::new(channel);
    client
      .add_header("authorization", &format!("Bearer {token}"))
      .unwrap();
    let to_status = |e: FlightError| match e {
      FlightError::Tonic(status) => *status,
      other => Status::internal(other.to_string()),
    };
    let results: Vec<PutResult> = client
      .do_put(flight_data)
      .await
      .map_err(to_status)?
      .try_collect()
      .await
      .map_err(to_status)?;
    assert_eq!(results.len(), 1);
    Ok(())
  }

  /// A read-only caller binds parameters to a prepared query over a real
  /// Flight SQL client, but every `DoPut` that writes is still refused.
  #[tokio::test]
  async fn do_put_lets_read_only_callers_bind_query_parameters_but_not_write() {
    use arrow_array::Int64Array;
    use arrow_flight::error::FlightError;
    use arrow_flight::flight_service_server::FlightServiceServer;
    use arrow_flight::sql::client::FlightSqlServiceClient;
    use arrow_flight::sql::{
      CommandPreparedStatementUpdate, CommandStatementIngest, ProstMessageExt,
    };
    use arrow_schema::{DataType, Field, Schema};
    use tonic::transport::server::TcpIncoming;
    use tonic::transport::{Channel, Server};

    let users = InMemoryUserStore::new();
    let reader = users
      .create_token(&User::new("reader", AccessLevel::ReadOnly))
      .as_str()
      .to_string();
    let service = SagittaService::with_user_store(
      Arc::new(crate::MemoryStore::with_test_fixtures()),
      Arc::new(users),
    )
    .await;
    let incoming = TcpIncoming::bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let addr = incoming.local_addr().unwrap();
    let server = tokio::spawn(
      Server::builder()
        .add_service(FlightServiceServer::new(service))
        .serve_with_incoming(incoming),
    );
    let channel = Channel::from_shared(format!("http://{addr}"))
      .unwrap()
      .connect()
      .await
      .unwrap();
    let mut client = FlightSqlServiceClient::new(channel.clone());
    client.set_token(reader.clone());

    let params = |value: i64| {
      let schema = Arc::new(Schema::new(vec![Field::new("$1", DataType::Int64, false)]));
      arrow_array::RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(vec![value]))])
        .unwrap()
    };

    // Binding parameters to a prepared SELECT goes through DoPut and succeeds.
    let mut prepared = client
      .prepare(
        "SELECT id, value FROM test.integers WHERE id = ?".to_string(),
        None,
      )
      .await
      .unwrap();
    prepared.set_parameters(params(7)).unwrap();
    let info = prepared.execute().await.unwrap();
    let ticket = info.endpoint[0].ticket.clone().unwrap();
    let batches: Vec<_> = client
      .do_get(ticket)
      .await
      .unwrap()
      .try_collect()
      .await
      .unwrap();
    let rows: Vec<(i64, i64)> = batches
      .iter()
      .flat_map(|batch| {
        let ids = batch
          .column(0)
          .as_any()
          .downcast_ref::<Int64Array>()
          .unwrap();
        let values = batch
          .column(1)
          .as_any()
          .downcast_ref::<Int64Array>()
          .unwrap();
        ids
          .values()
          .iter()
          .copied()
          .zip(values.values().iter().copied())
          .collect::<Vec<_>>()
      })
      .collect();
    assert_eq!(rows, vec![(7, 70)]);

    let refused = |result: Result<i64, FlightError>| match result.unwrap_err() {
      FlightError::Tonic(status) => {
        assert_eq!(status.code(), tonic::Code::PermissionDenied, "{status}");
        assert_eq!(status.message(), "write access required");
      }
      other => panic!("expected a refusal, got {other}"),
    };

    // CommandStatementUpdate.
    refused(
      client
        .execute_update("DELETE FROM test.integers WHERE id = 1".to_string(), None)
        .await,
    );

    // CommandPreparedStatementUpdate: the bind succeeds, the update does not.
    let mut prepared_update = client
      .prepare("DELETE FROM test.integers WHERE id = ?".to_string(), None)
      .await
      .unwrap();
    prepared_update.set_parameters(params(1)).unwrap();
    refused(prepared_update.execute_update().await);

    // CommandPreparedStatementUpdate sent directly, before any handle lookup.
    let cmd = CommandPreparedStatementUpdate {
      prepared_statement_handle: bytes::Bytes::from_static(b"unknown"),
    };
    let descriptor = FlightDescriptor::new_cmd(cmd.as_any().encode_to_vec());
    let put = client
      .do_put(futures::stream::iter(vec![FlightData {
        flight_descriptor: Some(descriptor),
        ..Default::default()
      }]))
      .await
      .map(|_| 0);
    refused(put);

    // CommandStatementIngest.
    let ingest = CommandStatementIngest {
      table: "ingested".to_string(),
      ..Default::default()
    };
    let batch = params(1);
    refused(
      client
        .execute_ingest(ingest, futures::stream::once(async move { Ok(batch) }))
        .await,
    );

    // An unrecognised command requires write too.
    let unknown = Any {
      type_url: "type.googleapis.com/example.Unknown".to_string(),
      value: bytes::Bytes::new(),
    };
    let descriptor = FlightDescriptor::new_cmd(unknown.encode_to_vec());
    let put = client
      .do_put(futures::stream::iter(vec![FlightData {
        flight_descriptor: Some(descriptor),
        ..Default::default()
      }]))
      .await
      .map(|_| 0);
    refused(put);

    // PATH ingest.
    let path = flight_put(channel, &reader, &["ingest", "first"])
      .await
      .unwrap_err();
    assert_eq!(path.code(), tonic::Code::PermissionDenied);
    assert_eq!(path.message(), "write access required");

    server.abort();
  }

  #[tokio::test]
  async fn do_put_passes_the_authenticated_caller_to_ingest() {
    use arrow_flight::flight_service_server::FlightServiceServer;
    use tonic::transport::server::TcpIncoming;
    use tonic::transport::{Channel, Server};

    use crate::Store;

    let store = Arc::new(CallerStore::refusing("intruder"));
    let users = Arc::new(InMemoryUserStore::new());
    let token = |name: &str, access: AccessLevel| {
      users
        .create_token(&User::new(name, access))
        .as_str()
        .to_string()
    };
    let writer = token("writer", AccessLevel::FullAccess);
    let intruder = token("intruder", AccessLevel::FullAccess);
    let reader = token("reader", AccessLevel::ReadOnly);
    let service = SagittaService::with_user_store(store.clone(), Arc::new(users.clone())).await;

    let incoming = TcpIncoming::bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let addr = incoming.local_addr().unwrap();
    let server = tokio::spawn(
      Server::builder()
        .add_service(FlightServiceServer::new(service))
        .serve_with_incoming(incoming),
    );
    let channel = Channel::from_shared(format!("http://{addr}"))
      .unwrap()
      .connect()
      .await
      .unwrap();

    // The authenticated principal reaches the store.
    flight_put(channel.clone(), &writer, &["ingest", "first"])
      .await
      .unwrap();
    let expected = |name: &str| InterceptContext {
      principal: Some(name.to_string()),
      read_only: false,
      ..InterceptContext::default()
    };
    assert_eq!(store.seen(), vec![expected("writer")]);

    // A store refusal surfaces as PermissionDenied with the store's message.
    let refused = flight_put(channel.clone(), &intruder, &["ingest", "first"])
      .await
      .unwrap_err();
    assert_eq!(refused.code(), tonic::Code::PermissionDenied);
    assert_eq!(refused.message(), "`intruder` lacks `write:ingest/first`");

    // A read-only caller is refused before ingest runs.
    let read_only = flight_put(channel.clone(), &reader, &["ingest", "first"])
      .await
      .unwrap_err();
    assert_eq!(read_only.code(), tonic::Code::PermissionDenied);
    assert_eq!(read_only.message(), "write access required");

    // An unauthenticated caller is refused before ingest runs.
    let anonymous = flight_put(channel.clone(), "not-a-token", &["ingest", "first"])
      .await
      .unwrap_err();
    assert_eq!(anonymous.code(), tonic::Code::Unauthenticated);

    assert_eq!(store.seen(), vec![expected("writer"), expected("intruder")]);

    // The server keeps serving after a refusal.
    flight_put(channel, &writer, &["ingest", "second"])
      .await
      .unwrap();
    assert!(
      store
        .contains(&DataPath::from(vec!["ingest", "second"]))
        .await
        .unwrap()
    );
    assert_eq!(store.seen().len(), 3);

    server.abort();
  }

  /// A refused `DoPut` reads nothing past the descriptor: the store refuses
  /// before any batch is decoded or ingest runs.
  #[tokio::test]
  async fn test_authorize_put_refuses_before_reading_a_batch() {
    use arrow_flight::encode::FlightDataEncoderBuilder;

    let mut store = CallerStore::refusing("nobody");
    store.refused_up_front = Some("writer");
    let store = Arc::new(store);
    let service = SagittaService::builder(store.clone()).build().await;

    let schema = Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
      "x",
      arrow_schema::DataType::Int64,
      false,
    )]));
    let batch = arrow_array::RecordBatch::try_new(
      schema.clone(),
      vec![Arc::new(arrow_array::Int64Array::from(vec![1_i64, 2, 3]))],
    )
    .unwrap();
    let flight_data: Vec<FlightData> = FlightDataEncoderBuilder::new()
      .with_schema(schema)
      .with_flight_descriptor(Some(FlightDescriptor::new_path(vec![
        "put".to_string(),
        "test".to_string(),
      ])))
      .build(futures::stream::iter([Ok(batch)]))
      .try_collect()
      .await
      .unwrap();
    assert!(flight_data.len() >= 2, "descriptor plus a batch");

    let pulled = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let counter = pulled.clone();
    let stream = futures::stream::iter(flight_data.into_iter().map(Ok)).inspect(move |_| {
      counter.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    });

    let err = service
      .do_put_inner(Box::pin(stream), &caller("writer"))
      .await
      .expect_err("refused up front");

    assert_eq!(err.code(), tonic::Code::PermissionDenied);
    assert_eq!(
      pulled.load(std::sync::atomic::Ordering::SeqCst),
      1,
      "only the descriptor message is read"
    );
    assert!(store.seen().is_empty(), "ingest never runs");
    assert!(
      !store
        .inner
        .contains(&DataPath::from(vec!["put", "test"]))
        .await
        .unwrap()
    );
  }

  /// Demo exchange store mode also refuses before reading a batch.
  #[tokio::test]
  async fn test_authorize_put_refuses_exchange_store_mode_before_reading() {
    use arrow_flight::encode::FlightDataEncoderBuilder;

    let mut store = CallerStore::refusing("nobody");
    store.refused_up_front = Some("writer");
    let store = Arc::new(store);
    let service = SagittaService::builder(store.clone())
      .build()
      .await
      .with_demo_rpcs(true);

    let schema = Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
      "x",
      arrow_schema::DataType::Int64,
      false,
    )]));
    let batch = arrow_array::RecordBatch::try_new(
      schema.clone(),
      vec![Arc::new(arrow_array::Int64Array::from(vec![1_i64]))],
    )
    .unwrap();
    let flight_data: Vec<FlightData> = FlightDataEncoderBuilder::new()
      .with_schema(schema)
      .with_flight_descriptor(Some(FlightDescriptor::new_path(vec![
        "exchange".to_string(),
        "store".to_string(),
        "put".to_string(),
        "test".to_string(),
      ])))
      .build(futures::stream::iter([Ok(batch)]))
      .try_collect()
      .await
      .unwrap();
    let pulled = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let counter = pulled.clone();
    let stream = futures::stream::iter(flight_data.into_iter().map(Ok)).inspect(move |_| {
      counter.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    });

    let err = service
      .do_exchange_inner(Box::pin(stream), &caller("writer"))
      .await
      .expect_err("refused up front");

    assert_eq!(err.code(), tonic::Code::PermissionDenied);
    assert_eq!(pulled.load(std::sync::atomic::Ordering::SeqCst), 1);
    assert!(store.seen().is_empty(), "ingest never runs");
  }

  #[tokio::test]
  async fn test_do_put_simple() {
    use crate::MemoryStore;
    use arrow_array::builder::Int64Builder;
    use arrow_flight::encode::FlightDataEncoderBuilder;
    use arrow_schema::{DataType, Field, Schema};
    use futures::StreamExt;

    let store = Arc::new(MemoryStore::new());
    let service = SagittaService::builder(store.clone()).build().await;

    // Create test schema and batch
    let schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Int64, false)]));
    let mut builder = Int64Builder::new();
    builder.append_value(1);
    builder.append_value(2);
    builder.append_value(3);

    let batch =
      arrow_array::RecordBatch::try_new(schema.clone(), vec![Arc::new(builder.finish())]).unwrap();

    // Encode as FlightData stream
    let descriptor = FlightDescriptor::new_path(vec!["put".to_string(), "test".to_string()]);

    let batch_stream = futures::stream::once(async move { Ok(batch) });
    let flight_stream = FlightDataEncoderBuilder::new()
      .with_schema(schema.clone())
      .with_flight_descriptor(Some(descriptor))
      .build(batch_stream);

    // Collect into Vec<FlightData>
    let flight_data: Vec<FlightData> = flight_stream.map(|r| r.unwrap()).collect().await;

    // Create stream and call do_put_inner
    let stream = futures::stream::iter(flight_data.into_iter().map(Ok));
    let result = service
      .do_put_inner(stream, &InterceptContext::default())
      .await
      .unwrap();

    assert!(result.app_metadata.is_empty());

    // Verify data was stored
    let path = DataPath::from(vec!["put", "test"]);
    assert!(store.contains(&path).await.unwrap());

    let info = store.get(&path).await.unwrap();
    assert_eq!(info.total_records, Some(3));
  }

  #[tokio::test]
  async fn test_do_put_then_do_get() {
    use crate::MemoryStore;
    use arrow_array::builder::Int64Builder;
    use arrow_flight::decode::FlightRecordBatchStream;
    use arrow_flight::encode::FlightDataEncoderBuilder;
    use arrow_flight::error::FlightError;
    use arrow_schema::{DataType, Field, Schema};
    use futures::{StreamExt, TryStreamExt};

    let store = Arc::new(MemoryStore::new());
    let (service, _, token) = service_with_auth(store).await;

    // Create test data
    let schema = Arc::new(Schema::new(vec![
      Field::new("id", DataType::Int64, false),
      Field::new("value", DataType::Int64, false),
    ]));
    let mut id_builder = Int64Builder::new();
    let mut value_builder = Int64Builder::new();
    for i in 0..10 {
      id_builder.append_value(i);
      value_builder.append_value(i * 100);
    }

    let batch = arrow_array::RecordBatch::try_new(
      schema.clone(),
      vec![
        Arc::new(id_builder.finish()),
        Arc::new(value_builder.finish()),
      ],
    )
    .unwrap();

    // Put data using do_put_inner
    let descriptor = FlightDescriptor::new_path(vec!["roundtrip".to_string()]);
    let batch_stream = futures::stream::once(async move { Ok(batch) });
    let flight_stream = FlightDataEncoderBuilder::new()
      .with_schema(schema.clone())
      .with_flight_descriptor(Some(descriptor))
      .build(batch_stream);

    let flight_data: Vec<FlightData> = flight_stream.map(|r| r.unwrap()).collect().await;
    let stream = futures::stream::iter(flight_data.into_iter().map(Ok));
    service
      .do_put_inner(stream, &InterceptContext::default())
      .await
      .unwrap();

    // Get data back
    let ticket = path_ticket(&["roundtrip"]);
    let response = service.do_get(token_request(ticket, &token)).await.unwrap();
    let stream = response
      .into_inner()
      .map(|r| r.map_err(|e| FlightError::Tonic(Box::new(e))));
    let decoded = FlightRecordBatchStream::new_from_flight_data(stream);
    let batches: Vec<_> = decoded.try_collect().await.unwrap();

    // Verify roundtrip
    assert_eq!(batches.len(), 1);
    assert_eq!(batches[0].num_rows(), 10);
    assert_eq!(batches[0].num_columns(), 2);
  }

  #[tokio::test]
  async fn test_do_put_empty_stream_error() {
    use crate::MemoryStore;

    let store = Arc::new(MemoryStore::new());
    let service = SagittaService::builder(store).build().await;

    // Empty stream
    let stream = futures::stream::empty();

    let result = service
      .do_put_inner(stream, &InterceptContext::default())
      .await;
    assert!(result.is_err());
    assert_eq!(result.unwrap_err().code(), tonic::Code::InvalidArgument);
  }

  #[tokio::test]
  async fn test_do_put_refuses_a_panicking_decode() {
    use crate::MemoryStore;
    use arrow_flight::encode::FlightDataEncoderBuilder;
    use arrow_flight::error::FlightError;
    use arrow_schema::{DataType, Field, Schema};
    use futures::StreamExt;

    let store = Arc::new(MemoryStore::new());
    let service = SagittaService::builder(store.clone()).build().await;

    // The descriptor arrives, then decoding the rest panics, as arrow-ipc does on some
    // malformed messages.
    let schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Int64, false)]));
    let descriptor = FlightDescriptor::new_path(vec!["put".to_string(), "panic".to_string()]);
    let batch_stream = futures::stream::empty::<Result<arrow_array::RecordBatch, FlightError>>();
    let mut flight_data: Vec<FlightData> = FlightDataEncoderBuilder::new()
      .with_schema(schema)
      .with_flight_descriptor(Some(descriptor))
      .build(batch_stream)
      .map(|r| r.unwrap())
      .collect()
      .await;
    let first = flight_data.remove(0);
    let stream = futures::stream::once(async move { Ok(first) })
      .chain(futures::stream::poll_fn(
        |_| -> std::task::Poll<Option<Result<FlightData, Status>>> {
          panic!("malformed ipc message")
        },
      ))
      .boxed();

    let result = service
      .do_put_inner(stream, &InterceptContext::default())
      .await;

    let err = result.unwrap_err();
    assert_eq!(err.code(), tonic::Code::InvalidArgument);
    assert!(err.message().contains("malformed ipc message"));
    let path = DataPath::from(vec!["put", "panic"]);
    assert!(!store.contains(&path).await.unwrap());
  }

  /// A stream that sends `descriptor` with a schema, then panics as arrow-ipc does on some
  /// malformed messages.
  fn panicking_stream(
    descriptor: FlightDescriptor,
  ) -> futures::stream::BoxStream<'static, Result<FlightData, Status>> {
    use arrow_flight::encode::FlightDataEncoderBuilder;
    use arrow_schema::{DataType, Field, Schema};
    use futures::StreamExt;

    let schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Int64, false)]));
    let batches = futures::stream::empty::<Result<arrow_array::RecordBatch, FlightError>>();
    let first = futures::executor::block_on(
      FlightDataEncoderBuilder::new()
        .with_schema(schema)
        .with_flight_descriptor(Some(descriptor))
        .build(batches)
        .next(),
    )
    .unwrap()
    .unwrap();
    futures::stream::once(async move { Ok(first) })
      .chain(futures::stream::poll_fn(
        |_| -> std::task::Poll<Option<Result<FlightData, Status>>> {
          panic!("malformed ipc message")
        },
      ))
      .boxed()
  }

  #[tokio::test]
  async fn test_do_exchange_refuses_a_panicking_decode_in_both_modes() {
    use crate::MemoryStore;

    let store = Arc::new(MemoryStore::new());
    let service = SagittaService::builder(store.clone()).build().await;
    for segments in [
      vec!["exchange", "echo"],
      vec!["exchange", "store", "x", "panic"],
    ] {
      let descriptor = FlightDescriptor::new_path(segments.iter().map(|s| s.to_string()).collect());
      let err = service
        .do_exchange_inner(panicking_stream(descriptor), &InterceptContext::default())
        .await
        .unwrap_err();
      assert_eq!(err.code(), tonic::Code::InvalidArgument, "{segments:?}");
      assert!(err.message().contains("malformed ipc message"), "{err}");
    }
    assert!(
      !store
        .contains(&DataPath::from(vec!["x", "panic"]))
        .await
        .unwrap()
    );
  }

  /// Prepared inserts over a real Flight SQL client apply every parameter row,
  /// whether bound first (as arrow-rs does) or streamed with the update (as
  /// JDBC, ADBC and the JS client do), and interleaved query bindings each
  /// return their own rows.
  #[tokio::test]
  async fn prepared_statements_bind_per_execution_over_a_real_client() {
    use arrow_array::{Int64Array, RecordBatch};
    use arrow_flight::flight_service_server::FlightServiceServer;
    use arrow_flight::sql::client::FlightSqlServiceClient;
    use arrow_flight::sql::{CommandPreparedStatementUpdate, ProstMessageExt};
    use arrow_schema::{DataType, Field, Schema};
    use tonic::transport::server::TcpIncoming;
    use tonic::transport::{Channel, Server};

    let users = InMemoryUserStore::new();
    let writer = users
      .create_token(&User::new("writer", AccessLevel::FullAccess))
      .as_str()
      .to_string();
    let service = SagittaService::with_user_store(
      Arc::new(crate::MemoryStore::with_test_fixtures()),
      Arc::new(users),
    )
    .await;
    let incoming = TcpIncoming::bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let addr = incoming.local_addr().unwrap();
    let server = tokio::spawn(
      Server::builder()
        .add_service(FlightServiceServer::new(service))
        .serve_with_incoming(incoming),
    );
    let channel = Channel::from_shared(format!("http://{addr}"))
      .unwrap()
      .connect()
      .await
      .unwrap();
    let mut client = FlightSqlServiceClient::new(channel);
    client.set_token(writer);

    let rows = |ids: &[i64], values: &[i64]| {
      let schema = Arc::new(Schema::new(vec![
        Field::new("$1", DataType::Int64, false),
        Field::new("$2", DataType::Int64, false),
      ]));
      RecordBatch::try_new(
        schema,
        vec![
          Arc::new(Int64Array::from(ids.to_vec())),
          Arc::new(Int64Array::from(values.to_vec())),
        ],
      )
      .unwrap()
    };
    let one = |id: i64| {
      let schema = Arc::new(Schema::new(vec![Field::new("$1", DataType::Int64, false)]));
      RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(vec![id]))]).unwrap()
    };

    let mut insert = client
      .prepare(
        "INSERT INTO test.integers (id, value) VALUES (?, ?)".to_string(),
        None,
      )
      .await
      .unwrap();
    assert_eq!(insert.parameter_schema().unwrap().fields().len(), 2);

    // arrow-rs binds, then runs the update on the handle the bind returned.
    insert.set_parameters(rows(&[1000], &[1])).unwrap();
    assert_eq!(insert.execute_update().await.unwrap(), 1);
    insert.set_parameters(rows(&[1001], &[2])).unwrap();
    assert_eq!(insert.execute_update().await.unwrap(), 1);

    // Rows streamed with the update itself, across two batches.
    let create = client
      .do_action(arrow_flight::Action {
        r#type: "CreatePreparedStatement".to_string(),
        body: ActionCreatePreparedStatementRequest {
          query: "INSERT INTO test.integers (id, value) VALUES (?, ?)".to_string(),
          transaction_id: None,
        }
        .as_any()
        .encode_to_vec()
        .into(),
      })
      .await
      .unwrap()
      .try_collect::<Vec<_>>()
      .await
      .unwrap();
    let created: arrow_flight::sql::ActionCreatePreparedStatementResult =
      Any::decode(create[0].body.as_ref())
        .unwrap()
        .unpack()
        .unwrap()
        .unwrap();
    let cmd = CommandPreparedStatementUpdate {
      prepared_statement_handle: created.prepared_statement_handle,
    };
    let descriptor = FlightDescriptor::new_cmd(cmd.as_any().encode_to_vec());
    let flight_data: Vec<FlightData> = FlightDataEncoderBuilder::new()
      .with_flight_descriptor(Some(descriptor))
      .build(futures::stream::iter(vec![
        Ok(rows(&[1002, 1003], &[3, 4])),
        Ok(rows(&[1004], &[5])),
      ]))
      .try_collect()
      .await
      .unwrap();
    let put = client
      .do_put(futures::stream::iter(flight_data))
      .await
      .unwrap()
      .message()
      .await
      .unwrap()
      .unwrap();
    let result = DoPutUpdateResult::decode(put.app_metadata.as_ref()).unwrap();
    assert_eq!(result.record_count, 3);

    // Every row landed with its own values.
    let mut select = client
      .prepare(
        "SELECT id, value FROM test.integers WHERE id >= ? ORDER BY id".to_string(),
        None,
      )
      .await
      .unwrap();
    select.set_parameters(one(1000)).unwrap();
    let info = select.execute().await.unwrap();
    let batches: Vec<_> = client
      .do_get(info.endpoint[0].ticket.clone().unwrap())
      .await
      .unwrap()
      .try_collect()
      .await
      .unwrap();
    let pairs: Vec<(i64, i64)> = batches
      .iter()
      .flat_map(|batch| {
        let ids = batch
          .column(0)
          .as_any()
          .downcast_ref::<Int64Array>()
          .unwrap();
        let values = batch
          .column(1)
          .as_any()
          .downcast_ref::<Int64Array>()
          .unwrap();
        ids
          .values()
          .iter()
          .copied()
          .zip(values.values().iter().copied())
          .collect::<Vec<_>>()
      })
      .collect();
    assert_eq!(
      pairs,
      vec![(1000, 1), (1001, 2), (1002, 3), (1003, 4), (1004, 5)]
    );

    // Two bindings executed before either is fetched each return their own rows.
    let mut by_id = client
      .prepare(
        "SELECT id FROM test.integers WHERE id = ?".to_string(),
        None,
      )
      .await
      .unwrap();
    by_id.set_parameters(one(1)).unwrap();
    let first = by_id.execute().await.unwrap();
    by_id.set_parameters(one(2)).unwrap();
    let second = by_id.execute().await.unwrap();
    for (info, expected) in [(second, 2), (first, 1)] {
      let batches: Vec<_> = client
        .do_get(info.endpoint[0].ticket.clone().unwrap())
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
      let ids = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
      assert_eq!(ids.values().to_vec(), vec![expected]);
    }

    // Closing with the handle a bind returned closes the statement.
    by_id.close().await.unwrap();
    insert.close().await.unwrap();

    server.abort();
  }

  #[tokio::test]
  async fn test_prepared_update_refuses_a_malformed_parameter_stream() {
    use crate::MemoryStore;
    use arrow_flight::sql::{CommandPreparedStatementUpdate, ProstMessageExt};

    let service = SagittaService::builder(Arc::new(MemoryStore::with_test_fixtures()))
      .build()
      .await;
    let prepared = service
      .sql_engine
      .create_prepared_statement(&ActionCreatePreparedStatementRequest {
        query: "DELETE FROM test.integers WHERE id = ?".to_string(),
        transaction_id: None,
      })
      .await
      .unwrap();
    let command = CommandPreparedStatementUpdate {
      prepared_statement_handle: prepared.handle,
    };
    let descriptor = FlightDescriptor::new_cmd(command.as_any().encode_to_vec());
    let err = service
      .do_put_inner(panicking_stream(descriptor), &InterceptContext::default())
      .await
      .unwrap_err();
    assert_eq!(err.code(), tonic::Code::InvalidArgument);
    assert!(
      err.message().contains("failed to decode parameter data"),
      "{err}"
    );

    // Nothing ran: every fixture row is still there.
    let count = service
      .sql_engine
      .session_ctx()
      .sql("SELECT * FROM test.integers")
      .await
      .unwrap()
      .count()
      .await
      .unwrap();
    assert_eq!(count, 100);
  }

  #[tokio::test]
  async fn test_prepared_statement_parameters_refuse_a_panicking_decode() {
    use crate::MemoryStore;
    use arrow_flight::sql::ProstMessageExt;

    let service = SagittaService::builder(Arc::new(MemoryStore::new()))
      .build()
      .await;
    let prepared = service
      .sql_engine
      .create_prepared_statement(&ActionCreatePreparedStatementRequest {
        query: "SELECT 1".to_string(),
        transaction_id: None,
      })
      .await
      .unwrap();
    let command = CommandPreparedStatementQuery {
      prepared_statement_handle: prepared.handle,
    };
    let descriptor = FlightDescriptor::new_cmd(command.as_any().encode_to_vec());
    let err = service
      .do_put_inner(panicking_stream(descriptor), &InterceptContext::default())
      .await
      .unwrap_err();
    assert_eq!(err.code(), tonic::Code::InvalidArgument);
    assert!(
      err
        .message()
        .contains("failed to decode parameter data: malformed ipc message"),
      "{err}"
    );
  }

  /// The gRPC-framed `FlightData` messages of a fuzz seed.
  fn grpc_frames(mut body: &[u8]) -> Vec<FlightData> {
    let mut messages = Vec::new();
    while body.len() >= 5 {
      let length = u32::from_be_bytes(body[1..5].try_into().unwrap()) as usize;
      let Some(frame) = body.get(5..5 + length) else {
        break;
      };
      messages.push(FlightData::decode(frame).unwrap());
      body = &body[5 + length..];
    }
    messages
  }

  /// Every checked-in put seed is stored whole or refused as the client's fault, and never panics.
  #[tokio::test]
  async fn test_put_seeds_are_stored_whole_or_refused() {
    use crate::{MemoryStore, Store};

    let seeds = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../fuzz/seeds");
    let mut names = Vec::new();
    for entry in std::fs::read_dir(seeds.join("do_put_ingest")).unwrap() {
      let entry = entry.unwrap();
      let name = entry.file_name().into_string().unwrap();
      let messages = grpc_frames(&std::fs::read(entry.path()).unwrap());
      let descriptor = messages[0].flight_descriptor.clone().unwrap();
      let store = Arc::new(MemoryStore::new());
      let service = SagittaService::builder(store.clone()).build().await;
      let stream = futures::stream::iter(messages.clone().into_iter().map(Ok)).boxed();
      let result = service
        .do_put_inner(stream, &InterceptContext::default())
        .await;
      match result {
        Ok(_) => {
          let sent = futures::stream::iter(messages.into_iter().map(Ok));
          let mut decoder = FlightRecordBatchStream::new_from_flight_data(sent);
          let mut rows = 0;
          while let Some(batch) = decoder.try_next().await.unwrap() {
            rows += batch.num_rows();
          }
          let stored = store.get(&DataPath::new(descriptor.path)).await.unwrap();
          assert_eq!(stored.total_records, Some(rows as u64), "{name}");
          let schema = decoder.schema().unwrap();
          assert_eq!(stored.schema.fields(), schema.fields(), "{name}");
        }
        Err(status) => assert_eq!(status.code(), tonic::Code::InvalidArgument, "{name}"),
      }
      names.push(name);
    }
    for name in ["malformed_buffer_offset_overflow", "misaligned_buffer"] {
      assert!(names.iter().any(|n| n == name), "seed {name} is missing");
    }
  }

  #[tokio::test]
  async fn test_do_put_refuses_an_oversized_decompressed_length() {
    use crate::MemoryStore;

    let store = Arc::new(MemoryStore::new());
    let service = SagittaService::builder(store.clone()).build().await;
    let seed = include_bytes!("../../../fuzz/seeds/do_put_ingest/compressed_length_overflow");
    let stream = futures::stream::iter(grpc_frames(seed).into_iter().map(Ok)).boxed();

    let err = service
      .do_put_inner(stream, &InterceptContext::default())
      .await
      .unwrap_err();

    assert_eq!(err.code(), tonic::Code::InvalidArgument);
    assert!(err.message().contains("decompressed bytes"), "{err}");
  }

  #[tokio::test]
  async fn test_do_put_refuses_a_stream_over_its_decoded_budget() {
    use crate::MemoryStore;
    use arrow_array::{Int64Array, RecordBatch};
    use arrow_flight::encode::FlightDataEncoderBuilder;
    use arrow_schema::{DataType, Field, Schema};

    let store = Arc::new(MemoryStore::new());
    let service = SagittaService::builder(store.clone())
      .build()
      .await
      .with_ipc_limits(crate::IpcLimits {
        max_decoded_stream_bytes: 64 * 1024,
        ..crate::IpcLimits::default()
      });
    // Each batch decodes to 8 KiB, so the budget runs out partway through the stream.
    let schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Int64, false)]));
    let batches: Vec<Result<RecordBatch, arrow_flight::error::FlightError>> = (0..32)
      .map(|_| {
        Ok(
          RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Int64Array::from_iter_values(0..1024))],
          )
          .unwrap(),
        )
      })
      .collect();
    let descriptor = FlightDescriptor::new_path(vec!["put".to_string(), "budget".to_string()]);
    let messages: Vec<FlightData> = FlightDataEncoderBuilder::new()
      .with_schema(schema)
      .with_flight_descriptor(Some(descriptor))
      .build(futures::stream::iter(batches))
      .map(|r| r.unwrap())
      .collect()
      .await;
    let stream = futures::stream::iter(messages.into_iter().map(Ok)).boxed();

    let err = service
      .do_put_inner(stream, &InterceptContext::default())
      .await
      .unwrap_err();

    assert_eq!(err.code(), tonic::Code::InvalidArgument);
    assert!(
      err
        .message()
        .contains("ipc stream decodes to over 65536 bytes"),
      "{err}"
    );
    assert!(
      !store
        .contains(&DataPath::from(vec!["put", "budget"]))
        .await
        .unwrap()
    );
  }

  #[tokio::test]
  async fn test_prepared_statement_parameters_refuse_an_oversized_decompressed_length() {
    use crate::MemoryStore;
    use arrow_flight::sql::ProstMessageExt;

    let service = SagittaService::builder(Arc::new(MemoryStore::new()))
      .build()
      .await;
    let prepared = service
      .sql_engine
      .create_prepared_statement(&ActionCreatePreparedStatementRequest {
        query: "SELECT 1".to_string(),
        transaction_id: None,
      })
      .await
      .unwrap();
    let seed = include_bytes!("../../../fuzz/seeds/do_put_ingest/compressed_length_overflow");
    let mut messages = grpc_frames(seed);
    let command = CommandPreparedStatementQuery {
      prepared_statement_handle: prepared.handle,
    };
    messages[0].flight_descriptor =
      Some(FlightDescriptor::new_cmd(command.as_any().encode_to_vec()));
    let stream = futures::stream::iter(messages.into_iter().map(Ok)).boxed();

    let err = service
      .do_put_inner(stream, &InterceptContext::default())
      .await
      .unwrap_err();

    assert_eq!(err.code(), tonic::Code::InvalidArgument);
    assert!(err.message().contains("decompressed bytes"), "{err}");
  }

  #[tokio::test]
  async fn test_fuzz_seeds_reach_the_exchange_and_parameter_decoders() {
    use crate::MemoryStore;
    use arrow_flight::sql::ProstMessageExt;

    let store = Arc::new(MemoryStore::new());
    let service = SagittaService::builder(store.clone()).build().await;
    let echo = grpc_frames(include_bytes!("../../../fuzz/seeds/do_exchange/echo"));
    let echoed = service
      .do_exchange_inner(
        futures::stream::iter(echo.into_iter().map(Ok)),
        &InterceptContext::default(),
      )
      .await
      .unwrap();
    assert!(!echoed.is_empty());
    let stored = grpc_frames(include_bytes!("../../../fuzz/seeds/do_exchange/store"));
    service
      .do_exchange_inner(
        futures::stream::iter(stored.into_iter().map(Ok)),
        &InterceptContext::default(),
      )
      .await
      .unwrap();
    assert!(
      store
        .contains(&DataPath::from(vec!["fuzz", "table"]))
        .await
        .unwrap()
    );

    // The parameter target rewrites each input's descriptor to a prepared statement, as here.
    let prepared = service
      .sql_engine
      .create_prepared_statement(&ActionCreatePreparedStatementRequest {
        query: "SELECT $1".to_string(),
        transaction_id: None,
      })
      .await
      .unwrap();
    let mut messages = grpc_frames(include_bytes!(
      "../../../fuzz/seeds/do_put_parameters/simple"
    ));
    let command = CommandPreparedStatementQuery {
      prepared_statement_handle: prepared.handle,
    };
    messages[0].flight_descriptor =
      Some(FlightDescriptor::new_cmd(command.as_any().encode_to_vec()));
    // The seed decodes to three rows, which a prepared query refuses only once
    // they are decoded.
    let err = service
      .do_put_inner(
        futures::stream::iter(messages.into_iter().map(Ok)).boxed(),
        &InterceptContext::default(),
      )
      .await
      .unwrap_err();
    assert_eq!(err.code(), tonic::Code::InvalidArgument);
    assert!(err.message().contains("one parameter row"), "{err}");
  }

  #[test]
  fn grpc_frames_stops_at_a_truncated_frame() {
    let seed = include_bytes!("../../../fuzz/seeds/do_put_ingest/compressed_length_overflow");
    assert!(grpc_frames(&seed[..seed.len() - 1]).len() < grpc_frames(seed).len());
  }

  #[tokio::test]
  async fn test_do_put_ingests_a_compressed_batch() {
    use crate::MemoryStore;
    use arrow_array::Int64Array;
    use arrow_flight::encode::FlightDataEncoderBuilder;
    use arrow_ipc::CompressionType;
    use arrow_schema::{DataType, Field, Schema};

    let store = Arc::new(MemoryStore::new());
    let service = SagittaService::builder(store.clone()).build().await;
    let schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Int64, false)]));
    let batch = arrow_array::RecordBatch::try_new(
      schema.clone(),
      vec![Arc::new(Int64Array::from_iter_values(0..1024))],
    )
    .unwrap();
    let descriptor = FlightDescriptor::new_path(vec!["put".to_string(), "lz4".to_string()]);
    let options = IpcWriteOptions::default()
      .try_with_compression(Some(CompressionType::LZ4_FRAME))
      .unwrap();
    let flight_data: Vec<FlightData> = FlightDataEncoderBuilder::new()
      .with_options(options)
      .with_schema(schema)
      .with_flight_descriptor(Some(descriptor))
      .build(futures::stream::iter([Ok(batch)]))
      .try_collect()
      .await
      .unwrap();
    let stream = futures::stream::iter(flight_data.into_iter().map(Ok)).boxed();

    service
      .do_put_inner(stream, &InterceptContext::default())
      .await
      .unwrap();

    let path = DataPath::from(vec!["put", "lz4"]);
    assert!(store.contains(&path).await.unwrap());
  }

  #[tokio::test]
  async fn test_do_put_schema_only_stream_error() {
    use crate::MemoryStore;
    use arrow_flight::encode::FlightDataEncoderBuilder;
    use arrow_flight::error::FlightError;
    use arrow_schema::{DataType, Field, Schema};
    use futures::StreamExt;

    let store = Arc::new(MemoryStore::new());
    let service = SagittaService::builder(store.clone()).build().await;

    // Schema but zero record batches: the shape a mis-framed client produces.
    let schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Int64, false)]));
    let descriptor = FlightDescriptor::new_path(vec!["put".to_string(), "empty".to_string()]);
    let batch_stream = futures::stream::empty::<Result<arrow_array::RecordBatch, FlightError>>();
    let flight_stream = FlightDataEncoderBuilder::new()
      .with_schema(schema)
      .with_flight_descriptor(Some(descriptor))
      .build(batch_stream);

    let flight_data: Vec<FlightData> = flight_stream.map(|r| r.unwrap()).collect().await;
    let stream = futures::stream::iter(flight_data.into_iter().map(Ok));

    let result = service
      .do_put_inner(stream, &InterceptContext::default())
      .await;

    let err = result.unwrap_err();
    assert_eq!(err.code(), tonic::Code::InvalidArgument);
    assert!(err.message().contains("no record batches"));

    // Nothing was ingested: the store never saw the path.
    let path = DataPath::from(vec!["put", "empty"]);
    assert!(!store.contains(&path).await.unwrap());
  }

  #[tokio::test]
  async fn test_do_put_no_descriptor_error() {
    use crate::MemoryStore;
    use arrow_array::builder::Int64Builder;
    use arrow_flight::encode::FlightDataEncoderBuilder;
    use arrow_schema::{DataType, Field, Schema};
    use futures::StreamExt;

    let store = Arc::new(MemoryStore::new());
    let service = SagittaService::builder(store).build().await;

    // Create data WITHOUT descriptor
    let schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Int64, false)]));
    let mut builder = Int64Builder::new();
    builder.append_value(1);

    let batch =
      arrow_array::RecordBatch::try_new(schema.clone(), vec![Arc::new(builder.finish())]).unwrap();

    // Encode WITHOUT descriptor
    let batch_stream = futures::stream::once(async { Ok(batch) });
    let flight_stream = FlightDataEncoderBuilder::new()
      .with_schema(schema)
      .build(batch_stream);

    let flight_data: Vec<FlightData> = flight_stream.map(|r| r.unwrap()).collect().await;
    let stream = futures::stream::iter(flight_data.into_iter().map(Ok));

    let result = service
      .do_put_inner(stream, &InterceptContext::default())
      .await;
    assert!(result.is_err());
    assert_eq!(result.unwrap_err().code(), tonic::Code::InvalidArgument);
  }

  #[tokio::test]
  async fn test_list_actions_returns_all_actions() {
    use crate::MemoryStore;
    use futures::StreamExt;

    let (service, _, token) = service_with_auth(Arc::new(MemoryStore::new())).await;
    let service = service.with_demo_rpcs(true);

    let response = service
      .list_actions(token_request(Empty {}, &token))
      .await
      .unwrap();
    let actions: Vec<ActionType> = response
      .into_inner()
      .collect::<Vec<_>>()
      .await
      .into_iter()
      .map(|r| r.unwrap())
      .collect();

    assert_eq!(actions.len(), 10);

    let types: Vec<&str> = actions.iter().map(|a| a.r#type.as_str()).collect();
    assert!(types.contains(&"healthcheck"));
    assert!(types.contains(&"echo"));
    assert!(types.contains(&"error"));
    assert!(types.contains(&"CreatePreparedStatement"));
    assert!(types.contains(&"ClosePreparedStatement"));
    for refused in [
      "BeginTransaction",
      "EndTransaction",
      "BeginSavepoint",
      "EndSavepoint",
    ] {
      assert!(!types.contains(&refused), "{refused}");
    }
    for served in [
      "CancelFlightInfo",
      "RenewFlightEndpoint",
      "SetSessionOptions",
      "GetSessionOptions",
      "CloseSession",
    ] {
      assert!(types.contains(&served), "{served}");
    }
  }

  #[tokio::test]
  async fn test_list_actions_refuses_anonymous_and_bad_token() {
    let (service, _, _) = service_with_auth(Arc::new(crate::MemoryStore::new())).await;

    let anonymous = service
      .list_actions(Request::new(Empty {}))
      .await
      .err()
      .unwrap();
    assert_eq!(anonymous.code(), tonic::Code::Unauthenticated);

    let bad = service
      .list_actions(token_request(Empty {}, &crate::AuthToken::new("bad")))
      .await
      .err()
      .unwrap();
    assert_eq!(bad.code(), tonic::Code::Unauthenticated);
  }

  /// Call `rpc` (a Flight RPC, or otherwise a DoAction type) over `client`
  /// with `authorization` set to `auth`, draining any response stream.
  async fn call_rpc(
    mut client: arrow_flight::flight_service_client::FlightServiceClient<tonic::transport::Channel>,
    rpc: &str,
    auth: Option<&str>,
    admin_password: &str,
  ) -> Result<(), Status> {
    fn with_auth<T>(inner: T, auth: Option<&str>) -> Request<T> {
      let mut request = Request::new(inner);
      if let Some(auth) = auth {
        request
          .metadata_mut()
          .insert("authorization", auth.parse().unwrap());
      }
      request
    }

    let descriptor =
      || FlightDescriptor::new_path(vec!["test".to_string(), "integers".to_string()]);
    let data = || futures::stream::iter(vec![FlightData::default()]);
    match rpc {
      "Handshake" => {
        let request = HandshakeRequest {
          protocol_version: 0,
          payload: encode_basic_auth("admin", admin_password),
        };
        let stream = futures::stream::iter(vec![request]);
        let _: Vec<_> = client
          .handshake(with_auth(stream, auth))
          .await?
          .into_inner()
          .try_collect()
          .await?;
      }
      "ListFlights" => {
        let _: Vec<_> = client
          .list_flights(with_auth(Criteria::default(), auth))
          .await?
          .into_inner()
          .try_collect()
          .await?;
      }
      "GetFlightInfo" => {
        client
          .get_flight_info(with_auth(descriptor(), auth))
          .await?;
      }
      "PollFlightInfo" => {
        client
          .poll_flight_info(with_auth(descriptor(), auth))
          .await?;
      }
      "GetSchema" => {
        client.get_schema(with_auth(descriptor(), auth)).await?;
      }
      "DoGet" => {
        let _: Vec<_> = client
          .do_get(with_auth(path_ticket(&["test", "integers"]), auth))
          .await?
          .into_inner()
          .try_collect()
          .await?;
      }
      "DoPut" => {
        let _: Vec<_> = client
          .do_put(with_auth(data(), auth))
          .await?
          .into_inner()
          .try_collect()
          .await?;
      }
      "DoExchange" => {
        let _: Vec<_> = client
          .do_exchange(with_auth(data(), auth))
          .await?
          .into_inner()
          .try_collect()
          .await?;
      }
      "ListActions" => {
        let _: Vec<_> = client
          .list_actions(with_auth(Empty {}, auth))
          .await?
          .into_inner()
          .try_collect()
          .await?;
      }
      action => {
        let action = Action {
          r#type: action.to_string(),
          body: bytes::Bytes::new(),
        };
        let _: Vec<_> = client
          .do_action(with_auth(action, auth))
          .await?
          .into_inner()
          .try_collect()
          .await?;
      }
    }
    Ok(())
  }

  /// Every RPC, every built-in action and a custom action refuse a caller with
  /// no `authorization` header and one with a bad token, except the anonymous
  /// allowlist: Handshake and the `healthcheck` action.
  #[tokio::test]
  async fn test_every_rpc_and_action_requires_authentication_over_the_wire() {
    use arrow_flight::flight_service_client::FlightServiceClient;
    use arrow_flight::flight_service_server::FlightServiceServer;
    use tonic::transport::server::TcpIncoming;
    use tonic::transport::{Channel, Server};

    struct Probe;

    #[tonic::async_trait]
    impl CustomAction for Probe {
      fn action_type(&self) -> &str {
        "probe"
      }
      fn description(&self) -> &str {
        "custom action under test"
      }
      async fn execute_with_context(
        &self,
        _ctx: &InterceptContext,
        _body: bytes::Bytes,
      ) -> Result<Vec<bytes::Bytes>, Status> {
        Ok(vec![bytes::Bytes::from_static(b"ran")])
      }
    }

    let (service, _, token, password) =
      service_with_admin(Arc::new(crate::MemoryStore::with_test_fixtures())).await;
    let service = service
      .register_action(Arc::new(Probe))
      .with_demo_rpcs(true);
    let incoming = TcpIncoming::bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let addr = incoming.local_addr().unwrap();
    let server = tokio::spawn(
      Server::builder()
        .add_service(FlightServiceServer::new(service))
        .serve_with_incoming(incoming),
    );
    let channel = Channel::from_shared(format!("http://{addr}"))
      .unwrap()
      .connect()
      .await
      .unwrap();
    let client = FlightServiceClient::new(channel);

    // The actions ListActions advertises, so a new built-in is covered too.
    let valid = format!("Bearer {token}");
    let mut advertised: Vec<String> = client
      .clone()
      .list_actions(token_request(Empty {}, &token))
      .await
      .unwrap()
      .into_inner()
      .map_ok(|action| action.r#type)
      .try_collect()
      .await
      .unwrap();
    assert!(advertised.iter().any(|a| a == "probe"));
    assert_eq!(advertised.len(), 11);

    let mut rpcs: Vec<String> = [
      "Handshake",
      "ListFlights",
      "GetFlightInfo",
      "PollFlightInfo",
      "GetSchema",
      "DoGet",
      "DoPut",
      "DoExchange",
      "ListActions",
    ]
    .iter()
    .map(|s| s.to_string())
    .collect();
    rpcs.append(&mut advertised);
    // Refused, so not advertised, but still behind authentication.
    rpcs.extend(
      [
        "BeginTransaction",
        "EndTransaction",
        "BeginSavepoint",
        "EndSavepoint",
      ]
      .map(String::from),
    );
    let anonymous_allowed = ["Handshake", "healthcheck"];

    for rpc in &rpcs {
      for auth in [None, Some("Bearer not-a-valid-token")] {
        let result = call_rpc(client.clone(), rpc, auth, &password).await;
        if anonymous_allowed.contains(&rpc.as_str()) {
          assert!(result.is_ok(), "{rpc} with {auth:?}: {result:?}");
        } else {
          let status = result.expect_err(&format!("{rpc} with {auth:?} was accepted"));
          assert_eq!(
            status.code(),
            tonic::Code::Unauthenticated,
            "{rpc} with {auth:?}: {status:?}"
          );
        }
      }
    }

    // A valid token passes authentication, so the refusals above are about the caller.
    call_rpc(client.clone(), "ListActions", Some(&valid), &password)
      .await
      .unwrap();
    call_rpc(client, "probe", Some(&valid), &password)
      .await
      .unwrap();

    server.abort();
  }

  #[tokio::test]
  async fn test_do_action_healthcheck() {
    use crate::MemoryStore;
    use futures::StreamExt;

    let store = Arc::new(MemoryStore::new());
    let service = SagittaService::builder(store).build().await;

    let action = Action {
      r#type: "healthcheck".to_string(),
      body: bytes::Bytes::new(),
    };

    let response = service.do_action(Request::new(action)).await.unwrap();
    let results: Vec<arrow_flight::Result> = response
      .into_inner()
      .collect::<Vec<_>>()
      .await
      .into_iter()
      .map(|r| r.unwrap())
      .collect();

    assert_eq!(results.len(), 1);
    assert_eq!(results[0].body.as_ref(), b"{\"status\": \"ok\"}");
  }

  #[tokio::test]
  async fn test_do_action_echo() {
    use crate::MemoryStore;
    use futures::StreamExt;

    let store = Arc::new(MemoryStore::new());
    let (service, _, token) = service_with_auth(store).await;
    let service = service.with_demo_rpcs(true);

    let body = bytes::Bytes::from("hello world");

    let response = service
      .do_action(token_request(
        Action {
          r#type: "echo".to_string(),
          body: body.clone(),
        },
        &token,
      ))
      .await
      .unwrap();
    let results: Vec<arrow_flight::Result> = response
      .into_inner()
      .collect::<Vec<_>>()
      .await
      .into_iter()
      .map(|r| r.unwrap())
      .collect();

    assert_eq!(results.len(), 1);
    assert_eq!(results[0].body, body);
  }

  #[tokio::test]
  async fn test_do_action_error() {
    use crate::MemoryStore;

    let store = Arc::new(MemoryStore::new());
    let (service, _, token) = service_with_auth(store).await;
    let service = service.with_demo_rpcs(true);

    let result = service
      .do_action(token_request(
        Action {
          r#type: "error".to_string(),
          body: bytes::Bytes::new(),
        },
        &token,
      ))
      .await;
    match result {
      Ok(_) => panic!("expected error"),
      Err(status) => assert_eq!(status.code(), tonic::Code::Internal),
    }
  }

  /// A custom action that answers nothing, under the name it holds.
  struct NamedAction(&'static str);

  #[tonic::async_trait]
  impl CustomAction for NamedAction {
    fn action_type(&self) -> &str {
      self.0
    }

    fn description(&self) -> &str {
      "does nothing"
    }
  }

  #[tokio::test]
  async fn test_actions_sagitta_does_not_serve_are_unimplemented() {
    let store: Arc<dyn crate::Store> = Arc::new(crate::MemoryStore::new());
    let (service, _, token) = service_with_auth(store).await;
    for name in ["echo", "error", "nonsense"] {
      let action = Action {
        r#type: name.to_string(),
        body: bytes::Bytes::new(),
      };
      let refused = service.do_action(token_request(action, &token)).await;
      assert_eq!(refusal(refused).0, tonic::Code::Unimplemented, "{name}");
    }
  }

  #[test]
  fn test_an_action_name_is_registered_once_and_never_a_built_in() {
    let refused = |name: &'static str| {
      let mut actions: Vec<Arc<dyn CustomAction>> = vec![Arc::new(NamedAction("mine"))];
      let add = std::panic::AssertUnwindSafe(|| {
        add_action(&mut actions, Arc::new(NamedAction(name)));
      });
      std::panic::catch_unwind(add).is_err()
    };
    for name in BUILT_IN_ACTIONS {
      assert!(refused(name), "{name}");
    }
    assert!(refused("mine"));
    assert!(!refused("yours"));
  }

  #[tokio::test]
  async fn test_an_action_body_that_does_not_fit_is_the_callers_fault() {
    use arrow_flight::sql::CommandGetCatalogs;

    let store: Arc<dyn crate::Store> = Arc::new(crate::MemoryStore::new());
    let (service, _, token) = service_with_auth(store).await;
    let other = CommandGetCatalogs {}.as_any().encode_to_vec();
    for name in ["CreatePreparedStatement", "ClosePreparedStatement"] {
      for body in [b"not an any".to_vec(), other.clone()] {
        let action = Action {
          r#type: name.to_string(),
          body: body.into(),
        };
        let refused = service.do_action(token_request(action, &token)).await;
        let (code, message) = refusal(refused);
        assert_eq!(code, tonic::Code::InvalidArgument);
        assert!(message.contains(name), "{message}");
      }
    }
  }

  /// A request as `token`'s caller, with `cookie` when it has one.
  fn session_request<T>(inner: T, token: &crate::AuthToken, cookie: Option<&str>) -> Request<T> {
    let mut request = token_request(inner, token);
    if let Some(cookie) = cookie {
      let cookie = cookie.parse().unwrap();
      request.metadata_mut().insert("cookie", cookie);
    }
    request
  }

  /// The result of the action `name` with the body `body`, and the cookie the server sets.
  async fn session_action<M: Message + Default>(
    service: &SagittaService,
    name: &str,
    body: Vec<u8>,
    token: &crate::AuthToken,
    cookie: Option<&str>,
  ) -> Result<(M, Option<String>), Status> {
    let action = Action {
      r#type: name.to_string(),
      body: body.into(),
    };
    let response = service
      .do_action(session_request(action, token, cookie))
      .await?;
    let set_cookie = response.metadata().get("set-cookie");
    let set_cookie = set_cookie.map(|cookie| cookie.to_str().unwrap().to_string());
    let results: Vec<arrow_flight::Result> = response.into_inner().try_collect().await?;
    assert_eq!(results.len(), 1);
    Ok((M::decode(results[0].body.as_ref()).unwrap(), set_cookie))
  }

  fn string_option(value: &str) -> SessionOptionValue {
    SessionOptionValue {
      option_value: Some(OptionValue::String(value.to_string())),
    }
  }

  /// Set session options, returning the error value of each one refused and the cookie.
  async fn set_options(
    service: &SagittaService,
    options: &[(&str, SessionOptionValue)],
    token: &crate::AuthToken,
    cookie: Option<&str>,
  ) -> (HashMap<String, i32>, Option<String>) {
    let options = options.iter().cloned();
    let request = SetSessionOptionsRequest {
      session_options: options.map(|(name, v)| (name.to_string(), v)).collect(),
    };
    let body = request.encode_to_vec();
    let (result, cookie): (SetSessionOptionsResult, _) =
      session_action(service, "SetSessionOptions", body, token, cookie)
        .await
        .unwrap();
    let errors = result.errors.into_iter();
    (errors.map(|(name, e)| (name, e.value)).collect(), cookie)
  }

  /// The session's options, by name.
  async fn get_options(
    service: &SagittaService,
    token: &crate::AuthToken,
    cookie: Option<&str>,
  ) -> Vec<(String, SessionOptionValue)> {
    let (result, _): (GetSessionOptionsResult, _) =
      session_action(service, "GetSessionOptions", Vec::new(), token, cookie)
        .await
        .unwrap();
    let mut options: Vec<_> = result.session_options.into_iter().collect();
    options.sort_by(|a, b| a.0.cmp(&b.0));
    options
  }

  /// A service whose tables `t` in the default schema, `metrics` and `other` hold 1, 2 and 3.
  async fn service_with_schemas() -> (SagittaService, Arc<dyn crate::Store>, crate::AuthToken) {
    let store: Arc<dyn crate::Store> = Arc::new(crate::MemoryStore::new());
    for (path, value) in [
      (vec!["t"], 1),
      (vec!["metrics", "t"], 2),
      (vec!["other", "t"], 3),
    ] {
      let schema = Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
        "id",
        arrow_schema::DataType::Int64,
        true,
      )]));
      let ids = Arc::new(arrow_array::Int64Array::from(vec![value]));
      let batch = arrow_array::RecordBatch::try_new(schema.clone(), vec![ids]).unwrap();
      store
        .put(DataPath::from(path), schema, vec![batch])
        .await
        .unwrap();
    }
    let (service, _, token) = service_with_auth(store.clone()).await;
    (service, store, token)
  }

  /// The ids `batches` hold, in order.
  fn ids(batches: &[arrow_array::RecordBatch]) -> Vec<i64> {
    let column = |batch: &arrow_array::RecordBatch| {
      let ids = batch
        .column(0)
        .as_any()
        .downcast_ref::<arrow_array::Int64Array>();
      ids.unwrap().values().to_vec()
    };
    batches.iter().flat_map(column).collect()
  }

  /// The ids `descriptor` reads in the session `cookie` names. The ticket is redeemed without the
  /// cookie, as by a client that opens another connection for it.
  async fn session_ids(
    service: &SagittaService,
    descriptor: FlightDescriptor,
    token: &crate::AuthToken,
    cookie: Option<&str>,
  ) -> Result<Vec<i64>, Status> {
    let info = service
      .get_flight_info(session_request(descriptor, token, cookie))
      .await?
      .into_inner();
    let ticket = info.endpoint[0].ticket.clone().unwrap();
    let (_, batches) = do_get_decoded(service, ticket, token).await?;
    Ok(ids(&batches))
  }

  #[tokio::test]
  async fn test_session_options_are_set_read_and_closed() {
    let (service, _, token) = service_with_schemas().await;
    assert!(get_options(&service, &token, None).await.is_empty());

    let options = [
      ("catalog", string_option(DEFAULT_CATALOG)),
      ("schema", string_option("metrics")),
    ];
    let (errors, cookie) = set_options(&service, &options, &token, None).await;
    assert!(errors.is_empty(), "{errors:?}");
    let cookie = cookie.as_deref();
    assert!(cookie.unwrap().starts_with("arrow_flight_session_id="));
    let expected = options.map(|(name, value)| (name.to_string(), value));
    assert_eq!(get_options(&service, &token, cookie).await, expected);

    // An option with no value clears it, and the session keeps its cookie.
    let clear = [("catalog", SessionOptionValue { option_value: None })];
    let (errors, renewed) = set_options(&service, &clear, &token, cookie).await;
    assert!(errors.is_empty(), "{errors:?}");
    assert_eq!(renewed, None);
    assert_eq!(get_options(&service, &token, cookie).await, expected[1..]);

    let (closed, cleared): (CloseSessionResult, _) =
      session_action(&service, "CloseSession", Vec::new(), &token, cookie)
        .await
        .unwrap();
    assert_eq!(closed.status, CLOSED);
    assert!(cleared.unwrap().ends_with("Max-Age=0"));
    assert!(get_options(&service, &token, cookie).await.is_empty());
    let again =
      session_action::<CloseSessionResult>(&service, "CloseSession", Vec::new(), &token, cookie)
        .await;
    assert_eq!(refusal(again).0, tonic::Code::NotFound);

    // The client still holds the cookie: its names could mean other tables now, so it is told.
    let stale = session_ids(&service, statement("SELECT id FROM t"), &token, cookie).await;
    assert_eq!(refusal(stale).0, tonic::Code::NotFound);
  }

  #[tokio::test]
  async fn test_a_session_option_that_cannot_be_set_is_reported_alone() {
    let (service, _, token) = service_with_schemas().await;
    let number = SessionOptionValue {
      option_value: Some(OptionValue::Int64(7)),
    };
    let refused = [
      ("timezone", string_option("UTC")),
      ("catalog", string_option("elsewhere")),
      ("schema", number),
    ];
    let (errors, cookie) = set_options(&service, &refused, &token, None).await;
    let expected = [
      ("timezone", INVALID_NAME),
      ("catalog", INVALID_VALUE),
      ("schema", INVALID_VALUE),
    ];
    let expected = expected.map(|(name, error)| (name.to_string(), error));
    assert_eq!(errors, HashMap::from(expected));
    assert_eq!(cookie, None);

    let mixed = [
      ("timezone", string_option("UTC")),
      ("schema", string_option("metrics")),
    ];
    let (errors, cookie) = set_options(&service, &mixed, &token, None).await;
    assert_eq!(
      errors,
      HashMap::from([("timezone".to_string(), INVALID_NAME)])
    );
    let options = get_options(&service, &token, cookie.as_deref()).await;
    assert_eq!(options, [("schema".to_string(), string_option("metrics"))]);

    let missing = [("schema", string_option("nowhere"))];
    let (errors, _) = set_options(&service, &missing, &token, cookie.as_deref()).await;
    assert_eq!(
      errors,
      HashMap::from([("schema".to_string(), INVALID_VALUE)])
    );
    assert_eq!(
      get_options(&service, &token, cookie.as_deref()).await,
      options
    );
  }

  #[tokio::test]
  async fn test_a_session_schema_resolves_names_for_that_session_only() {
    let (service, _, token) = service_with_schemas().await;
    let query = || statement("SELECT id FROM t");
    let metrics = [("schema", string_option("metrics"))];
    let (_, first) = set_options(&service, &metrics, &token, None).await;
    let first = first.as_deref();
    // A client that sends no cookie has its session by its token.
    assert_eq!(
      session_ids(&service, query(), &token, None).await.unwrap(),
      [2]
    );
    assert_eq!(
      session_ids(&service, query(), &token, first).await.unwrap(),
      [2]
    );
    // Once the cookie is sent back, the token alone names no session.
    assert_eq!(
      session_ids(&service, query(), &token, None).await.unwrap(),
      [1]
    );

    let other = [("schema", string_option("other"))];
    let (_, second) = set_options(&service, &other, &token, None).await;
    let second = second.as_deref();
    assert_eq!(
      session_ids(&service, query(), &token, second)
        .await
        .unwrap(),
      [3]
    );
    assert_eq!(
      session_ids(&service, query(), &token, first).await.unwrap(),
      [2]
    );
    // A qualified name means what it says.
    let qualified = statement("SELECT id FROM other.t");
    assert_eq!(
      session_ids(&service, qualified, &token, first)
        .await
        .unwrap(),
      [3]
    );
  }

  #[tokio::test]
  async fn test_a_prepared_statement_keeps_the_schema_it_was_created_in() {
    use arrow_flight::sql::{ActionCreatePreparedStatementResult, CommandPreparedStatementQuery};

    let (service, _, token) = service_with_schemas().await;
    let metrics = [("schema", string_option("metrics"))];
    let (_, cookie) = set_options(&service, &metrics, &token, None).await;
    let cookie = cookie.as_deref();
    let request = ActionCreatePreparedStatementRequest {
      query: "SELECT id FROM t".to_string(),
      transaction_id: None,
    };
    let body = request.as_any().encode_to_vec();
    let (created, _): (Any, _) =
      session_action(&service, "CreatePreparedStatement", body, &token, cookie)
        .await
        .unwrap();
    let created: ActionCreatePreparedStatementResult = created.unpack().unwrap().unwrap();

    let other = [("schema", string_option("other"))];
    set_options(&service, &other, &token, cookie).await;
    let prepared = cmd_descriptor(CommandPreparedStatementQuery {
      prepared_statement_handle: created.prepared_statement_handle,
    });
    let read = session_ids(&service, prepared, &token, cookie).await;
    assert_eq!(read.unwrap(), [2]);
  }

  #[tokio::test]
  async fn test_a_session_schema_applies_to_writes_and_ddl() {
    let (service, store, token) = service_with_schemas().await;
    let user = service.user_store.user_for_token(&token).unwrap();
    let mut ctx = SagittaService::intercept_context(&user);
    ctx.default_schema = Some("metrics".to_string());
    for query in [
      "INSERT INTO t VALUES (20)",
      "UPDATE t SET id = 21 WHERE id = 20",
      "INSERT INTO t (id) VALUES (21), (22) ON CONFLICT (id) DO NOTHING",
      "MERGE INTO t USING other.t AS s ON t.id = s.id WHEN NOT MATCHED THEN INSERT (id) VALUES (s.id)",
      "DELETE FROM t WHERE id = 2",
      "CREATE TABLE made AS SELECT id FROM t",
      "ALTER TABLE made RENAME COLUMN id TO renamed",
      "CREATE VIEW v AS SELECT id FROM t WHERE id > 21",
    ] {
      let cmd = arrow_flight::sql::CommandStatementUpdate {
        query: query.to_string(),
        transaction_id: None,
      };
      let engine = &service.sql_engine;
      let written = engine.execute_statement_update_with_context(&cmd, &ctx);
      written.await.unwrap_or_else(|e| panic!("{query}: {e}"));
    }
    for (path, held) in [
      (vec!["metrics", "made"], true),
      (vec!["made"], false),
      (vec!["metrics", "v"], false),
    ] {
      let path = DataPath::from(path);
      assert_eq!(store.contains(&path).await.unwrap(), held, "{path}");
    }

    // With no session, names are in the default schema.
    for (query, expected) in [
      ("SELECT id FROM metrics.t ORDER BY id", vec![3, 21, 22]),
      (
        "SELECT renamed FROM metrics.made ORDER BY 1",
        vec![3, 21, 22],
      ),
      ("SELECT id FROM metrics.v", vec![22]),
      ("SELECT id FROM t", vec![1]),
      ("SELECT id FROM other.t", vec![3]),
    ] {
      let batches = sql_rows(&service, &token, query).await.unwrap();
      assert_eq!(ids(&batches), expected, "{query}");
    }
    let view = sql_rows(&service, &token, "SELECT id FROM v").await;
    assert_eq!(refusal(view).0, tonic::Code::NotFound);

    for query in ["DROP VIEW v", "DROP TABLE made"] {
      let cmd = arrow_flight::sql::CommandStatementUpdate {
        query: query.to_string(),
        transaction_id: None,
      };
      let engine = &service.sql_engine;
      let dropped = engine.execute_statement_update_with_context(&cmd, &ctx);
      dropped.await.unwrap_or_else(|e| panic!("{query}: {e}"));
    }
    let made = DataPath::from(vec!["metrics", "made"]);
    assert!(!store.contains(&made).await.unwrap());
  }

  #[tokio::test]
  async fn test_a_session_schema_is_checked_and_read_through_the_callers_store() {
    let (service, inner, _, bob, _) = scoped_service().await;
    let paths = inner.list(None).await.unwrap();
    assert!(paths.iter().any(|d| d.path.segments() == ["test", "open"]));

    let schema = [("schema", string_option("test"))];
    let (errors, cookie) = set_options(&service, &schema, &bob, None).await;
    assert!(errors.is_empty(), "{errors:?}");
    let count = statement("SELECT count(*) FROM \"open\"");
    let count = session_ids(&service, count, &bob, cookie.as_deref()).await;
    assert_eq!(count.unwrap().len(), 1);
  }

  #[tokio::test]
  async fn test_renew_flight_endpoint_returns_the_endpoint() {
    let store: Arc<dyn crate::Store> = Arc::new(crate::MemoryStore::new());
    let (service, _, token) = service_with_auth(store).await;
    let endpoint = FlightEndpoint::new()
      .with_ticket(path_ticket(&["test", "integers"]))
      .with_app_metadata("mine");
    let body = RenewFlightEndpointRequest::new(endpoint.clone()).encode_to_vec();
    let (renewed, _): (FlightEndpoint, _) =
      session_action(&service, "RenewFlightEndpoint", body, &token, None)
        .await
        .unwrap();
    assert_eq!(renewed, endpoint);
  }

  #[tokio::test]
  async fn test_a_session_action_body_that_does_not_fit_is_the_callers_fault() {
    let store: Arc<dyn crate::Store> = Arc::new(crate::MemoryStore::new());
    let (service, _, token) = service_with_auth(store).await;
    for (name, body) in [
      ("SetSessionOptions", b"nonsense".to_vec()),
      ("RenewFlightEndpoint", b"nonsense".to_vec()),
      ("RenewFlightEndpoint", Vec::new()),
    ] {
      let refused = session_action::<FlightEndpoint>(&service, name, body, &token, None).await;
      let (code, message) = refusal(refused);
      assert_eq!(code, tonic::Code::InvalidArgument);
      assert!(message.contains(name), "{message}");
    }
  }

  #[tokio::test]
  async fn test_list_actions_names_each_type_once() {
    let store: Arc<dyn crate::Store> = Arc::new(crate::MemoryStore::new());
    let (service, _, token) = service_with_auth(store).await;
    let service = service.register_action(Arc::new(NamedAction("mine")));
    let listed = service.list_actions(token_request(Empty {}, &token)).await;
    let listed: Vec<ActionType> = listed.unwrap().into_inner().try_collect().await.unwrap();
    let mut names: Vec<String> = listed.into_iter().map(|action| action.r#type).collect();
    assert!(names.iter().any(|name| name == "mine"));
    let count = names.len();
    names.sort();
    names.dedup();
    assert_eq!(names.len(), count);
  }

  #[tokio::test]
  async fn test_do_action_unknown_type() {
    use crate::MemoryStore;

    let store = Arc::new(MemoryStore::new());
    let (service, _, token) = service_with_auth(store).await;

    let result = service
      .do_action(token_request(
        Action {
          r#type: "unknown_action".to_string(),
          body: bytes::Bytes::new(),
        },
        &token,
      ))
      .await;
    match result {
      Ok(_) => panic!("expected error"),
      Err(status) => assert_eq!(status.code(), tonic::Code::Unimplemented),
    }
  }

  #[tokio::test]
  async fn test_do_action_cancel_flight_info() {
    use crate::MemoryStore;
    use arrow_schema::{DataType, Field, Schema};
    use futures::StreamExt;

    let store = Arc::new(MemoryStore::new());
    let (service, _, token) = service_with_auth(store).await;

    // Create a minimal FlightInfo to cancel
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    let flight_info = FlightInfo::new()
      .try_with_schema(&schema)
      .unwrap()
      .with_descriptor(FlightDescriptor::new_path(vec!["test".to_string()]));

    // Create the cancel request
    let request = CancelFlightInfoRequest::new(flight_info);

    let response = service
      .do_action(token_request(
        Action {
          r#type: "CancelFlightInfo".to_string(),
          body: request.encode_to_vec().into(),
        },
        &token,
      ))
      .await
      .unwrap();
    let results: Vec<arrow_flight::Result> = response
      .into_inner()
      .collect::<Vec<_>>()
      .await
      .into_iter()
      .map(|r| r.unwrap())
      .collect();

    assert_eq!(results.len(), 1);

    // Decode the result
    let result = CancelFlightInfoResult::decode(results[0].body.as_ref()).unwrap();
    // Since we don't have long-running operations, expect NOT_CANCELLABLE
    assert_eq!(result.status, CancelStatus::NotCancellable as i32);
  }

  #[tokio::test]
  async fn test_do_exchange_echo_simple() {
    use crate::MemoryStore;
    use arrow_array::builder::Int64Builder;
    use arrow_flight::encode::FlightDataEncoderBuilder;
    use arrow_schema::{DataType, Field, Schema};
    use futures::StreamExt;

    let store = Arc::new(MemoryStore::new());
    let service = SagittaService::builder(store).build().await;

    // Create test schema and batch
    let schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Int64, false)]));
    let mut builder = Int64Builder::new();
    builder.append_value(42);
    builder.append_value(100);

    let batch =
      arrow_array::RecordBatch::try_new(schema.clone(), vec![Arc::new(builder.finish())]).unwrap();

    // Encode as FlightData stream with exchange/echo path
    let descriptor = FlightDescriptor::new_path(vec!["exchange".to_string(), "echo".to_string()]);

    let batch_stream = futures::stream::once(async move { Ok(batch) });
    let flight_stream = FlightDataEncoderBuilder::new()
      .with_schema(schema.clone())
      .with_flight_descriptor(Some(descriptor))
      .build(batch_stream);

    // Collect into Vec<FlightData>
    let flight_data: Vec<FlightData> = flight_stream.map(|r| r.unwrap()).collect().await;

    // Create stream and call do_exchange_inner
    let stream = futures::stream::iter(flight_data.into_iter().map(Ok));
    let result = service
      .do_exchange_inner(stream, &InterceptContext::default())
      .await
      .unwrap();

    // Should return FlightData messages
    assert!(!result.is_empty());

    // Decode the returned data
    let result_stream = futures::stream::iter(result.into_iter().map(Ok::<_, FlightError>));
    let decoded = FlightRecordBatchStream::new_from_flight_data(result_stream);
    let batches: Vec<_> = decoded.try_collect().await.unwrap();

    // Verify echo worked
    assert_eq!(batches.len(), 1);
    assert_eq!(batches[0].num_rows(), 2);
  }

  #[tokio::test]
  async fn test_do_exchange_invalid_path() {
    use crate::MemoryStore;
    use arrow_flight::encode::FlightDataEncoderBuilder;
    use arrow_schema::{DataType, Field, Schema};
    use futures::StreamExt;

    let store = Arc::new(MemoryStore::new());
    let service = SagittaService::builder(store).build().await;

    // Create minimal schema
    let schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Int64, false)]));

    // Use invalid path (not starting with "exchange")
    let descriptor = FlightDescriptor::new_path(vec!["invalid".to_string()]);

    let batch_stream = futures::stream::empty::<Result<arrow_array::RecordBatch, FlightError>>();
    let flight_stream = FlightDataEncoderBuilder::new()
      .with_schema(schema)
      .with_flight_descriptor(Some(descriptor))
      .build(batch_stream);

    let flight_data: Vec<FlightData> = flight_stream.map(|r| r.unwrap()).collect().await;
    let stream = futures::stream::iter(flight_data.into_iter().map(Ok));

    let result = service
      .do_exchange_inner(stream, &InterceptContext::default())
      .await;
    match result {
      Ok(_) => panic!("expected error"),
      Err(status) => assert_eq!(status.code(), tonic::Code::InvalidArgument),
    }
  }

  #[tokio::test]
  async fn test_do_exchange_unknown_mode() {
    use crate::MemoryStore;
    use arrow_flight::encode::FlightDataEncoderBuilder;
    use arrow_schema::{DataType, Field, Schema};
    use futures::StreamExt;

    let store = Arc::new(MemoryStore::new());
    let service = SagittaService::builder(store).build().await;

    // Create minimal schema
    let schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Int64, false)]));

    // Use unknown exchange mode
    let descriptor =
      FlightDescriptor::new_path(vec!["exchange".to_string(), "unknown".to_string()]);

    let batch_stream = futures::stream::empty::<Result<arrow_array::RecordBatch, FlightError>>();
    let flight_stream = FlightDataEncoderBuilder::new()
      .with_schema(schema)
      .with_flight_descriptor(Some(descriptor))
      .build(batch_stream);

    let flight_data: Vec<FlightData> = flight_stream.map(|r| r.unwrap()).collect().await;
    let stream = futures::stream::iter(flight_data.into_iter().map(Ok));

    let result = service
      .do_exchange_inner(stream, &InterceptContext::default())
      .await;
    match result {
      Ok(_) => panic!("expected error"),
      Err(status) => assert_eq!(status.code(), tonic::Code::InvalidArgument),
    }
  }

  #[tokio::test]
  async fn test_do_exchange_empty_stream_error() {
    use crate::MemoryStore;

    let store = Arc::new(MemoryStore::new());
    let service = SagittaService::builder(store).build().await;

    // Empty stream should error
    let stream = futures::stream::empty::<Result<FlightData, Status>>();
    let result = service
      .do_exchange_inner(stream, &InterceptContext::default())
      .await;

    match result {
      Ok(_) => panic!("expected error"),
      Err(status) => assert_eq!(status.code(), tonic::Code::InvalidArgument),
    }
  }

  #[tokio::test]
  async fn test_write_authorization_denied_for_reader() {
    use crate::MemoryStore;
    use tonic::metadata::MetadataValue;

    let store = Arc::new(MemoryStore::new());
    let users = TestUsers::new();
    let user_store = Arc::new(users.store);

    // Create token for read-only user
    let reader = user_store
      .authenticate("reader", &users.reader_password)
      .unwrap();
    let token = user_store.create_token(&reader);

    let service = SagittaService::with_user_store(store, user_store).await;

    // Create request with reader token
    let mut request: Request<()> = Request::new(());
    request.metadata_mut().insert(
      "authorization",
      MetadataValue::try_from(format!("Bearer {token}")).unwrap(),
    );

    // Authenticate succeeds
    let user = service.authenticate_request(&request).unwrap();
    assert_eq!(user.username, "reader");

    // But write access is denied
    assert!(!user.can_write());

    // This would result in PERMISSION_DENIED in do_put/do_exchange
  }

  #[tokio::test]
  async fn test_write_authorization_granted_for_admin() {
    use crate::MemoryStore;
    use tonic::metadata::MetadataValue;

    let store = Arc::new(MemoryStore::new());
    let users = TestUsers::new();
    let user_store = Arc::new(users.store);

    // Create token for admin user
    let admin = user_store
      .authenticate("admin", &users.admin_password)
      .unwrap();
    let token = user_store.create_token(&admin);

    let service = SagittaService::with_user_store(store, user_store).await;

    // Create request with admin token
    let mut request: Request<()> = Request::new(());
    request.metadata_mut().insert(
      "authorization",
      MetadataValue::try_from(format!("Bearer {token}")).unwrap(),
    );

    // Authenticate succeeds
    let user = service.authenticate_request(&request).unwrap();
    assert_eq!(user.username, "admin");

    // Write access is granted
    assert!(user.can_write());
  }

  #[test]
  fn test_permission_denied_error_code() {
    // Verify PERMISSION_DENIED status code is correct
    let status = Status::permission_denied("write access required");
    assert_eq!(status.code(), tonic::Code::PermissionDenied);
  }

  #[tokio::test]
  async fn test_a_long_statement_query_answers_without_echoing_it() {
    use crate::MemoryStore;
    use arrow_flight::sql::{CommandStatementQuery, ProstMessageExt};

    let store = Arc::new(MemoryStore::with_test_fixtures());
    let (service, _, token) = service_with_auth(store).await;

    let padding = "x".repeat(5 * 512 * 1024);
    let query = format!("SELECT id FROM test.integers -- {padding}");
    let cmd = CommandStatementQuery {
      query: query.clone(),
      transaction_id: None,
    }
    .as_any()
    .encode_to_vec();
    let info = service
      .get_flight_info(token_request(FlightDescriptor::new_cmd(cmd), &token))
      .await
      .unwrap()
      .into_inner();

    assert!(info.encoded_len() < 64 * 1024, "{}", info.encoded_len());
    assert!(info.flight_descriptor.is_none());
    let ticket = &info.endpoint[0].ticket.as_ref().unwrap().ticket;
    assert!(
      !ticket
        .windows(padding.len())
        .any(|w| w == padding.as_bytes())
    );

    // A short query is still echoed.
    let short = CommandStatementQuery {
      query: "SELECT id FROM test.integers".to_string(),
      transaction_id: None,
    }
    .as_any()
    .encode_to_vec();
    let info = service
      .get_flight_info(token_request(
        FlightDescriptor::new_cmd(short.clone()),
        &token,
      ))
      .await
      .unwrap()
      .into_inner();
    assert_eq!(info.flight_descriptor.unwrap().cmd, short);
  }

  #[tokio::test]
  async fn test_get_flight_info_cmd_statement_query() {
    use crate::MemoryStore;
    use arrow_flight::sql::{CommandStatementQuery, ProstMessageExt};

    let store = Arc::new(MemoryStore::with_test_fixtures());
    let (service, _, token) = service_with_auth(store).await;

    // Create a CommandStatementQuery command
    let cmd = CommandStatementQuery {
      query: "SELECT * FROM test.integers".to_string(),
      transaction_id: None,
    };
    let any = cmd.as_any();
    let cmd_bytes = any.encode_to_vec();

    let descriptor = FlightDescriptor::new_cmd(cmd_bytes.clone());
    let response = service
      .get_flight_info(token_request(descriptor, &token))
      .await
      .unwrap();
    let info = response.into_inner();

    // Verify we have an endpoint with a ticket
    assert_eq!(info.endpoint.len(), 1);
    assert!(!info.endpoint[0].ticket.as_ref().unwrap().ticket.is_empty());

    // DataFusion returns -1 for total_records until execution
    assert_eq!(info.total_records, -1);

    // Verify schema has expected columns (must be last as it consumes info)
    let schema = info.try_decode_schema().expect("valid Arrow IPC schema");
    assert_eq!(schema.fields().len(), 2);
    assert_eq!(schema.field(0).name(), "id");
    assert_eq!(schema.field(1).name(), "value");
  }

  #[tokio::test]
  async fn test_get_flight_info_cmd_reports_its_size_as_unknown() {
    use arrow_flight::sql::{CommandGetTableTypes, CommandPreparedStatementQuery};

    let store = Arc::new(crate::MemoryStore::with_test_fixtures());
    let (service, _, token) = service_with_auth(store).await;
    let admin = InterceptContext {
      principal: Some("admin".to_string()),
      ..InterceptContext::default()
    };
    let request = ActionCreatePreparedStatementRequest {
      query: "SELECT 1".to_string(),
      transaction_id: None,
    };
    let prepared = service
      .sql_engine
      .create_prepared_statement_with_context(&request, &admin)
      .await
      .unwrap();
    for (command, descriptor) in [
      ("metadata", cmd_descriptor(CommandGetTableTypes {})),
      ("statement", statement("SELECT 1")),
      (
        "prepared",
        cmd_descriptor(CommandPreparedStatementQuery {
          prepared_statement_handle: prepared.handle,
        }),
      ),
    ] {
      let info = flight_info(&service, descriptor, &token).await;
      assert_eq!(info.total_bytes, -1, "{command}");
    }
  }

  #[tokio::test]
  async fn test_get_flight_info_cmd_table_not_found() {
    use crate::MemoryStore;
    use arrow_flight::sql::{CommandStatementQuery, ProstMessageExt};

    let store = Arc::new(MemoryStore::with_test_fixtures());
    let (service, _, token) = service_with_auth(store).await;

    // Query for non-existent table
    let cmd = CommandStatementQuery {
      query: "SELECT * FROM nonexistent".to_string(),
      transaction_id: None,
    };
    let any = cmd.as_any();
    let cmd_bytes = any.encode_to_vec();

    let descriptor = FlightDescriptor::new_cmd(cmd_bytes);
    let result = service
      .get_flight_info(token_request(descriptor, &token))
      .await;
    assert!(result.is_err());

    let status = result.unwrap_err();
    assert_eq!(status.code(), tonic::Code::NotFound);
  }

  #[tokio::test]
  async fn test_do_get_statement_query_ticket() {
    use crate::MemoryStore;
    use arrow_flight::sql::{CommandStatementQuery, ProstMessageExt};
    use futures::TryStreamExt;

    let store = Arc::new(MemoryStore::with_test_fixtures());
    let (service, _, token) = service_with_auth(store).await;

    // First get flight info to get a ticket
    let cmd = CommandStatementQuery {
      query: "SELECT * FROM test.integers".to_string(),
      transaction_id: None,
    };
    let any = cmd.as_any();
    let cmd_bytes = any.encode_to_vec();

    let descriptor = FlightDescriptor::new_cmd(cmd_bytes);
    let info = service
      .get_flight_info(token_request(descriptor, &token))
      .await
      .unwrap()
      .into_inner();
    let ticket = info.endpoint[0].ticket.clone().unwrap();

    // Now use the ticket with do_get
    let response = service.do_get(token_request(ticket, &token)).await.unwrap();
    let stream = response.into_inner();

    // Collect all flight data
    let flight_data: Vec<FlightData> = stream.try_collect().await.unwrap();

    // First message is schema, rest are data
    assert!(!flight_data.is_empty());
  }

  #[tokio::test]
  async fn test_poll_flight_info_path_descriptor() {
    use crate::MemoryStore;

    let store = Arc::new(MemoryStore::with_test_fixtures());
    let (service, _, token) = service_with_auth(store).await;

    // Poll for test/integers path
    let descriptor = FlightDescriptor::new_path(vec!["test".to_string(), "integers".to_string()]);
    let response = service
      .poll_flight_info(token_request(descriptor, &token))
      .await
      .unwrap();
    let poll_info = response.into_inner();

    // Query is complete (no flight_descriptor for retry)
    assert!(poll_info.flight_descriptor.is_none());

    // Has flight info
    let info = poll_info.info.expect("should have flight info");
    assert_eq!(info.total_records, 100);

    // Progress is 1.0 (complete)
    assert_eq!(poll_info.progress, Some(1.0));
  }

  #[tokio::test]
  async fn test_poll_flight_info_cmd_descriptor() {
    use crate::MemoryStore;
    use arrow_flight::sql::{CommandStatementQuery, ProstMessageExt};

    let store = Arc::new(MemoryStore::with_test_fixtures());
    let (service, _, token) = service_with_auth(store).await;

    // Poll for a Flight SQL query
    let cmd = CommandStatementQuery {
      query: "SELECT * FROM test.strings".to_string(),
      transaction_id: None,
    };
    let any = cmd.as_any();
    let cmd_bytes = any.encode_to_vec();

    let descriptor = FlightDescriptor::new_cmd(cmd_bytes);
    let response = service
      .poll_flight_info(token_request(descriptor, &token))
      .await
      .unwrap();
    let poll_info = response.into_inner();

    // Query is complete
    assert!(poll_info.flight_descriptor.is_none());
    assert_eq!(poll_info.progress, Some(1.0));

    // Has valid flight info with schema
    let info = poll_info.info.expect("should have flight info");
    let schema = info.try_decode_schema().expect("valid Arrow IPC schema");
    assert_eq!(schema.fields().len(), 2);
  }

  #[tokio::test]
  async fn test_poll_flight_info_not_found() {
    use crate::MemoryStore;

    let store = Arc::new(MemoryStore::with_test_fixtures());
    let (service, _, token) = service_with_auth(store).await;

    // Poll for non-existent path
    let descriptor = FlightDescriptor::new_path(vec!["nonexistent".to_string()]);
    let result = service
      .poll_flight_info(token_request(descriptor, &token))
      .await;
    assert!(result.is_err());

    let status = result.unwrap_err();
    assert_eq!(status.code(), tonic::Code::NotFound);
  }

  /// Example custom action for testing.
  struct UppercaseAction;

  impl CustomAction for UppercaseAction {
    fn action_type(&self) -> &str {
      "uppercase"
    }

    fn description(&self) -> &str {
      "Convert input bytes to uppercase ASCII."
    }

    fn execute(&self, body: bytes::Bytes) -> Result<Vec<bytes::Bytes>, Status> {
      let upper = body.to_ascii_uppercase();
      Ok(vec![bytes::Bytes::from(upper)])
    }
  }

  #[tokio::test]
  async fn test_custom_action_registration() {
    use crate::MemoryStore;
    use futures::StreamExt;

    let (service, _, token) = service_with_auth(Arc::new(MemoryStore::new())).await;
    let service = service.register_action(Arc::new(UppercaseAction));

    // Verify custom action appears in list_actions
    let response = service
      .list_actions(token_request(Empty {}, &token))
      .await
      .unwrap();
    let actions: Vec<ActionType> = response
      .into_inner()
      .collect::<Vec<_>>()
      .await
      .into_iter()
      .map(|r| r.unwrap())
      .collect();

    let types: Vec<&str> = actions.iter().map(|a| a.r#type.as_str()).collect();
    assert!(types.contains(&"uppercase"));
  }

  #[tokio::test]
  async fn test_custom_action_execution() {
    use crate::MemoryStore;
    use futures::StreamExt;

    let store = Arc::new(MemoryStore::new());
    let (service, _, token) = service_with_auth(store).await;
    let service = service.register_action(Arc::new(UppercaseAction));

    let response = service
      .do_action(token_request(
        Action {
          r#type: "uppercase".to_string(),
          body: bytes::Bytes::from("hello world"),
        },
        &token,
      ))
      .await
      .unwrap();
    let results: Vec<arrow_flight::Result> = response
      .into_inner()
      .collect::<Vec<_>>()
      .await
      .into_iter()
      .map(|r| r.unwrap())
      .collect();

    assert_eq!(results.len(), 1);
    assert_eq!(results[0].body, bytes::Bytes::from("HELLO WORLD"));
  }

  /// A service whose users are `admin` and `bob` (full access) and `reader`
  /// (read-only), with a token for each.
  async fn service_with_principals(
    limits: HandleLimits,
  ) -> (
    SagittaService,
    crate::AuthToken,
    crate::AuthToken,
    crate::AuthToken,
  ) {
    let principals = [
      ("admin", AccessLevel::FullAccess),
      ("bob", AccessLevel::FullAccess),
      ("reader", AccessLevel::ReadOnly),
    ]
    .map(|(name, access)| (name, format!("{:032x}", rand::random::<u128>()), access));
    let mut users = InMemoryUserStore::new();
    for (name, password, access) in &principals {
      users.add_user(name, password, *access);
    }
    let users = Arc::new(users);
    let [admin, bob, reader] = principals
      .map(|(name, password, _)| users.create_token(&users.authenticate(name, &password).unwrap()));
    let service =
      SagittaService::with_user_store(Arc::new(crate::MemoryStore::new()), users.clone())
        .await
        .with_handle_limits(limits);
    (service, admin, bob, reader)
  }

  /// Run a Flight SQL action packed in `Any`, returning the first result body.
  async fn run_action<M: arrow_flight::sql::ProstMessageExt>(
    service: &SagittaService,
    action_type: &str,
    message: M,
    token: &crate::AuthToken,
  ) -> Result<Option<bytes::Bytes>, Status> {
    let action = Action {
      r#type: action_type.to_string(),
      body: message.as_any().encode_to_vec().into(),
    };
    let response = service.do_action(token_request(action, token)).await?;
    let results: Vec<arrow_flight::Result> = response.into_inner().try_collect().await?;
    Ok(results.into_iter().next().map(|r| r.body))
  }

  /// Unpack an action's `Any` result body into `M`.
  fn unpack<M: arrow_flight::sql::ProstMessageExt>(body: Option<bytes::Bytes>) -> M {
    Any::decode(body.unwrap().as_ref())
      .unwrap()
      .unpack::<M>()
      .unwrap()
      .unwrap()
  }

  async fn prepare(
    service: &SagittaService,
    query: &str,
    token: &crate::AuthToken,
  ) -> Result<bytes::Bytes, Status> {
    use arrow_flight::sql::ActionCreatePreparedStatementResult;

    let request = ActionCreatePreparedStatementRequest {
      query: query.to_string(),
      transaction_id: None,
    };
    let body = run_action(service, "CreatePreparedStatement", request, token).await?;
    Ok(unpack::<ActionCreatePreparedStatementResult>(body).prepared_statement_handle)
  }

  async fn begin_transaction(
    service: &SagittaService,
    token: &crate::AuthToken,
  ) -> Result<bytes::Bytes, Status> {
    let body = run_action(
      service,
      "BeginTransaction",
      ActionBeginTransactionRequest {},
      token,
    )
    .await?;
    Ok(unpack::<ActionBeginTransactionResult>(body).transaction_id)
  }

  async fn begin_savepoint(
    service: &SagittaService,
    transaction_id: &bytes::Bytes,
    token: &crate::AuthToken,
  ) -> Result<bytes::Bytes, Status> {
    let request = ActionBeginSavepointRequest {
      transaction_id: transaction_id.clone(),
      name: "sp".to_string(),
    };
    let body = run_action(service, "BeginSavepoint", request, token).await?;
    Ok(unpack::<ActionBeginSavepointResult>(body).savepoint_id)
  }

  /// Bind one Int64 parameter to `handle` through DoPut as `ctx`.
  async fn bind_parameter(
    service: &SagittaService,
    handle: &bytes::Bytes,
    ctx: &InterceptContext,
  ) -> Result<PutResult, Status> {
    use arrow_array::Int64Array;
    use arrow_flight::sql::ProstMessageExt;
    use arrow_schema::{DataType, Field, Schema};

    let schema = Arc::new(Schema::new(vec![Field::new("p", DataType::Int64, false)]));
    let batch =
      arrow_array::RecordBatch::try_new(schema.clone(), vec![Arc::new(Int64Array::from(vec![7]))])
        .unwrap();
    let command = CommandPreparedStatementQuery {
      prepared_statement_handle: handle.clone(),
    };
    let flight_data: Vec<FlightData> = FlightDataEncoderBuilder::new()
      .with_schema(schema)
      .with_flight_descriptor(Some(FlightDescriptor::new_cmd(
        command.as_any().encode_to_vec(),
      )))
      .build(futures::stream::iter([Ok(batch)]))
      .try_collect()
      .await
      .unwrap();
    let stream = futures::stream::iter(flight_data.into_iter().map(Ok)).boxed();
    service.do_put_inner(stream, ctx).await
  }

  async fn do_get_prepared(
    service: &SagittaService,
    handle: &bytes::Bytes,
    token: &crate::AuthToken,
  ) -> Result<usize, Status> {
    let ticket = ticket(TicketKind::Prepared(handle.clone()));
    let response = service.do_get(token_request(ticket, token)).await?;
    let frames: Vec<FlightData> = response.into_inner().try_collect().await?;
    Ok(frames.len())
  }

  /// A `tracing` layer that keeps every event's message and fields as text.
  #[derive(Clone, Default)]
  struct CapturedEvents(Arc<std::sync::Mutex<Vec<String>>>);

  impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for CapturedEvents {
    fn on_event(
      &self,
      event: &tracing::Event<'_>,
      _ctx: tracing_subscriber::layer::Context<'_, S>,
    ) {
      struct Fields(String);
      impl tracing::field::Visit for Fields {
        fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
          self.0.push_str(&format!(" {}={value:?}", field.name()));
        }
      }
      let mut fields = Fields(event.metadata().target().to_string());
      event.record(&mut fields);
      self.0.lock().unwrap().push(fields.0);
    }
  }

  /// No event, at any level, on the query, stream, update, prepared statement
  /// or DoExchange paths carries a literal from the SQL or data.
  #[tokio::test]
  async fn test_statement_events_never_carry_sql_literals() {
    use arrow_flight::sql::{
      CommandPreparedStatementUpdate, CommandStatementQuery, CommandStatementUpdate,
      ProstMessageExt,
    };
    use tracing_subscriber::layer::SubscriberExt;

    let sentinel = format!("sentinel{:032x}", rand::random::<u128>());
    let captured = CapturedEvents::default();
    let subscriber = tracing_subscriber::registry()
      .with(captured.clone())
      .with(tracing_subscriber::filter::LevelFilter::TRACE);
    let _guard = tracing::subscriber::set_default(subscriber);

    let (service, _, token) =
      service_with_auth(Arc::new(crate::MemoryStore::with_test_fixtures())).await;
    let admin = caller("admin");
    let update = |query: String| -> bytes::Bytes {
      CommandStatementUpdate {
        query,
        transaction_id: None,
      }
      .as_any()
      .encode_to_vec()
      .into()
    };

    // Query and stream.
    let command = CommandStatementQuery {
      query: format!("SELECT * FROM test.strings WHERE name <> '{sentinel}'"),
      transaction_id: None,
    };
    let info = service
      .get_flight_info(token_request(
        FlightDescriptor::new_cmd(command.as_any().encode_to_vec()),
        &token,
      ))
      .await
      .unwrap()
      .into_inner();
    let ticket = info.endpoint[0].ticket.clone().unwrap();
    let frames: Vec<FlightData> = service
      .do_get(token_request(ticket, &token))
      .await
      .unwrap()
      .into_inner()
      .try_collect()
      .await
      .unwrap();
    assert!(!frames.is_empty());

    // An update.
    let insert = format!("INSERT INTO test.strings VALUES (1000, '{sentinel}')");
    service.do_put_cmd(update(insert), &admin).await.unwrap();

    // Prepared query and update.
    let query = prepare(
      &service,
      &format!("SELECT id FROM test.strings WHERE name = '{sentinel}'"),
      &token,
    )
    .await
    .unwrap();
    do_get_prepared(&service, &query, &token).await.unwrap();
    let delete = prepare(
      &service,
      &format!("DELETE FROM test.strings WHERE name = '{sentinel}'"),
      &token,
    )
    .await
    .unwrap();
    service
      .do_put_cmd(
        CommandPreparedStatementUpdate {
          prepared_statement_handle: delete,
        }
        .as_any()
        .encode_to_vec()
        .into(),
        &admin,
      )
      .await
      .unwrap();

    // DoExchange echoes data that carries the sentinel.
    let schema = Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
      "name",
      arrow_schema::DataType::Utf8,
      false,
    )]));
    let batch = arrow_array::RecordBatch::try_new(
      schema.clone(),
      vec![Arc::new(arrow_array::StringArray::from(vec![
        sentinel.clone(),
      ]))],
    )
    .unwrap();
    let flight_data: Vec<FlightData> = FlightDataEncoderBuilder::new()
      .with_schema(schema)
      .with_flight_descriptor(Some(FlightDescriptor::new_path(vec![
        "exchange".to_string(),
        "echo".to_string(),
      ])))
      .build(futures::stream::iter([Ok(batch)]))
      .try_collect()
      .await
      .unwrap();
    service
      .do_exchange_inner(
        futures::stream::iter(flight_data.into_iter().map(Ok)),
        &InterceptContext::default(),
      )
      .await
      .unwrap();

    let events = captured.0.lock().unwrap();
    for name in [
      "query_validated",
      "query_stream_started",
      "update_executed",
      "prepared_statement_created",
      "prepared_statement_stream_started",
      "prepared_statement_update_executed",
      "statement_update_completed",
    ] {
      let event = events
        .iter()
        .find(|event| event.contains(&format!("message={name}")))
        .unwrap_or_else(|| panic!("no {name} event in {events:#?}"));
      if name != "prepared_statement_stream_started" && name != "prepared_statement_update_executed"
      {
        assert!(event.contains("statement_fingerprint="), "{event}");
      }
    }
    let leaks: Vec<&String> = events
      .iter()
      .filter(|event| event.contains(&sentinel))
      .collect();
    assert!(leaks.is_empty(), "{leaks:#?}");
  }

  /// Intercepted queries, query data and updates log no literal from the SQL either.
  #[tokio::test]
  async fn test_intercepted_statement_events_never_carry_sql_literals() {
    use arrow_flight::sql::{CommandStatementQuery, CommandStatementUpdate, ProstMessageExt};
    use tracing_subscriber::layer::SubscriberExt;

    struct Claims;
    #[tonic::async_trait]
    impl crate::StatementInterceptor for Claims {
      async fn intercept_update(&self, _sql: &str) -> crate::SqlResult<Option<i64>> {
        Ok(Some(1))
      }
      async fn intercept_query(
        &self,
        _sql: &str,
      ) -> crate::SqlResult<Option<crate::QueryInterception>> {
        let schema = Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
          "n",
          arrow_schema::DataType::Int64,
          false,
        )]));
        let batch = arrow_array::RecordBatch::try_new(
          schema.clone(),
          vec![Arc::new(arrow_array::Int64Array::from(vec![1_i64]))],
        )
        .unwrap();
        Ok(Some(crate::QueryInterception::Batches {
          schema,
          batches: vec![batch],
        }))
      }
    }

    let sentinel = format!("sentinel{:032x}", rand::random::<u128>());
    let captured = CapturedEvents::default();
    let subscriber = tracing_subscriber::registry()
      .with(captured.clone())
      .with(tracing_subscriber::filter::LevelFilter::TRACE);
    let _guard = tracing::subscriber::set_default(subscriber);

    let (service, _, token) =
      service_with_auth(Arc::new(crate::MemoryStore::with_test_fixtures())).await;
    let service = service.with_interceptor(Arc::new(Claims));

    let command = CommandStatementQuery {
      query: format!("SELECT * FROM test.strings WHERE name = '{sentinel}'"),
      transaction_id: None,
    };
    let info = service
      .get_flight_info(token_request(
        FlightDescriptor::new_cmd(command.as_any().encode_to_vec()),
        &token,
      ))
      .await
      .unwrap()
      .into_inner();
    let ticket = info.endpoint[0].ticket.clone().unwrap();
    let _: Vec<FlightData> = service
      .do_get(token_request(ticket, &token))
      .await
      .unwrap()
      .into_inner()
      .try_collect()
      .await
      .unwrap();
    service
      .do_put_cmd(
        CommandStatementUpdate {
          query: format!("DELETE FROM test.strings WHERE name = '{sentinel}'"),
          transaction_id: None,
        }
        .as_any()
        .encode_to_vec()
        .into(),
        &caller("admin"),
      )
      .await
      .unwrap();

    let events = captured.0.lock().unwrap();
    for name in ["query_intercepted", "update_intercepted"] {
      let event = events
        .iter()
        .find(|event| event.contains(&format!("message={name}")))
        .unwrap_or_else(|| panic!("no {name} event in {events:#?}"));
      assert!(event.contains("statement_fingerprint="), "{event}");
    }
    let leaks: Vec<&String> = events
      .iter()
      .filter(|event| event.contains(&sentinel))
      .collect();
    assert!(leaks.is_empty(), "{leaks:#?}");
  }

  /// A query the caller got wrong is the caller's error, with a message naming what is wrong,
  /// not an internal failure.
  #[tokio::test]
  async fn test_bad_queries_are_caller_errors() {
    use arrow_flight::sql::{CommandStatementQuery, ProstMessageExt};

    let (service, _, token) =
      service_with_auth(Arc::new(crate::MemoryStore::with_test_fixtures())).await;
    for (query, code) in [
      ("SELECT * FROM test.missing_table", tonic::Code::NotFound),
      (
        "SELECT missing_column FROM test.strings",
        tonic::Code::InvalidArgument,
      ),
      ("SELEC 1", tonic::Code::InvalidArgument),
    ] {
      let command = CommandStatementQuery {
        query: query.to_string(),
        transaction_id: None,
      };
      let status = service
        .get_flight_info(token_request(
          FlightDescriptor::new_cmd(command.as_any().encode_to_vec()),
          &token,
        ))
        .await
        .expect_err(query);
      assert_eq!(status.code(), code, "{query}: {}", status.message());
      assert!(!status.message().contains("request id"), "{query}");
    }
  }

  /// An internal failure reaches the client as a generic message with a request id; the
  /// detail is logged under that id and never sent.
  #[test]
  fn test_internal_errors_send_a_request_id_and_log_the_detail() {
    use tracing_subscriber::layer::SubscriberExt;

    let sentinel = format!("sentinel{:032x}", rand::random::<u128>());
    let captured = CapturedEvents::default();
    let subscriber = tracing_subscriber::registry()
      .with(captured.clone())
      .with(tracing_subscriber::filter::LevelFilter::TRACE);
    let _guard = tracing::subscriber::set_default(subscriber);

    let statuses = [
      Status::from(crate::SqlError::QueryExecution(format!(
        "cannot cast '{sentinel}'"
      ))),
      Status::from(crate::SqlError::Internal(sentinel.clone())),
      Status::from(crate::Error::Internal(sentinel.clone())),
    ];

    let events = captured.0.lock().unwrap();
    assert_eq!(events.len(), statuses.len(), "{events:#?}");
    for (status, event) in statuses.iter().zip(events.iter()) {
      assert_eq!(status.code(), tonic::Code::Internal);
      assert!(
        !status.message().contains(&sentinel),
        "{}",
        status.message()
      );
      let request_id = status
        .message()
        .strip_prefix("internal error (request id ")
        .and_then(|rest| rest.strip_suffix(')'))
        .unwrap_or_else(|| panic!("no request id in {}", status.message()));
      assert!(event.contains("message=internal_error"), "{event}");
      assert!(event.contains(request_id), "{event}");
      assert!(event.contains(&sentinel), "{event}");
    }
  }

  /// No `tracing` macro in this crate's source records a `query` or `sql` value, which would
  /// log SQL text.
  #[test]
  fn test_no_log_field_records_sql_text() {
    let mut dirs = vec![std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src")];
    let mut files = Vec::new();
    while let Some(dir) = dirs.pop() {
      for entry in std::fs::read_dir(&dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
          dirs.push(path);
        } else {
          files.push(path);
        }
      }
    }
    let mut offenders = Vec::new();
    for path in files {
      let source = std::fs::read_to_string(&path).unwrap();
      let mut in_macro = false;
      for (number, line) in source.lines().enumerate() {
        let line = line.trim();
        in_macro |= ["trace!(", "debug!(", "info!(", "warn!(", "error!("]
          .iter()
          .any(|name| line.contains(name));
        // Outside string literals, a field named `query` or `sql`, or a value read from one.
        let records_sql = line.split('"').step_by(2).any(|code| {
          code
            .split(|c: char| c == ',' || c == '(' || c == '=' || c.is_whitespace())
            .map(|token| token.trim_start_matches(['%', '?', '&']))
            .any(|token| matches!(token.rsplit('.').next(), Some("query" | "sql")))
        });
        if in_macro && records_sql {
          offenders.push(format!("{}:{}: {line}", path.display(), number + 1));
        }
        if line.ends_with(");") {
          in_macro = false;
        }
      }
    }
    assert!(offenders.is_empty(), "{offenders:#?}");
  }

  fn caller(name: &str) -> InterceptContext {
    InterceptContext {
      principal: Some(name.to_string()),
      read_only: false,
      ..InterceptContext::default()
    }
  }

  /// Begin, delete in the transaction, roll back: the delete must never report success and
  /// keep its rows deleted.
  #[tokio::test]
  async fn test_rolled_back_delete_never_keeps_its_write() {
    use arrow_flight::sql::{CommandStatementUpdate, ProstMessageExt};

    let store = Arc::new(crate::MemoryStore::with_test_fixtures());
    let path = DataPath::from(vec!["test", "strings"]);
    let rows = store.get(&path).await.unwrap().total_records;
    assert!(rows > Some(0));
    let (service, _, token) = service_with_auth(store.clone()).await;

    let begun = begin_transaction(&service, &token).await;
    let transaction_id = begun
      .clone()
      .unwrap_or_else(|_| bytes::Bytes::from("tx_00000000000000000000000000000000"));
    let delete = CommandStatementUpdate {
      query: "DELETE FROM test.strings WHERE id > 0".to_string(),
      transaction_id: Some(transaction_id.clone()),
    };
    let deleted = service
      .do_put_cmd(delete.as_any().encode_to_vec().into(), &caller("admin"))
      .await;
    let _ = run_action(
      &service,
      "EndTransaction",
      ActionEndTransactionRequest {
        transaction_id,
        action: EndTransaction::Rollback as i32,
      },
      &token,
    )
    .await;

    assert_eq!(store.get(&path).await.unwrap().total_records, rows);
    let refusal = deleted.unwrap_err();
    assert_eq!(refusal.code(), tonic::Code::Unimplemented);
    assert_eq!(refusal.message(), "transactions are not supported");
    assert_eq!(begun.unwrap_err().code(), tonic::Code::Unimplemented);
  }

  #[tokio::test]
  async fn test_transaction_and_savepoint_actions_are_refused() {
    let (service, admin, _, reader) = service_with_principals(HandleLimits::default()).await;
    let id = bytes::Bytes::from("tx_00000000000000000000000000000000");

    for token in [&admin, &reader] {
      let refusals = [
        begin_transaction(&service, token).await.map(|_| ()),
        run_action(
          &service,
          "EndTransaction",
          ActionEndTransactionRequest {
            transaction_id: id.clone(),
            action: EndTransaction::Commit as i32,
          },
          token,
        )
        .await
        .map(|_| ()),
        begin_savepoint(&service, &id, token).await.map(|_| ()),
        run_action(
          &service,
          "EndSavepoint",
          ActionEndSavepointRequest {
            savepoint_id: id.clone(),
            action: 1,
          },
          token,
        )
        .await
        .map(|_| ()),
      ];
      for refusal in refusals {
        let status = refusal.unwrap_err();
        assert_eq!(status.code(), tonic::Code::Unimplemented);
        assert_eq!(status.message(), "transactions are not supported");
      }
    }
  }

  #[tokio::test]
  async fn test_other_principal_gets_not_found_for_handles_it_did_not_create() {
    use arrow_flight::sql::ProstMessageExt;

    let (service, admin, bob, _) = service_with_principals(HandleLimits::default()).await;
    let statement = prepare(&service, "SELECT ? AS p", &admin).await.unwrap();

    // Closing another principal's statement succeeds and changes nothing.
    run_action(
      &service,
      "ClosePreparedStatement",
      ActionClosePreparedStatementRequest {
        prepared_statement_handle: statement.clone(),
      },
      &bob,
    )
    .await
    .unwrap();

    let attempts = [
      do_get_prepared(&service, &statement, &bob)
        .await
        .map(|_| ()),
      bind_parameter(&service, &statement, &caller("bob"))
        .await
        .map(|_| ()),
      service
        .get_flight_info(token_request(
          FlightDescriptor::new_cmd(
            CommandPreparedStatementQuery {
              prepared_statement_handle: statement.clone(),
            }
            .as_any()
            .encode_to_vec(),
          ),
          &bob,
        ))
        .await
        .map(|_| ()),
      service
        .do_put_cmd(
          arrow_flight::sql::CommandPreparedStatementUpdate {
            prepared_statement_handle: statement.clone(),
          }
          .as_any()
          .encode_to_vec()
          .into(),
          &caller("bob"),
        )
        .await
        .map(|_| ()),
    ];
    for attempt in attempts {
      assert_eq!(attempt.unwrap_err().code(), tonic::Code::NotFound);
    }

    // The owner's handles all still work.
    bind_parameter(&service, &statement, &caller("admin"))
      .await
      .unwrap();
    assert!(do_get_prepared(&service, &statement, &admin).await.unwrap() > 0);
    run_action(
      &service,
      "ClosePreparedStatement",
      ActionClosePreparedStatementRequest {
        prepared_statement_handle: statement,
      },
      &admin,
    )
    .await
    .unwrap();
  }

  #[tokio::test]
  async fn test_prepared_paths_reach_the_interceptor_as_the_caller() {
    use crate::interceptor::{QueryInterception, StatementInterceptor};
    use crate::sql::{SqlError, SqlResult};
    use arrow_array::Int64Array;
    use arrow_flight::sql::{CommandPreparedStatementUpdate, ProstMessageExt};
    use arrow_schema::{DataType, Field, Schema};

    /// Records every context it sees and refuses every `DELETE`.
    #[derive(Default)]
    struct Recorder {
      seen: std::sync::Mutex<Vec<InterceptContext>>,
    }

    #[async_trait::async_trait]
    impl StatementInterceptor for Recorder {
      async fn intercept_update(&self, _sql: &str) -> SqlResult<Option<i64>> {
        Ok(None)
      }
      async fn intercept_query(&self, _sql: &str) -> SqlResult<Option<QueryInterception>> {
        Ok(None)
      }
      async fn intercept_query_with_context(
        &self,
        ctx: &InterceptContext,
        _sql: &str,
      ) -> SqlResult<Option<QueryInterception>> {
        self.seen.lock().unwrap().push(ctx.clone());
        Ok(None)
      }
      async fn intercept_update_with_context(
        &self,
        ctx: &InterceptContext,
        sql: &str,
      ) -> SqlResult<Option<i64>> {
        self.seen.lock().unwrap().push(ctx.clone());
        if sql.starts_with("DELETE") {
          return Err(SqlError::InvalidCommand("delete refused".into()));
        }
        Ok(None)
      }
    }

    let (service, _, bob, _) = service_with_principals(HandleLimits::default()).await;
    let recorder = Arc::new(Recorder::default());
    let service = service.with_interceptor(recorder.clone());
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    let batch =
      arrow_array::RecordBatch::try_new(schema.clone(), vec![Arc::new(Int64Array::from(vec![7]))])
        .unwrap();
    service
      .store
      .put(
        crate::DataPath::new(vec!["test".to_string(), "table".to_string()]),
        schema,
        vec![batch],
      )
      .await
      .unwrap();

    // CreatePreparedStatement, GetFlightInfo and DoGet on a prepared query.
    let query = prepare(&service, "SELECT 1 AS p", &bob).await.unwrap();
    service
      .get_flight_info(token_request(
        FlightDescriptor::new_cmd(
          CommandPreparedStatementQuery {
            prepared_statement_handle: query.clone(),
          }
          .as_any()
          .encode_to_vec(),
        ),
        &bob,
      ))
      .await
      .unwrap();
    assert!(do_get_prepared(&service, &query, &bob).await.unwrap() > 0);

    // DoPut(CommandPreparedStatementUpdate) without its parameter is refused
    // before it runs; with the binding a bind returned, the interceptor refuses it.
    let delete = prepare(&service, "DELETE FROM test.\"table\" WHERE id = ?", &bob)
      .await
      .unwrap();
    let update = |handle: &bytes::Bytes| -> bytes::Bytes {
      CommandPreparedStatementUpdate {
        prepared_statement_handle: handle.clone(),
      }
      .as_any()
      .encode_to_vec()
      .into()
    };
    let err = service
      .do_put_cmd(update(&delete), &caller("bob"))
      .await
      .unwrap_err();
    assert_eq!(err.code(), tonic::Code::InvalidArgument, "{err}");
    let bound = bind_parameter(&service, &delete, &caller("bob"))
      .await
      .unwrap();
    let binding = DoPutPreparedStatementResult::decode(bound.app_metadata.as_ref())
      .unwrap()
      .prepared_statement_handle
      .unwrap();
    let err = service
      .do_put_cmd(update(&binding), &caller("bob"))
      .await
      .unwrap_err();
    assert!(err.message().contains("delete refused"), "{err}");

    // Every prepared path saw the authenticated caller; only the create asked
    // for the schema alone, and only the second DoGet asked again.
    let creating = InterceptContext {
      schema_only: true,
      ..caller("bob")
    };
    let again = InterceptContext {
      reexecution: true,
      ..caller("bob")
    };
    assert_eq!(
      recorder.seen.lock().unwrap().clone(),
      vec![creating, caller("bob"), again, caller("bob")]
    );
  }

  #[tokio::test]
  async fn test_handle_caps_return_resource_exhausted() {
    let limits = HandleLimits {
      max_prepared_statements_per_principal: 1,
      ..HandleLimits::default()
    };
    let (service, admin, bob, _) = service_with_principals(limits).await;

    prepare(&service, "SELECT 1", &admin).await.unwrap();
    let err = prepare(&service, "SELECT 1", &admin).await.unwrap_err();
    assert_eq!(err.code(), tonic::Code::ResourceExhausted);

    // The cap is per principal.
    prepare(&service, "SELECT 1", &bob).await.unwrap();
  }

  /// Custom action that changes state and reports its caller.
  struct WhoAmIAction;

  #[tonic::async_trait]
  impl CustomAction for WhoAmIAction {
    fn action_type(&self) -> &str {
      "whoami"
    }

    fn description(&self) -> &str {
      "Return the caller's principal."
    }

    fn requires_write(&self) -> bool {
      true
    }

    async fn execute_with_context(
      &self,
      ctx: &InterceptContext,
      _body: bytes::Bytes,
    ) -> Result<Vec<bytes::Bytes>, Status> {
      Ok(vec![bytes::Bytes::from(
        ctx.principal.clone().unwrap_or_default(),
      )])
    }
  }

  #[tokio::test]
  async fn test_custom_action_sees_the_caller_and_requires_write() {
    let (service, admin, _, reader) = service_with_principals(HandleLimits::default()).await;
    assert_eq!(WhoAmIAction.action_type(), "whoami");
    assert!(!WhoAmIAction.description().is_empty());
    let service = service.register_action(Arc::new(WhoAmIAction));
    let action = || Action {
      r#type: "whoami".to_string(),
      body: bytes::Bytes::new(),
    };

    let err = service
      .do_action(token_request(action(), &reader))
      .await
      .err()
      .unwrap();
    assert_eq!(err.code(), tonic::Code::PermissionDenied);

    let response = service
      .do_action(token_request(action(), &admin))
      .await
      .unwrap();
    let results: Vec<arrow_flight::Result> = response.into_inner().try_collect().await.unwrap();
    assert_eq!(results[0].body, bytes::Bytes::from("admin"));
  }

  /// Custom action that implements neither execute method.
  struct BareAction;

  impl CustomAction for BareAction {
    fn action_type(&self) -> &str {
      "bare"
    }

    fn description(&self) -> &str {
      "No handler."
    }
  }

  #[tokio::test]
  async fn test_custom_action_without_handler_is_unimplemented() {
    let (service, _, _, reader) = service_with_principals(HandleLimits::default()).await;
    assert!(!BareAction.description().is_empty());
    let service = service.register_action(Arc::new(BareAction));
    let action = Action {
      r#type: "bare".to_string(),
      body: bytes::Bytes::new(),
    };

    let err = service
      .do_action(token_request(action, &reader))
      .await
      .err()
      .unwrap();
    assert_eq!(err.code(), tonic::Code::Unimplemented);
  }

  // ===== Handshake Tests =====

  /// Call `handshake` over a loopback connection with a Basic header for `credentials`.
  async fn handshake(
    service: SagittaService,
    credentials: &str,
  ) -> Result<Response<Streaming<HandshakeResponse>>, Status> {
    let messages = futures::stream::iter([HandshakeRequest {
      protocol_version: 7,
      payload: bytes::Bytes::new(),
    }]);
    let mut request = Request::new(messages);
    *request.metadata_mut() = auth_metadata(Some(&basic_header(credentials)));
    loopback_client(service).await.handshake(request).await
  }

  #[tokio::test]
  async fn test_handshake_returns_a_token_the_service_accepts() {
    let (service, password) = handshake_service().await;
    let users = service.user_store.clone();
    let response = handshake(service, &format!("admin:{password}"))
      .await
      .unwrap();
    let header = response.metadata().get("authorization").unwrap().clone();

    let messages: Vec<HandshakeResponse> = response.into_inner().try_collect().await.unwrap();
    let [message] = messages.as_slice() else {
      panic!("{} handshake responses", messages.len());
    };
    assert_eq!(message.protocol_version, 7);
    let token = std::str::from_utf8(&message.payload).unwrap();
    assert_eq!(header, format!("Bearer {token}"));
    let user = users.user_for_token(&crate::AuthToken::new(token)).unwrap();
    assert_eq!(user.username, "admin");
  }

  #[tokio::test]
  async fn test_handshake_refuses_a_wrong_password() {
    let (service, password) = handshake_service().await;
    let err = handshake(service, &format!("admin:{password}x"))
      .await
      .unwrap_err();
    assert_eq!(err.code(), tonic::Code::Unauthenticated);
  }

  fn auth_metadata(value: Option<&str>) -> tonic::metadata::MetadataMap {
    let mut metadata = tonic::metadata::MetadataMap::new();
    if let Some(value) = value {
      metadata.insert("authorization", value.parse().unwrap());
    }
    metadata
  }

  fn basic_header(credentials: &str) -> String {
    format!("Basic {}", BASE64_STANDARD.encode(credentials))
  }

  /// A service whose only user is `admin`, with the returned password.
  async fn handshake_service() -> (SagittaService, String) {
    let password = random_password();
    let mut users = InMemoryUserStore::new();
    users.add_user("admin", &password, AccessLevel::FullAccess);
    let service =
      SagittaService::with_user_store(Arc::new(crate::MemoryStore::new()), Arc::new(users)).await;
    (service, password)
  }

  #[tokio::test]
  async fn test_a_panicking_user_store_panics_the_handshake() {
    struct Panics(InMemoryUserStore);

    impl UserStore for Panics {
      fn authenticate(&self, _: &str, _: &str) -> Option<crate::User> {
        panic!("the user store broke")
      }
      fn user_for_token(&self, token: &crate::AuthToken) -> Option<crate::User> {
        self.0.user_for_token(token)
      }
      fn create_token(&self, user: &crate::User) -> crate::AuthToken {
        self.0.create_token(user)
      }
    }

    let users = Arc::new(Panics(InMemoryUserStore::new()));
    let service = SagittaService::with_user_store(Arc::new(crate::MemoryStore::new()), users).await;
    let handshake = tokio::spawn(async move {
      let header = auth_metadata(Some(&basic_header("admin:x")));
      service.authorize_handshake(None, &header, &[]).await
    });
    let panicked = handshake.await.expect_err("the handshake answered");
    let message = panicked.into_panic();
    assert_eq!(
      message.downcast_ref::<&str>(),
      Some(&"the user store broke")
    );
  }

  #[test]
  fn test_a_handshake_cancelled_by_shutdown_is_unavailable() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let (service, password) = runtime.block_on(handshake_service());
    let handle = runtime.handle().clone();
    runtime.shutdown_background();

    // The blocking pool drops the decision unrun.
    let _entered = handle.enter();
    let header = auth_metadata(Some(&basic_header(&format!("admin:{password}"))));
    let decided = futures::executor::block_on(service.authorize_handshake(None, &header, &[]));
    assert_eq!(decided.unwrap_err().code(), tonic::Code::Unavailable);
  }

  /// A user store whose `authenticate` blocks its thread for `delay`, like a password hash, and
  /// records how many calls ran at once.
  struct SlowUserStore {
    inner: InMemoryUserStore,
    delay: std::time::Duration,
    active: std::sync::atomic::AtomicUsize,
    peak: std::sync::atomic::AtomicUsize,
  }

  impl SlowUserStore {
    fn new(inner: InMemoryUserStore, delay: std::time::Duration) -> Self {
      Self {
        inner,
        delay,
        active: std::sync::atomic::AtomicUsize::new(0),
        peak: std::sync::atomic::AtomicUsize::new(0),
      }
    }
  }

  impl UserStore for SlowUserStore {
    fn authenticate(&self, username: &str, password: &str) -> Option<crate::User> {
      use std::sync::atomic::Ordering;
      let now = self.active.fetch_add(1, Ordering::SeqCst) + 1;
      self.peak.fetch_max(now, Ordering::SeqCst);
      std::thread::sleep(self.delay);
      self.active.fetch_sub(1, Ordering::SeqCst);
      self.inner.authenticate(username, password)
    }

    fn user_for_token(&self, token: &crate::AuthToken) -> Option<crate::User> {
      self.inner.user_for_token(token)
    }

    fn create_token(&self, user: &crate::User) -> crate::AuthToken {
      self.inner.create_token(user)
    }
  }

  /// A service over a slow store holding `admin`, its password, and a token minted directly.
  async fn slow_handshake_service(
    delay: std::time::Duration,
    max_authentications: usize,
  ) -> (
    Arc<SagittaService>,
    Arc<SlowUserStore>,
    String,
    crate::AuthToken,
  ) {
    let password = random_password();
    let mut users = InMemoryUserStore::new();
    users.add_user("admin", &password, AccessLevel::FullAccess);
    let user = users
      .authenticate("admin", &password)
      .expect("admin signs in");
    let token = users.create_token(&user);
    let store = Arc::new(SlowUserStore::new(users, delay));
    let service = SagittaService::with_user_store(
      Arc::new(crate::MemoryStore::new()),
      Arc::clone(&store) as Arc<dyn UserStore>,
    )
    .await
    .with_max_concurrent_authentications(max_authentications);
    (Arc::new(service), store, password, token)
  }

  /// Slow password checks run off the async workers: with every worker's worth of handshakes
  /// blocked in `authenticate`, a token-authenticated RPC still answers at once.
  #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
  async fn test_slow_authenticate_does_not_stall_other_rpcs() {
    let delay = std::time::Duration::from_millis(400);
    let (service, store, password, token) = slow_handshake_service(delay, 8).await;

    let header = basic_header(&format!("admin:{password}"));
    let handshakes: Vec<_> = (0..8)
      .map(|_| {
        let service = Arc::clone(&service);
        let header = header.clone();
        tokio::spawn(async move {
          service
            .authorize_handshake(None, &auth_metadata(Some(&header)), &[])
            .await
        })
      })
      .collect();
    // Let the handshakes reach the blocking pool.
    while store.active.load(std::sync::atomic::Ordering::SeqCst) == 0 {
      tokio::task::yield_now().await;
    }

    // The probe runs on a worker too, so it would starve if the password checks held them.
    let probe = {
      let service = Arc::clone(&service);
      tokio::spawn(async move {
        service
          .list_flights(token_request(Criteria::default(), &token))
          .await
          .map(|_| ())
      })
    };
    tokio::time::timeout(delay / 2, probe)
      .await
      .expect("ListFlights is not held behind the password checks")
      .expect("joined")
      .expect("a token-authenticated RPC is served");

    for handshake in handshakes {
      let token = handshake
        .await
        .expect("joined")
        .expect("handshake succeeds");
      assert!(token.is_some());
    }
  }

  /// Handshakes beyond the limit wait for a slot instead of all running at once, and still
  /// succeed.
  #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
  async fn test_handshakes_beyond_the_limit_wait() {
    // A limit above the worker count: work on the workers would cap the peak at 2, and no
    // semaphore would let all 8 run.
    let (service, store, password, _) =
      slow_handshake_service(std::time::Duration::from_millis(200), 3).await;

    let header = basic_header(&format!("admin:{password}"));
    let handshakes: Vec<_> = (0..8)
      .map(|_| {
        let service = Arc::clone(&service);
        let header = header.clone();
        tokio::spawn(async move {
          service
            .authorize_handshake(None, &auth_metadata(Some(&header)), &[])
            .await
        })
      })
      .collect();
    for handshake in handshakes {
      let token = handshake
        .await
        .expect("joined")
        .expect("handshake succeeds");
      assert!(token.is_some());
    }

    assert_eq!(store.peak.load(std::sync::atomic::Ordering::SeqCst), 3);
  }

  #[tokio::test]
  async fn test_zero_max_authentications_still_serves_one_at_a_time() {
    let (service, store, password, _) =
      slow_handshake_service(std::time::Duration::from_millis(1), 0).await;
    let token = service
      .authorize_handshake(
        None,
        &auth_metadata(Some(&basic_header(&format!("admin:{password}")))),
        &[],
      )
      .await
      .expect("handshake succeeds");
    assert!(token.is_some());
    assert_eq!(store.peak.load(std::sync::atomic::Ordering::SeqCst), 1);
  }

  /// The public constructors install no users, so the insecure test users cannot sign in.
  #[tokio::test]
  async fn test_public_constructor_refuses_insecure_test_users() {
    let services = [
      SagittaService::builder(Arc::new(crate::MemoryStore::new()))
        .build()
        .await,
      SagittaService::with_user_store(
        Arc::new(crate::MemoryStore::new()),
        Arc::new(InMemoryUserStore::new()),
      )
      .await,
    ];
    for service in &services {
      for (index, (username, _, _)) in crate::auth::INSECURE_TEST_USERS.iter().enumerate() {
        let password = random_password();
        let err = service
          .authorize_handshake(
            None,
            &auth_metadata(Some(&basic_header(&format!("{username}:{password}")))),
            &[],
          )
          .await
          .unwrap_err();
        assert_eq!(
          err.code(),
          tonic::Code::Unauthenticated,
          "test user {index}"
        );
      }
    }
  }

  /// The insecure constructor installs the test users with the passwords from their variables.
  #[tokio::test]
  async fn test_insecure_constructor_installs_test_users() {
    let passwords = [random_password(), random_password()];
    let users = InMemoryUserStore::insecure_test_users_from(|variable| {
      crate::auth::INSECURE_TEST_USERS
        .iter()
        .position(|(_, user_variable, _)| *user_variable == variable)
        .map(|index| passwords[index].clone())
    });
    let service =
      SagittaService::with_insecure_test_users(Arc::new(crate::MemoryStore::new()), users).await;
    for (index, (username, _, _)) in crate::auth::INSECURE_TEST_USERS.iter().enumerate() {
      assert!(
        service
          .user_store
          .authenticate(username, &passwords[index])
          .is_some(),
        "test user {index}"
      );
    }
  }

  /// The insecure constructor reads the variables, and never accepts a password it did not read.
  #[tokio::test]
  async fn test_insecure_constructor_reads_environment() {
    let service =
      SagittaService::new_with_insecure_test_users(Arc::new(crate::MemoryStore::new())).await;
    for (index, (username, _, _)) in crate::auth::INSECURE_TEST_USERS.iter().enumerate() {
      assert!(
        service
          .user_store
          .authenticate(username, &random_password())
          .is_none(),
        "test user {index}"
      );
    }
  }

  /// The builder and the built service each pass interception limits to the SQL engine.
  #[tokio::test]
  async fn test_interception_limits_reach_the_engine() {
    let store: Arc<dyn crate::Store> = Arc::new(crate::MemoryStore::new());
    let defaults = SagittaService::builder(store.clone()).build().await;
    assert_eq!(
      defaults.sql_engine.interception_limits(),
      crate::InterceptionLimits::default()
    );

    let limits = crate::InterceptionLimits {
      held_ttl: std::time::Duration::from_secs(1),
      max_held: 2,
      max_held_bytes: 3,
    };
    let built = SagittaService::builder(store.clone())
      .interception_limits(limits)
      .build()
      .await;
    assert_eq!(built.sql_engine.interception_limits(), limits);

    let later = defaults.with_interception_limits(limits);
    assert_eq!(later.sql_engine.interception_limits(), limits);
  }

  /// The builder takes the user store, catalog and schema names, interceptor, session
  /// extension and custom actions.
  #[tokio::test]
  async fn test_builder_sets_catalog_schema_and_extensions() {
    struct Interceptor;
    #[tonic::async_trait]
    impl crate::StatementInterceptor for Interceptor {
      async fn intercept_update(&self, _sql: &str) -> crate::SqlResult<Option<i64>> {
        Ok(Some(42))
      }
      async fn intercept_query(
        &self,
        _sql: &str,
      ) -> crate::SqlResult<Option<crate::QueryInterception>> {
        Ok(None)
      }
    }

    let password = random_password();
    let mut users = InMemoryUserStore::new();
    users.add_user("admin", &password, AccessLevel::FullAccess);
    let extension_applied = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let applied = extension_applied.clone();
    let service = SagittaService::builder(Arc::new(crate::MemoryStore::new()))
      .user_store(Arc::new(users))
      .catalog_name("warehouse")
      .default_schema("sales")
      .interceptor(Arc::new(Interceptor))
      .session_extension(Arc::new(move |_: &datafusion::prelude::SessionContext| {
        applied.store(true, std::sync::atomic::Ordering::SeqCst);
      }))
      .action(Arc::new(UppercaseAction))
      .build()
      .await;

    assert!(
      service
        .user_store
        .authenticate("admin", &password)
        .is_some()
    );
    assert_eq!(service.custom_actions.len(), 1);

    let column = |batches: Vec<Arc<arrow_array::RecordBatch>>, index: usize| -> Vec<String> {
      batches
        .iter()
        .flat_map(|batch| {
          let values = batch
            .column(index)
            .as_any()
            .downcast_ref::<arrow_array::StringArray>()
            .unwrap();
          (0..arrow_array::Array::len(values))
            .map(|row| values.value(row).to_string())
            .collect::<Vec<_>>()
        })
        .collect()
    };
    let (_, catalogs) = service
      .metadata_engine
      .execute_metadata_query(&MetadataQuery::GetCatalogs)
      .await
      .unwrap();
    assert_eq!(column(catalogs, 0), ["warehouse"]);
    let (_, schemas) = service
      .metadata_engine
      .execute_metadata_query(&MetadataQuery::GetDbSchemas {
        catalog: None,
        schema_filter_pattern: None,
      })
      .await
      .unwrap();
    assert_eq!(column(schemas.clone(), 0), ["warehouse"]);
    assert!(column(schemas, 1).contains(&"sales".to_string()));

    assert!(extension_applied.load(std::sync::atomic::Ordering::SeqCst));
    let affected = service
      .sql_engine
      .execute_statement_update_with_context(
        &arrow_flight::sql::CommandStatementUpdate {
          query: "DELETE FROM t".to_string(),
          transaction_id: None,
        },
        &InterceptContext::default(),
      )
      .await
      .unwrap();
    assert_eq!(affected.record_count, 42);
  }

  #[test]
  fn test_handshake_header_reads_basic_credentials() {
    let password = format!("pa:{}", random_password());
    let header = SagittaService::handshake_header(&auth_metadata(Some(&basic_header(&format!(
      "admin:{password}"
    )))));
    assert_eq!(
      header,
      Ok(HandshakeHeader::Basic("admin".to_string(), password))
    );
  }

  #[test]
  fn test_handshake_header_reads_bearer_and_absent() {
    assert_eq!(
      SagittaService::handshake_header(&auth_metadata(Some("Bearer abc"))),
      Ok(HandshakeHeader::Bearer(AuthToken::new("abc")))
    );
    assert_eq!(
      SagittaService::handshake_header(&auth_metadata(None)),
      Ok(HandshakeHeader::Absent)
    );
  }

  #[test]
  fn test_handshake_header_reads_schemes_in_any_case() {
    assert_eq!(
      SagittaService::handshake_header(&auth_metadata(Some("basic YTpi"))),
      Ok(HandshakeHeader::Basic("a".to_string(), "b".to_string()))
    );
    assert_eq!(
      SagittaService::handshake_header(&auth_metadata(Some("BEARER  abc "))),
      Ok(HandshakeHeader::Bearer(AuthToken::new("abc")))
    );
  }

  #[test]
  fn test_handshake_header_refuses_a_repeated_or_empty_header() {
    let mut repeated = auth_metadata(Some("Bearer abc"));
    repeated.append(
      "authorization",
      tonic::metadata::MetadataValue::from_static("Bearer def"),
    );
    assert_eq!(
      SagittaService::handshake_header(&repeated),
      Err(HandshakeOutcome::MalformedCredentials)
    );
    assert_eq!(
      SagittaService::handshake_header(&auth_metadata(Some("Bearer"))),
      Err(HandshakeOutcome::MalformedCredentials)
    );
  }

  #[test]
  fn test_handshake_header_refuses_malformed_and_other_schemes() {
    let non_utf8 = format!("Basic {}", BASE64_STANDARD.encode([0xff, 0xfe, b':']));
    for value in [
      "Basic not-base64!!".to_string(),
      basic_header("no-colon-here"),
      non_utf8,
    ] {
      assert_eq!(
        SagittaService::handshake_header(&auth_metadata(Some(&value))),
        Err(HandshakeOutcome::MalformedCredentials),
        "{value}"
      );
    }
    let mut non_ascii = tonic::metadata::MetadataMap::new();
    non_ascii.insert(
      "authorization",
      tonic::metadata::MetadataValue::try_from(&b"Basic \xe9"[..]).unwrap(),
    );
    assert_eq!(
      SagittaService::handshake_header(&non_ascii),
      Err(HandshakeOutcome::MalformedCredentials)
    );
    for value in ["Digest abc", "Token abc"] {
      assert_eq!(
        SagittaService::handshake_header(&auth_metadata(Some(value))),
        Err(HandshakeOutcome::UnsupportedScheme),
        "{value}"
      );
    }
  }

  #[tokio::test]
  async fn test_handshake_refuses_malformed_basic_header() {
    let (service, _) = handshake_service().await;
    for value in ["Basic not-base64!!".to_string(), basic_header("no-colon")] {
      let err = service
        .authorize_handshake(None, &auth_metadata(Some(&value)), &[])
        .await
        .unwrap_err();
      assert_eq!(err.code(), tonic::Code::Unauthenticated, "{value}");
      assert!(err.message().contains("malformed credentials"), "{value}");
    }
  }

  #[tokio::test]
  async fn test_handshake_refuses_unknown_scheme() {
    let (service, _) = handshake_service().await;
    let err = service
      .authorize_handshake(None, &auth_metadata(Some("Digest abc")), &[])
      .await
      .unwrap_err();
    assert_eq!(err.code(), tonic::Code::Unauthenticated);
    assert_eq!(err.message(), "unsupported authorization scheme");
  }

  #[tokio::test]
  async fn test_handshake_basic_header_and_payload_issue_tokens() {
    let (service, password) = handshake_service().await;
    let token = service
      .authorize_handshake(
        None,
        &auth_metadata(Some(&basic_header(&format!("admin:{password}")))),
        &[],
      )
      .await
      .unwrap()
      .unwrap();
    assert!(service.user_store.user_for_token(&token).is_some());

    let payload = BasicAuth {
      username: "admin".to_string(),
      password,
    }
    .encode_to_vec();
    let token = service
      .authorize_handshake(None, &auth_metadata(None), &payload)
      .await
      .unwrap()
      .unwrap();
    assert!(service.user_store.user_for_token(&token).is_some());

    let wrong = BasicAuth {
      username: "admin".to_string(),
      password: random_password(),
    }
    .encode_to_vec();
    let err = service
      .authorize_handshake(None, &auth_metadata(None), &wrong)
      .await
      .unwrap_err();
    assert_eq!(err.code(), tonic::Code::Unauthenticated);

    let err = service
      .authorize_handshake(None, &auth_metadata(None), b"\xff\xff")
      .await
      .unwrap_err();
    assert_eq!(err.code(), tonic::Code::InvalidArgument);
  }

  /// Records the peer each `authenticate_from` call receives.
  struct PeerRecordingStore {
    inner: InMemoryUserStore,
    peers: std::sync::Mutex<Vec<Option<std::net::SocketAddr>>>,
  }

  impl UserStore for PeerRecordingStore {
    fn authenticate(&self, _: &str, _: &str) -> Option<crate::User> {
      unreachable!("the handshake calls authenticate_from")
    }

    fn authenticate_from(
      &self,
      peer: Option<std::net::SocketAddr>,
      username: &str,
      password: &str,
    ) -> Option<crate::User> {
      self.peers.lock().unwrap().push(peer);
      self.inner.authenticate(username, password)
    }

    fn user_for_token(&self, token: &crate::AuthToken) -> Option<crate::User> {
      self.inner.user_for_token(token)
    }

    fn create_token(&self, user: &crate::User) -> crate::AuthToken {
      self.inner.create_token(user)
    }
  }

  /// Basic credentials in the header or the payload reach the store with the handshake's peer,
  /// or `None` when it has none, and a wrong password still does.
  #[tokio::test]
  async fn test_handshake_passes_peer_to_user_store() {
    let password = random_password();
    let mut users = InMemoryUserStore::new();
    users.add_user("admin", &password, AccessLevel::FullAccess);
    let store = Arc::new(PeerRecordingStore {
      inner: users,
      peers: std::sync::Mutex::new(Vec::new()),
    });
    let service = SagittaService::with_user_store(
      Arc::new(crate::MemoryStore::new()),
      Arc::clone(&store) as Arc<dyn UserStore>,
    )
    .await;
    let peer: std::net::SocketAddr = "192.0.2.7:40123".parse().unwrap();

    let header = auth_metadata(Some(&basic_header(&format!("admin:{password}"))));
    assert!(
      service
        .authorize_handshake(Some(peer), &header, &[])
        .await
        .unwrap()
        .is_some()
    );
    let payload = BasicAuth {
      username: "admin".to_string(),
      password: random_password(),
    }
    .encode_to_vec();
    assert!(
      service
        .authorize_handshake(None, &auth_metadata(None), &payload)
        .await
        .is_err()
    );
    assert_eq!(*store.peers.lock().unwrap(), [Some(peer), None]);
  }

  /// A store that implements only `authenticate` still signs callers in through the default
  /// `authenticate_from`.
  #[test]
  fn test_authenticate_from_defaults_to_authenticate() {
    let password = random_password();
    let mut users = InMemoryUserStore::new();
    users.add_user("admin", &password, AccessLevel::FullAccess);
    let peer = Some("192.0.2.7:40123".parse().unwrap());
    assert!(users.authenticate_from(peer, "admin", &password).is_some());
    assert!(
      users
        .authenticate_from(None, "admin", &random_password())
        .is_none()
    );
  }

  #[tokio::test]
  async fn test_handshake_refreshes_valid_bearer_and_refuses_invalid() {
    let (service, password) = handshake_service().await;
    let user = service.user_store.authenticate("admin", &password).unwrap();
    let old = service.user_store.create_token(&user);

    let fresh = service
      .authorize_handshake(None, &auth_metadata(Some(&format!("Bearer {old}"))), &[])
      .await
      .unwrap()
      .unwrap();
    assert_ne!(fresh, old);
    assert_eq!(
      service.user_store.user_for_token(&fresh).unwrap().username,
      "admin"
    );
    // The refreshed token is revoked, so refreshing never fills the user's token cap.
    assert!(service.user_store.user_for_token(&old).is_none());
    let mut current = fresh;
    for _ in 0..200 {
      current = service
        .authorize_handshake(
          None,
          &auth_metadata(Some(&format!("Bearer {current}"))),
          &[],
        )
        .await
        .unwrap()
        .unwrap();
    }
    assert!(service.user_store.user_for_token(&current).is_some());

    let err = service
      .authorize_handshake(None, &auth_metadata(Some("Bearer not-a-token")), &[])
      .await
      .unwrap_err();
    assert_eq!(err.code(), tonic::Code::Unauthenticated);
    assert_eq!(err.message(), "invalid or expired token");
  }

  #[tokio::test]
  async fn test_handshake_anonymous_only_when_enabled() {
    let (service, _) = handshake_service().await;
    let err = service
      .authorize_handshake(None, &auth_metadata(None), &[])
      .await
      .unwrap_err();
    assert_eq!(err.code(), tonic::Code::Unauthenticated);
    assert_eq!(err.message(), "missing credentials");

    let service = service.with_anonymous_handshake(true);
    assert!(
      service
        .authorize_handshake(None, &auth_metadata(None), &[])
        .await
        .unwrap()
        .is_none()
    );
    // Opting in does not admit a malformed header.
    assert!(
      service
        .authorize_handshake(None, &auth_metadata(Some("Basic !!")), &[])
        .await
        .is_err()
    );
  }

  #[test]
  fn test_handshake_outcomes_are_counted() {
    use metrics_util::debugging::{DebugValue, DebuggingRecorder};

    // The metrics are recorded on the calling task, so a current-thread runtime keeps them under
    // this thread's local recorder.
    let runtime = tokio::runtime::Builder::new_current_thread()
      .enable_all()
      .build()
      .expect("runtime");
    let (service, password) = runtime.block_on(handshake_service());
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    metrics::with_local_recorder(&recorder, || {
      runtime.block_on(async {
        let _ = service
          .authorize_handshake(
            None,
            &auth_metadata(Some(&basic_header(&format!("admin:{password}")))),
            &[],
          )
          .await;
        let _ = service
          .authorize_handshake(None, &auth_metadata(Some("Basic !!")), &[])
          .await;
        let _ = service
          .authorize_handshake(None, &auth_metadata(Some("Digest x")), &[])
          .await;
        let _ = service
          .authorize_handshake(None, &auth_metadata(None), &[])
          .await;
      });
    });

    let mut outcomes: Vec<(String, u64)> = snapshotter
      .snapshot()
      .into_vec()
      .into_iter()
      .filter(|(key, ..)| key.key().name() == "sagitta_flight_rpc_handshakes_total")
      .map(|(key, _, _, value)| {
        let outcome = key
          .key()
          .labels()
          .find(|l| l.key() == "outcome")
          .unwrap()
          .value()
          .to_string();
        let DebugValue::Counter(count) = value else {
          panic!("not a counter")
        };
        (outcome, count)
      })
      .collect();
    outcomes.sort();
    assert_eq!(
      outcomes,
      vec![
        ("authenticated".to_string(), 1),
        ("malformed_credentials".to_string(), 1),
        ("missing_credentials".to_string(), 1),
        ("unsupported_scheme".to_string(), 1),
      ]
    );
  }

  #[test]
  fn test_handshake_outcome_labels_are_distinct() {
    let outcomes = [
      HandshakeOutcome::Authenticated,
      HandshakeOutcome::Refreshed,
      HandshakeOutcome::Anonymous,
      HandshakeOutcome::MissingCredentials,
      HandshakeOutcome::MalformedCredentials,
      HandshakeOutcome::UnsupportedScheme,
      HandshakeOutcome::InvalidCredentials,
      HandshakeOutcome::InvalidToken,
      HandshakeOutcome::Refused,
      HandshakeOutcome::Busy,
    ];
    let labels: std::collections::HashSet<_> = outcomes.iter().map(|o| o.label()).collect();
    assert_eq!(labels.len(), outcomes.len());
  }

  /// Refuses every handshake as overloaded, with its own reason.
  struct SheddingStore;

  impl UserStore for SheddingStore {
    fn authenticate(&self, _: &str, _: &str) -> Option<crate::User> {
      unreachable!("the handshake calls try_authenticate_from")
    }

    fn try_authenticate_from(
      &self,
      _: Option<std::net::SocketAddr>,
      _: &str,
      _: &str,
    ) -> crate::Result<Option<crate::User>> {
      let reason = crate::ErrorReason::new("VERIFY_LIMIT", "store.example.com")
        .with_retry_after(std::time::Duration::from_millis(50));
      Err(crate::Error::ResourceExhausted("too many sign-ins".to_string()).with_reason(reason))
    }

    fn user_for_token(&self, _: &crate::AuthToken) -> Option<crate::User> {
      None
    }

    fn create_token(&self, _: &crate::User) -> crate::AuthToken {
      unreachable!("no user signs in")
    }
  }

  /// A store's refusal reaches the client with its code and reason, not as `UNAUTHENTICATED`.
  #[tokio::test]
  async fn test_user_store_refusal_reaches_the_client() {
    use tonic_types::StatusExt;

    let service =
      SagittaService::with_user_store(Arc::new(crate::MemoryStore::new()), Arc::new(SheddingStore))
        .await;
    let status = service
      .authorize_handshake(
        None,
        &auth_metadata(Some(&basic_header("admin:secret"))),
        &[],
      )
      .await
      .unwrap_err();
    assert_eq!(status.code(), tonic::Code::ResourceExhausted, "{status}");
    let info = status.get_details_error_info().expect("reason sent");
    assert_eq!(info.reason, "VERIFY_LIMIT");
    assert!(status.get_details_retry_info().is_some());

    // The payload form is refused the same way.
    let payload = BasicAuth {
      username: "admin".to_string(),
      password: "secret".to_string(),
    }
    .encode_to_vec();
    let status = service
      .authorize_handshake(None, &auth_metadata(None), &payload)
      .await
      .unwrap_err();
    assert_eq!(status.code(), tonic::Code::ResourceExhausted, "{status}");
  }

  /// A store that implements only `authenticate` keeps signing callers in, and refusing wrong
  /// passwords as `None`, through the default `try_authenticate_from`.
  #[test]
  fn test_try_authenticate_from_defaults_to_authenticate_from() {
    let password = random_password();
    let mut users = InMemoryUserStore::new();
    users.add_user("admin", &password, AccessLevel::FullAccess);
    assert!(
      users
        .try_authenticate_from(None, "admin", &password)
        .unwrap()
        .is_some()
    );
    assert!(
      users
        .try_authenticate_from(None, "admin", &random_password())
        .unwrap()
        .is_none()
    );
  }

  /// A handshake that waits for a slot longer than the bound is refused as busy, with sagitta's
  /// reason, while the one holding the slot still succeeds.
  #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
  async fn test_handshake_wait_is_bounded() {
    use tonic_types::StatusExt;

    let (service, store, password, _) =
      slow_handshake_service(std::time::Duration::from_millis(500), 1).await;
    let service = Arc::new(
      Arc::into_inner(service)
        .expect("sole owner")
        .with_max_authentication_wait(std::time::Duration::from_millis(20)),
    );
    let header = basic_header(&format!("admin:{password}"));

    let first = {
      let service = Arc::clone(&service);
      let header = header.clone();
      tokio::spawn(async move {
        service
          .authorize_handshake(None, &auth_metadata(Some(&header)), &[])
          .await
      })
    };
    while store.active.load(std::sync::atomic::Ordering::SeqCst) == 0 {
      tokio::task::yield_now().await;
    }

    let status = service
      .authorize_handshake(None, &auth_metadata(Some(&header)), &[])
      .await
      .unwrap_err();
    assert_eq!(status.code(), tonic::Code::ResourceExhausted, "{status}");
    let info = status.get_details_error_info().expect("reason sent");
    assert_eq!(info.reason, "TOO_MANY_HANDSHAKES");
    assert_eq!(info.domain, crate::ERROR_DOMAIN);

    let token = first.await.expect("joined").expect("handshake succeeds");
    assert!(token.is_some());
  }

  /// Refuses by username: `shed` as overloaded, `denied` as bad credentials, and `slow` after
  /// holding its slot a while.
  struct RefusingStore {
    active: std::sync::atomic::AtomicUsize,
  }

  impl UserStore for RefusingStore {
    fn authenticate(&self, _: &str, _: &str) -> Option<crate::User> {
      unreachable!("the handshake calls try_authenticate_from")
    }

    fn try_authenticate_from(
      &self,
      _: Option<std::net::SocketAddr>,
      username: &str,
      _: &str,
    ) -> crate::Result<Option<crate::User>> {
      match username {
        "shed" => Err(crate::Error::ResourceExhausted("shedding".to_string())),
        "denied" => Err(crate::Error::Unauthenticated("denied".to_string())),
        _ => {
          self
            .active
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
          std::thread::sleep(std::time::Duration::from_millis(300));
          Ok(None)
        }
      }
    }

    fn user_for_token(&self, _: &crate::AuthToken) -> Option<crate::User> {
      None
    }

    fn create_token(&self, _: &crate::User) -> crate::AuthToken {
      unreachable!("no user signs in")
    }
  }

  /// A store's `UNAUTHENTICATED` counts as invalid credentials, any other refusal as refused, and
  /// a handshake that outwaits the bound as busy.
  #[test]
  fn test_handshake_refusals_are_counted() {
    use metrics_util::debugging::{DebugValue, DebuggingRecorder};

    let runtime = tokio::runtime::Builder::new_current_thread()
      .enable_all()
      .build()
      .expect("runtime");
    let store = Arc::new(RefusingStore {
      active: std::sync::atomic::AtomicUsize::new(0),
    });
    let service = Arc::new(
      runtime
        .block_on(SagittaService::with_user_store(
          Arc::new(crate::MemoryStore::new()),
          Arc::clone(&store) as Arc<dyn UserStore>,
        ))
        .with_max_concurrent_authentications(1)
        .with_max_authentication_wait(std::time::Duration::from_millis(20)),
    );
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    metrics::with_local_recorder(&recorder, || {
      runtime.block_on(async {
        let shed = auth_metadata(Some(&basic_header("shed:x")));
        let status = service
          .authorize_handshake(None, &shed, &[])
          .await
          .unwrap_err();
        assert_eq!(status.code(), tonic::Code::ResourceExhausted);
        let denied = auth_metadata(Some(&basic_header("denied:x")));
        let status = service
          .authorize_handshake(None, &denied, &[])
          .await
          .unwrap_err();
        assert_eq!(status.code(), tonic::Code::Unauthenticated);

        let slow = auth_metadata(Some(&basic_header("slow:x")));
        let first = {
          let service = Arc::clone(&service);
          let slow = slow.clone();
          tokio::spawn(async move { service.authorize_handshake(None, &slow, &[]).await })
        };
        while store.active.load(std::sync::atomic::Ordering::SeqCst) == 0 {
          tokio::task::yield_now().await;
        }
        let status = service
          .authorize_handshake(None, &slow, &[])
          .await
          .unwrap_err();
        assert_eq!(status.code(), tonic::Code::ResourceExhausted);
        assert!(first.await.expect("joined").is_err());
      });
    });

    let mut outcomes: Vec<(String, u64)> = snapshotter
      .snapshot()
      .into_vec()
      .into_iter()
      .filter(|(key, ..)| key.key().name() == "sagitta_flight_rpc_handshakes_total")
      .map(|(key, _, _, value)| {
        let outcome = key
          .key()
          .labels()
          .find(|l| l.key() == "outcome")
          .unwrap()
          .value()
          .to_string();
        let DebugValue::Counter(count) = value else {
          panic!("not a counter")
        };
        (outcome, count)
      })
      .collect();
    outcomes.sort();
    assert_eq!(
      outcomes,
      vec![
        ("busy".to_string(), 1),
        ("invalid_credentials".to_string(), 2),
        ("refused".to_string(), 1),
      ]
    );
  }

  /// The server's handshake settings reach the service, a zero wait as no bound.
  #[tokio::test]
  async fn test_authentication_config_reaches_the_service() {
    let server = crate::config::ServerConfig {
      max_concurrent_authentications: 3,
      max_authentication_wait_ms: 250,
      ..crate::config::ServerConfig::default()
    };
    let service = SagittaService::builder(Arc::new(crate::MemoryStore::new()))
      .build()
      .await
      .with_authentication_config(&server);
    assert_eq!(service.auth_permits.available_permits(), 3);
    assert_eq!(
      service.auth_wait,
      Some(std::time::Duration::from_millis(250))
    );

    let server = crate::config::ServerConfig {
      max_authentication_wait_ms: 0,
      ..server
    };
    let service = service.with_authentication_config(&server);
    assert_eq!(service.auth_wait, None);

    let defaults = SagittaService::builder(Arc::new(crate::MemoryStore::new()))
      .build()
      .await;
    assert_eq!(
      defaults.auth_wait,
      Some(std::time::Duration::from_millis(
        DEFAULT_MAX_AUTHENTICATION_WAIT_MS
      ))
    );
  }

  /// A zero bound waits for a slot as long as it takes.
  #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
  async fn test_zero_handshake_wait_is_unbounded() {
    let (service, _, password, _) =
      slow_handshake_service(std::time::Duration::from_millis(50), 1).await;
    let service = Arc::new(
      Arc::into_inner(service)
        .expect("sole owner")
        .with_max_authentication_wait(std::time::Duration::ZERO),
    );
    let header = basic_header(&format!("admin:{password}"));
    let handshakes: Vec<_> = (0..3)
      .map(|_| {
        let service = Arc::clone(&service);
        let header = header.clone();
        tokio::spawn(async move {
          service
            .authorize_handshake(None, &auth_metadata(Some(&header)), &[])
            .await
        })
      })
      .collect();
    for handshake in handshakes {
      assert!(
        handshake
          .await
          .expect("joined")
          .expect("succeeds")
          .is_some()
      );
    }
  }

  /// arrow-rs's `FlightSqlServiceClient` re-handshakes with `Bearer <token>`
  /// in place of its Basic header; it must get a fresh token or an explicit
  /// refusal, never OK with no token.
  #[tokio::test]
  async fn test_arrow_rs_client_rehandshake_gets_fresh_token_or_refusal() {
    use arrow_flight::flight_service_server::FlightServiceServer;
    use arrow_flight::sql::client::FlightSqlServiceClient;
    use tonic::transport::server::TcpIncoming;
    use tonic::transport::{Channel, Server};

    let mut users = InMemoryUserStore::with_token_ttl(1);
    let password = random_password();
    users.add_user("alice", &password, AccessLevel::FullAccess);
    let service =
      SagittaService::with_user_store(Arc::new(crate::MemoryStore::new()), Arc::new(users)).await;
    let incoming = TcpIncoming::bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let addr = incoming.local_addr().unwrap();
    let server = tokio::spawn(
      Server::builder()
        .add_service(FlightServiceServer::new(service))
        .serve_with_incoming(incoming),
    );
    let channel = Channel::from_shared(format!("http://{addr}"))
      .unwrap()
      .connect()
      .await
      .unwrap();

    let mut client = FlightSqlServiceClient::new(channel.clone());
    let first = client.handshake("alice", &password).await.unwrap();
    assert!(!first.is_empty());
    assert_eq!(client.token().unwrap().as_bytes(), first.as_ref());

    // A live token is exchanged for a fresh one.
    let second = client.handshake("alice", &password).await.unwrap();
    assert!(!second.is_empty());
    assert_ne!(first, second);
    assert_eq!(client.token().unwrap().as_bytes(), second.as_ref());

    // Once it expires, the re-handshake is refused rather than answered empty.
    tokio::time::sleep(std::time::Duration::from_millis(1100)).await;
    let err = client.handshake("alice", &password).await.unwrap_err();
    assert!(
      err.to_string().contains("invalid or expired token"),
      "{err}"
    );

    // A client without a token still authenticates with Basic.
    let mut fresh_client = FlightSqlServiceClient::new(channel);
    assert!(
      !fresh_client
        .handshake("alice", &password)
        .await
        .unwrap()
        .is_empty()
    );

    server.abort();
  }

  // ===== DoExchange store/query mode Tests =====

  #[tokio::test]
  async fn test_do_exchange_store_mode() {
    use crate::MemoryStore;
    use arrow_array::builder::Int64Builder;
    use arrow_flight::encode::FlightDataEncoderBuilder;
    use arrow_schema::{DataType, Field, Schema};
    use futures::StreamExt;

    let store = Arc::new(MemoryStore::new());
    let service = SagittaService::builder(store.clone()).build().await;

    let schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Int64, false)]));
    let mut builder = Int64Builder::new();
    for i in 0..5i64 {
      builder.append_value(i);
    }
    let batch =
      arrow_array::RecordBatch::try_new(schema.clone(), vec![Arc::new(builder.finish())]).unwrap();

    let descriptor = FlightDescriptor::new_path(vec![
      "exchange".to_string(),
      "store".to_string(),
      "dest".to_string(),
      "table".to_string(),
    ]);

    let batch_stream = futures::stream::once(async move { Ok(batch) });
    let flight_stream = FlightDataEncoderBuilder::new()
      .with_schema(schema)
      .with_flight_descriptor(Some(descriptor))
      .build(batch_stream);

    let flight_data: Vec<FlightData> = flight_stream.map(|r| r.unwrap()).collect().await;
    let stream = futures::stream::iter(flight_data.into_iter().map(Ok));
    let result = service
      .do_exchange_inner(stream, &InterceptContext::default())
      .await
      .unwrap();

    assert!(!result.is_empty());

    // Verify data was written to store
    let dest_path = DataPath::from(vec!["dest", "table"]);
    assert!(store.contains(&dest_path).await.unwrap());
    assert_eq!(store.get(&dest_path).await.unwrap().total_records, Some(5));
  }

  #[tokio::test]
  async fn test_do_exchange_store_missing_data_path_error() {
    use crate::MemoryStore;
    use arrow_flight::encode::FlightDataEncoderBuilder;
    use arrow_schema::{DataType, Field, Schema};
    use futures::StreamExt;

    let store = Arc::new(MemoryStore::new());
    let service = SagittaService::builder(store).build().await;

    let schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Int64, false)]));

    // Path only has "exchange/store" with no data path
    let descriptor = FlightDescriptor::new_path(vec!["exchange".to_string(), "store".to_string()]);

    let batch_stream = futures::stream::empty::<
      Result<arrow_array::RecordBatch, arrow_flight::error::FlightError>,
    >();
    let flight_stream = FlightDataEncoderBuilder::new()
      .with_schema(schema)
      .with_flight_descriptor(Some(descriptor))
      .build(batch_stream);

    let flight_data: Vec<FlightData> = flight_stream.map(|r| r.unwrap()).collect().await;
    let stream = futures::stream::iter(flight_data.into_iter().map(Ok));
    let result = service
      .do_exchange_inner(stream, &InterceptContext::default())
      .await;

    let status = result.unwrap_err();
    assert_eq!(status.code(), tonic::Code::InvalidArgument);
    assert!(
      status.message().contains("exchange/store/<data_path...>"),
      "{status}"
    );
  }

  #[tokio::test]
  async fn test_do_exchange_query_mode_is_refused() {
    use crate::MemoryStore;
    use arrow_flight::{FlightData, encode::FlightDataEncoderBuilder, error::FlightError};
    use arrow_schema::{DataType, Field, Schema};
    use futures::StreamExt;

    let service = SagittaService::builder(Arc::new(MemoryStore::new()))
      .build()
      .await;
    let secret = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(secret.path(), "secret\n").unwrap();

    let schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Int64, false)]));
    let descriptor = FlightDescriptor::new_path(vec!["exchange".to_string(), "query".to_string()]);
    let empty_stream = futures::stream::empty::<Result<arrow_array::RecordBatch, FlightError>>();
    let mut flight_data_vec: Vec<FlightData> = FlightDataEncoderBuilder::new()
      .with_schema(schema)
      .with_flight_descriptor(Some(descriptor))
      .build(empty_stream)
      .map(|r| r.unwrap())
      .collect()
      .await;
    if let Some(first) = flight_data_vec.first_mut() {
      first.app_metadata = bytes::Bytes::from(format!(
        "CREATE EXTERNAL TABLE leak (l VARCHAR) STORED AS CSV LOCATION '{}'",
        secret.path().display()
      ));
    }

    let stream = futures::stream::iter(flight_data_vec.into_iter().map(Ok));
    let err = service
      .do_exchange_inner(stream, &InterceptContext::default())
      .await
      .unwrap_err();

    assert_eq!(err.code(), tonic::Code::InvalidArgument);
    assert!(err.message().contains("unknown exchange mode"), "{err}");
    assert!(
      !service
        .sql_engine
        .session_ctx()
        .table_exist("leak")
        .unwrap()
    );
  }

  #[tokio::test]
  async fn test_do_exchange_query_mode_empty_sql_error() {
    use crate::MemoryStore;
    use arrow_flight::{FlightData, encode::FlightDataEncoderBuilder, error::FlightError};
    use arrow_schema::{DataType, Field, Schema};
    use futures::StreamExt;

    let store = Arc::new(MemoryStore::new());
    let service = SagittaService::builder(store).build().await;

    let schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Int64, false)]));
    let descriptor = FlightDescriptor::new_path(vec!["exchange".to_string(), "query".to_string()]);

    let empty_stream = futures::stream::empty::<Result<arrow_array::RecordBatch, FlightError>>();
    let mut flight_data_vec: Vec<FlightData> = FlightDataEncoderBuilder::new()
      .with_schema(schema)
      .with_flight_descriptor(Some(descriptor))
      .build(empty_stream)
      .map(|r| r.unwrap())
      .collect()
      .await;

    // Leave app_metadata empty → should return InvalidArgument
    if let Some(first) = flight_data_vec.first_mut() {
      first.app_metadata = bytes::Bytes::new();
    }

    let stream = futures::stream::iter(flight_data_vec.into_iter().map(Ok));
    let result = service
      .do_exchange_inner(stream, &InterceptContext::default())
      .await;
    assert!(result.is_err());
    assert_eq!(result.unwrap_err().code(), tonic::Code::InvalidArgument);
  }

  /// A [`Store`] that refuses table `billing` to the caller it was scoped for, and lists only the
  /// other tables.
  /// Hides and refuses every `billing` table and the explicitly created `hidden` schema; with
  /// `refuse_list`, refuses every listing instead. While `scan_refusal` holds an error, every scan
  /// fails with it.
  struct DenyBilling {
    inner: Arc<dyn crate::Store>,
    refuse_list: bool,
    scan_refusal: ScanRefusal,
  }

  /// The error a scoped store's scans fail with, when set.
  type ScanRefusal = Arc<std::sync::Mutex<Option<fn() -> crate::Error>>>;

  impl DenyBilling {
    fn check(path: &DataPath) -> crate::Result<()> {
      if path
        .segments()
        .last()
        .is_some_and(|table| table == "billing")
      {
        return Err(crate::Error::PermissionDenied(
          "billing is not yours".to_string(),
        ));
      }
      Ok(())
    }
  }

  #[async_trait::async_trait]
  impl crate::Store for DenyBilling {
    async fn scan_stream(
      &self,
      path: &DataPath,
      req: &crate::ScanRequest<'_>,
    ) -> crate::Result<datafusion::execution::SendableRecordBatchStream> {
      if let Some(refusal) = *self.scan_refusal.lock().unwrap() {
        return Err(refusal());
      }
      Self::check(path)?;
      self.inner.scan_stream(path, req).await
    }
    async fn list(&self, schema_filter: Option<&str>) -> crate::Result<Vec<Dataset>> {
      if self.refuse_list {
        return Err(crate::Error::PermissionDenied(
          "listing is not yours".to_string(),
        ));
      }
      let all = self.inner.list(schema_filter).await?;
      Ok(
        all
          .into_iter()
          .filter(|d| Self::check(&d.path).is_ok())
          .collect(),
      )
    }
    async fn get(&self, path: &DataPath) -> crate::Result<Dataset> {
      Self::check(path)?;
      self.inner.get(path).await
    }
    async fn get_schema(&self, path: &DataPath) -> crate::Result<arrow_schema::SchemaRef> {
      Self::check(path)?;
      self.inner.get_schema(path).await
    }
    async fn get_batches(
      &self,
      path: &DataPath,
    ) -> crate::Result<datafusion::execution::SendableRecordBatchStream> {
      Self::check(path)?;
      self.inner.get_batches(path).await
    }
    async fn put(
      &self,
      path: DataPath,
      schema: arrow_schema::SchemaRef,
      batches: Vec<arrow_array::RecordBatch>,
    ) -> crate::Result<()> {
      Self::check(&path)?;
      self.inner.put(path, schema, batches).await
    }
    async fn append_batches(
      &self,
      path: &DataPath,
      batches: Vec<arrow_array::RecordBatch>,
    ) -> crate::Result<()> {
      Self::check(path)?;
      self.inner.append_batches(path, batches).await
    }
    async fn truncate(&self, path: &DataPath) -> crate::Result<()> {
      Self::check(path)?;
      self.inner.truncate(path).await
    }
    async fn update_schema(
      &self,
      path: &DataPath,
      schema: arrow_schema::SchemaRef,
    ) -> crate::Result<()> {
      Self::check(path)?;
      self.inner.update_schema(path, schema).await
    }
    async fn contains(&self, path: &DataPath) -> crate::Result<bool> {
      Self::check(path)?;
      self.inner.contains(path).await
    }
    async fn remove(&self, path: &DataPath) -> crate::Result<()> {
      Self::check(path)?;
      self.inner.remove(path).await
    }
    async fn copy(&self, src: &DataPath, dst: DataPath) -> crate::Result<()> {
      Self::check(src)?;
      Self::check(&dst)?;
      self.inner.copy(src, dst).await
    }
    async fn rename(&self, src: &DataPath, dst: DataPath) -> crate::Result<()> {
      Self::check(src)?;
      Self::check(&dst)?;
      self.inner.rename(src, dst).await
    }
    async fn create_schema(&self, name: &str) -> crate::Result<()> {
      self.inner.create_schema(name).await
    }
    async fn drop_schema(&self, name: &str) -> crate::Result<bool> {
      self.inner.drop_schema(name).await
    }
    async fn list_schemas(&self) -> crate::Result<Vec<String>> {
      let all = self.inner.list_schemas().await?;
      Ok(all.into_iter().filter(|s| s != "hidden").collect())
    }
    async fn schema_exists(&self, name: &str) -> crate::Result<bool> {
      self.inner.schema_exists(name).await
    }
  }

  /// A store that scopes `bob` and `carol` to [`DenyBilling`], refuses `mallory` any store, and
  /// records every caller it is asked for.
  struct ScopedStore {
    inner: Arc<dyn crate::Store>,
    seen: Arc<std::sync::Mutex<Vec<Option<String>>>>,
    scan_refusal: ScanRefusal,
  }

  #[async_trait::async_trait]
  impl crate::Store for ScopedStore {
    async fn for_caller(
      &self,
      ctx: &InterceptContext,
    ) -> crate::Result<Option<Arc<dyn crate::Store>>> {
      self.seen.lock().unwrap().push(ctx.principal.clone());
      match ctx.principal.as_deref() {
        Some(principal @ ("bob" | "carol")) => Ok(Some(Arc::new(DenyBilling {
          inner: self.inner.clone(),
          refuse_list: principal == "carol",
          scan_refusal: self.scan_refusal.clone(),
        }))),
        Some("mallory") => Err(crate::Error::PermissionDenied(
          "mallory may use no store".to_string(),
        )),
        _ => Ok(None),
      }
    }
    async fn list(&self, schema_filter: Option<&str>) -> crate::Result<Vec<Dataset>> {
      self.inner.list(schema_filter).await
    }
    async fn get(&self, path: &DataPath) -> crate::Result<Dataset> {
      self.inner.get(path).await
    }
    async fn get_schema(&self, path: &DataPath) -> crate::Result<arrow_schema::SchemaRef> {
      self.inner.get_schema(path).await
    }
    async fn get_batches(
      &self,
      path: &DataPath,
    ) -> crate::Result<datafusion::execution::SendableRecordBatchStream> {
      self.inner.get_batches(path).await
    }
    async fn put(
      &self,
      path: DataPath,
      schema: arrow_schema::SchemaRef,
      batches: Vec<arrow_array::RecordBatch>,
    ) -> crate::Result<()> {
      self.inner.put(path, schema, batches).await
    }
    async fn append_batches(
      &self,
      path: &DataPath,
      batches: Vec<arrow_array::RecordBatch>,
    ) -> crate::Result<()> {
      self.inner.append_batches(path, batches).await
    }
    async fn truncate(&self, path: &DataPath) -> crate::Result<()> {
      self.inner.truncate(path).await
    }
    async fn update_schema(
      &self,
      path: &DataPath,
      schema: arrow_schema::SchemaRef,
    ) -> crate::Result<()> {
      self.inner.update_schema(path, schema).await
    }
    async fn contains(&self, path: &DataPath) -> crate::Result<bool> {
      self.inner.contains(path).await
    }
    async fn remove(&self, path: &DataPath) -> crate::Result<()> {
      self.inner.remove(path).await
    }
    async fn copy(&self, src: &DataPath, dst: DataPath) -> crate::Result<()> {
      self.inner.copy(src, dst).await
    }
    async fn rename(&self, src: &DataPath, dst: DataPath) -> crate::Result<()> {
      self.inner.rename(src, dst).await
    }
    async fn create_schema(&self, name: &str) -> crate::Result<()> {
      self.inner.create_schema(name).await
    }
    async fn drop_schema(&self, name: &str) -> crate::Result<bool> {
      self.inner.drop_schema(name).await
    }
    async fn list_schemas(&self) -> crate::Result<Vec<String>> {
      self.inner.list_schemas().await
    }
    async fn schema_exists(&self, name: &str) -> crate::Result<bool> {
      self.inner.schema_exists(name).await
    }
  }

  /// A service over tables `test.billing` and `test.open`, its call log, and bob's and alice's
  /// tokens.
  async fn scoped_service() -> (
    SagittaService,
    Arc<dyn crate::Store>,
    Arc<std::sync::Mutex<Vec<Option<String>>>>,
    crate::AuthToken,
    crate::AuthToken,
  ) {
    let (service, inner, seen, bob, alice, _) = scoped_service_with_scan_refusal().await;
    (service, inner, seen, bob, alice)
  }

  /// [`scoped_service`], plus the switch that makes bob's and carol's scans fail.
  async fn scoped_service_with_scan_refusal() -> (
    SagittaService,
    Arc<dyn crate::Store>,
    Arc<std::sync::Mutex<Vec<Option<String>>>>,
    crate::AuthToken,
    crate::AuthToken,
    ScanRefusal,
  ) {
    use arrow_array::{Int64Array, RecordBatch};
    use arrow_schema::{DataType, Field, Schema};
    let inner: Arc<dyn crate::Store> = Arc::new(crate::MemoryStore::new());
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    for table in ["billing", "open"] {
      let batch =
        RecordBatch::try_new(schema.clone(), vec![Arc::new(Int64Array::from(vec![1, 2]))]).unwrap();
      inner
        .put(
          DataPath::new(vec!["test".to_string(), table.to_string()]),
          schema.clone(),
          vec![batch],
        )
        .await
        .unwrap();
    }
    let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
    let scan_refusal: ScanRefusal = Arc::default();
    let store: Arc<dyn crate::Store> = Arc::new(ScopedStore {
      inner: inner.clone(),
      seen: seen.clone(),
      scan_refusal: scan_refusal.clone(),
    });
    let users = Arc::new(TestUsers::new().store);
    let bob = users.create_token(&User::new("bob", AccessLevel::FullAccess));
    let alice = users.create_token(&User::new("alice", AccessLevel::FullAccess));
    let service = SagittaService::with_user_store(store, users).await;
    (service, inner, seen, bob, alice, scan_refusal)
  }

  fn billing() -> DataPath {
    DataPath::new(vec!["test".to_string(), "billing".to_string()])
  }

  async fn row_count(store: &Arc<dyn crate::Store>, path: &DataPath) -> Option<u64> {
    store.get(path).await.ok().and_then(|d| d.total_records)
  }

  #[tokio::test]
  async fn test_for_caller_scopes_sql_updates() {
    use arrow_flight::sql::{CommandStatementUpdate, ProstMessageExt};
    let (service, inner, seen, _, _) = scoped_service().await;
    let bob = InterceptContext {
      principal: Some("bob".to_string()),
      read_only: false,
      ..InterceptContext::default()
    };
    for query in [
      "INSERT INTO test.billing VALUES (3)",
      "UPDATE test.billing SET id = 9",
      "DELETE FROM test.billing",
      "CREATE TABLE test.billing AS SELECT * FROM test.open",
      "DROP TABLE test.billing",
      // Reads of billing into tables bob may write are refused too.
      "INSERT INTO test.open SELECT * FROM test.billing",
      "CREATE TABLE test.mine AS SELECT * FROM test.billing",
      "DELETE FROM test.open WHERE id IN (SELECT id FROM test.billing)",
    ] {
      let cmd = CommandStatementUpdate {
        query: query.to_string(),
        transaction_id: None,
      };
      let bytes: bytes::Bytes = cmd.as_any().encode_to_vec().into();
      let err = service.do_put_cmd(bytes, &bob).await.unwrap_err();
      assert_eq!(err.code(), tonic::Code::PermissionDenied, "{query}: {err}");
      assert_eq!(row_count(&inner, &billing()).await, Some(2), "{query}");
      let open = DataPath::new(vec!["test".to_string(), "open".to_string()]);
      assert_eq!(row_count(&inner, &open).await, Some(2), "{query}");
      let mine = DataPath::new(vec!["test".to_string(), "mine".to_string()]);
      assert_eq!(row_count(&inner, &mine).await, None, "{query}");
    }
    assert!(
      seen
        .lock()
        .unwrap()
        .iter()
        .all(|p| p.as_deref() == Some("bob"))
    );

    let alice = InterceptContext {
      principal: Some("alice".to_string()),
      read_only: false,
      ..InterceptContext::default()
    };
    let cmd = CommandStatementUpdate {
      query: "INSERT INTO test.billing VALUES (3)".to_string(),
      transaction_id: None,
    };
    let bytes: bytes::Bytes = cmd.as_any().encode_to_vec().into();
    service.do_put_cmd(bytes, &alice).await.unwrap();
    assert_eq!(row_count(&inner, &billing()).await, Some(3));
  }

  /// Rows of `query` run as `token`'s caller through GetFlightInfo and DoGet, or the status the
  /// first refusing step returns.
  async fn sql_rows(
    service: &SagittaService,
    token: &crate::AuthToken,
    query: &str,
  ) -> Result<Vec<arrow_array::RecordBatch>, Status> {
    use arrow_flight::sql::CommandStatementQuery;
    let cmd = CommandStatementQuery {
      query: query.to_string(),
      transaction_id: None,
    };
    let info = service
      .get_flight_info(token_request(cmd_descriptor(cmd), token))
      .await?
      .into_inner();
    let ticket = info.endpoint[0].ticket.clone().unwrap();
    Ok(do_get_batches(service, ticket, token).await)
  }

  /// The gRPC code and message of `result`'s error.
  fn refusal<T>(result: Result<T, Status>) -> (tonic::Code, String) {
    let err = result.err().expect("expected a refusal");
    (err.code(), err.message().to_string())
  }

  #[tokio::test]
  async fn test_for_caller_scopes_sql_queries_and_information_schema() {
    let (service, inner, seen, bob, alice) = scoped_service().await;
    let tables = "SELECT table_name FROM information_schema.tables WHERE table_schema = 'test'";
    let columns =
      "SELECT DISTINCT table_name FROM information_schema.columns WHERE table_schema = 'test'";
    for query in [tables, columns] {
      let bob_rows = sql_rows(&service, &bob, query).await.unwrap();
      assert_eq!(string_column(&bob_rows, 0), ["open"], "{query}");
      let alice_rows = sql_rows(&service, &alice, query).await.unwrap();
      assert_eq!(
        string_column(&alice_rows, 0),
        ["billing", "open"],
        "{query}"
      );
    }

    let rows = |batches: Vec<arrow_array::RecordBatch>| -> usize {
      batches.iter().map(arrow_array::RecordBatch::num_rows).sum()
    };
    assert_eq!(
      rows(
        sql_rows(&service, &bob, "SELECT * FROM test.open")
          .await
          .unwrap()
      ),
      2
    );
    assert_eq!(
      rows(
        sql_rows(&service, &alice, "SELECT * FROM test.billing")
          .await
          .unwrap()
      ),
      2
    );

    let hidden = [
      "SELECT * FROM test.billing",
      "SELECT * FROM billing",
      "SELECT o.id FROM test.open o JOIN test.billing b ON o.id = b.id",
      "SELECT id FROM test.open WHERE id IN (SELECT id FROM test.billing)",
    ];
    let mut before = Vec::new();
    for query in hidden {
      let (code, message) = refusal(sql_rows(&service, &bob, query).await);
      assert_eq!(code, tonic::Code::PermissionDenied, "{query}: {message}");
      before.push((code, message));
    }
    // The refusal is the store's, whether or not the table exists.
    inner.remove(&billing()).await.unwrap();
    for (query, expected) in hidden.into_iter().zip(before) {
      assert_eq!(
        refusal(sql_rows(&service, &bob, query).await),
        expected,
        "{query}"
      );
    }

    // A caller refused any store can run no query, not even one that names no table.
    let mallory = InterceptContext {
      principal: Some("mallory".to_string()),
      read_only: false,
      ..InterceptContext::default()
    };
    for query in ["SELECT 1", tables] {
      let cmd = arrow_flight::sql::CommandStatementQuery {
        query: query.to_string(),
        transaction_id: None,
      };
      let err = service
        .get_flight_info_cmd(cmd_descriptor(cmd).cmd, &mallory)
        .await
        .unwrap_err();
      assert_eq!(err.code(), tonic::Code::PermissionDenied, "{query}: {err}");
    }

    // A store that refuses to list refuses information_schema and every plan over it, rather
    // than answering an empty listing.
    let carol = InterceptContext {
      principal: Some("carol".to_string()),
      read_only: false,
      ..InterceptContext::default()
    };
    for query in [tables, columns, "SELECT * FROM test.open", "SHOW TABLES"] {
      let cmd = arrow_flight::sql::CommandStatementQuery {
        query: query.to_string(),
        transaction_id: None,
      };
      let err = service
        .get_flight_info_cmd(cmd_descriptor(cmd).cmd, &carol)
        .await
        .unwrap_err();
      assert_eq!(err.code(), tonic::Code::PermissionDenied, "{query}: {err}");
      assert_eq!(err.message(), "listing is not yours", "{query}");
    }

    assert!(
      seen.lock().unwrap().iter().all(Option::is_some),
      "a query ran with no caller"
    );
  }

  #[tokio::test]
  async fn test_for_caller_scopes_prepared_statements() {
    use arrow_flight::sql::CommandPreparedStatementQuery;
    let (service, inner, _, bob, alice) = scoped_service().await;
    let hidden = [
      "SELECT * FROM test.billing",
      "SELECT * FROM information_schema.tables t JOIN test.billing b ON true",
      "INSERT INTO test.billing VALUES (3)",
      "UPDATE test.billing SET id = 9",
      "DELETE FROM test.billing",
    ];
    let mut before = Vec::new();
    for query in hidden {
      let (code, message) = refusal(prepare(&service, query, &bob).await);
      assert_eq!(code, tonic::Code::PermissionDenied, "{query}: {message}");
      before.push((code, message));
      prepare(&service, query, &alice).await.unwrap();
    }

    // A prepared query bob may read plans and runs through his store.
    let handle = prepare(&service, "SELECT * FROM test.open", &bob)
      .await
      .unwrap();
    let cmd = CommandPreparedStatementQuery {
      prepared_statement_handle: handle,
    };
    let info = service
      .get_flight_info(token_request(cmd_descriptor(cmd), &bob))
      .await
      .unwrap()
      .into_inner();
    let batches = do_get_batches(&service, info.endpoint[0].ticket.clone().unwrap(), &bob).await;
    assert_eq!(
      batches
        .iter()
        .map(arrow_array::RecordBatch::num_rows)
        .sum::<usize>(),
      2
    );

    // The refusal is the store's, whether or not the table exists.
    inner.remove(&billing()).await.unwrap();
    for (query, expected) in hidden.into_iter().zip(before) {
      assert_eq!(
        refusal(prepare(&service, query, &bob).await),
        expected,
        "{query}"
      );
    }
  }

  #[tokio::test]
  async fn test_for_caller_scopes_explain_show_tables_and_describe() {
    let (service, _, _, bob, alice) = scoped_service().await;
    let show = sql_rows(&service, &bob, "SHOW TABLES").await.unwrap();
    let names = string_column(&show, 2);
    assert!(names.contains(&"open".to_string()), "{names:?}");
    assert!(!names.contains(&"billing".to_string()), "{names:?}");
    let show = sql_rows(&service, &alice, "SHOW TABLES").await.unwrap();
    assert!(string_column(&show, 2).contains(&"billing".to_string()));

    let describe = sql_rows(&service, &bob, "DESCRIBE test.open")
      .await
      .unwrap();
    assert_eq!(string_column(&describe, 0), ["id"]);
    let explain = sql_rows(&service, &bob, "EXPLAIN SELECT * FROM test.open")
      .await
      .unwrap();
    assert!(!explain.is_empty());

    for query in [
      "DESCRIBE test.billing",
      "EXPLAIN SELECT * FROM test.billing",
      "EXPLAIN ANALYZE SELECT * FROM test.billing",
    ] {
      let (code, message) = refusal(sql_rows(&service, &bob, query).await);
      assert_eq!(code, tonic::Code::PermissionDenied, "{query}: {message}");
      sql_rows(&service, &alice, query).await.unwrap();
    }
  }

  #[tokio::test]
  async fn test_scan_refusals_keep_their_status() {
    use arrow_flight::sql::{CommandPreparedStatementQuery, CommandStatementQuery};
    let (service, _, _, bob, _, scan_refusal) = scoped_service_with_scan_refusal().await;
    type Refusal = (fn() -> crate::Error, tonic::Code, &'static str);
    let refusals: [Refusal; 3] = [
      (
        || crate::Error::PermissionDenied("scan is not yours".to_string()),
        tonic::Code::PermissionDenied,
        "scan is not yours",
      ),
      (
        || crate::Error::Unavailable("scan backend is down".to_string()),
        tonic::Code::Unavailable,
        "scan backend is down",
      ),
      (
        || crate::Error::Internal("secret backend detail".to_string()),
        tonic::Code::Internal,
        "",
      ),
    ];
    for (refuse, code, message) in refusals {
      // Planning succeeds; the store refuses only once the scan runs at DoGet.
      *scan_refusal.lock().unwrap() = None;
      let cmd = CommandStatementQuery {
        query: "SELECT * FROM test.open".to_string(),
        transaction_id: None,
      };
      let statement = service
        .get_flight_info(token_request(cmd_descriptor(cmd), &bob))
        .await
        .unwrap()
        .into_inner();
      let handle = prepare(&service, "SELECT * FROM test.open", &bob)
        .await
        .unwrap();
      let cmd = CommandPreparedStatementQuery {
        prepared_statement_handle: handle,
      };
      let prepared = service
        .get_flight_info(token_request(cmd_descriptor(cmd), &bob))
        .await
        .unwrap()
        .into_inner();

      *scan_refusal.lock().unwrap() = Some(refuse);
      for info in [statement, prepared] {
        let ticket = info.endpoint[0].ticket.clone().unwrap();
        let err = service
          .do_get(token_request(ticket, &bob))
          .await
          .err()
          .expect("scan should be refused");
        assert_eq!(err.code(), code, "{err}");
        if code == tonic::Code::Internal {
          assert!(!err.message().contains("secret"), "{err}");
        } else {
          assert_eq!(err.message(), message, "{err}");
        }
      }
    }
  }

  #[tokio::test]
  async fn test_path_stream_error_keeps_its_status() {
    use datafusion::error::DataFusionError;
    use datafusion::physical_plan::stream::RecordBatchStreamAdapter;

    let store = Arc::new(crate::hook_store::HookStore::default());
    let schema = Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
      "id",
      arrow_schema::DataType::Int64,
      false,
    )]));
    let batch = arrow_array::RecordBatch::try_new(
      schema.clone(),
      vec![Arc::new(arrow_array::Int64Array::from(vec![1]))],
    )
    .unwrap();
    let path = DataPath::new(vec!["t".to_string()]);
    crate::Store::put(store.as_ref(), path, schema.clone(), vec![batch.clone()])
      .await
      .unwrap();
    store.stream_batches(move || {
      let refusal = crate::Error::PermissionDenied("row group is not yours".to_string());
      Box::pin(RecordBatchStreamAdapter::new(
        schema.clone(),
        futures::stream::iter([
          Ok(batch.clone()),
          Err(DataFusionError::External(Box::new(refusal))),
        ]),
      ))
    });
    let (service, _, token) = service_with_auth(store).await;
    let mut stream = service
      .do_get(token_request(path_ticket(&["t"]), &token))
      .await
      .unwrap()
      .into_inner();
    let mut last = None;
    while let Some(item) = stream.next().await {
      last = Some(item);
    }
    assert_eq!(
      refusal(last.unwrap()),
      (
        tonic::Code::PermissionDenied,
        "row group is not yours".to_string()
      )
    );
  }

  /// Poll `call` until it reaches `gate`, drop it as a cancelled request is, then open the gate.
  async fn cancel_at(gate: &crate::hook_store::Gate, call: impl Future<Output = impl Sized>) {
    {
      let mut call = std::pin::pin!(call);
      tokio::select! {
        _ = &mut call => panic!("the call ended before its write"),
        () = gate.entered.notified() => {}
      }
    }
    gate.release.notify_one();
  }

  /// Wait for the dataset at `path` to hold `rows` rows.
  async fn assert_becomes(store: &crate::hook_store::HookStore, path: &DataPath, rows: u64) {
    for _ in 0..200 {
      if let Ok(dataset) = store.inner.get(path).await
        && dataset.total_records == Some(rows)
      {
        return;
      }
      tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    panic!("{path} never held {rows} rows");
  }

  #[tokio::test]
  async fn test_a_cancelled_write_still_finishes() {
    use arrow_flight::sql::{CommandStatementUpdate, ProstMessageExt};

    let store = Arc::new(crate::hook_store::HookStore::default());
    let service = SagittaService::builder(store.clone()).build().await;
    let ctx = InterceptContext::default();
    let sent = async |path: &[&str]| {
      let messages = exchange_messages(path).await;
      futures::stream::iter(messages.into_iter().map(Ok))
    };

    // DoPut, cancelled as its ingest starts to write.
    let gate = store.gate("put");
    let stream = sent(&["t"]).await;
    cancel_at(&gate, service.do_put_inner(stream, &ctx)).await;
    let path = DataPath::from(vec!["t"]);
    assert_becomes(&store, &path, 2).await;

    // DoExchange store mode.
    let gate = store.gate("put");
    let stream = sent(&["exchange", "store", "u"]).await;
    cancel_at(&gate, service.do_exchange_inner(stream, &ctx)).await;
    assert_becomes(&store, &DataPath::from(vec!["u"]), 2).await;

    // An update, cancelled between its read and its write.
    let gate = store.gate("get");
    let update = CommandStatementUpdate {
      query: "DELETE FROM t WHERE 1 = 1".to_string(),
      transaction_id: None,
    };
    let command = update.as_any().encode_to_vec().into();
    cancel_at(&gate, service.do_put_cmd(command, &ctx)).await;
    assert_becomes(&store, &path, 0).await;
  }

  /// A write whose RPC [`assert_survives_a_drop_at_every_poll`] drops part-way.
  #[derive(Debug, Clone, Copy)]
  enum Write {
    /// An update statement.
    Sql(&'static str),
    /// A `DoPut` of two rows to `t`.
    Put,
    /// An `EndTransaction`. The engine keeps no transactions, so it must change nothing.
    EndTransaction,
  }

  /// What the store holds at each path: column names, and rows as text in no order. A schema made
  /// by name is an entry with neither.
  type Contents = std::collections::BTreeMap<String, (Vec<String>, Vec<String>)>;

  async fn contents(store: &crate::MemoryStore) -> Contents {
    use datafusion::arrow::util::display::{ArrayFormatter, FormatOptions};

    let mut contents = Contents::new();
    for dataset in store.list(None).await.unwrap() {
      let stream = store.get_batches(&dataset.path).await.unwrap();
      let batches: Vec<_> = stream.try_collect().await.unwrap();
      let mut rows = Vec::new();
      for batch in &batches {
        let options = FormatOptions::default().with_null("null");
        let columns: Vec<_> = batch
          .columns()
          .iter()
          .map(|column| ArrayFormatter::try_new(column, &options).unwrap())
          .collect();
        for row in 0..batch.num_rows() {
          let values: Vec<_> = columns.iter().map(|c| c.value(row).to_string()).collect();
          rows.push(values.join(","));
        }
      }
      rows.sort();
      let names = dataset.schema.fields().iter().map(|f| f.name().clone());
      contents.insert(dataset.path.to_string(), (names.collect(), rows));
    }
    for schema in store.list_schemas().await.unwrap() {
      contents.insert(format!("schema {schema}"), Default::default());
    }
    contents
  }

  /// A service over a [`YieldingStore`](crate::yielding_store::YieldingStore) whose table `t` holds
  /// the rows 1 and 2, beside an empty schema `spare`.
  async fn yielding_service() -> (
    SagittaService,
    Arc<crate::yielding_store::YieldingStore>,
    crate::AuthToken,
  ) {
    let store = Arc::new(crate::yielding_store::YieldingStore::default());
    let (service, _, token) = service_with_auth(store.clone()).await;
    run_write(&service, &token, Write::Put).await.unwrap();
    store.create_schema("spare").await.unwrap();
    // A table made by path is read by name at once, but listed only from the next refresh.
    service.sql_engine.refresh_tables().await;
    (service, store, token)
  }

  async fn run_write(
    service: &SagittaService,
    token: &crate::AuthToken,
    write: Write,
  ) -> Result<(), Status> {
    use arrow_flight::sql::{CommandStatementUpdate, ProstMessageExt};

    let ctx = InterceptContext::default();
    match write {
      Write::Sql(query) => {
        let update = CommandStatementUpdate {
          query: query.to_string(),
          transaction_id: None,
        };
        let command = update.as_any().encode_to_vec().into();
        service.do_put_cmd(command, &ctx).await.map(|_| ())
      }
      Write::Put => {
        let messages = exchange_messages(&["t"]).await;
        let stream = futures::stream::iter(messages.into_iter().map(Ok));
        service.do_put_inner(stream, &ctx).await.map(|_| ())
      }
      Write::EndTransaction => {
        let end = ActionEndTransactionRequest {
          transaction_id: bytes::Bytes::from("tx"),
          action: EndTransaction::Commit as i32,
        };
        let ended = run_action(service, "EndTransaction", end, token).await;
        assert_eq!(ended.unwrap_err().code(), tonic::Code::Unimplemented);
        Ok(())
      }
    }
  }

  /// The tables SQL lists and can read, which must be the ones the store holds.
  async fn assert_catalog_agrees(service: &SagittaService, contents: &Contents, case: &str) {
    let query = async |sql: String| {
      let cmd = arrow_flight::sql::CommandStatementQuery {
        query: sql,
        transaction_id: None,
      };
      let info = service.sql_engine.execute_statement_query(&cmd).await?;
      let ticket = arrow_flight::sql::TicketStatementQuery {
        statement_handle: info.handle,
      };
      let (_, batches) = service.sql_engine.get_statement_query_data(&ticket).await?;
      Ok::<usize, SqlError>(batches.iter().map(|b| b.num_rows()).sum())
    };
    for table in ["t", "made"] {
      let held = contents.get(table).map(|(_, rows)| rows.len());
      let read = query(format!("SELECT * FROM {table}")).await;
      assert_eq!(read.ok(), held, "{case}: rows SQL reads from {table}");
      let listed = query(format!(
        "SELECT * FROM information_schema.tables WHERE table_name = '{table}'"
      ))
      .await
      .unwrap();
      assert_eq!(
        listed,
        usize::from(held.is_some()),
        "{case}: {table} listed"
      );
    }
  }

  /// Drop `write`'s RPC after one poll, then two, and so on until it completes, on a new service
  /// each time. The store must hold the tables as they were before the write or after it, at every
  /// step and once all work has stopped; the catalog must agree, and the table take another write.
  async fn assert_survives_a_drop_at_every_poll(write: Write) {
    let (service, store, token) = yielding_service().await;
    let before = contents(&store.inner).await;
    run_write(&service, &token, write).await.unwrap();
    let after = contents(&store.inner).await;
    let whole = |now: &Contents, case: &str| {
      assert!(now == &before || now == &after, "{case}: torn: {now:?}");
    };

    for polls in 1.. {
      assert!(polls < 5_000, "{write:?} never completes");
      let (service, store, token) = yielding_service().await;
      let metrics = tokio::runtime::Handle::current().metrics();
      let idle = metrics.num_alive_tasks();
      let case = format!("{write:?} dropped after {polls} polls");

      let mut finished = false;
      {
        let mut call = std::pin::pin!(run_write(&service, &token, write));
        for _ in 0..polls {
          if let std::task::Poll::Ready(result) = futures::poll!(call.as_mut()) {
            result.unwrap();
            finished = true;
            break;
          }
          whole(&contents(&store.inner).await, &case);
          tokio::task::yield_now().await;
        }
      }
      // Whatever the call left running ends, or the test does.
      let settled = async {
        while metrics.num_alive_tasks() > idle {
          whole(&contents(&store.inner).await, &case);
          tokio::task::yield_now().await;
        }
      };
      let limit = std::time::Duration::from_secs(10);
      let settled = tokio::time::timeout(limit, settled).await;
      assert!(settled.is_ok(), "{case}: work still running");

      let now = contents(&store.inner).await;
      whole(&now, &case);
      assert_catalog_agrees(&service, &now, &case).await;
      if finished {
        assert_eq!(now, after, "{case}");
        return;
      }
      let next = run_write(
        &service,
        &token,
        Write::Sql("CREATE OR REPLACE TABLE t AS SELECT 1 AS x"),
      );
      let next = tokio::time::timeout(limit, next).await;
      next.expect("the table takes another write").unwrap();
    }
  }

  #[tokio::test]
  async fn test_create_table_survives_a_drop() {
    assert_survives_a_drop_at_every_poll(Write::Sql("CREATE TABLE made (id BIGINT)")).await;
  }

  #[tokio::test]
  async fn test_create_or_replace_table_survives_a_drop() {
    let sql = "CREATE OR REPLACE TABLE t AS SELECT 'new' AS name";
    assert_survives_a_drop_at_every_poll(Write::Sql(sql)).await;
  }

  #[tokio::test]
  async fn test_alter_table_survives_a_drop() {
    let sql = "ALTER TABLE t ADD COLUMN note VARCHAR";
    assert_survives_a_drop_at_every_poll(Write::Sql(sql)).await;
  }

  #[tokio::test]
  async fn test_insert_survives_a_drop() {
    assert_survives_a_drop_at_every_poll(Write::Sql("INSERT INTO t VALUES (3), (4)")).await;
  }

  #[tokio::test]
  async fn test_update_survives_a_drop() {
    let sql = "UPDATE t SET x = x + 10 WHERE x = 2";
    assert_survives_a_drop_at_every_poll(Write::Sql(sql)).await;
  }

  #[tokio::test]
  async fn test_delete_survives_a_drop() {
    assert_survives_a_drop_at_every_poll(Write::Sql("DELETE FROM t WHERE x = 1")).await;
  }

  #[tokio::test]
  async fn test_truncate_survives_a_drop() {
    assert_survives_a_drop_at_every_poll(Write::Sql("TRUNCATE TABLE t")).await;
  }

  #[tokio::test]
  async fn test_drop_table_survives_a_drop() {
    assert_survives_a_drop_at_every_poll(Write::Sql("DROP TABLE t")).await;
  }

  #[tokio::test]
  async fn test_create_schema_survives_a_drop() {
    assert_survives_a_drop_at_every_poll(Write::Sql("CREATE SCHEMA extra")).await;
  }

  #[tokio::test]
  async fn test_drop_schema_survives_a_drop() {
    assert_survives_a_drop_at_every_poll(Write::Sql("DROP SCHEMA spare")).await;
  }

  #[tokio::test]
  async fn test_do_put_survives_a_drop() {
    assert_survives_a_drop_at_every_poll(Write::Put).await;
  }

  #[tokio::test]
  async fn test_end_transaction_survives_a_drop() {
    assert_survives_a_drop_at_every_poll(Write::EndTransaction).await;
  }

  #[tokio::test]
  async fn test_a_panicking_write_is_internal() {
    let store = Arc::new(crate::hook_store::HookStore::default());
    let service = SagittaService::builder(store.clone()).build().await;
    store.fail("put", || panic!("broken store"));
    let messages = exchange_messages(&["t"]).await;
    let stream = futures::stream::iter(messages.into_iter().map(Ok));
    let result = service
      .do_put_inner(stream, &InterceptContext::default())
      .await;
    let (code, message) = refusal(result);
    assert_eq!(code, tonic::Code::Internal);
    assert!(!message.contains("broken"), "{message}");
  }

  /// The schema `message` carries, as GetFlightInfo, GetSchema and prepared statements send it.
  fn ipc_schema(message: &bytes::Bytes) -> arrow_schema::Schema {
    arrow_ipc::convert::try_schema_from_ipc_buffer(message).unwrap()
  }

  /// The schema and batches DoGet streams for `ticket`.
  async fn do_get_decoded(
    service: &SagittaService,
    ticket: Ticket,
    token: &crate::AuthToken,
  ) -> Result<(arrow_schema::SchemaRef, Vec<arrow_array::RecordBatch>), Status> {
    let stream = service
      .do_get(token_request(ticket, token))
      .await?
      .into_inner()
      .map_err(|e| FlightError::Tonic(Box::new(e)));
    let mut decoder = FlightRecordBatchStream::new_from_flight_data(stream);
    let mut batches = Vec::new();
    while let Some(batch) = decoder.try_next().await.map_err(status_from_flight_error)? {
      batches.push(batch);
    }
    Ok((decoder.schema().unwrap().clone(), batches))
  }

  async fn flight_info(
    service: &SagittaService,
    descriptor: FlightDescriptor,
    token: &crate::AuthToken,
  ) -> FlightInfo {
    let info = service.get_flight_info(token_request(descriptor, token));
    info.await.unwrap().into_inner()
  }

  fn statement(query: &str) -> FlightDescriptor {
    cmd_descriptor(arrow_flight::sql::CommandStatementQuery {
      query: query.to_string(),
      transaction_id: None,
    })
  }

  /// A dataset whose columns the wire changes, at the top level and nested, beside some it keeps.
  fn rich_batch() -> arrow_array::RecordBatch {
    use arrow_array::builder::{Int64Builder, MapBuilder, StringBuilder};
    use arrow_array::types::Int32Type;
    use arrow_array::{
      ArrayRef, Decimal128Array, DictionaryArray, LargeStringArray, ListArray, StringViewArray,
      StructArray, TimestampMicrosecondArray,
    };
    use arrow_schema::{DataType, Field, Schema};
    use datafusion::arrow::buffer::OffsetBuffer;

    let dictionary: DictionaryArray<Int32Type> = vec!["eu", "us"].into_iter().collect();
    let dictionary: ArrayRef = Arc::new(dictionary);
    let item = Arc::new(Field::new("item", dictionary.data_type().clone(), true));
    let list = ListArray::new(
      item.clone(),
      OffsetBuffer::from_lengths([1, 1]),
      dictionary.clone(),
      None,
    );
    let fields = vec![item];
    let nested = StructArray::new(fields.into(), vec![dictionary.clone()], None);
    let decimal = Decimal128Array::from(vec![1, 2])
      .with_precision_and_scale(10, 2)
      .unwrap();
    let zoned = TimestampMicrosecondArray::from(vec![1, 2]).with_timezone("+12:00");
    let mut map = MapBuilder::new(None, StringBuilder::new(), Int64Builder::new());
    for count in [1, 2] {
      map.keys().append_value("sold");
      map.values().append_value(count);
      map.append(true).unwrap();
    }
    let columns: Vec<(&str, ArrayRef)> = vec![
      ("region", dictionary),
      ("regions", Arc::new(list)),
      ("nested", Arc::new(nested)),
      ("price", Arc::new(decimal)),
      ("at", Arc::new(zoned)),
      ("large", Arc::new(LargeStringArray::from(vec!["a", "b"]))),
      ("seen", Arc::new(StringViewArray::from(vec!["a", "b"]))),
      ("counts", Arc::new(map.finish())),
    ];
    let field = |(name, column): &(&str, ArrayRef)| {
      let metadata = std::collections::HashMap::from([("unit".to_string(), name.to_string())]);
      Field::new(*name, column.data_type().clone(), true).with_metadata(metadata)
    };
    let schema: Vec<Field> = columns.iter().map(field).collect();
    assert!(matches!(schema[0].data_type(), DataType::Dictionary(..)));
    let columns = columns.into_iter().map(|(_, column)| column).collect();
    arrow_array::RecordBatch::try_new(Arc::new(Schema::new(schema)), columns).unwrap()
  }

  /// Every call that advertises a schema advertises the one DoGet streams.
  #[tokio::test]
  async fn test_advertised_schemas_are_the_ones_streamed() {
    use arrow_flight::sql::{
      ActionCreatePreparedStatementRequest, ActionCreatePreparedStatementResult,
      CommandPreparedStatementQuery,
    };
    use arrow_schema::DataType;

    let store: Arc<dyn crate::Store> = Arc::new(crate::MemoryStore::new());
    let batch = rich_batch();
    let path = DataPath::new(vec!["rich".to_string()]);
    store
      .put(path, batch.schema(), vec![batch.clone()])
      .await
      .unwrap();
    let (service, _, token) = service_with_auth(store).await;

    let dataset = || FlightDescriptor::new_path(vec!["rich".to_string()]);
    let query = "SELECT * FROM rich";
    let body = run_action(
      &service,
      "CreatePreparedStatement",
      ActionCreatePreparedStatementRequest {
        query: query.to_string(),
        transaction_id: None,
      },
      &token,
    )
    .await
    .unwrap();
    let prepared: ActionCreatePreparedStatementResult = unpack(body);
    let prepared_query = cmd_descriptor(CommandPreparedStatementQuery {
      prepared_statement_handle: prepared.prepared_statement_handle.clone(),
    });
    for descriptor in [dataset(), statement(query), prepared_query] {
      let info = flight_info(&service, descriptor, &token).await;
      let ticket = info.endpoint[0].ticket.clone().unwrap();
      let (streamed, batches) = do_get_decoded(&service, ticket, &token).await.unwrap();
      assert_eq!(ipc_schema(&info.schema), *streamed);
      assert_eq!(ipc_schema(&prepared.dataset_schema), *streamed);
      assert_eq!(batches[0].num_rows(), 2);
      let regions = batches[0].column(0).as_any();
      let regions = regions.downcast_ref::<arrow_array::StringArray>().unwrap();
      assert_eq!(regions.value(1), "us");
      for field in streamed.fields() {
        let text = format!("{:?}", field.data_type());
        assert!(
          !text.contains("Dictionary") && !text.contains("View"),
          "{field}"
        );
      }
      assert_eq!(*streamed.field(3).data_type(), DataType::Decimal128(10, 2));
      assert_eq!(streamed.field(3).metadata()["unit"], "price");
    }
    let schema = service
      .get_schema(token_request(dataset(), &token))
      .await
      .unwrap()
      .into_inner();
    let info = flight_info(&service, dataset(), &token).await;
    assert_eq!(ipc_schema(&schema.schema), ipc_schema(&info.schema));
  }

  #[tokio::test]
  async fn test_ipc_compression_shrinks_do_get_and_loses_nothing() {
    let store = Arc::new(crate::MemoryStore::new());
    let ids = Arc::new(arrow_array::Int64Array::from(vec![7; 4096]));
    let batch = arrow_array::RecordBatch::try_from_iter([("id", ids as _)]).unwrap();
    let path = DataPath::from(vec!["t"]);
    let batches = vec![batch.clone()];
    crate::Store::put(store.as_ref(), path, batch.schema(), batches)
      .await
      .unwrap();
    let (mut service, _, token) = service_with_auth(store).await;
    let mut plain = 0;
    for compression in [
      IpcCompression::None,
      IpcCompression::Lz4,
      IpcCompression::Zstd,
    ] {
      service = service.with_ipc_compression(compression);
      let stream = service.do_get(token_request(path_ticket(&["t"]), &token));
      let stream = stream.await.unwrap().into_inner();
      let messages: Vec<FlightData> = stream.try_collect().await.unwrap();
      let bytes: usize = messages.iter().map(|m| m.data_body.len()).sum();
      if compression == IpcCompression::None {
        plain = bytes;
      } else {
        assert!(bytes * 4 < plain, "{compression:?}: {bytes} of {plain}");
      }
      let (_, read) = do_get_decoded(&service, path_ticket(&["t"]), &token)
        .await
        .unwrap();
      assert_eq!(read, std::slice::from_ref(&batch), "{compression:?}");
    }
  }

  #[tokio::test]
  async fn test_view_types_reach_the_wire_only_when_asked() {
    let store: Arc<dyn crate::Store> = Arc::new(crate::MemoryStore::with_test_fixtures());
    let (service, _, token) = service_with_auth(store).await;
    let queries = [
      "SELECT CAST(1 AS VARCHAR) AS d",
      "SELECT arrow_cast('x', 'Utf8View') AS d",
      "SELECT arrow_cast('x', 'BinaryView') AS d",
    ];
    let mut service = service;
    for canonical in [true, false] {
      service = service.with_canonical_types(canonical);
      for query in queries {
        let info = flight_info(&service, statement(query), &token).await;
        let ticket = info.endpoint[0].ticket.clone().unwrap();
        let (streamed, batches) = do_get_decoded(&service, ticket, &token).await.unwrap();
        assert_eq!(ipc_schema(&info.schema), *streamed);
        assert_eq!(batches[0].num_rows(), 1);
        let view = format!("{:?}", streamed.field(0).data_type()).contains("View");
        if canonical {
          assert!(!view, "{query}");
        } else if query.contains("arrow_cast") {
          assert!(view, "{query}");
        }
      }
    }
  }

  /// A store batch that does not fit the dataset's schema is matched by name or ends the stream:
  /// its values are never relabelled, nor turned into nulls.
  #[tokio::test]
  async fn test_path_stream_never_relabels_columns() {
    use arrow_array::{Int64Array, RecordBatch, StringArray};
    use arrow_schema::{DataType, Field, Schema};
    use datafusion::physical_plan::stream::RecordBatchStreamAdapter;

    let store = Arc::new(crate::hook_store::HookStore::default());
    let declared = Arc::new(Schema::new(vec![
      Field::new("id", DataType::Int64, true),
      Field::new("name", DataType::Utf8, true),
    ]));
    let path = DataPath::new(vec!["t".to_string()]);
    crate::Store::put(store.as_ref(), path, declared.clone(), vec![])
      .await
      .unwrap();
    let (service, _, token) = service_with_auth(store.clone()).await;
    let serve = |batch: RecordBatch| {
      let declared = declared.clone();
      store.stream_batches(move || {
        Box::pin(RecordBatchStreamAdapter::new(
          declared.clone(),
          futures::stream::iter([Ok(batch.clone())]),
        ))
      });
    };

    let reordered = Schema::new(vec![
      Field::new("name", DataType::Utf8, true),
      Field::new("id", DataType::Int64, true),
    ]);
    serve(
      RecordBatch::try_new(
        Arc::new(reordered),
        vec![
          Arc::new(StringArray::from(vec!["b"])),
          Arc::new(Int64Array::from(vec![123_456])),
        ],
      )
      .unwrap(),
    );
    let (_, batches) = do_get_decoded(&service, path_ticket(&["t"]), &token)
      .await
      .unwrap();
    let ids = batches[0].column(0).as_any().downcast_ref::<Int64Array>();
    assert_eq!(ids.unwrap().value(0), 123_456);

    let mistyped = Schema::new(vec![
      Field::new("id", DataType::Utf8, true),
      Field::new("name", DataType::Utf8, true),
    ]);
    let text = || Arc::new(StringArray::from(vec!["b"]));
    serve(RecordBatch::try_new(Arc::new(mistyped), vec![text(), text()]).unwrap());
    let refused = do_get_decoded(&service, path_ticket(&["t"]), &token).await;
    assert_eq!(refusal(refused).0, tonic::Code::Internal);
  }

  /// Answers `SELECT` with the rows it holds and claims `DELETE`, which empties them, and `ALTER`,
  /// which renames their column.
  struct MutableTable {
    rows: std::sync::Mutex<(String, i64)>,
  }

  #[async_trait::async_trait]
  impl crate::StatementInterceptor for MutableTable {
    async fn intercept_update(&self, sql: &str) -> crate::SqlResult<Option<i64>> {
      let mut rows = self.rows.lock().unwrap();
      if sql.starts_with("DELETE") {
        return Ok(Some(std::mem::take(&mut rows.1)));
      }
      rows.0 = "renamed".to_string();
      Ok(Some(0))
    }

    async fn intercept_query(&self, _: &str) -> crate::SqlResult<Option<crate::QueryInterception>> {
      let (name, rows) = self.rows.lock().unwrap().clone();
      let field = arrow_schema::Field::new(name, arrow_schema::DataType::Int64, false);
      let schema = Arc::new(arrow_schema::Schema::new(vec![field]));
      let ids = arrow_array::Int64Array::from_iter_values(0..rows);
      let batch = arrow_array::RecordBatch::try_new(schema.clone(), vec![Arc::new(ids)]);
      Ok(Some(crate::QueryInterception::Batches {
        schema,
        batches: vec![batch.unwrap()],
      }))
    }
  }

  async fn update(
    service: &SagittaService,
    query: &str,
    token: &crate::AuthToken,
  ) -> crate::SqlResult<()> {
    let user = service.user_store.user_for_token(token).unwrap();
    let cmd = arrow_flight::sql::CommandStatementUpdate {
      query: query.to_string(),
      transaction_id: None,
    };
    let ctx = SagittaService::intercept_context(&user);
    let engine = &service.sql_engine;
    engine
      .execute_statement_update_with_context(&cmd, &ctx)
      .await
      .map(|_| ())
  }

  /// A ticket reads the caller's own later write, whether or not its rows were held, and fails
  /// when the columns it was promised are gone.
  #[tokio::test]
  async fn test_a_ticket_follows_the_callers_writes() {
    for max_held in [128, 0] {
      let store: Arc<dyn crate::Store> = Arc::new(crate::MemoryStore::new());
      let (service, _, token) = service_with_auth(store).await;
      let table = MutableTable {
        rows: std::sync::Mutex::new(("id".to_string(), 3)),
      };
      let service = service
        .with_interceptor(Arc::new(table))
        .with_interception_limits(crate::InterceptionLimits {
          max_held,
          ..crate::InterceptionLimits::default()
        });
      let ticket = async || {
        let info = flight_info(&service, statement("SELECT * FROM t"), &token).await;
        info.endpoint[0].ticket.clone().unwrap()
      };
      let rows = |batches: &[arrow_array::RecordBatch]| -> usize {
        batches.iter().map(arrow_array::RecordBatch::num_rows).sum()
      };

      let before = ticket().await;
      let (_, batches) = do_get_decoded(&service, before, &token).await.unwrap();
      assert_eq!(rows(&batches), 3);

      let held = ticket().await;
      update(&service, "DELETE FROM t", &token).await.unwrap();
      let (_, batches) = do_get_decoded(&service, held, &token).await.unwrap();
      assert_eq!(rows(&batches), 0, "max_held {max_held}");

      let held = ticket().await;
      update(
        &service,
        "ALTER TABLE t RENAME COLUMN id TO renamed",
        &token,
      )
      .await
      .unwrap();
      let changed = do_get_decoded(&service, held, &token).await;
      assert_eq!(refusal(changed).0, tonic::Code::FailedPrecondition);
    }
  }

  #[tokio::test]
  async fn test_a_schema_change_fails_the_ticket() {
    use arrow_flight::sql::CommandPreparedStatementQuery;

    let store: Arc<dyn crate::Store> = Arc::new(crate::MemoryStore::new());
    let (service, _, token) = service_with_auth(store).await;
    update(&service, "CREATE TABLE t AS SELECT 1 AS id", &token)
      .await
      .unwrap();
    let handle = prepare(&service, "SELECT * FROM t", &token).await.unwrap();
    let prepared = || {
      cmd_descriptor(CommandPreparedStatementQuery {
        prepared_statement_handle: handle.clone(),
      })
    };
    let mut tickets = Vec::new();
    for descriptor in [statement("SELECT * FROM t"), prepared()] {
      let info = flight_info(&service, descriptor, &token).await;
      tickets.push(info.endpoint[0].ticket.clone().unwrap());
    }
    update(&service, "ALTER TABLE t ADD COLUMN note VARCHAR", &token)
      .await
      .unwrap();
    for ticket in tickets {
      let changed = do_get_decoded(&service, ticket, &token).await;
      assert_eq!(refusal(changed).0, tonic::Code::FailedPrecondition);
    }
    // A new GetFlightInfo advertises the new columns.
    let info = flight_info(&service, prepared(), &token).await;
    let ticket = info.endpoint[0].ticket.clone().unwrap();
    let (schema, _) = do_get_decoded(&service, ticket, &token).await.unwrap();
    assert_eq!(schema.fields().len(), 2);
  }

  #[tokio::test]
  async fn test_list_flights_keeps_the_store_error_code() {
    let store = Arc::new(crate::hook_store::HookStore::default());
    let (service, _, token) = service_with_auth(store.clone()).await;
    store.fail("list", || crate::Error::Unavailable("blip".to_string()));
    let result = service
      .list_flights(token_request(Criteria::default(), &token))
      .await;
    assert_eq!(refusal(result).0, tonic::Code::Unavailable);
  }

  #[tokio::test]
  async fn test_unscoped_caller_plans_on_the_engine_context() {
    let (service, _, _, bob, alice) = scoped_service().await;
    // A view lives on the engine's own context: a caller whose store is the engine's plans
    // there and sees it; a scoped caller plans over its own store and does not.
    service
      .sql_engine
      .session_ctx()
      .sql("CREATE VIEW only_shared AS SELECT * FROM test.open")
      .await
      .unwrap();
    let batches = sql_rows(&service, &alice, "SELECT * FROM only_shared")
      .await
      .unwrap();
    assert_eq!(
      batches
        .iter()
        .map(arrow_array::RecordBatch::num_rows)
        .sum::<usize>(),
      2
    );
    let (code, _) = refusal(sql_rows(&service, &bob, "SELECT * FROM only_shared").await);
    assert_eq!(code, tonic::Code::NotFound);
  }

  #[tokio::test]
  async fn test_for_caller_scopes_exchange_store_mode() {
    use arrow_array::{Int64Array, RecordBatch};
    use arrow_schema::{DataType, Field, Schema};
    let (service, inner, seen, _, _) = scoped_service().await;
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    let batch =
      RecordBatch::try_new(schema.clone(), vec![Arc::new(Int64Array::from(vec![7]))]).unwrap();
    let descriptor = FlightDescriptor::new_path(vec![
      "exchange".to_string(),
      "store".to_string(),
      "test".to_string(),
      "billing".to_string(),
    ]);
    let flight_data: Vec<FlightData> = FlightDataEncoderBuilder::new()
      .with_schema(schema)
      .with_flight_descriptor(Some(descriptor))
      .build(futures::stream::iter(vec![Ok(batch)]))
      .try_collect()
      .await
      .unwrap();
    let bob = InterceptContext {
      principal: Some("bob".to_string()),
      read_only: false,
      ..InterceptContext::default()
    };
    let err = service
      .do_exchange_inner(futures::stream::iter(flight_data.into_iter().map(Ok)), &bob)
      .await
      .unwrap_err();
    assert_eq!(err.code(), tonic::Code::PermissionDenied);
    assert_eq!(row_count(&inner, &billing()).await, Some(2));
    assert_eq!(seen.lock().unwrap().as_slice(), &[Some("bob".to_string())]);
  }

  /// The record batches DoGet streams for `ticket` as `token`'s caller.
  async fn do_get_batches(
    service: &SagittaService,
    ticket: Ticket,
    token: &crate::AuthToken,
  ) -> Vec<arrow_array::RecordBatch> {
    use arrow_flight::decode::FlightRecordBatchStream;
    use arrow_flight::error::FlightError;
    let stream = service
      .do_get(token_request(ticket, token))
      .await
      .unwrap()
      .into_inner()
      .map(|r| r.map_err(|e| FlightError::Tonic(Box::new(e))));
    FlightRecordBatchStream::new_from_flight_data(stream)
      .try_collect()
      .await
      .unwrap()
  }

  /// The sorted strings in column `column` of `batches`.
  fn string_column(batches: &[arrow_array::RecordBatch], column: usize) -> Vec<String> {
    let mut values: Vec<String> = batches
      .iter()
      .flat_map(|batch| {
        let strings = batch
          .column(column)
          .as_any()
          .downcast_ref::<arrow_array::StringArray>()
          .unwrap();
        (0..arrow_array::Array::len(strings))
          .map(|row| strings.value(row).to_string())
          .collect::<Vec<_>>()
      })
      .collect();
    values.sort();
    values
  }

  /// A CMD descriptor for a Flight SQL command.
  fn cmd_descriptor(cmd: impl arrow_flight::sql::ProstMessageExt) -> FlightDescriptor {
    FlightDescriptor::new_cmd(cmd.as_any().encode_to_vec())
  }

  /// Run a Flight SQL metadata command through GetFlightInfo and DoGet as `token`'s caller, and
  /// return its total record count and the strings in column `column`.
  async fn metadata_column(
    service: &SagittaService,
    token: &crate::AuthToken,
    cmd: impl arrow_flight::sql::ProstMessageExt,
    column: usize,
  ) -> (i64, Vec<String>) {
    let info = service
      .get_flight_info(token_request(cmd_descriptor(cmd), token))
      .await
      .unwrap()
      .into_inner();
    let ticket = info.endpoint[0].ticket.clone().unwrap();
    let batches = do_get_batches(service, ticket, token).await;
    (info.total_records, string_column(&batches, column))
  }

  fn get_tables(include_schema: bool) -> arrow_flight::sql::CommandGetTables {
    arrow_flight::sql::CommandGetTables {
      catalog: None,
      db_schema_filter_pattern: None,
      table_name_filter_pattern: None,
      table_types: vec![],
      include_schema,
    }
  }

  fn get_db_schemas() -> arrow_flight::sql::CommandGetDbSchemas {
    arrow_flight::sql::CommandGetDbSchemas {
      catalog: None,
      db_schema_filter_pattern: None,
    }
  }

  #[tokio::test]
  async fn test_for_caller_scopes_flight_sql_metadata() {
    use arrow_array::{Int64Array, RecordBatch};
    use arrow_flight::sql::{
      CommandGetCrossReference, CommandGetExportedKeys, CommandGetImportedKeys,
      CommandGetPrimaryKeys,
    };
    use arrow_schema::{DataType, Field, Schema};
    let (service, inner, seen, bob, alice) = scoped_service().await;
    // A schema whose only table bob may not read, and an explicitly created schema he may not see.
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    let batch =
      RecordBatch::try_new(schema.clone(), vec![Arc::new(Int64Array::from(vec![1]))]).unwrap();
    inner
      .put(
        DataPath::new(vec!["derived".to_string(), "billing".to_string()]),
        schema.clone(),
        vec![batch],
      )
      .await
      .unwrap();
    inner.create_schema("hidden").await.unwrap();

    for include_schema in [false, true] {
      assert_eq!(
        metadata_column(&service, &bob, get_tables(include_schema), 2).await,
        (1, vec!["open".to_string()])
      );
      assert_eq!(
        metadata_column(&service, &alice, get_tables(include_schema), 2).await,
        (
          3,
          vec![
            "billing".to_string(),
            "billing".to_string(),
            "open".to_string()
          ]
        )
      );
    }

    // include_schema carries each listed table's schema as IPC bytes.
    let info = service
      .get_flight_info(token_request(cmd_descriptor(get_tables(true)), &bob))
      .await
      .unwrap()
      .into_inner();
    let batches = do_get_batches(&service, info.endpoint[0].ticket.clone().unwrap(), &bob).await;
    let schemas = batches[0]
      .column(4)
      .as_any()
      .downcast_ref::<arrow_array::BinaryArray>()
      .unwrap();
    assert_eq!(arrow_array::Array::len(schemas), 1);
    let decoded = Schema::try_from(arrow_flight::IpcMessage(bytes::Bytes::copy_from_slice(
      schemas.value(0),
    )))
    .unwrap();
    assert_eq!(&decoded, schema.as_ref());

    let (_, bob_schemas) = metadata_column(&service, &bob, get_db_schemas(), 1).await;
    for hidden in ["derived", "hidden"] {
      assert!(
        !bob_schemas.contains(&hidden.to_string()),
        "{bob_schemas:?}"
      );
    }
    assert!(bob_schemas.contains(&"test".to_string()), "{bob_schemas:?}");
    let (_, alice_schemas) = metadata_column(&service, &alice, get_db_schemas(), 1).await;
    for shown in ["derived", "hidden", "test"] {
      assert!(
        alice_schemas.contains(&shown.to_string()),
        "{alice_schemas:?}"
      );
    }

    // Key commands track no keys, so they answer empty for every table, readable or not.
    let key = CommandGetPrimaryKeys {
      catalog: None,
      db_schema: Some("test".to_string()),
      table: "billing".to_string(),
    };
    assert_eq!(metadata_column(&service, &bob, key, 2).await, (0, vec![]));
    let exported = CommandGetExportedKeys {
      catalog: None,
      db_schema: Some("test".to_string()),
      table: "billing".to_string(),
    };
    assert_eq!(
      metadata_column(&service, &bob, exported, 2).await,
      (0, vec![])
    );
    let imported = CommandGetImportedKeys {
      catalog: None,
      db_schema: Some("test".to_string()),
      table: "billing".to_string(),
    };
    assert_eq!(
      metadata_column(&service, &bob, imported, 2).await,
      (0, vec![])
    );
    let cross = CommandGetCrossReference {
      pk_catalog: None,
      pk_db_schema: Some("test".to_string()),
      pk_table: "billing".to_string(),
      fk_catalog: None,
      fk_db_schema: Some("test".to_string()),
      fk_table: "open".to_string(),
    };
    assert_eq!(metadata_column(&service, &bob, cross, 2).await, (0, vec![]));

    let seen = seen.lock().unwrap();
    assert!(
      seen.iter().all(Option::is_some),
      "a metadata command ran with no caller: {seen:?}"
    );
    // GetFlightInfo and DoGet each ask for bob's store for the three GetTables runs and
    // GetDbSchemas; the key commands read no stored data and never ask.
    assert_eq!(
      seen.iter().filter(|p| p.as_deref() == Some("bob")).count(),
      2 * 4
    );
  }

  #[tokio::test]
  async fn test_metadata_ticket_runs_as_the_redeeming_caller() {
    let (service, _, _, bob, alice) = scoped_service().await;
    let info = service
      .get_flight_info(token_request(cmd_descriptor(get_tables(false)), &alice))
      .await
      .unwrap()
      .into_inner();
    assert_eq!(info.total_records, 2);
    let ticket = info.endpoint[0].ticket.clone().unwrap();
    let batches = do_get_batches(&service, ticket, &bob).await;
    assert_eq!(string_column(&batches, 2), ["open"]);
  }

  #[tokio::test]
  async fn test_poll_flight_info_scopes_metadata() {
    let (service, _, seen, bob, _) = scoped_service().await;
    let poll = service
      .poll_flight_info(token_request(cmd_descriptor(get_tables(false)), &bob))
      .await
      .unwrap()
      .into_inner();
    let info = poll.info.unwrap();
    assert_eq!(info.total_records, 1);
    let batches = do_get_batches(&service, info.endpoint[0].ticket.clone().unwrap(), &bob).await;
    assert_eq!(string_column(&batches, 2), ["open"]);
    assert_eq!(
      seen.lock().unwrap().as_slice(),
      &[Some("bob".to_string()), Some("bob".to_string())]
    );
  }

  #[tokio::test]
  async fn test_metadata_keeps_store_refusals() {
    use arrow_flight::sql::{CommandGetCatalogs, CommandGetSqlInfo, CommandGetTableTypes};
    let (service, _, _, _, _) = scoped_service().await;
    let caller = |name: &str| InterceptContext {
      principal: Some(name.to_string()),
      read_only: false,
      ..InterceptContext::default()
    };
    let bytes = |descriptor: FlightDescriptor| descriptor.cmd;
    // mallory's for_caller refuses, and carol's store refuses every listing: both reach the
    // client as PermissionDenied, at GetFlightInfo and at DoGet.
    for name in ["mallory", "carol"] {
      for cmd in [
        bytes(cmd_descriptor(get_tables(false))),
        bytes(cmd_descriptor(get_db_schemas())),
      ] {
        let err = service
          .get_flight_info_cmd(cmd.clone(), &caller(name))
          .await
          .unwrap_err();
        assert_eq!(err.code(), tonic::Code::PermissionDenied, "{name}: {err}");
        let err = service
          .do_get_ticket(TicketKind::MetadataCmd(cmd), &caller(name))
          .await
          .err()
          .unwrap();
        assert_eq!(err.code(), tonic::Code::PermissionDenied, "{name}: {err}");
      }
    }
    // Commands that read no stored data still answer a caller refused any store, so a driver
    // can connect.
    for cmd in [
      bytes(cmd_descriptor(CommandGetSqlInfo { info: vec![] })),
      bytes(cmd_descriptor(CommandGetCatalogs {})),
      bytes(cmd_descriptor(CommandGetTableTypes {})),
    ] {
      service
        .get_flight_info_cmd(cmd, &caller("mallory"))
        .await
        .unwrap();
    }
  }

  #[tokio::test]
  async fn test_for_caller_scopes_metadata_and_path_reads() {
    let (service, _, seen, bob, alice) = scoped_service().await;
    let names = |infos: Vec<FlightInfo>| -> Vec<String> {
      infos
        .into_iter()
        .map(|info| info.flight_descriptor.unwrap().path.join("."))
        .collect()
    };
    let list = |token| {
      let service = &service;
      async move {
        let stream = service
          .list_flights(token_request(Criteria::default(), token))
          .await
          .unwrap()
          .into_inner();
        stream.try_collect::<Vec<_>>().await.unwrap()
      }
    };
    assert_eq!(names(list(&bob).await), vec!["test.open"]);
    let mut all = names(list(&alice).await);
    all.sort();
    assert_eq!(all, vec!["test.billing", "test.open"]);

    let descriptor = || FlightDescriptor::new_path(vec!["test".to_string(), "billing".to_string()]);
    let denied = |result: Result<_, Status>| result.err().map(|e| e.code());
    assert_eq!(
      denied(
        service
          .get_flight_info(token_request(descriptor(), &bob))
          .await
          .map(|_| ())
      ),
      Some(tonic::Code::PermissionDenied)
    );
    assert_eq!(
      denied(
        service
          .poll_flight_info(token_request(descriptor(), &bob))
          .await
          .map(|_| ())
      ),
      Some(tonic::Code::PermissionDenied)
    );
    assert_eq!(
      denied(
        service
          .get_schema(token_request(descriptor(), &bob))
          .await
          .map(|_| ())
      ),
      Some(tonic::Code::PermissionDenied)
    );
    assert_eq!(
      denied(
        service
          .do_get(token_request(path_ticket(&["test", "billing"]), &bob))
          .await
          .map(|_| ())
      ),
      Some(tonic::Code::PermissionDenied)
    );
    service
      .get_flight_info(token_request(descriptor(), &alice))
      .await
      .unwrap();
    service
      .poll_flight_info(token_request(descriptor(), &alice))
      .await
      .unwrap();
    service
      .get_schema(token_request(descriptor(), &alice))
      .await
      .unwrap();
    service
      .do_get(token_request(path_ticket(&["test", "billing"]), &alice))
      .await
      .unwrap();

    let seen = seen.lock().unwrap();
    assert!(
      seen.iter().all(Option::is_some),
      "a path ran with no caller: {seen:?}"
    );
    assert_eq!(
      seen.iter().filter(|p| p.as_deref() == Some("bob")).count(),
      5
    );
  }

  #[tokio::test]
  async fn test_list_flights_refuses_non_utf8_criteria_and_list_actions_needs_auth() {
    let (service, _, _, bob, _) = scoped_service().await;
    let criteria = Criteria {
      expression: bytes::Bytes::from_static(&[0xff, 0xfe]),
    };
    let err = service
      .list_flights(token_request(criteria, &bob))
      .await
      .err()
      .unwrap();
    assert_eq!(err.code(), tonic::Code::InvalidArgument);
    let err = service
      .list_actions(Request::new(Empty {}))
      .await
      .err()
      .unwrap();
    assert_eq!(err.code(), tonic::Code::Unauthenticated);
  }
}
