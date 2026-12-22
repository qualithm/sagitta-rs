//! Arrow Flight service implementation.

mod actions;
mod auth;
mod exchange;
mod flight;
mod flight_sql;
#[cfg(test)]
mod testing;

pub use actions::CustomAction;
pub(crate) use actions::add_action;
pub use auth::{DEFAULT_MAX_AUTHENTICATION_WAIT_MS, default_max_concurrent_authentications};
pub use exchange::{ExchangeHandler, ExchangeInput, ExchangeOutput};
pub(crate) use flight::check_append;

use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use arrow_flight::encode::FlightDataEncoderBuilder;
use arrow_flight::sql::metadata::{SqlInfoData, SqlInfoDataBuilder, XdbcTypeInfoData};
use arrow_ipc::writer::IpcWriteOptions;
use datafusion::execution::runtime_env::RuntimeEnv;
use futures::Stream;
use tonic::Status;
#[cfg(any(test, feature = "test-fixtures"))]
use tracing::warn;

use crate::Store;
use crate::config::IpcCompression;
use crate::extension::SharedSessionExtension;
use crate::interceptor::{InterceptContext, SharedInterceptor};
use crate::ipc_guard::IpcLimits;
use crate::metadata::{DEFAULT_CATALOG, DEFAULT_SCHEMA, MetadataEngine, edited_sql_info};
use crate::session::Sessions;
use crate::sql::{HandleLimits, SqlEngine};
use crate::{InMemoryUserStore, UserStore};

type BoxedFlightStream<T> = Pin<Box<dyn Stream<Item = Result<T, Status>> + Send + 'static>>;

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
  sql_info: Option<SqlInfoData>,
  xdbc_type_info: Option<XdbcTypeInfoData>,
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
      sql_info: None,
      xdbc_type_info: None,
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

  /// Change what `GetSqlInfo` reports. `edit` starts from sagitta's own answers, and each value it
  /// appends replaces the one for that code: append
  /// [`FlightSqlServerName`](arrow_flight::sql::SqlInfo::FlightSqlServerName) and
  /// [`FlightSqlServerVersion`](arrow_flight::sql::SqlInfo::FlightSqlServerVersion) to name your own
  /// server.
  ///
  /// This changes only what clients are told, never what the server allows. Calling it again starts over
  /// from sagitta's answers, so make every change in one call.
  ///
  /// # Panics
  ///
  /// Panics when the values can't be put in one Arrow batch.
  #[must_use]
  pub fn sql_info(mut self, edit: impl FnOnce(&mut SqlInfoDataBuilder)) -> Self {
    self.sql_info = Some(edited_sql_info(edit));
    self
  }

  /// Report `types` from `GetXdbcTypeInfo` instead of every type sagitta's own SQL has, for a store
  /// that takes fewer.
  #[must_use]
  pub fn xdbc_type_info(mut self, types: XdbcTypeInfoData) -> Self {
    self.xdbc_type_info = Some(types);
    self
  }

  /// The answers [`Sagitta`](crate::Sagitta) was given for both, where it was.
  pub(crate) fn info(
    mut self,
    sql_info: Option<SqlInfoData>,
    xdbc_type_info: Option<XdbcTypeInfoData>,
  ) -> Self {
    self.sql_info = sql_info;
    self.xdbc_type_info = xdbc_type_info;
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
        .with_views(sql_engine.catalog())
        .with_info(self.sql_info, self.xdbc_type_info),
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

  /// The store `ctx`'s caller reads and writes through ([`Store::for_caller`]).
  #[allow(clippy::result_large_err)]
  async fn caller_store(&self, ctx: &InterceptContext) -> Result<Arc<dyn Store>, Status> {
    crate::store::store_for_caller(&self.store, ctx)
      .await
      .map_err(Status::from)
  }
}

tokio::task_local! {
  /// Closed once the call whose write this task runs has been dropped.
  static CLIENT: tokio::sync::watch::Receiver<()>;
}

/// Completes once the client of the update this task runs has gone: it cancelled the call, timed out
/// or disconnected.
///
/// The server finishes an update it has started even when nobody waits for its answer. An interceptor
/// that would rather stop, before it commits a slow statement for example, can wait for this beside
/// its own work in any of the hooks that intercept an update, prepared or not. While the client waits,
/// and in a task that runs no client's update, a task the interceptor spawned included, it never
/// completes.
///
/// ```
/// # async fn find_rows() -> u64 { 0 }
/// # async fn commit(rows: u64) {}
/// use sagitta::{Error, SqlResult};
///
/// async fn delete() -> SqlResult<Option<i64>> {
///   let rows = tokio::select! {
///     rows = find_rows() => rows,
///     () = sagitta::client_gone() => {
///       return Err(Error::Cancelled("the client has gone".to_string()).into());
///     }
///   };
///   commit(rows).await;
///   Ok(Some(rows as i64))
/// }
/// ```
pub async fn client_gone() {
  match CLIENT.try_with(Clone::clone) {
    // Nothing is ever sent, so this returns only when the call drops its half.
    Ok(mut client) => while client.changed().await.is_ok() {},
    Err(_) => std::future::pending().await,
  }
}

/// Run `write` in a task of its own, so a client that cancels, times out or disconnects stops only
/// its answer, never a write between two steps. The write can learn of it from [`client_gone`].
///
/// # Errors
///
/// Returns the write's own error, or `INTERNAL` when it panics.
#[allow(clippy::result_large_err)]
async fn to_completion<T: Send + 'static>(
  write: impl Future<Output = Result<T, Status>> + Send + 'static,
) -> Result<T, Status> {
  let (_waiting, client) = tokio::sync::watch::channel(());
  let write = CLIENT.scope(client, write);
  let written = tokio::spawn(crate::observed::carry_request(write)).await;
  written.unwrap_or_else(|e| {
    Err(crate::error::internal_status(format!(
      "write did not finish: {e}"
    )))
  })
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

#[cfg(test)]
mod tests {
  /// Outside a client's update there is no client to lose.
  #[tokio::test(start_paused = true)]
  async fn client_gone_never_completes_outside_an_update() {
    let gone = tokio::time::timeout(std::time::Duration::from_secs(60), super::client_gone());
    assert!(gone.await.is_err());
  }

  use crate::service::testing::*;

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
}
