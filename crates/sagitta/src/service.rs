//! Arrow Flight service implementation.

use std::pin::Pin;
use std::sync::Arc;
use std::time::Instant;

use crate::{
  AccessLevel, AuthToken, DataPath, FlightDescriptorExt, InMemoryUserStore, User, UserStore,
};
use crate::{Dataset, Store};
use arrow_flight::{
  Action, ActionType, BasicAuth, CancelFlightInfoRequest, CancelFlightInfoResult, CancelStatus,
  Criteria, Empty, FlightData, FlightDescriptor, FlightEndpoint, FlightInfo, HandshakeRequest,
  HandshakeResponse, PollInfo, PutResult, SchemaAsIpc, SchemaResult, Ticket,
  decode::FlightRecordBatchStream,
  encode::FlightDataEncoderBuilder,
  error::FlightError,
  flight_service_server::FlightService as FlightServiceTrait,
  sql::{
    ActionBeginSavepointRequest, ActionBeginSavepointResult, ActionBeginTransactionRequest,
    ActionBeginTransactionResult, ActionClosePreparedStatementRequest,
    ActionCreatePreparedStatementRequest, ActionEndSavepointRequest, ActionEndTransactionRequest,
    Any, Command, CommandPreparedStatementQuery, DoPutPreparedStatementResult, DoPutUpdateResult,
    EndTransaction, TicketStatementQuery,
  },
};
use arrow_ipc::writer::IpcWriteOptions;
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64_STANDARD;
use futures::{FutureExt, Stream, StreamExt, TryStreamExt};
use prost::Message;
use tonic::transport::CertificateDer;
use tonic::{Request, Response, Status, Streaming};
use tracing::{debug, info, warn};
use x509_parser::prelude::*;

use crate::extension::SharedSessionExtension;
use crate::interceptor::{InterceptContext, SharedInterceptor};
use crate::ipc_guard::IpcLimits;
use crate::metadata::{DEFAULT_CATALOG, DEFAULT_SCHEMA, MetadataEngine, MetadataQuery};
use crate::sql::{
  EndSavepoint, HandleLimits, IsolationLevel, SqlEngine, create_metadata_ticket,
  create_prepared_statement_result, create_prepared_statement_ticket, create_statement_ticket,
};

type BoxedFlightStream<T> = Pin<Box<dyn Stream<Item = Result<T, Status>> + Send + 'static>>;

/// Custom action handler for extending the server with application-specific
/// DoAction RPCs.
///
/// # Lifecycle
///
/// 1. **Registration** — wrap the implementation in `Arc` and pass it to
///    [`SagittaService::register_action`]. Multiple actions can be chained:
///    ```ignore
///    let service = SagittaService::new(store).await
///        .register_action(Arc::new(MyAction))
///        .register_action(Arc::new(AnotherAction));
///    ```
/// 2. **Discovery** — the server exposes every registered action through the
///    `ListActions` RPC. [`action_type`](CustomAction::action_type) becomes the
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
/// `BeginSavepoint`, `EndSavepoint`, `CancelFlightInfo`). Use a
/// distinctive, lowercase, snake_case name (e.g. `"reindex_table"`) to
/// avoid collisions — built-in actions always take precedence.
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

/// Arrow Flight service implementation for Sagitta.
///
/// Handles all Flight and Flight SQL RPCs with pluggable storage,
/// authentication, and custom action handlers.
pub struct SagittaService {
  store: Arc<dyn Store>,
  user_store: Arc<dyn UserStore>,
  sql_engine: SqlEngine,
  metadata_engine: MetadataEngine,
  custom_actions: Vec<Arc<dyn CustomAction>>,
  ipc_limits: IpcLimits,
}

impl SagittaService {
  /// Create a new Arrow Flight service with the given storage backend.
  ///
  /// Uses default catalog/schema names and the fixed test users from
  /// [`InMemoryUserStore::with_test_users`], whose passwords are public, and logs a warning that
  /// it does. For development and tests only: otherwise use
  /// [`with_user_store`](Self::with_user_store) or the `Sagitta` builder.
  pub async fn new(store: Arc<dyn Store>) -> Self {
    warn!("sagitta_service_test_users_installed");
    Self::build(
      store,
      Arc::new(InMemoryUserStore::with_test_users()),
      DEFAULT_CATALOG,
      DEFAULT_SCHEMA,
    )
    .await
  }

  /// Create a new Arrow Flight service with custom user store.
  pub async fn with_user_store(store: Arc<dyn Store>, user_store: Arc<dyn UserStore>) -> Self {
    Self::build(store, user_store, DEFAULT_CATALOG, DEFAULT_SCHEMA).await
  }

  /// Build a service with all configuration options.
  pub(crate) async fn build(
    store: Arc<dyn Store>,
    user_store: Arc<dyn UserStore>,
    catalog_name: &str,
    default_schema: &str,
  ) -> Self {
    Self {
      sql_engine: SqlEngine::new(store.clone(), catalog_name, default_schema).await,
      metadata_engine: MetadataEngine::new(store.clone(), catalog_name, default_schema),
      store,
      user_store,
      custom_actions: Vec::new(),
      ipc_limits: IpcLimits::default(),
    }
  }

  /// Set the decode limits for the Arrow IPC that DoPut, DoExchange and parameter streams send.
  /// Returns `self` for chaining.
  #[must_use]
  pub fn with_ipc_limits(mut self, limits: IpcLimits) -> Self {
    self.ipc_limits = limits;
    self
  }

  /// Set the per-principal limits on open prepared statements and transactions.
  /// Returns `self` for chaining.
  #[must_use]
  pub fn with_handle_limits(mut self, limits: HandleLimits) -> Self {
    self.sql_engine.set_handle_limits(limits);
    self
  }

  /// Register a custom action handler.
  ///
  /// The action is discoverable via `ListActions` and invocable via
  /// `DoAction`. Returns `self` for chaining.
  pub fn register_action(mut self, action: Arc<dyn CustomAction>) -> Self {
    self.custom_actions.push(action);
    self
  }

  /// Register a [`StatementInterceptor`](crate::StatementInterceptor) consulted
  /// by the SQL engine before its default statement handling. Returns `self`
  /// for chaining.
  pub fn with_interceptor(mut self, interceptor: SharedInterceptor) -> Self {
    self.sql_engine.set_interceptor(interceptor);
    self
  }

  /// Register a [`SessionExtension`](crate::SessionExtension) applied to the
  /// SQL engine's [`SessionContext`](datafusion::prelude::SessionContext).
  /// Returns `self` for chaining.
  pub fn with_session_extension(mut self, extension: SharedSessionExtension) -> Self {
    self.sql_engine.set_session_extension(extension);
    self
  }

  /// Extract Bearer token from request metadata.
  ///
  /// Looks for `authorization` header with `Bearer <token>` format.
  fn extract_bearer_token<T>(request: &Request<T>) -> Option<AuthToken> {
    let auth_header = request.metadata().get("authorization")?;
    let auth_str = auth_header.to_str().ok()?;
    auth_str.strip_prefix("Bearer ").map(AuthToken::new)
  }

  /// Extract `username`/`password` from an `authorization: Basic <base64>`
  /// request header.
  ///
  /// This is the form arrow-rs's own `FlightSqlServiceClient::handshake` sends:
  /// an empty `HandshakeRequest` payload plus the credentials in this header.
  fn extract_basic_credentials<T>(request: &Request<T>) -> Option<(String, String)> {
    let auth_header = request.metadata().get("authorization")?;
    let encoded = auth_header.to_str().ok()?.strip_prefix("Basic ")?;
    let decoded = BASE64_STANDARD.decode(encoded).ok()?;
    let decoded = String::from_utf8(decoded).ok()?;
    let (username, password) = decoded.split_once(':')?;
    Some((username.to_string(), password.to_string()))
  }

  /// Authenticate a request using Bearer token.
  ///
  /// Returns the authenticated user or an error.
  #[allow(clippy::result_large_err)]
  fn authenticate_request<T>(&self, request: &Request<T>) -> Result<User, Status> {
    let token = Self::extract_bearer_token(request)
      .ok_or_else(|| Status::unauthenticated("missing authorization header"))?;

    self
      .user_store
      .user_for_token(&token)
      .ok_or_else(|| Status::unauthenticated("invalid or expired token"))
  }

  /// Authenticate a request, allowing anonymous access.
  ///
  /// Returns Some(user) if authenticated, None if no auth header present.
  #[allow(dead_code)]
  #[allow(clippy::result_large_err)]
  fn authenticate_request_optional<T>(&self, request: &Request<T>) -> Result<Option<User>, Status> {
    match Self::extract_bearer_token(request) {
      Some(token) => {
        let user = self
          .user_store
          .user_for_token(&token)
          .ok_or_else(|| Status::unauthenticated("invalid or expired token"))?;
        Ok(Some(user))
      }
      None => Ok(None),
    }
  }

  /// Extract Common Name (CN) from client certificate.
  #[allow(dead_code)]
  fn extract_client_cert_cn(peer_certs: &[CertificateDer<'static>]) -> Option<String> {
    if peer_certs.is_empty() {
      return None;
    }

    // Parse the first (leaf) certificate
    let cert_der = &peer_certs[0];
    let (_, cert) = X509Certificate::from_der(cert_der.as_ref()).ok()?;

    // Extract Common Name from subject
    for rdn in cert.subject.iter_rdn() {
      for attr in rdn.iter() {
        if attr.attr_type() == &oid_registry::OID_X509_COMMON_NAME {
          return attr.as_str().ok().map(|s| s.to_string());
        }
      }
    }

    None
  }

  /// Authenticate request using mTLS client certificate.
  ///
  /// Creates a user from the certificate Common Name with full access.
  #[allow(dead_code)]
  #[allow(clippy::result_large_err)]
  fn authenticate_mtls<T>(&self, request: &Request<T>) -> Option<User> {
    let peer_certs = request.peer_certs()?;
    let cn = Self::extract_client_cert_cn(&peer_certs)?;

    debug!(cn = %cn, "authenticated via mTLS client certificate");

    // Create user from certificate CN with full access
    Some(User {
      username: cn,
      access: AccessLevel::FullAccess,
    })
  }

  /// Authenticate request using Bearer token or mTLS client certificate.
  ///
  /// Falls back to mTLS if no Bearer token is present.
  #[allow(dead_code)]
  #[allow(clippy::result_large_err)]
  fn authenticate_request_or_mtls<T>(&self, request: &Request<T>) -> Result<User, Status> {
    // Try Bearer token first
    if let Some(token) = Self::extract_bearer_token(request) {
      return self
        .user_store
        .user_for_token(&token)
        .ok_or_else(|| Status::unauthenticated("invalid or expired token"));
    }

    // Fall back to mTLS
    self
      .authenticate_mtls(request)
      .ok_or_else(|| Status::unauthenticated("missing authorization header or client certificate"))
  }

  /// Convert an authenticated user into an [`InterceptContext`].
  fn intercept_context(user: &User) -> InterceptContext {
    InterceptContext {
      principal: Some(user.username.clone()),
      read_only: !user.can_write(),
    }
  }

  /// Convert a stored dataset to a FlightInfo.
  #[allow(clippy::result_large_err)]
  fn dataset_to_info(&self, stored: Dataset) -> Result<FlightInfo, Status> {
    // Create flight descriptor from path
    let descriptor = FlightDescriptor::new_path(stored.path.segments().to_vec());

    // Create ticket for data retrieval (serialised path)
    let ticket = Ticket::new(stored.path.segments().join("/").into_bytes());

    // Create endpoint (empty location = same server)
    let endpoint = FlightEndpoint::new().with_ticket(ticket);

    let info = FlightInfo::new()
      .try_with_schema(&stored.schema)
      .map_err(|e| Status::internal(format!("failed to encode schema: {e}")))?
      .with_descriptor(descriptor)
      .with_endpoint(endpoint)
      .with_total_records(stored.total_records as i64)
      .with_total_bytes(stored.total_bytes as i64);

    Ok(info)
  }

  /// Inner implementation of do_exchange that works with any stream.
  /// This allows testing without tonic's Streaming type.
  ///
  /// Supported modes (second path segment after `exchange/`):
  ///
  /// - `echo` — round-trip data back to the caller unchanged.
  /// - `store` — write incoming data to a store path
  ///   (`exchange/store/<segment1>/<segment2>/...`). Returns a single-row
  ///   batch with a `rows_written: i64` column.
  #[allow(clippy::result_large_err)]
  async fn do_exchange_inner<S>(&self, stream: S) -> Result<Vec<FlightData>, Status>
  where
    S: Stream<Item = Result<FlightData, Status>> + Unpin + Send + 'static,
  {
    crate::rpc_metrics::measure("do_exchange", self.do_exchange_impl(stream)).await
  }

  #[allow(clippy::result_large_err)]
  async fn do_exchange_impl<S>(&self, mut stream: S) -> Result<Vec<FlightData>, Status>
  where
    S: Stream<Item = Result<FlightData, Status>> + Unpin + Send + 'static,
  {
    // First message must contain the FlightDescriptor
    let first = stream
      .next()
      .await
      .ok_or_else(|| Status::invalid_argument("empty do_exchange stream"))?
      .map_err(|e| Status::invalid_argument(format!("failed to read first message: {e}")))?;

    let descriptor = first
      .flight_descriptor
      .clone()
      .ok_or_else(|| Status::invalid_argument("first message must contain descriptor"))?;

    let path = descriptor
      .to_data_path()
      .ok_or_else(|| Status::invalid_argument("only PATH descriptors are supported"))?;

    debug!(path = %path.display(), "do_exchange");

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
        info!(path = %path.display(), "echo exchange");

        // Reconstruct stream with first message prepended
        let first_stream = futures::stream::once(async { Ok(first) });
        let rest_stream = stream.map(|r| r.map_err(|e| FlightError::Tonic(Box::new(e))));
        let combined = first_stream
          .map(|r| r.map_err(|e| FlightError::Tonic(Box::new(e))))
          .chain(rest_stream);
        let combined = crate::ipc_guard::guard_decompressed_size(combined, self.ipc_limits);

        // Decode flight data into schema and record batches
        let mut decoder = std::pin::pin!(FlightRecordBatchStream::new_from_flight_data(combined));

        // Collect all batches
        let mut batches = Vec::new();
        while let Some(result) = decoder
          .as_mut()
          .try_next()
          .await
          .map_err(|e| Status::invalid_argument(format!("failed to decode flight data: {e}")))?
        {
          batches.push(result);
        }

        // Get schema from decoder
        let schema = decoder
          .schema()
          .ok_or_else(|| Status::invalid_argument("no schema received in flight data stream"))?;

        info!(
            path = %path.display(),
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
          .map_err(|e| Status::internal(format!("failed to encode flight data: {e}")))?;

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

        info!(path = %path.display(), data_path = %data_path.display(), "store exchange");

        // Reconstruct stream with first message prepended
        let first_stream = futures::stream::once(async { Ok(first) });
        let rest_stream = stream.map(|r| r.map_err(|e| FlightError::Tonic(Box::new(e))));
        let combined = first_stream
          .map(|r| r.map_err(|e| FlightError::Tonic(Box::new(e))))
          .chain(rest_stream);
        let combined = crate::ipc_guard::guard_decompressed_size(combined, self.ipc_limits);

        let mut decoder = std::pin::pin!(FlightRecordBatchStream::new_from_flight_data(combined));

        let mut batches = Vec::new();
        while let Some(result) = decoder
          .as_mut()
          .try_next()
          .await
          .map_err(|e| Status::invalid_argument(format!("failed to decode flight data: {e}")))?
        {
          batches.push(result);
        }

        let schema = decoder
          .schema()
          .ok_or_else(|| Status::invalid_argument("no schema received in flight data stream"))?;

        let total_records: usize = batches.iter().map(|b| b.num_rows()).sum();

        self
          .store
          .put(data_path.clone(), schema.clone(), batches)
          .await
          .map_err(Status::from)?;

        info!(
            data_path = %data_path.display(),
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
        .map_err(|e| Status::internal(format!("failed to build result batch: {e}")))?;

        let batch_stream = futures::stream::iter(vec![Ok::<_, FlightError>(count_batch)]);
        let flight_data: Vec<FlightData> = FlightDataEncoderBuilder::new()
          .with_schema(result_schema)
          .build(batch_stream)
          .try_collect()
          .await
          .map_err(|e| Status::internal(format!("failed to encode result: {e}")))?;

        Ok(flight_data)
      }
      other => Err(Status::invalid_argument(format!(
        "unknown exchange mode: {other}"
      ))),
    }
  }

  /// Inner implementation of do_put that works with any stream.
  /// This allows testing without tonic's Streaming type.
  #[allow(clippy::result_large_err)]
  async fn do_put_inner<S>(&self, stream: S, ctx: &InterceptContext) -> Result<PutResult, Status>
  where
    S: Stream<Item = Result<FlightData, Status>> + Unpin + Send + 'static,
  {
    crate::rpc_metrics::measure("do_put", self.do_put_impl(stream, ctx)).await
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
      .map_err(|e| Status::invalid_argument(format!("failed to read first message: {e}")))?;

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
      .to_data_path()
      .ok_or_else(|| Status::invalid_argument("descriptor must be PATH or CMD type"))?;

    debug!(path = %path.display(), "do_put");

    // Capture the first message's app_metadata to forward to the store as
    // opaque request metadata before the message is consumed by the decoder.
    let request_metadata = first.app_metadata.clone();

    // Reconstruct stream with first message prepended
    let first_stream = futures::stream::once(async { Ok(first) });
    let rest_stream = stream.map(|r| r.map_err(|e| FlightError::Tonic(Box::new(e))));
    let combined = first_stream
      .map(|r| r.map_err(|e| FlightError::Tonic(Box::new(e))))
      .chain(rest_stream);
    let combined = crate::ipc_guard::guard_decompressed_size(combined, self.ipc_limits);

    // Decode flight data into schema and record batches
    let mut decoder = std::pin::pin!(FlightRecordBatchStream::new_from_flight_data(combined));

    // Collect all batches manually so we can access schema after
    let mut batches = Vec::new();
    // arrow-ipc panics on some malformed messages instead of returning an error, so a panic
    // while decoding is refused like any other malformed stream (qualithm/pm#3352).
    while let Some(result) = std::panic::AssertUnwindSafe(decoder.as_mut().try_next())
      .catch_unwind()
      .await
      .map_err(|_| Status::invalid_argument("failed to decode flight data: malformed ipc message"))?
      .map_err(|e| Status::invalid_argument(format!("failed to decode flight data: {e}")))?
    {
      batches.push(result);
    }

    // Get schema from decoder (must have at least received schema message)
    let schema = decoder
      .schema()
      .ok_or_else(|| Status::invalid_argument("no schema received in flight data stream"))?;

    // A stream that decodes to a schema but no record batches is a malformed
    // client (a mis-framed IPC stream), not a legitimate empty write:
    // accepting it would report success for an ingest that persists nothing.
    if batches.is_empty() {
      return Err(Status::invalid_argument(format!(
        "do_put stream for {} contained a schema but no record batches; refusing a zero-row ingest",
        path.display()
      )));
    }

    let batch_count = batches.len();
    let total_records: usize = batches.iter().map(|b| b.num_rows()).sum();

    // Ingest the batches, forwarding opaque request metadata and returning the
    // store's opaque response metadata to the client.
    let response_metadata = self
      .store
      .ingest_with_context(ctx, &path, schema.clone(), batches, request_metadata)
      .await
      .map_err(Status::from)?;

    info!(
        path = %path.display(),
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
  /// Some commands like `CommandPreparedStatementQuery` can include parameter data.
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
      // For other commands, delegate to the simpler handler
      _ => self.do_put_cmd(cmd, ctx).await,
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

    // Check if stream has data (parameter values)
    // First message may contain schema/data or just the descriptor
    let has_data = !first.data_header.is_empty() || !first.data_body.is_empty();

    if has_data {
      // Decode the parameter data from the stream
      let first_stream = futures::stream::once(async { Ok(first) });
      let rest_stream = stream.map(|r| r.map_err(|e| FlightError::Tonic(Box::new(e))));
      let combined = first_stream
        .map(|r| r.map_err(|e| FlightError::Tonic(Box::new(e))))
        .chain(rest_stream);
      let combined = crate::ipc_guard::guard_decompressed_size(combined, self.ipc_limits);

      let mut decoder = std::pin::pin!(FlightRecordBatchStream::new_from_flight_data(combined));

      let mut batches = Vec::new();
      while let Some(result) = decoder
        .as_mut()
        .try_next()
        .await
        .map_err(|e| Status::invalid_argument(format!("failed to decode parameter data: {e}")))?
      {
        batches.push(Arc::new(result));
      }

      if !batches.is_empty() {
        // Bind parameters to the prepared statement
        self
          .sql_engine
          .bind_parameters_with_context(handle, batches, ctx)?;
      }
    }

    // Return DoPutPreparedStatementResult with the handle
    let result = DoPutPreparedStatementResult {
      prepared_statement_handle: Some(handle.clone()),
    };
    let app_metadata = result.encode_to_vec().into();

    info!(
        handle = %String::from_utf8_lossy(handle),
        "parameters bound to prepared statement"
    );

    Ok(PutResult { app_metadata })
  }

  /// Handle Flight SQL commands via CMD descriptor.
  #[allow(clippy::result_large_err)]
  async fn get_flight_info_cmd(
    &self,
    cmd: bytes::Bytes,
    ctx: &InterceptContext,
  ) -> Result<Response<FlightInfo>, Status> {
    let command = SqlEngine::parse_command(&cmd)?;

    match command {
      Command::CommandStatementQuery(query_cmd) => {
        debug!(query = %query_cmd.query, "CommandStatementQuery");

        let result = self
          .sql_engine
          .execute_statement_query_with_context(&query_cmd, ctx)
          .await?;

        // Create ticket with statement handle
        let ticket_bytes = create_statement_ticket(result.handle);
        let ticket = Ticket::new(ticket_bytes);

        // Create CMD descriptor for the response
        let response_descriptor = FlightDescriptor::new_cmd(cmd);

        let endpoint = FlightEndpoint::new().with_ticket(ticket);

        let info = FlightInfo::new()
          .try_with_schema(&result.schema)
          .map_err(|e| Status::internal(format!("failed to encode schema: {e}")))?
          .with_descriptor(response_descriptor)
          .with_endpoint(endpoint)
          .with_total_records(result.total_records)
          .with_total_bytes(-1);

        info!(query = %query_cmd.query, "returning statement query info");

        Ok(Response::new(info))
      }
      Command::CommandPreparedStatementQuery(prepared_cmd) => {
        let handle = &prepared_cmd.prepared_statement_handle;
        debug!(handle = %String::from_utf8_lossy(handle), "CommandPreparedStatementQuery");

        let result = self
          .sql_engine
          .execute_prepared_statement_query_with_context(&prepared_cmd, ctx)
          .await?;

        // Create ticket with prepared statement handle
        let ticket_bytes = create_prepared_statement_ticket(result.handle.clone());
        let ticket = Ticket::new(ticket_bytes);

        // Create CMD descriptor for the response
        let response_descriptor = FlightDescriptor::new_cmd(cmd);

        let endpoint = FlightEndpoint::new().with_ticket(ticket);

        let info = FlightInfo::new()
          .try_with_schema(&result.schema)
          .map_err(|e| Status::internal(format!("failed to encode schema: {e}")))?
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
      Command::CommandGetCatalogs(_catalogs_cmd) => {
        debug!("CommandGetCatalogs");

        let query = MetadataQuery::GetCatalogs;
        let (schema, batches) = self.metadata_engine.execute_metadata_query(&query).await?;

        // Create ticket with metadata handle
        let handle = query.to_handle();
        let ticket_bytes = create_metadata_ticket(handle);
        let ticket = Ticket::new(ticket_bytes);

        // Create CMD descriptor for the response
        let response_descriptor = FlightDescriptor::new_cmd(cmd);

        let endpoint = FlightEndpoint::new().with_ticket(ticket);

        let total_records: i64 = batches.iter().map(|b| b.num_rows() as i64).sum();

        let info = FlightInfo::new()
          .try_with_schema(&schema)
          .map_err(|e| Status::internal(format!("failed to encode schema: {e}")))?
          .with_descriptor(response_descriptor)
          .with_endpoint(endpoint)
          .with_total_records(total_records)
          .with_total_bytes(-1);

        info!(total_records, "returning catalogs info");

        Ok(Response::new(info))
      }
      Command::CommandGetDbSchemas(schemas_cmd) => {
        debug!(
            catalog = ?schemas_cmd.catalog,
            filter = ?schemas_cmd.db_schema_filter_pattern,
            "CommandGetDbSchemas"
        );

        let query = MetadataQuery::GetDbSchemas {
          catalog: schemas_cmd.catalog.clone(),
          schema_filter_pattern: schemas_cmd.db_schema_filter_pattern.clone(),
        };
        let (schema, batches) = self.metadata_engine.execute_metadata_query(&query).await?;

        // Create ticket with metadata handle
        let handle = query.to_handle();
        let ticket_bytes = create_metadata_ticket(handle);
        let ticket = Ticket::new(ticket_bytes);

        // Create CMD descriptor for the response
        let response_descriptor = FlightDescriptor::new_cmd(cmd);

        let endpoint = FlightEndpoint::new().with_ticket(ticket);

        let total_records: i64 = batches.iter().map(|b| b.num_rows() as i64).sum();

        let info = FlightInfo::new()
          .try_with_schema(&schema)
          .map_err(|e| Status::internal(format!("failed to encode schema: {e}")))?
          .with_descriptor(response_descriptor)
          .with_endpoint(endpoint)
          .with_total_records(total_records)
          .with_total_bytes(-1);

        info!(total_records, "returning db schemas info");

        Ok(Response::new(info))
      }
      Command::CommandGetTables(tables_cmd) => {
        debug!(
            catalog = ?tables_cmd.catalog,
            db_schema_filter = ?tables_cmd.db_schema_filter_pattern,
            table_name_filter = ?tables_cmd.table_name_filter_pattern,
            table_types = ?tables_cmd.table_types,
            include_schema = tables_cmd.include_schema,
            "CommandGetTables"
        );

        let query = MetadataQuery::GetTables {
          catalog: tables_cmd.catalog.clone(),
          db_schema_filter_pattern: tables_cmd.db_schema_filter_pattern.clone(),
          table_name_filter_pattern: tables_cmd.table_name_filter_pattern.clone(),
          table_types: tables_cmd.table_types.clone(),
          include_schema: tables_cmd.include_schema,
        };
        let (schema, batches) = self.metadata_engine.execute_metadata_query(&query).await?;

        // Create ticket with metadata handle
        let handle = query.to_handle();
        let ticket_bytes = create_metadata_ticket(handle);
        let ticket = Ticket::new(ticket_bytes);

        // Create CMD descriptor for the response
        let response_descriptor = FlightDescriptor::new_cmd(cmd);

        let endpoint = FlightEndpoint::new().with_ticket(ticket);

        let total_records: i64 = batches.iter().map(|b| b.num_rows() as i64).sum();

        let info = FlightInfo::new()
          .try_with_schema(&schema)
          .map_err(|e| Status::internal(format!("failed to encode schema: {e}")))?
          .with_descriptor(response_descriptor)
          .with_endpoint(endpoint)
          .with_total_records(total_records)
          .with_total_bytes(-1);

        info!(total_records, "returning tables info");

        Ok(Response::new(info))
      }
      Command::CommandGetTableTypes(_table_types_cmd) => {
        debug!("CommandGetTableTypes");

        let query = MetadataQuery::GetTableTypes;
        let (schema, batches) = self.metadata_engine.execute_metadata_query(&query).await?;

        // Create ticket with metadata handle
        let handle = query.to_handle();
        let ticket_bytes = create_metadata_ticket(handle);
        let ticket = Ticket::new(ticket_bytes);

        // Create CMD descriptor for the response
        let response_descriptor = FlightDescriptor::new_cmd(cmd);

        let endpoint = FlightEndpoint::new().with_ticket(ticket);

        let total_records: i64 = batches.iter().map(|b| b.num_rows() as i64).sum();

        let info = FlightInfo::new()
          .try_with_schema(&schema)
          .map_err(|e| Status::internal(format!("failed to encode schema: {e}")))?
          .with_descriptor(response_descriptor)
          .with_endpoint(endpoint)
          .with_total_records(total_records)
          .with_total_bytes(-1);

        info!(total_records, "returning table types info");

        Ok(Response::new(info))
      }
      Command::CommandGetPrimaryKeys(pk_cmd) => {
        debug!(table = %pk_cmd.table, "CommandGetPrimaryKeys");

        let query = MetadataQuery::GetPrimaryKeys {
          catalog: pk_cmd.catalog.clone(),
          db_schema: pk_cmd.db_schema.clone(),
          table: pk_cmd.table.clone(),
        };
        let (schema, batches) = self.metadata_engine.execute_metadata_query(&query).await?;

        // Create ticket with metadata handle
        let handle = query.to_handle();
        let ticket_bytes = create_metadata_ticket(handle);
        let ticket = Ticket::new(ticket_bytes);

        // Create CMD descriptor for the response
        let response_descriptor = FlightDescriptor::new_cmd(cmd);

        let endpoint = FlightEndpoint::new().with_ticket(ticket);

        let total_records: i64 = batches.iter().map(|b| b.num_rows() as i64).sum();

        let info = FlightInfo::new()
          .try_with_schema(&schema)
          .map_err(|e| Status::internal(format!("failed to encode schema: {e}")))?
          .with_descriptor(response_descriptor)
          .with_endpoint(endpoint)
          .with_total_records(total_records)
          .with_total_bytes(-1);

        info!(total_records, "returning primary keys info");

        Ok(Response::new(info))
      }
      Command::CommandGetExportedKeys(ek_cmd) => {
        debug!(table = %ek_cmd.table, "CommandGetExportedKeys");

        let query = MetadataQuery::GetExportedKeys {
          catalog: ek_cmd.catalog.clone(),
          db_schema: ek_cmd.db_schema.clone(),
          table: ek_cmd.table.clone(),
        };
        let (schema, batches) = self.metadata_engine.execute_metadata_query(&query).await?;

        // Create ticket with metadata handle
        let handle = query.to_handle();
        let ticket_bytes = create_metadata_ticket(handle);
        let ticket = Ticket::new(ticket_bytes);

        // Create CMD descriptor for the response
        let response_descriptor = FlightDescriptor::new_cmd(cmd);

        let endpoint = FlightEndpoint::new().with_ticket(ticket);

        let total_records: i64 = batches.iter().map(|b| b.num_rows() as i64).sum();

        let info = FlightInfo::new()
          .try_with_schema(&schema)
          .map_err(|e| Status::internal(format!("failed to encode schema: {e}")))?
          .with_descriptor(response_descriptor)
          .with_endpoint(endpoint)
          .with_total_records(total_records)
          .with_total_bytes(-1);

        info!(total_records, "returning exported keys info");

        Ok(Response::new(info))
      }
      Command::CommandGetImportedKeys(ik_cmd) => {
        debug!(table = %ik_cmd.table, "CommandGetImportedKeys");

        let query = MetadataQuery::GetImportedKeys {
          catalog: ik_cmd.catalog.clone(),
          db_schema: ik_cmd.db_schema.clone(),
          table: ik_cmd.table.clone(),
        };
        let (schema, batches) = self.metadata_engine.execute_metadata_query(&query).await?;

        // Create ticket with metadata handle
        let handle = query.to_handle();
        let ticket_bytes = create_metadata_ticket(handle);
        let ticket = Ticket::new(ticket_bytes);

        // Create CMD descriptor for the response
        let response_descriptor = FlightDescriptor::new_cmd(cmd);

        let endpoint = FlightEndpoint::new().with_ticket(ticket);

        let total_records: i64 = batches.iter().map(|b| b.num_rows() as i64).sum();

        let info = FlightInfo::new()
          .try_with_schema(&schema)
          .map_err(|e| Status::internal(format!("failed to encode schema: {e}")))?
          .with_descriptor(response_descriptor)
          .with_endpoint(endpoint)
          .with_total_records(total_records)
          .with_total_bytes(-1);

        info!(total_records, "returning imported keys info");

        Ok(Response::new(info))
      }
      Command::CommandGetCrossReference(cr_cmd) => {
        debug!(
            pk_table = %cr_cmd.pk_table,
            fk_table = %cr_cmd.fk_table,
            "CommandGetCrossReference"
        );

        let query = MetadataQuery::GetCrossReference {
          pk_catalog: cr_cmd.pk_catalog.clone(),
          pk_db_schema: cr_cmd.pk_db_schema.clone(),
          pk_table: cr_cmd.pk_table.clone(),
          fk_catalog: cr_cmd.fk_catalog.clone(),
          fk_db_schema: cr_cmd.fk_db_schema.clone(),
          fk_table: cr_cmd.fk_table.clone(),
        };
        let (schema, batches) = self.metadata_engine.execute_metadata_query(&query).await?;

        // Create ticket with metadata handle
        let handle = query.to_handle();
        let ticket_bytes = create_metadata_ticket(handle);
        let ticket = Ticket::new(ticket_bytes);

        // Create CMD descriptor for the response
        let response_descriptor = FlightDescriptor::new_cmd(cmd);

        let endpoint = FlightEndpoint::new().with_ticket(ticket);

        let total_records: i64 = batches.iter().map(|b| b.num_rows() as i64).sum();

        let info = FlightInfo::new()
          .try_with_schema(&schema)
          .map_err(|e| Status::internal(format!("failed to encode schema: {e}")))?
          .with_descriptor(response_descriptor)
          .with_endpoint(endpoint)
          .with_total_records(total_records)
          .with_total_bytes(-1);

        info!(total_records, "returning cross reference info");

        Ok(Response::new(info))
      }
      Command::CommandGetSqlInfo(sql_info_cmd) => {
        debug!(info_codes = ?sql_info_cmd.info, "CommandGetSqlInfo");

        let query = MetadataQuery::GetSqlInfo {
          info: sql_info_cmd.info.clone(),
        };
        let (schema, batches) = self.metadata_engine.execute_metadata_query(&query).await?;

        // Create ticket with metadata handle
        let handle = query.to_handle();
        let ticket_bytes = create_metadata_ticket(handle);
        let ticket = Ticket::new(ticket_bytes);

        // Create CMD descriptor for the response
        let response_descriptor = FlightDescriptor::new_cmd(cmd);

        let endpoint = FlightEndpoint::new().with_ticket(ticket);

        let total_records: i64 = batches.iter().map(|b| b.num_rows() as i64).sum();

        let info = FlightInfo::new()
          .try_with_schema(&schema)
          .map_err(|e| Status::internal(format!("failed to encode schema: {e}")))?
          .with_descriptor(response_descriptor)
          .with_endpoint(endpoint)
          .with_total_records(total_records)
          .with_total_bytes(-1);

        info!(total_records, "returning sql info");

        Ok(Response::new(info))
      }
      Command::CommandGetXdbcTypeInfo(xdbc_cmd) => {
        debug!(data_type = ?xdbc_cmd.data_type, "CommandGetXdbcTypeInfo");

        let query = MetadataQuery::GetXdbcTypeInfo {
          data_type: xdbc_cmd.data_type,
        };
        let (schema, batches) = self.metadata_engine.execute_metadata_query(&query).await?;

        // Create ticket with metadata handle
        let handle = query.to_handle();
        let ticket_bytes = create_metadata_ticket(handle);
        let ticket = Ticket::new(ticket_bytes);

        // Create CMD descriptor for the response
        let response_descriptor = FlightDescriptor::new_cmd(cmd);

        let endpoint = FlightEndpoint::new().with_ticket(ticket);

        let total_records: i64 = batches.iter().map(|b| b.num_rows() as i64).sum();

        let info = FlightInfo::new()
          .try_with_schema(&schema)
          .map_err(|e| Status::internal(format!("failed to encode schema: {e}")))?
          .with_descriptor(response_descriptor)
          .with_endpoint(endpoint)
          .with_total_records(total_records)
          .with_total_bytes(-1);

        info!(total_records, "returning xdbc type info");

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
        debug!(query = %update_cmd.query, "CommandStatementUpdate");

        let result = self
          .sql_engine
          .execute_statement_update_with_context(&update_cmd, ctx)
          .await?;

        // Return DoPutUpdateResult in app_metadata
        let update_result = DoPutUpdateResult {
          record_count: result.record_count,
        };
        let app_metadata = update_result.encode_to_vec().into();

        info!(
            query = %update_cmd.query,
            record_count = result.record_count,
            "statement update executed"
        );

        Ok(PutResult { app_metadata })
      }
      Command::CommandPreparedStatementUpdate(prepared_cmd) => {
        let handle = &prepared_cmd.prepared_statement_handle;
        debug!(handle = %String::from_utf8_lossy(handle), "CommandPreparedStatementUpdate");

        let result = self
          .sql_engine
          .execute_prepared_statement_update_with_context(&prepared_cmd, ctx)
          .await?;

        // Return DoPutUpdateResult in app_metadata
        let update_result = DoPutUpdateResult {
          record_count: result.record_count,
        };
        let app_metadata = update_result.encode_to_vec().into();

        info!(
            handle = %String::from_utf8_lossy(handle),
            record_count = result.record_count,
            "prepared statement update executed"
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

  /// Handle do_get for Flight SQL statement queries.
  async fn do_get_statement_query(
    &self,
    ticket: &TicketStatementQuery,
    ctx: &InterceptContext,
  ) -> Result<BoxedFlightStream<FlightData>, Status> {
    let handle = &ticket.statement_handle;
    let handle_str = String::from_utf8_lossy(handle);

    // Check if this is a metadata handle (starts with "meta_")
    // Metadata queries return materialized results since they're always small
    if MetadataEngine::is_metadata_handle(handle) {
      debug!(handle = %handle_str, "getting metadata query data");
      let query = MetadataQuery::from_handle(handle).ok_or_else(|| {
        Status::invalid_argument(format!("invalid metadata handle: {handle_str}"))
      })?;
      let (schema, batches) = self.metadata_engine.execute_metadata_query(&query).await?;

      info!(batch_count = batches.len(), "streaming metadata query data");

      // Create stream of RecordBatch results
      let batch_stream = futures::stream::iter(batches.into_iter().map(|b| Ok(b.as_ref().clone())));

      // Encode as FlightData stream with schema first
      let flight_stream = FlightDataEncoderBuilder::new()
        .with_schema(schema)
        .build(batch_stream)
        .map(|result| result.map_err(|e| Status::internal(format!("encoding error: {e}"))));

      return Ok(Box::pin(flight_stream));
    }

    // For user queries (statement and prepared statement), use streaming
    // to avoid loading large result sets into memory
    let (schema, data_stream) = if handle_str.starts_with("ps_") {
      debug!(handle = %handle_str, "getting prepared statement data stream");
      self
        .sql_engine
        .get_prepared_statement_data_stream_with_context(handle, ctx)
        .await?
    } else {
      debug!(handle = %handle_str, "getting statement query data stream");
      self
        .sql_engine
        .get_statement_query_data_stream_with_context(ticket, ctx)
        .await?
    };

    info!("streaming query data");

    // Encode the streaming data as FlightData stream with schema first
    let flight_stream = FlightDataEncoderBuilder::new()
      .with_schema(schema)
      .build(data_stream)
      .map(|result| result.map_err(|e| Status::internal(format!("encoding error: {e}"))));

    Ok(Box::pin(flight_stream))
  }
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
    use futures::StreamExt;

    let basic_header = Self::extract_basic_credentials(&request);
    let mut stream = request.into_inner();

    // Get the first (and typically only) handshake request
    let handshake_request = stream
      .next()
      .await
      .ok_or_else(|| Status::invalid_argument("empty handshake stream"))?
      .map_err(|e| Status::invalid_argument(format!("failed to read handshake: {e}")))?;

    debug!(
      protocol_version = handshake_request.protocol_version,
      payload_len = handshake_request.payload.len(),
      "received handshake request"
    );

    // Credentials arrive either in the payload as BasicAuth, or — as arrow-rs's
    // own Flight SQL client sends them — in an `authorization: Basic` header
    // alongside an empty payload.
    let credentials = if handshake_request.payload.is_empty() {
      basic_header
    } else {
      let basic_auth = BasicAuth::decode(handshake_request.payload.as_ref())
        .map_err(|e| Status::invalid_argument(format!("invalid BasicAuth payload: {e}")))?;
      Some((basic_auth.username, basic_auth.password))
    };

    // No credentials at all: allow anonymous access (for servers that don't require auth)
    let Some((username, password)) = credentials else {
      debug!("no credentials supplied, allowing anonymous handshake");
      let response = HandshakeResponse {
        protocol_version: handshake_request.protocol_version,
        payload: bytes::Bytes::new(),
      };
      let stream = futures::stream::once(async { Ok(response) });
      return Ok(Response::new(Box::pin(stream)));
    };

    debug!(username = %username, "authenticating user");

    // Authenticate
    let user = self
      .user_store
      .authenticate(&username, &password)
      .ok_or_else(|| {
        warn!(username = %username, "authentication failed");
        Status::unauthenticated("invalid credentials")
      })?;

    info!(username = %user.username, access = ?user.access, "user authenticated");

    // Create token
    let token = self.user_store.create_token(&user);

    // Return token in response payload
    let response = HandshakeResponse {
      protocol_version: handshake_request.protocol_version,
      payload: bytes::Bytes::from(token.as_str().to_string()),
    };

    // Create response with bearer token in metadata
    let stream = futures::stream::once(async { Ok(response) });
    let mut response = Response::new(Box::pin(stream) as Self::HandshakeStream);

    // Also add token to response metadata for clients that expect it there
    response.metadata_mut().insert(
      "authorization",
      format!("Bearer {token}")
        .parse()
        .map_err(|_| Status::internal("failed to create authorization header"))?,
    );

    Ok(response)
  }

  type ListFlightsStream = BoxedFlightStream<FlightInfo>;

  async fn list_flights(
    &self,
    request: Request<Criteria>,
  ) -> Result<Response<Self::ListFlightsStream>, Status> {
    self.authenticate_request(&request)?;
    let criteria = request.into_inner();
    debug!(expression_len = criteria.expression.len(), "list_flights");

    // Get all datasets from store
    let stored_datasets = self
      .store
      .list(None)
      .await
      .map_err(|e| Status::internal(format!("failed to list datasets: {e}")))?;

    // Apply criteria filter if expression is provided
    let filtered_datasets = if criteria.expression.is_empty() {
      stored_datasets
    } else {
      // Parse filter expression as UTF-8 string (path prefix pattern)
      match std::str::from_utf8(&criteria.expression) {
        Ok(filter) => {
          let filter = filter.trim();
          debug!(filter = %filter, "applying criteria filter");
          stored_datasets
            .into_iter()
            .filter(|f| {
              let path_str = f.path.display();
              path_str.starts_with(filter) || path_str.contains(filter)
            })
            .collect()
        }
        Err(_) => {
          // Invalid UTF-8, return all datasets
          warn!("criteria expression is not valid UTF-8, ignoring filter");
          stored_datasets
        }
      }
    };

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
    let start = Instant::now();
    let result = async move {
      let user = self.authenticate_request(&request)?;
      let descriptor = request.into_inner();

      // Handle CMD descriptors (Flight SQL commands)
      if let Some(cmd_bytes) = descriptor.command_bytes() {
        let ctx = Self::intercept_context(&user);
        return self.get_flight_info_cmd(cmd_bytes.clone(), &ctx).await;
      }

      // Handle PATH descriptors (regular datasets)
      let path = descriptor
        .to_data_path()
        .ok_or_else(|| Status::invalid_argument("descriptor must have path or cmd"))?;

      debug!(path = %path.display(), "get_flight_info");

      // Look up dataset in store
      let stored = self.store.get(&path).await.map_err(Status::from)?;

      let info = self.dataset_to_info(stored)?;

      info!(path = %path.display(), "returning dataset info");

      Ok(Response::new(info))
    }
    .await;
    crate::rpc_metrics::record_rpc("get_flight_info", start, result.is_ok());
    result
  }

  async fn poll_flight_info(
    &self,
    request: Request<FlightDescriptor>,
  ) -> Result<Response<PollInfo>, Status> {
    let user = self.authenticate_request(&request)?;
    let descriptor = request.into_inner();

    // Handle CMD descriptors (Flight SQL commands)
    let info = if let Some(cmd_bytes) = descriptor.command_bytes() {
      let ctx = Self::intercept_context(&user);
      self
        .get_flight_info_cmd(cmd_bytes.clone(), &ctx)
        .await?
        .into_inner()
    } else {
      // Handle PATH descriptors (regular datasets)
      let path = descriptor
        .to_data_path()
        .ok_or_else(|| Status::invalid_argument("descriptor must have path or cmd"))?;

      debug!(path = %path.display(), "poll_flight_info");

      let stored = self.store.get(&path).await.map_err(Status::from)?;
      self.dataset_to_info(stored)?
    };

    // Since all queries in Sagitta are synchronous, return completed results.
    // No flight_descriptor means the query is complete.
    let poll_info = PollInfo::new()
      .with_info(info)
      .try_with_progress(1.0)
      .map_err(|e| Status::internal(format!("failed to set progress: {e}")))?;

    info!("poll_flight_info returning completed result");

    Ok(Response::new(poll_info))
  }

  async fn get_schema(
    &self,
    request: Request<FlightDescriptor>,
  ) -> Result<Response<SchemaResult>, Status> {
    self.authenticate_request(&request)?;
    let descriptor = request.into_inner();

    // Extract path from descriptor
    let path = descriptor
      .to_data_path()
      .ok_or_else(|| Status::invalid_argument("only PATH descriptors are supported"))?;

    debug!(path = %path.display(), "get_schema");

    // Look up schema in store
    let schema = self.store.get_schema(&path).await.map_err(Status::from)?;

    // Convert to IPC format
    let options = IpcWriteOptions::default();
    let schema_ipc = SchemaAsIpc::new(&schema, &options);
    let result: SchemaResult = schema_ipc
      .try_into()
      .map_err(|e: arrow_schema::ArrowError| {
        Status::internal(format!("failed to encode schema: {e}"))
      })?;

    info!(path = %path.display(), "returning schema");

    Ok(Response::new(result))
  }

  type DoGetStream = BoxedFlightStream<FlightData>;

  async fn do_get(&self, request: Request<Ticket>) -> Result<Response<Self::DoGetStream>, Status> {
    let start = Instant::now();
    let result = async move {
      let user = self.authenticate_request(&request)?;
      let ticket = request.into_inner();

      // Try to parse as TicketStatementQuery (Flight SQL)
      if let Ok(stmt_ticket) = TicketStatementQuery::decode(ticket.ticket.as_ref()) {
        debug!("do_get: TicketStatementQuery");
        let ctx = Self::intercept_context(&user);
        let stream = self.do_get_statement_query(&stmt_ticket, &ctx).await?;
        return Ok(Response::new(stream));
      }

      // Fall back to PATH-based ticket (path encoded as "segment1/segment2/...")
      let path_str = String::from_utf8(ticket.ticket.to_vec())
        .map_err(|_| Status::invalid_argument("invalid ticket encoding"))?;

      let segments: Vec<String> = path_str.split('/').map(String::from).collect();
      let path = DataPath::new(segments);

      debug!(path = %path.display(), "do_get");

      // Get schema and batches from store
      let schema = self.store.get_schema(&path).await.map_err(Status::from)?;
      let batch_stream = self.store.get_batches(&path).await.map_err(Status::from)?;

      info!(path = %path.display(), "streaming data");

      // Map datafusion errors to flight errors
      let record_stream = batch_stream.map_err(|e| FlightError::ExternalError(Box::new(e)));

      // Encode as FlightData stream with schema first
      let flight_stream = FlightDataEncoderBuilder::new()
        .with_schema(schema)
        .build(record_stream)
        .map(|result| result.map_err(|e| Status::internal(format!("encoding error: {e}"))));

      Ok(Response::new(Box::pin(flight_stream)))
    }
    .await;
    crate::rpc_metrics::record_rpc("do_get", start, result.is_ok());
    result
  }

  type DoPutStream = BoxedFlightStream<PutResult>;

  async fn do_put(
    &self,
    request: Request<Streaming<FlightData>>,
  ) -> Result<Response<Self::DoPutStream>, Status> {
    // Authenticate and authorize write access
    let user = self.authenticate_request(&request)?;
    if !user.can_write() {
      return Err(Status::permission_denied("write access required"));
    }

    let ctx = Self::intercept_context(&user);
    let stream = request.into_inner();
    let result = self.do_put_inner(stream, &ctx).await?;
    let stream = futures::stream::once(async { Ok(result) });
    Ok(Response::new(Box::pin(stream)))
  }

  type DoExchangeStream = BoxedFlightStream<FlightData>;

  async fn do_exchange(
    &self,
    request: Request<Streaming<FlightData>>,
  ) -> Result<Response<Self::DoExchangeStream>, Status> {
    // Authenticate and authorize write access for exchange
    let user = self.authenticate_request(&request)?;
    if !user.can_write() {
      return Err(Status::permission_denied("write access required"));
    }

    let stream = request.into_inner();
    let flight_data = self.do_exchange_inner(stream).await?;
    let stream = futures::stream::iter(flight_data.into_iter().map(Ok));
    Ok(Response::new(Box::pin(stream)))
  }

  type DoActionStream = BoxedFlightStream<arrow_flight::Result>;

  async fn do_action(
    &self,
    request: Request<Action>,
  ) -> Result<Response<Self::DoActionStream>, Status> {
    // healthcheck is intentionally unauthenticated for liveness/readiness probes
    let ctx = if request.get_ref().r#type == "healthcheck" {
      InterceptContext::default()
    } else {
      Self::intercept_context(&self.authenticate_request(&request)?)
    };
    let action = request.into_inner();

    debug!(action_type = %action.r#type, body_len = action.body.len(), "do_action");

    match action.r#type.as_str() {
      "healthcheck" => {
        info!("healthcheck action");
        let result = arrow_flight::Result {
          body: bytes::Bytes::from(r#"{"status": "ok"}"#),
        };
        let stream = futures::stream::once(async { Ok(result) });
        Ok(Response::new(Box::pin(stream)))
      }
      "echo" => {
        info!(body_len = action.body.len(), "echo action");
        let result = arrow_flight::Result { body: action.body };
        let stream = futures::stream::once(async { Ok(result) });
        Ok(Response::new(Box::pin(stream)))
      }
      "error" => {
        info!("error action (intentional)");
        Err(Status::internal("intentional error for testing"))
      }
      "CreatePreparedStatement" => {
        debug!("CreatePreparedStatement action");

        // Decode the request from Any wrapper
        let any = Any::decode(action.body.as_ref())
          .map_err(|e| Status::invalid_argument(format!("failed to decode Any: {e}")))?;
        let request: ActionCreatePreparedStatementRequest = any
          .unpack()
          .map_err(|e| {
            Status::invalid_argument(format!(
              "failed to decode CreatePreparedStatement request: {e}"
            ))
          })?
          .ok_or_else(|| {
            Status::invalid_argument("action body is not CreatePreparedStatement request")
          })?;

        // Create the prepared statement
        let result = self
          .sql_engine
          .create_prepared_statement_with_context(&request, &ctx)
          .await?;

        // Encode the response
        let response = create_prepared_statement_result(&result)?;
        let response_any = Any::pack(&response)
          .map_err(|e| Status::internal(format!("failed to encode response: {e}")))?;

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

        // Decode the request from Any wrapper
        let any = Any::decode(action.body.as_ref())
          .map_err(|e| Status::invalid_argument(format!("failed to decode Any: {e}")))?;
        let request: ActionClosePreparedStatementRequest = any
          .unpack()
          .map_err(|e| {
            Status::invalid_argument(format!(
              "failed to decode ClosePreparedStatement request: {e}"
            ))
          })?
          .ok_or_else(|| {
            Status::invalid_argument("action body is not ClosePreparedStatement request")
          })?;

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
      "BeginTransaction" => {
        debug!("BeginTransaction action");
        require_write(&ctx)?;

        // Decode the request from Any wrapper (empty message, but must be valid)
        let any = Any::decode(action.body.as_ref())
          .map_err(|e| Status::invalid_argument(format!("failed to decode Any: {e}")))?;
        let _request: ActionBeginTransactionRequest = any
          .unpack()
          .map_err(|e| {
            Status::invalid_argument(format!("failed to decode BeginTransaction request: {e}"))
          })?
          .ok_or_else(|| Status::invalid_argument("action body is not BeginTransaction request"))?;

        // Begin the transaction
        let transaction_id = self
          .sql_engine
          .begin_transaction_with_context(IsolationLevel::default(), &ctx)
          .await?;

        // Encode the response
        let response = ActionBeginTransactionResult {
          transaction_id: transaction_id.clone(),
        };
        let response_any = Any::pack(&response)
          .map_err(|e| Status::internal(format!("failed to encode response: {e}")))?;

        info!(
            transaction_id = %String::from_utf8_lossy(&transaction_id),
            "transaction started"
        );

        let result = arrow_flight::Result {
          body: response_any.encode_to_vec().into(),
        };
        let stream = futures::stream::once(async { Ok(result) });
        Ok(Response::new(Box::pin(stream)))
      }
      "EndTransaction" => {
        debug!("EndTransaction action");
        require_write(&ctx)?;

        // Decode the request from Any wrapper
        let any = Any::decode(action.body.as_ref())
          .map_err(|e| Status::invalid_argument(format!("failed to decode Any: {e}")))?;
        let request: ActionEndTransactionRequest = any
          .unpack()
          .map_err(|e| {
            Status::invalid_argument(format!("failed to decode EndTransaction request: {e}"))
          })?
          .ok_or_else(|| Status::invalid_argument("action body is not EndTransaction request"))?;

        // Convert the action enum
        let action = EndTransaction::try_from(request.action).map_err(|_| {
          Status::invalid_argument(format!(
            "invalid EndTransaction action value: {}",
            request.action
          ))
        })?;

        // End the transaction
        self
          .sql_engine
          .end_transaction_with_context(&request.transaction_id, action, &ctx)
          .await?;

        info!(
            transaction_id = %String::from_utf8_lossy(&request.transaction_id),
            action = request.action,
            "transaction ended"
        );

        // Return empty result per Flight SQL spec
        let stream = futures::stream::empty();
        Ok(Response::new(Box::pin(stream)))
      }
      "BeginSavepoint" => {
        debug!("BeginSavepoint action");
        require_write(&ctx)?;

        // Decode the request from Any wrapper
        let any = Any::decode(action.body.as_ref())
          .map_err(|e| Status::invalid_argument(format!("failed to decode Any: {e}")))?;
        let request: ActionBeginSavepointRequest = any
          .unpack()
          .map_err(|e| {
            Status::invalid_argument(format!("failed to decode BeginSavepoint request: {e}"))
          })?
          .ok_or_else(|| Status::invalid_argument("action body is not BeginSavepoint request"))?;

        // Create the savepoint
        let savepoint_id = self.sql_engine.begin_savepoint_with_context(
          &request.transaction_id,
          request.name.clone(),
          &ctx,
        )?;

        // Encode the response
        let response = ActionBeginSavepointResult {
          savepoint_id: savepoint_id.clone(),
        };
        let response_any = Any::pack(&response)
          .map_err(|e| Status::internal(format!("failed to encode response: {e}")))?;

        info!(
            transaction_id = %String::from_utf8_lossy(&request.transaction_id),
            savepoint_id = %String::from_utf8_lossy(&savepoint_id),
            savepoint_name = %request.name,
            "savepoint created"
        );

        let result = arrow_flight::Result {
          body: response_any.encode_to_vec().into(),
        };
        let stream = futures::stream::once(async { Ok(result) });
        Ok(Response::new(Box::pin(stream)))
      }
      "EndSavepoint" => {
        debug!("EndSavepoint action");
        require_write(&ctx)?;

        // Decode the request from Any wrapper
        let any = Any::decode(action.body.as_ref())
          .map_err(|e| Status::invalid_argument(format!("failed to decode Any: {e}")))?;
        let request: ActionEndSavepointRequest = any
          .unpack()
          .map_err(|e| {
            Status::invalid_argument(format!("failed to decode EndSavepoint request: {e}"))
          })?
          .ok_or_else(|| Status::invalid_argument("action body is not EndSavepoint request"))?;

        // Convert the action enum
        let action = EndSavepoint::try_from(request.action)?;

        // End the savepoint
        self
          .sql_engine
          .end_savepoint_with_context(&request.savepoint_id, action, &ctx)?;

        info!(
            savepoint_id = %String::from_utf8_lossy(&request.savepoint_id),
            action = request.action,
            "savepoint ended"
        );

        // Return empty result per Flight SQL spec
        let stream = futures::stream::empty();
        Ok(Response::new(Box::pin(stream)))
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
        Err(Status::invalid_argument(format!(
          "unknown action type: {other}"
        )))
      }
    }
  }

  type ListActionsStream = BoxedFlightStream<ActionType>;

  async fn list_actions(
    &self,
    _request: Request<Empty>,
  ) -> Result<Response<Self::ListActionsStream>, Status> {
    debug!("list_actions");

    let mut actions = vec![
      ActionType {
        r#type: "healthcheck".to_string(),
        description: "Check server health. Returns {\"status\": \"ok\"}.".to_string(),
      },
      ActionType {
        r#type: "echo".to_string(),
        description: "Echo back the request body.".to_string(),
      },
      ActionType {
        r#type: "error".to_string(),
        description: "Return an INTERNAL error for testing.".to_string(),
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
        r#type: "BeginTransaction".to_string(),
        description: "Begin a new transaction. Body: ActionBeginTransactionRequest.".to_string(),
      },
      ActionType {
        r#type: "EndTransaction".to_string(),
        description: "End a transaction (commit or rollback). Body: ActionEndTransactionRequest."
          .to_string(),
      },
      ActionType {
        r#type: "BeginSavepoint".to_string(),
        description: "Create a savepoint within a transaction. Body: ActionBeginSavepointRequest."
          .to_string(),
      },
      ActionType {
        r#type: "EndSavepoint".to_string(),
        description: "End a savepoint (release or rollback). Body: ActionEndSavepointRequest."
          .to_string(),
      },
      ActionType {
        r#type: "CancelFlightInfo".to_string(),
        description: "Cancel a running query. Body: CancelFlightInfoRequest.".to_string(),
      },
    ];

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
  use arrow_flight::BasicAuth;
  use prost::Message;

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

  /// Create a `SagittaService` backed by the given store and shared test user store,
  /// and return both with a valid admin token for that service.
  async fn service_with_auth(
    store: Arc<dyn crate::Store>,
  ) -> (SagittaService, Arc<InMemoryUserStore>, crate::AuthToken) {
    let user_store = Arc::new(InMemoryUserStore::with_test_users());
    let admin = user_store.authenticate("admin", "admin123").unwrap();
    let token = user_store.create_token(&admin);
    let service = SagittaService::with_user_store(store, user_store.clone()).await;
    (service, user_store, token)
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
    let service =
      SagittaService::with_user_store(store, Arc::new(InMemoryUserStore::with_test_users()))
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
    let service =
      SagittaService::with_user_store(store, Arc::new(InMemoryUserStore::with_test_users()))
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
    let service =
      SagittaService::with_user_store(store, Arc::new(InMemoryUserStore::with_test_users()))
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
    let payload = encode_basic_auth("admin", "admin123");
    let decoded = BasicAuth::decode(payload.as_ref()).unwrap();
    assert_eq!(decoded.username, "admin");
    assert_eq!(decoded.password, "admin123");
  }

  #[test]
  fn test_user_store_authentication() {
    let store = InMemoryUserStore::with_test_users();

    // Valid admin
    let user = store.authenticate("admin", "admin123");
    assert!(user.is_some());
    let user = user.unwrap();
    assert!(user.can_write());

    // Valid reader
    let user = store.authenticate("reader", "reader123");
    assert!(user.is_some());
    let user = user.unwrap();
    assert!(!user.can_write());

    // Invalid credentials
    assert!(store.authenticate("admin", "wrong").is_none());
    assert!(store.authenticate("unknown", "password").is_none());
  }

  #[test]
  fn test_token_generation_and_lookup() {
    let store = InMemoryUserStore::with_test_users();
    let user = store.authenticate("admin", "admin123").unwrap();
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
    let service = SagittaService::new(store).await;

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
      MetadataValue::try_from("Basic dXNlcjpwYXNz").unwrap(),
    );

    let token = SagittaService::extract_bearer_token(&request);
    assert!(token.is_none());
  }

  #[tokio::test]
  async fn test_authenticate_request_valid_token() {
    use crate::MemoryStore;
    use tonic::metadata::MetadataValue;

    let store = Arc::new(MemoryStore::new());
    let user_store = Arc::new(InMemoryUserStore::with_test_users());

    // Create a token for admin user
    let admin = user_store.authenticate("admin", "admin123").unwrap();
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
    let service = SagittaService::new(store).await;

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

  #[tokio::test]
  async fn test_authenticate_request_missing_header() {
    use crate::MemoryStore;

    let store = Arc::new(MemoryStore::new());
    let service = SagittaService::new(store).await;

    let request: Request<()> = Request::new(());

    let result = service.authenticate_request(&request);
    assert!(result.is_err());
    let status = result.unwrap_err();
    assert_eq!(status.code(), tonic::Code::Unauthenticated);
  }

  #[tokio::test]
  async fn test_authenticate_request_optional_with_token() {
    use crate::MemoryStore;
    use tonic::metadata::MetadataValue;

    let store = Arc::new(MemoryStore::new());
    let user_store = Arc::new(InMemoryUserStore::with_test_users());

    // Create a token for reader user
    let reader = user_store.authenticate("reader", "reader123").unwrap();
    let token = user_store.create_token(&reader);

    let service = SagittaService::with_user_store(store, user_store).await;

    let mut request = Request::new(());
    request.metadata_mut().insert(
      "authorization",
      MetadataValue::try_from(format!("Bearer {token}")).unwrap(),
    );

    let result = service.authenticate_request_optional(&request);
    assert!(result.is_ok());
    let user = result.unwrap();
    assert!(user.is_some());
    assert_eq!(user.unwrap().username, "reader");
  }

  #[tokio::test]
  async fn test_authenticate_request_optional_without_token() {
    use crate::MemoryStore;

    let store = Arc::new(MemoryStore::new());
    let service = SagittaService::new(store).await;

    let request: Request<()> = Request::new(());

    let result = service.authenticate_request_optional(&request);
    assert!(result.is_ok());
    assert!(result.unwrap().is_none());
  }

  #[test]
  fn test_extract_client_cert_cn_valid() {
    use rcgen::{CertificateParams, KeyPair};

    // Generate a self-signed certificate with CN=test-client at test time
    let mut params = CertificateParams::default();
    params.distinguished_name.push(
      rcgen::DnType::CommonName,
      rcgen::DnValue::Utf8String("test-client".to_string()),
    );

    let key_pair = KeyPair::generate().unwrap();
    let cert = params.self_signed(&key_pair).unwrap();
    let cert_der = cert.der().to_vec();

    let cert = CertificateDer::from(cert_der);

    let cn = SagittaService::extract_client_cert_cn(&[cert]);
    assert!(cn.is_some());
    assert_eq!(cn.unwrap(), "test-client");
  }

  #[test]
  fn test_extract_client_cert_cn_empty() {
    let cn = SagittaService::extract_client_cert_cn(&[]);
    assert!(cn.is_none());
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

    // Filter for "integers"
    let request = token_request(
      Criteria {
        expression: bytes::Bytes::from("integers"),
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
    let ticket = Ticket::new("test/integers".as_bytes().to_vec());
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

    let ticket = Ticket::new("test/integers".as_bytes().to_vec());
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

    let ticket = Ticket::new("test/empty".as_bytes().to_vec());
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

    let ticket = Ticket::new("nonexistent/path".as_bytes().to_vec());
    let result = service.do_get(token_request(ticket, &token)).await;

    // Should return error before stream creation
    match result {
      Ok(_) => panic!("expected NotFound error"),
      Err(status) => assert_eq!(status.code(), tonic::Code::NotFound),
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
    let service = SagittaService::new(store.clone()).await;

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

  /// A store that records the caller each ingest runs for and refuses one
  /// principal, the way a backend checking per-table permissions would.
  struct CallerStore {
    inner: crate::MemoryStore,
    refused: &'static str,
    seen: std::sync::Mutex<Vec<InterceptContext>>,
  }

  impl CallerStore {
    fn refusing(refused: &'static str) -> Self {
      Self {
        inner: crate::MemoryStore::new(),
        refused,
        seen: std::sync::Mutex::new(Vec::new()),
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
      self.inner.put(path, schema, batches).await
    }
    async fn append_batches(
      &self,
      path: &DataPath,
      batches: Vec<arrow_array::RecordBatch>,
    ) -> crate::Result<()> {
      self.inner.append_batches(path, batches).await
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
          path.display()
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

  #[tokio::test]
  async fn test_do_put_simple() {
    use crate::MemoryStore;
    use arrow_array::builder::Int64Builder;
    use arrow_flight::encode::FlightDataEncoderBuilder;
    use arrow_schema::{DataType, Field, Schema};
    use futures::StreamExt;

    let store = Arc::new(MemoryStore::new());
    let service = SagittaService::new(store.clone()).await;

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
    assert_eq!(info.total_records, 3);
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
    let ticket = Ticket::new("roundtrip".as_bytes().to_vec());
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
    let service = SagittaService::new(store).await;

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
    let service = SagittaService::new(store.clone()).await;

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

  #[tokio::test]
  async fn test_do_put_refuses_an_oversized_decompressed_length() {
    use crate::MemoryStore;

    let store = Arc::new(MemoryStore::new());
    let service = SagittaService::new(store.clone()).await;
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
    let service = SagittaService::new(store.clone())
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

    let service = SagittaService::new(Arc::new(MemoryStore::new())).await;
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
    let service = SagittaService::new(store.clone()).await;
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
    let service = SagittaService::new(store.clone()).await;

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
    let service = SagittaService::new(store).await;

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

    let store = Arc::new(MemoryStore::new());
    let service = SagittaService::new(store).await;

    let response = service.list_actions(Request::new(Empty {})).await.unwrap();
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
    assert!(types.contains(&"BeginTransaction"));
    assert!(types.contains(&"EndTransaction"));
    assert!(types.contains(&"BeginSavepoint"));
    assert!(types.contains(&"EndSavepoint"));
    assert!(types.contains(&"CancelFlightInfo"));
  }

  #[tokio::test]
  async fn test_do_action_healthcheck() {
    use crate::MemoryStore;
    use futures::StreamExt;

    let store = Arc::new(MemoryStore::new());
    let service = SagittaService::new(store).await;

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
      Err(status) => assert_eq!(status.code(), tonic::Code::InvalidArgument),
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
    let service = SagittaService::new(store).await;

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
    let result = service.do_exchange_inner(stream).await.unwrap();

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
    let service = SagittaService::new(store).await;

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

    let result = service.do_exchange_inner(stream).await;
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
    let service = SagittaService::new(store).await;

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

    let result = service.do_exchange_inner(stream).await;
    match result {
      Ok(_) => panic!("expected error"),
      Err(status) => assert_eq!(status.code(), tonic::Code::InvalidArgument),
    }
  }

  #[tokio::test]
  async fn test_do_exchange_empty_stream_error() {
    use crate::MemoryStore;

    let store = Arc::new(MemoryStore::new());
    let service = SagittaService::new(store).await;

    // Empty stream should error
    let stream = futures::stream::empty::<Result<FlightData, Status>>();
    let result = service.do_exchange_inner(stream).await;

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
    let user_store = Arc::new(InMemoryUserStore::with_test_users());

    // Create token for read-only user
    let reader = user_store.authenticate("reader", "reader123").unwrap();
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
    let user_store = Arc::new(InMemoryUserStore::with_test_users());

    // Create token for admin user
    let admin = user_store.authenticate("admin", "admin123").unwrap();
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
    // DataFusion returns Internal error for table not found during query planning
    assert_eq!(status.code(), tonic::Code::Internal);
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

    let store = Arc::new(MemoryStore::new());
    let service = SagittaService::new(store)
      .await
      .register_action(Arc::new(UppercaseAction));

    // Verify custom action appears in list_actions
    let response = service.list_actions(Request::new(Empty {})).await.unwrap();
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
    let ticket = Ticket::new(create_prepared_statement_ticket(handle.clone()));
    let response = service.do_get(token_request(ticket, token)).await?;
    let frames: Vec<FlightData> = response.into_inner().try_collect().await?;
    Ok(frames.len())
  }

  fn caller(name: &str) -> InterceptContext {
    InterceptContext {
      principal: Some(name.to_string()),
      read_only: false,
    }
  }

  #[tokio::test]
  async fn test_read_only_user_is_refused_transaction_actions() {
    let (service, admin, _, reader) = service_with_principals(HandleLimits::default()).await;
    let transaction_id = begin_transaction(&service, &admin).await.unwrap();
    let savepoint_id = begin_savepoint(&service, &transaction_id, &admin)
      .await
      .unwrap();

    let refusals = [
      begin_transaction(&service, &reader).await.map(|_| ()),
      run_action(
        &service,
        "EndTransaction",
        ActionEndTransactionRequest {
          transaction_id: transaction_id.clone(),
          action: EndTransaction::Rollback as i32,
        },
        &reader,
      )
      .await
      .map(|_| ()),
      begin_savepoint(&service, &transaction_id, &reader)
        .await
        .map(|_| ()),
      run_action(
        &service,
        "EndSavepoint",
        ActionEndSavepointRequest {
          savepoint_id: savepoint_id.clone(),
          action: EndSavepoint::Release as i32,
        },
        &reader,
      )
      .await
      .map(|_| ()),
    ];
    for refusal in refusals {
      assert_eq!(refusal.unwrap_err().code(), tonic::Code::PermissionDenied);
    }

    // The owner's transaction is untouched.
    run_action(
      &service,
      "EndTransaction",
      ActionEndTransactionRequest {
        transaction_id,
        action: EndTransaction::Commit as i32,
      },
      &admin,
    )
    .await
    .unwrap();
  }

  #[tokio::test]
  async fn test_other_principal_gets_not_found_for_handles_it_did_not_create() {
    use arrow_flight::sql::ProstMessageExt;

    let (service, admin, bob, _) = service_with_principals(HandleLimits::default()).await;
    let statement = prepare(&service, "SELECT 1 AS p", &admin).await.unwrap();
    let transaction_id = begin_transaction(&service, &admin).await.unwrap();
    let savepoint_id = begin_savepoint(&service, &transaction_id, &admin)
      .await
      .unwrap();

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
      run_action(
        &service,
        "EndTransaction",
        ActionEndTransactionRequest {
          transaction_id: transaction_id.clone(),
          action: EndTransaction::Rollback as i32,
        },
        &bob,
      )
      .await
      .map(|_| ()),
      begin_savepoint(&service, &transaction_id, &bob)
        .await
        .map(|_| ()),
      run_action(
        &service,
        "EndSavepoint",
        ActionEndSavepointRequest {
          savepoint_id: savepoint_id.clone(),
          action: EndSavepoint::Rollback as i32,
        },
        &bob,
      )
      .await
      .map(|_| ()),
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
      "EndSavepoint",
      ActionEndSavepointRequest {
        savepoint_id,
        action: EndSavepoint::Release as i32,
      },
      &admin,
    )
    .await
    .unwrap();
    run_action(
      &service,
      "EndTransaction",
      ActionEndTransactionRequest {
        transaction_id,
        action: EndTransaction::Commit as i32,
      },
      &admin,
    )
    .await
    .unwrap();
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

    // DoPut(CommandPreparedStatementUpdate) is refused, with and without
    // bound parameters.
    let delete = prepare(&service, "DELETE FROM test.\"table\" WHERE id = ?", &bob)
      .await
      .unwrap();
    let update = || -> bytes::Bytes {
      CommandPreparedStatementUpdate {
        prepared_statement_handle: delete.clone(),
      }
      .as_any()
      .encode_to_vec()
      .into()
    };
    let err = service
      .do_put_cmd(update(), &caller("bob"))
      .await
      .unwrap_err();
    assert!(err.message().contains("delete refused"), "{err}");
    bind_parameter(&service, &delete, &caller("bob"))
      .await
      .unwrap();
    let err = service
      .do_put_cmd(update(), &caller("bob"))
      .await
      .unwrap_err();
    assert!(err.message().contains("delete refused"), "{err}");

    // Every prepared path saw the authenticated caller.
    assert_eq!(
      recorder.seen.lock().unwrap().clone(),
      vec![caller("bob"); 5]
    );
  }

  #[tokio::test]
  async fn test_handle_caps_return_resource_exhausted() {
    let limits = HandleLimits {
      max_prepared_statements_per_principal: 1,
      max_transactions_per_principal: 1,
      ..HandleLimits::default()
    };
    let (service, admin, bob, _) = service_with_principals(limits).await;

    prepare(&service, "SELECT 1", &admin).await.unwrap();
    let err = prepare(&service, "SELECT 1", &admin).await.unwrap_err();
    assert_eq!(err.code(), tonic::Code::ResourceExhausted);

    begin_transaction(&service, &admin).await.unwrap();
    let err = begin_transaction(&service, &admin).await.unwrap_err();
    assert_eq!(err.code(), tonic::Code::ResourceExhausted);

    // The cap is per principal.
    prepare(&service, "SELECT 1", &bob).await.unwrap();
    begin_transaction(&service, &bob).await.unwrap();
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

  #[tokio::test]
  async fn test_handshake_valid_credentials_via_do_action_healthcheck() {
    // Handshake requires tonic Streaming which can't be constructed in unit tests.
    // Instead verify the underlying auth plumbing used by handshake works correctly.
    use crate::MemoryStore;

    let store = Arc::new(MemoryStore::new());
    let user_store = Arc::new(InMemoryUserStore::with_test_users());

    // Authenticate like handshake does internally
    let user = user_store.authenticate("admin", "admin123");
    assert!(user.is_some());
    let user = user.unwrap();

    let token = user_store.create_token(&user);
    assert!(!token.as_str().is_empty());

    // Token should be valid
    let looked_up = user_store.user_for_token(&token);
    assert!(looked_up.is_some());

    let _ = store;
  }

  #[test]
  fn test_handshake_invalid_credentials_authentication_fails() {
    let user_store = InMemoryUserStore::with_test_users();
    let result = user_store.authenticate("admin", "wrongpassword");
    assert!(result.is_none());
  }

  fn request_with_auth(value: &str) -> Request<()> {
    let mut request = Request::new(());
    request
      .metadata_mut()
      .insert("authorization", value.parse().unwrap());
    request
  }

  #[test]
  fn test_extract_basic_credentials_reads_authorization_header() {
    let encoded = BASE64_STANDARD.encode("admin:admin123");
    let request = request_with_auth(&format!("Basic {encoded}"));

    let credentials = SagittaService::extract_basic_credentials(&request);

    assert_eq!(
      credentials,
      Some(("admin".to_string(), "admin123".to_string()))
    );
  }

  #[test]
  fn test_extract_basic_credentials_keeps_colons_in_password() {
    let encoded = BASE64_STANDARD.encode("admin:pa:ss");
    let request = request_with_auth(&format!("Basic {encoded}"));

    let credentials = SagittaService::extract_basic_credentials(&request);

    assert_eq!(
      credentials,
      Some(("admin".to_string(), "pa:ss".to_string()))
    );
  }

  #[test]
  fn test_extract_basic_credentials_ignores_other_schemes() {
    let request = request_with_auth("Bearer sometoken");
    assert!(SagittaService::extract_basic_credentials(&request).is_none());
  }

  #[test]
  fn test_extract_basic_credentials_rejects_malformed_values() {
    let request = request_with_auth("Basic not-base64!!");
    assert!(SagittaService::extract_basic_credentials(&request).is_none());

    let encoded = BASE64_STANDARD.encode("no-colon-here");
    let request = request_with_auth(&format!("Basic {encoded}"));
    assert!(SagittaService::extract_basic_credentials(&request).is_none());
  }

  #[test]
  fn test_extract_basic_credentials_absent_without_header() {
    assert!(SagittaService::extract_basic_credentials(&Request::new(())).is_none());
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
    let service = SagittaService::new(store.clone()).await;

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
    let result = service.do_exchange_inner(stream).await.unwrap();

    assert!(!result.is_empty());

    // Verify data was written to store
    let dest_path = DataPath::from(vec!["dest", "table"]);
    assert!(store.contains(&dest_path).await.unwrap());
    assert_eq!(store.get(&dest_path).await.unwrap().total_records, 5);
  }

  #[tokio::test]
  async fn test_do_exchange_store_missing_data_path_error() {
    use crate::MemoryStore;
    use arrow_flight::encode::FlightDataEncoderBuilder;
    use arrow_schema::{DataType, Field, Schema};
    use futures::StreamExt;

    let store = Arc::new(MemoryStore::new());
    let service = SagittaService::new(store).await;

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
    let result = service.do_exchange_inner(stream).await;

    assert!(result.is_err());
    assert_eq!(result.unwrap_err().code(), tonic::Code::InvalidArgument);
  }

  #[tokio::test]
  async fn test_do_exchange_query_mode_is_refused() {
    use crate::MemoryStore;
    use arrow_flight::{FlightData, encode::FlightDataEncoderBuilder, error::FlightError};
    use arrow_schema::{DataType, Field, Schema};
    use futures::StreamExt;

    let service = SagittaService::new(Arc::new(MemoryStore::new())).await;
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
    let err = service.do_exchange_inner(stream).await.unwrap_err();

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
    let service = SagittaService::new(store).await;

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
    let result = service.do_exchange_inner(stream).await;
    assert!(result.is_err());
    assert_eq!(result.unwrap_err().code(), tonic::Code::InvalidArgument);
  }
}
