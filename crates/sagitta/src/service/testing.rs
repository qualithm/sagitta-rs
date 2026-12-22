//! What the tests of this module share.

pub(super) use std::collections::HashMap;
pub(super) use std::sync::Arc;

pub(super) use arrow_flight::sql::{
  ActionBeginSavepointRequest, ActionBeginSavepointResult, ActionBeginTransactionRequest,
  ActionBeginTransactionResult, ActionEndSavepointRequest, ActionEndTransactionRequest,
  EndTransaction,
};
pub(super) use arrow_flight::{
  Action, Criteria, Empty, FlightData, FlightDescriptor, FlightEndpoint, FlightInfo, PutResult,
  Ticket,
  decode::FlightRecordBatchStream,
  encode::FlightDataEncoderBuilder,
  error::FlightError,
  flight_service_server::FlightService as FlightServiceTrait,
  sql::{
    ActionClosePreparedStatementRequest, ActionCreatePreparedStatementRequest, Any,
    CommandPreparedStatementQuery, ProstMessageExt,
  },
};
pub(super) use base64::Engine as _;
pub(super) use base64::engine::general_purpose::STANDARD as BASE64_STANDARD;
pub(super) use futures::{StreamExt, TryStreamExt};
pub(super) use prost::Message;
pub(super) use tonic::{Request, Status};

pub(super) use crate::AccessLevel;
pub(super) use crate::auth::{TestUsers, random_password};
pub(super) use crate::config::IpcCompression;
pub(super) use crate::interceptor::InterceptContext;
pub(super) use crate::metadata::{DEFAULT_CATALOG, MetadataQuery};
pub(super) use crate::service::actions::*;
pub(super) use crate::service::*;
pub(super) use crate::session::{
  OptionValue, SessionOptionValue, SetSessionOptionsRequest, SetSessionOptionsResult,
};
pub(super) use crate::sql::{HandleLimits, SqlError, status_from_flight_error};
pub(super) use crate::ticket::{PathTicket, TicketKind, decode_ticket, ticket};
pub(super) use crate::{DataPath, InMemoryUserStore, User, UserStore};
pub(super) use crate::{Dataset, Store};

/// The ticket that streams the dataset at `segments`.
pub(super) fn path_ticket(segments: &[&str]) -> Ticket {
  ticket(TicketKind::Path(PathTicket {
    segments: segments.iter().map(|s| s.to_string()).collect(),
  }))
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
pub(super) async fn service_with_auth(
  store: Arc<dyn crate::Store>,
) -> (SagittaService, Arc<InMemoryUserStore>, crate::AuthToken) {
  let (service, user_store, token, _) = service_with_admin(store).await;
  (service, user_store, token)
}

/// As [`service_with_auth`], also returning the admin password.
pub(super) async fn service_with_admin(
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
pub(super) fn token_request<T>(inner: T, token: &crate::AuthToken) -> Request<T> {
  add_token(Request::new(inner), token)
}

/// Segments every client-sent path is refused for, one per rule.
pub(super) const INVALID_PATH_SEGMENTS: &[&str] = &[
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

/// DoGet `ticket` and count the rows it streams.
pub(super) async fn do_get_rows(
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

/// Encode one two-row batch as DoExchange messages for a PATH descriptor.
pub(super) async fn exchange_messages(path: &[&str]) -> Vec<FlightData> {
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
pub(super) async fn loopback_client(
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

/// A store that records the caller each ingest runs for and refuses one
/// principal, the way a backend checking per-table permissions would.
pub(super) struct CallerStore {
  pub(super) inner: crate::MemoryStore,
  pub(super) refused: &'static str,
  pub(super) refused_up_front: Option<&'static str>,
  pub(super) seen: std::sync::Mutex<Vec<InterceptContext>>,
  pub(super) puts: std::sync::atomic::AtomicUsize,
}

impl CallerStore {
  pub(super) fn refusing(refused: &'static str) -> Self {
    Self {
      inner: crate::MemoryStore::new(),
      refused,
      refused_up_front: None,
      seen: std::sync::Mutex::new(Vec::new()),
      puts: std::sync::atomic::AtomicUsize::new(0),
    }
  }

  pub(super) fn seen(&self) -> Vec<InterceptContext> {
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
pub(super) async fn flight_put(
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

/// A stream that sends `descriptor` with a schema, then panics as arrow-ipc does on some
/// malformed messages.
pub(super) fn panicking_stream(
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

/// The messages that send `batch` to `descriptor`.
pub(super) fn batch_messages(
  descriptor: FlightDescriptor,
  batch: &arrow_array::RecordBatch,
) -> Vec<Result<FlightData, Status>> {
  let mut messages = arrow_flight::utils::batches_to_flight_data(&batch.schema(), [batch]).unwrap();
  messages[0].flight_descriptor = Some(descriptor);
  messages.into_iter().map(Ok).collect()
}

/// One batch of `rows` rows in a `Null` column `x`, which are only a count on the wire.
pub(super) fn null_rows(rows: usize) -> arrow_array::RecordBatch {
  use arrow_schema::{DataType, Field, Schema};
  let schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Null, true)]));
  arrow_array::RecordBatch::try_new(schema, vec![Arc::new(arrow_array::NullArray::new(rows))])
    .unwrap()
}

/// The gRPC-framed `FlightData` messages of a fuzz seed.
pub(super) fn grpc_frames(mut body: &[u8]) -> Vec<FlightData> {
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
pub(super) async fn session_action<M: Message + Default>(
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

pub(super) fn string_option(value: &str) -> SessionOptionValue {
  SessionOptionValue {
    option_value: Some(OptionValue::String(value.to_string())),
  }
}

/// Set session options, returning the error value of each one refused and the cookie.
pub(super) async fn set_options(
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

/// A service whose tables `t` in the default schema, `metrics` and `other` hold 1, 2 and 3.
pub(super) async fn service_with_schemas()
-> (SagittaService, Arc<dyn crate::Store>, crate::AuthToken) {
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
pub(super) fn ids(batches: &[arrow_array::RecordBatch]) -> Vec<i64> {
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
pub(super) async fn session_ids(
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

/// Example custom action for testing.
pub(super) struct UppercaseAction;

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

/// A service whose users are `admin` and `bob` (full access) and `reader`
/// (read-only), with a token for each.
pub(super) async fn service_with_principals(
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
  let service = SagittaService::with_user_store(Arc::new(crate::MemoryStore::new()), users.clone())
    .await
    .with_handle_limits(limits);
  (service, admin, bob, reader)
}

/// Run a Flight SQL action packed in `Any`, returning the first result body.
pub(super) async fn run_action<M: arrow_flight::sql::ProstMessageExt>(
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
pub(super) fn unpack<M: arrow_flight::sql::ProstMessageExt>(body: Option<bytes::Bytes>) -> M {
  Any::decode(body.unwrap().as_ref())
    .unwrap()
    .unpack::<M>()
    .unwrap()
    .unwrap()
}

pub(super) async fn begin_transaction(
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

/// A `tracing` layer that keeps every event's message and fields as text.
#[derive(Clone, Default)]
pub(super) struct CapturedEvents(pub(super) Arc<std::sync::Mutex<Vec<String>>>);

impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for CapturedEvents {
  fn on_event(&self, event: &tracing::Event<'_>, _ctx: tracing_subscriber::layer::Context<'_, S>) {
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

pub(super) fn caller(name: &str) -> InterceptContext {
  InterceptContext {
    principal: Some(name.to_string()),
    read_only: false,
    ..InterceptContext::default()
  }
}

pub(super) fn auth_metadata(value: Option<&str>) -> tonic::metadata::MetadataMap {
  let mut metadata = tonic::metadata::MetadataMap::new();
  if let Some(value) = value {
    metadata.insert("authorization", value.parse().unwrap());
  }
  metadata
}

pub(super) fn basic_header(credentials: &str) -> String {
  format!("Basic {}", BASE64_STANDARD.encode(credentials))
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
pub(super) type ScanRefusal = Arc<std::sync::Mutex<Option<fn() -> crate::Error>>>;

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
pub(super) async fn scoped_service() -> (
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
pub(super) async fn scoped_service_with_scan_refusal() -> (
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

pub(super) fn billing() -> DataPath {
  DataPath::new(vec!["test".to_string(), "billing".to_string()])
}

pub(super) async fn row_count(store: &Arc<dyn crate::Store>, path: &DataPath) -> Option<u64> {
  store.get(path).await.ok().and_then(|d| d.total_records)
}

/// Rows of `query` run as `token`'s caller through GetFlightInfo and DoGet, or the status the
/// first refusing step returns.
pub(super) async fn sql_rows(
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
pub(super) fn refusal<T>(result: Result<T, Status>) -> (tonic::Code, String) {
  let err = result.err().expect("expected a refusal");
  (err.code(), err.message().to_string())
}

/// The schema and batches DoGet streams for `ticket`.
pub(super) async fn do_get_decoded(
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

pub(super) async fn flight_info(
  service: &SagittaService,
  descriptor: FlightDescriptor,
  token: &crate::AuthToken,
) -> FlightInfo {
  let info = service.get_flight_info(token_request(descriptor, token));
  info.await.unwrap().into_inner()
}

pub(super) fn statement(query: &str) -> FlightDescriptor {
  cmd_descriptor(arrow_flight::sql::CommandStatementQuery {
    query: query.to_string(),
    transaction_id: None,
  })
}

pub(super) async fn update(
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

/// The record batches DoGet streams for `ticket` as `token`'s caller.
pub(super) async fn do_get_batches(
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

/// A CMD descriptor for a Flight SQL command.
pub(super) fn cmd_descriptor(cmd: impl arrow_flight::sql::ProstMessageExt) -> FlightDescriptor {
  FlightDescriptor::new_cmd(cmd.as_any().encode_to_vec())
}
