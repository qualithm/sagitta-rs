//! The Flight RPCs, over datasets named by path.

use std::panic::AssertUnwindSafe;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use arrow_flight::{
  Action, ActionType, Criteria, Empty, FlightData, FlightDescriptor, FlightEndpoint, FlightInfo,
  HandshakeRequest, HandshakeResponse, PollInfo, PutResult, SchemaAsIpc, SchemaResult, Ticket,
  decode::FlightRecordBatchStream, error::FlightError,
  flight_service_server::FlightService as FlightServiceTrait, sql::TicketStatementQuery,
};
use arrow_ipc::writer::IpcWriteOptions;
use futures::{FutureExt, Stream, StreamExt, TryStreamExt};
use tonic::{Request, Response, Status, Streaming};
use tracing::{debug, info, warn};

use crate::error::{ERROR_DOMAIN, Error, ErrorReason};
use crate::expanded::Measured;
use crate::interceptor::InterceptContext;
use crate::ipc_guard::{IpcLimits, OverLimit};
use crate::metadata::MetadataQuery;
use crate::service::auth::require_write;
use crate::service::{BoxedFlightStream, SagittaService, stream_read_status, to_completion};
use crate::sql::{SqlEngine, status_from_flight_error};
use crate::ticket::{PathTicket, TicketKind, decode_ticket, ticket};
use crate::{DataPath, FlightDescriptorExt};
use crate::{Dataset, Store};

/// Record batches on their way to the FlightData encoder.
type BoxedRecordBatchStream =
  Pin<Box<dyn Stream<Item = Result<arrow_array::RecordBatch, FlightError>> + Send + 'static>>;

/// What a client's Flight data stream decoded to.
pub(super) struct Decoded {
  /// The schema, if one arrived.
  pub(super) schema: Option<arrow_schema::SchemaRef>,
  pub(super) batches: Vec<arrow_array::RecordBatch>,
  /// The bytes the batches take once each row holds its own value.
  expanded: u64,
  /// The bytes the client sent.
  received: u64,
}

/// The decode limits a client's batches are stored under, and what counts toward them.
pub(super) struct StoreLimits {
  limits: IpcLimits,
  expanded: u64,
  received: u64,
  /// The schema the batches were last counted against.
  counted: Option<arrow_schema::SchemaRef>,
}

impl StoreLimits {
  /// Refuse `batches` when storing them at `path`, in a dataset of `table`'s columns, would take them
  /// over the limits.
  fn check(
    &self,
    path: &DataPath,
    batches: &[arrow_array::RecordBatch],
    table: &arrow_schema::Schema,
  ) -> Result<(), Error> {
    self
      .limits
      .check_stored(batches, table, self.expanded, self.received)
      .map_err(|e| {
        let rows = batches.iter().map(|batch| batch.num_rows()).sum();
        let context = "failed to store flight data";
        refused(context, e, Some(path), self.received, rows)
      })
  }
}

tokio::task_local! {
  /// The limits of the client's write this task runs.
  static STORE_LIMITS: StoreLimits;
}

/// Refuse the `batches` a client's write is about to append to the dataset at `path` when storing them
/// in `table`'s columns takes them over the decode limits. Outside a client's write this allows them.
///
/// # Errors
///
/// Returns [`Error::InvalidRequest`] naming the limit passed.
pub(crate) fn check_append(
  path: &DataPath,
  batches: &[arrow_array::RecordBatch],
  table: &arrow_schema::SchemaRef,
) -> Result<(), Error> {
  let check = |limits: &StoreLimits| match &limits.counted {
    Some(counted) if counted == table => Ok(()),
    _ => limits.check(path, batches, table),
  };
  STORE_LIMITS.try_with(check).unwrap_or(Ok(()))
}

/// The error for a client's data that `error` refuses while `context`. Data over a limit is told
/// apart by its reason, and logged: a client may send it again for ever.
fn refused(
  context: &str,
  error: FlightError,
  path: Option<&DataPath>,
  sent_bytes: u64,
  rows: usize,
) -> Error {
  let error = match error {
    FlightError::ExternalError(error) => match error.downcast::<OverLimit>() {
      Ok(over) => {
        let limit_bytes = over.bytes;
        // A client chooses how long its path is.
        let path = path.map(|path| path.to_string().chars().take(256).collect::<String>());
        warn!(
          request_id = %crate::observed::current_request_id(),
          path = path.map(tracing::field::display),
          limit = over.limit.name(),
          limit_bytes,
          sent_bytes,
          rows,
          "client data over a decode limit refused"
        );
        let reason = ErrorReason::new(over.limit.reason(), ERROR_DOMAIN)
          .with_metadata("limit_bytes", limit_bytes.to_string());
        return Error::InvalidRequest(format!("{context}: {over}")).with_reason(reason);
      }
      Err(error) => FlightError::ExternalError(error),
    },
    error => error,
  };
  Error::InvalidRequest(format!("{context}: {error}"))
}

impl SagittaService {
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

  /// Decode a Flight data stream whose first message the caller already read: the schema, if
  /// one arrived, and every record batch. Every decode site goes through here, so each gets the
  /// decompressed-size guard and the panic guard. `what` names the data in errors, and `path` the
  /// dataset it is for in logs.
  #[allow(clippy::result_large_err)]
  pub(super) async fn decode_flight_stream<S>(
    &self,
    first: FlightData,
    rest: S,
    what: &str,
    path: Option<&DataPath>,
  ) -> Result<Decoded, Status>
  where
    S: Stream<Item = Result<FlightData, Status>> + Unpin + Send + 'static,
  {
    let combined = futures::stream::once(async { Ok(first) })
      .chain(rest)
      .map(|r| r.map_err(|e| FlightError::Tonic(Box::new(e))));
    let sent = Arc::new(AtomicU64::new(0));
    let received = sent.clone();
    let combined = combined.inspect_ok(move |data| {
      received.fetch_add(crate::ipc_guard::sent_bytes(data), Ordering::Relaxed);
    });
    let combined = crate::ipc_guard::guard_decompressed_size(combined, self.ipc_limits);
    let mut decoder = std::pin::pin!(FlightRecordBatchStream::new_from_flight_data(combined));
    let mut batches = Vec::new();
    let mut expanded: u64 = 0;
    let mut rows: usize = 0;
    let context = format!("failed to decode {what}");
    let mut measured = Measured::default();
    // arrow-ipc panics on some malformed messages instead of returning an error, so a panic
    // while decoding is refused like any other malformed stream (qualithm/pm#3352).
    while let Some(batch) = AssertUnwindSafe(decoder.as_mut().try_next())
      .catch_unwind()
      .await
      .map_err(|_| {
        Status::invalid_argument(format!("failed to decode {what}: malformed ipc message"))
      })?
      .map_err(|e| match e {
        FlightError::Tonic(status) => stream_read_status(&context, &status),
        other => refused(&context, other, path, sent.load(Ordering::Relaxed), rows).into(),
      })?
    {
      // Before the batch is cast, copied or handed to the store.
      let sent = sent.load(Ordering::Relaxed);
      rows = rows.saturating_add(batch.num_rows());
      expanded = std::panic::catch_unwind(AssertUnwindSafe(|| {
        self
          .ipc_limits
          .check_expanded(&batch, expanded, sent, &mut measured)
      }))
      .map_err(|_| {
        Status::invalid_argument(format!("failed to decode {what}: malformed ipc message"))
      })?
      .map_err(|e| refused(&context, e, path, sent, rows))?;
      batches.push(batch);
    }
    Ok(Decoded {
      schema: decoder.schema().cloned(),
      batches,
      expanded,
      received: sent.load(Ordering::Relaxed),
    })
  }

  /// Refuse `decoded` when storing it in the dataset at `path` would take it over the decode limits,
  /// and return those limits for [`ingest_to_completion`]. Call this before the store has the batches.
  ///
  /// This reads the schema from the service's own store: a caller's may refuse it to one who can only
  /// write.
  #[allow(clippy::result_large_err)]
  pub(super) async fn check_stored(
    &self,
    path: &DataPath,
    decoded: &Decoded,
  ) -> Result<StoreLimits, Status> {
    let mut limits = StoreLimits {
      limits: self.ipc_limits,
      expanded: decoded.expanded,
      received: decoded.received,
      counted: None,
    };
    match self.store.get_schema(path).await {
      Ok(table) => {
        limits.check(path, &decoded.batches, &table)?;
        limits.counted = Some(table);
      }
      // A dataset the write creates has the stream's own columns.
      Err(e) if matches!(e.kind(), Error::NotFound(_)) => {}
      Err(e) => return Err(e.into()),
    }
    Ok(limits)
  }

  /// Inner implementation of do_put that works with any stream.
  /// This allows testing without tonic's Streaming type.
  #[allow(clippy::result_large_err)]
  pub(super) async fn do_put_inner<S>(
    &self,
    stream: S,
    ctx: &InterceptContext,
  ) -> Result<PutResult, Status>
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

    let decoded = self
      .decode_flight_stream(first, stream, "flight data", Some(&path))
      .await?;
    let limits = self.check_stored(&path, &decoded).await?;
    let Decoded {
      schema, batches, ..
    } = decoded;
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
    let data = (schema, batches, request_metadata);
    let response_metadata = ingest_to_completion(&self.store, ctx, &path, data, limits).await?;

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

  /// Stream what a `DoGet` ticket names.
  pub(super) async fn do_get_ticket(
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

/// [`Store::ingest_with_context`](crate::Store::ingest_with_context) of a schema, its batches and the
/// request's metadata under `limits`, [`to_completion`].
#[allow(clippy::result_large_err)]
pub(super) async fn ingest_to_completion(
  store: &Arc<dyn Store>,
  ctx: &InterceptContext,
  path: &DataPath,
  (schema, batches, metadata): (
    arrow_schema::SchemaRef,
    Vec<arrow_array::RecordBatch>,
    bytes::Bytes,
  ),
  limits: StoreLimits,
) -> Result<bytes::Bytes, Status> {
  let (store, ctx, path) = (store.clone(), ctx.clone(), path.clone());
  to_completion(STORE_LIMITS.scope(limits, async move {
    let ingest = store.ingest_with_context(&ctx, &path, schema, batches, metadata);
    ingest.await.map_err(Status::from)
  }))
  .await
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

/// A dataset's total as `FlightInfo` carries it: `-1` for one the store does not know.
fn flight_total(total: Option<u64>) -> i64 {
  total.map_or(-1, |total| i64::try_from(total).unwrap_or(i64::MAX))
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
    self.exchange_impl(request).await
  }

  type DoActionStream = BoxedFlightStream<arrow_flight::Result>;

  async fn do_action(
    &self,
    request: Request<Action>,
  ) -> Result<Response<Self::DoActionStream>, Status> {
    self.do_action_impl(request).await
  }

  type ListActionsStream = BoxedFlightStream<ActionType>;

  async fn list_actions(
    &self,
    request: Request<Empty>,
  ) -> Result<Response<Self::ListActionsStream>, Status> {
    self.list_actions_impl(request).await
  }
}

#[cfg(test)]
mod tests {
  use super::*;
  use crate::service::testing::*;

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
    let seed = include_bytes!("../../../../fuzz/seeds/do_put_ingest/compressed_length_overflow");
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

  #[test]
  fn grpc_frames_stops_at_a_truncated_frame() {
    let seed = include_bytes!("../../../../fuzz/seeds/do_put_ingest/compressed_length_overflow");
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

  /// Rows that cost far more than their message are refused before the store casts them, and an
  /// ordinary all-null column is stored.
  #[tokio::test]
  async fn test_do_put_refuses_rows_that_expand_past_the_limits() {
    use arrow_schema::{DataType, Field, Schema};

    let store = Arc::new(crate::MemoryStore::new());
    let path = DataPath::new(vec!["nulls".to_string()]);
    let schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Utf8View, true)]));
    crate::Store::put(store.as_ref(), path.clone(), schema, vec![])
      .await
      .unwrap();
    let service = Arc::new(SagittaService::builder(store.clone()).build().await);
    let put = |rows: usize| {
      let descriptor = FlightDescriptor::new_path(vec!["nulls".to_string()]);
      let messages = batch_messages(descriptor, &null_rows(rows));
      let service = service.clone();
      async move {
        service
          .do_put_inner(
            futures::stream::iter(messages),
            &InterceptContext::default(),
          )
          .await
      }
    };

    for rows in [1 << 25, 1 << 50] {
      let err = put(rows).await.expect_err("too many rows");
      assert_eq!(err.code(), tonic::Code::InvalidArgument, "{err}");
      assert!(
        err
          .message()
          .contains("ipc message holds over 268435456 bytes once every row has its own value"),
        "{err}"
      );
    }
    put(100_000).await.expect("an ordinary null column");
  }

  /// A thousand rows sharing one long value are refused by what they expand to, and a hundred are
  /// stored.
  #[tokio::test]
  async fn test_do_put_counts_a_shared_value_for_each_row() {
    use arrow_array::types::Int8Type;
    use arrow_array::{ArrayRef, DictionaryArray, Int8Array, StringArray};
    use arrow_schema::{Field, Schema};

    let service = SagittaService::builder(Arc::new(crate::MemoryStore::new()))
      .build()
      .await;
    for (rows, fits) in [(100, true), (1_000, false)] {
      let values: ArrayRef = Arc::new(StringArray::from(vec!["x".repeat(1 << 20)]));
      let column = DictionaryArray::<Int8Type>::new(Int8Array::from(vec![0; rows]), values);
      let schema = Schema::new(vec![Field::new(
        "x",
        arrow_array::Array::data_type(&column).clone(),
        true,
      )]);
      let batch =
        arrow_array::RecordBatch::try_new(Arc::new(schema), vec![Arc::new(column)]).unwrap();
      let descriptor = FlightDescriptor::new_path(vec!["shared".to_string()]);
      let messages: Vec<_> = arrow_flight::encode::FlightDataEncoderBuilder::new()
        .with_dictionary_handling(arrow_flight::encode::DictionaryHandling::Resend)
        .with_flight_descriptor(Some(descriptor))
        .build(futures::stream::iter([Ok(batch)]))
        .map_err(|e| Status::internal(e.to_string()))
        .collect()
        .await;
      let messages = futures::stream::iter(messages);
      let result = service
        .do_put_inner(messages, &InterceptContext::default())
        .await;
      assert_eq!(result.is_ok(), fits, "{rows} rows: {result:?}");
    }
  }

  /// The rows of every batch in a stream count together, whether or not a limit is set for it.
  #[tokio::test]
  async fn test_expanded_rows_count_across_a_stream() {
    let put = |budget: u64, batches: usize| async move {
      let limits = crate::IpcLimits {
        max_decoded_stream_bytes: budget,
        ..crate::IpcLimits::default()
      };
      let service = SagittaService::builder(Arc::new(crate::MemoryStore::new()))
        .build()
        .await
        .with_ipc_limits(limits);
      let descriptor = FlightDescriptor::new_path(vec!["nulls".to_string()]);
      // Each batch takes 160 MB: under the limit for one message.
      let mut messages = batch_messages(descriptor, &null_rows(10_000_000));
      let batch = messages[1].as_ref().unwrap().clone();
      messages.extend((1..batches).map(|_| Ok(batch.clone())));
      service
        .do_put_inner(
          futures::stream::iter(messages),
          &InterceptContext::default(),
        )
        .await
    };
    put(0, 1).await.expect("one batch");
    put(400_000_000, 2)
      .await
      .expect("two batches in the budget");
    for (budget, batches) in [(0, 2), (400_000_000, 3)] {
      let err = put(budget, batches)
        .await
        .expect_err("over the stream's limit");
      assert!(
        err.message().contains("ipc stream holds over"),
        "{budget}: {err}"
      );
    }
  }

  /// Rows are counted with the nulls of the columns a client leaves out before they are stored, over
  /// one message and over a stream.
  #[tokio::test]
  async fn test_left_out_columns_count_toward_the_limits() {
    use arrow_array::{ArrayRef, BooleanArray, RecordBatch};
    use arrow_schema::{DataType, Field, Schema};

    let flag = Field::new("flag", DataType::Boolean, true);
    let mut fields = vec![flag.clone()];
    fields.extend((0..4).map(|i| Field::new(format!("n{i}"), DataType::Int64, true)));
    let table = Arc::new(Schema::new(fields));
    let flags = |rows: usize| {
      let column: ArrayRef = Arc::new(BooleanArray::from(vec![true; rows]));
      RecordBatch::try_new(Arc::new(Schema::new(vec![flag.clone()])), vec![column]).unwrap()
    };
    let send = |segments: &'static [&'static str], rows: usize, batches: usize| {
      let table = table.clone();
      let batch = flags(rows);
      async move {
        let store = Arc::new(crate::MemoryStore::new());
        let path = DataPath::new(vec!["wide".to_string()]);
        crate::Store::put(store.as_ref(), path, table, vec![])
          .await
          .unwrap();
        let service = SagittaService::builder(store)
          .build()
          .await
          .with_ipc_limits(crate::IpcLimits {
            max_decompressed_message_bytes: 64 * 1024,
            max_decoded_stream_bytes: 256 * 1024,
          });
        let segments = segments.iter().map(|s| s.to_string()).collect();
        let mut messages = batch_messages(FlightDescriptor::new_path(segments), &batch);
        let message = messages[1].as_ref().unwrap().clone();
        messages.extend((1..batches).map(|_| Ok(message.clone())));
        let messages = futures::stream::iter(messages);
        let ctx = InterceptContext::default();
        service.do_put_inner(messages, &ctx).await.map(|_| ())
      }
    };

    send(&["wide"], 1_000, 1).await.expect("an ordinary batch");
    let err = send(&["wide"], 4_000, 1).await.expect_err("one batch");
    assert_eq!(err.code(), tonic::Code::InvalidArgument, "{err}");
    assert!(err.message().contains("ipc message holds over"), "{err}");
    let err = send(&["wide"], 1_000, 10).await.expect_err("ten batches");
    assert!(err.message().contains("ipc stream holds over"), "{err}");
    // A dataset the write creates has only the columns sent.
    send(&["new"], 4_000, 1).await.expect("a new dataset");
  }

  /// A put over a limit says which with a reason a client can act on, and is logged once with no
  /// value from its rows. Malformed data does neither.
  #[test]
  fn test_a_put_over_a_limit_has_a_reason_and_a_warning() {
    use tonic_types::StatusExt;
    use tracing_subscriber::prelude::*;

    let put = |rows: usize, batches: usize, damage: bool| {
      let captured = CapturedEvents::default();
      let subscriber = tracing_subscriber::registry().with(captured.clone());
      let _guard = tracing::subscriber::set_default(subscriber);
      let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
      let err = runtime.block_on(async {
        let service = SagittaService::builder(Arc::new(crate::MemoryStore::new()))
          .build()
          .await
          .with_ipc_limits(crate::IpcLimits {
            max_decompressed_message_bytes: 64 * 1024,
            max_decoded_stream_bytes: 80 * 1024,
          });
        let descriptor = FlightDescriptor::new_path(vec!["big".to_string()]);
        let mut messages = batch_messages(descriptor, &null_rows(rows));
        let mut message = messages.pop().unwrap().unwrap();
        if damage {
          message.data_header = message.data_header.slice(..8);
        }
        messages.extend(std::iter::repeat_n(Ok(message), batches));
        let messages = futures::stream::iter(messages);
        let ctx = InterceptContext::default();
        let put = service.do_put_inner(messages, &ctx);
        put.await.expect_err("a refused put")
      });
      assert_eq!(err.code(), tonic::Code::InvalidArgument, "{err}");
      let warnings: Vec<String> = captured.0.lock().unwrap().clone();
      let refusals = warnings
        .into_iter()
        .filter(|event| event.contains("over a decode limit"));
      (err.get_details_error_info(), refusals.collect::<Vec<_>>())
    };

    let limits = [
      (5_000, 1, "message", "MESSAGE_TOO_LARGE", 5_000),
      (3_000, 2, "stream", "STREAM_TOO_LARGE", 6_000),
    ];
    for (rows, batches, limit, reason, counted) in limits {
      let (info, warnings) = put(rows, batches, false);
      let info = info.expect("a reason");
      assert_eq!(
        (info.reason.as_str(), info.domain.as_str()),
        (reason, "sagitta")
      );
      let bytes = info.metadata["limit_bytes"].clone();
      let [warning] = warnings.as_slice() else {
        panic!("one warning, not {warnings:?}");
      };
      for field in [
        "path=big".to_string(),
        format!("limit=\"{limit}\""),
        format!("limit_bytes={bytes}"),
        "sent_bytes=".to_string(),
        format!("rows={counted}"),
      ] {
        assert!(warning.contains(&field), "{field} in {warning}");
      }
    }
    let (info, warnings) = put(3, 1, true);
    assert!(
      info.is_none() && warnings.is_empty(),
      "{info:?} {warnings:?}"
    );
  }
}
