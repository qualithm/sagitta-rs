//! `DoExchange`: registered handlers and the demo routes.

use std::sync::Arc;

use arrow_flight::{
  FlightData, FlightDescriptor, encode::FlightDataEncoderBuilder, error::FlightError,
};
use futures::{Stream, StreamExt, TryStreamExt};
use tonic::{Request, Response, Status, Streaming};
use tracing::{debug, info};

use crate::interceptor::InterceptContext;
use crate::service::flight::{Decoded, ingest_to_completion};
use crate::service::{BoxedFlightStream, SagittaService, stream_read_status};
use crate::{DataPath, FlightDescriptorExt};

/// What an [`ExchangeHandler`] streams back to the client.
pub type ExchangeOutput = BoxedFlightStream<FlightData>;

/// The client's DoExchange messages, starting with the one that carries the descriptor.
pub type ExchangeInput = futures::stream::BoxStream<'static, Result<FlightData, Status>>;

/// A DoExchange endpoint, registered with
/// [`SagittaServiceBuilder::exchange_handler`](crate::SagittaServiceBuilder::exchange_handler)
/// like a [`CustomAction`](crate::CustomAction).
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

impl SagittaService {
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
  pub(super) async fn do_exchange_inner<S>(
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

        let decoded = self
          .decode_flight_stream(first, stream, "flight data", Some(&path))
          .await?;
        let Decoded {
          schema, batches, ..
        } = decoded;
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

        let decoded = self
          .decode_flight_stream(first, stream, "flight data", Some(&data_path))
          .await?;
        let limits = self.check_stored(&data_path, &decoded).await?;
        let Decoded {
          schema, batches, ..
        } = decoded;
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
          (schema, batches, bytes::Bytes::new()),
          limits,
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

  /// Answer `DoExchange`.
  pub(super) async fn exchange_impl(
    &self,
    request: Request<Streaming<FlightData>>,
  ) -> Result<Response<BoxedFlightStream<FlightData>>, Status> {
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
}

#[cfg(test)]
mod tests {
  use super::*;
  use crate::service::testing::*;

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

  #[tokio::test]
  async fn test_fuzz_seeds_reach_the_exchange_and_parameter_decoders() {
    use crate::MemoryStore;
    use arrow_flight::sql::ProstMessageExt;

    let store = Arc::new(MemoryStore::new());
    let service = SagittaService::builder(store.clone()).build().await;
    let echo = grpc_frames(include_bytes!("../../../../fuzz/seeds/do_exchange/echo"));
    let echoed = service
      .do_exchange_inner(
        futures::stream::iter(echo.into_iter().map(Ok)),
        &InterceptContext::default(),
      )
      .await
      .unwrap();
    assert!(!echoed.is_empty());
    let stored = grpc_frames(include_bytes!("../../../../fuzz/seeds/do_exchange/store"));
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
      "../../../../fuzz/seeds/do_put_parameters/simple"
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

  #[tokio::test]
  async fn test_do_exchange_refuses_rows_that_expand_past_the_limits() {
    let store = Arc::new(crate::MemoryStore::new());
    let service = SagittaService::builder(store).build().await;
    for path in [vec!["exchange", "echo"], vec!["exchange", "store", "nulls"]] {
      let descriptor = FlightDescriptor::new_path(path.iter().map(|s| (*s).to_string()).collect());
      let messages = batch_messages(descriptor, &null_rows(1 << 50));
      let err = service
        .do_exchange_inner(
          futures::stream::iter(messages),
          &InterceptContext::default(),
        )
        .await
        .expect_err("too many rows");
      assert_eq!(err.code(), tonic::Code::InvalidArgument, "{path:?}: {err}");
      assert!(
        err.message().contains("once every row has its own value"),
        "{err}"
      );
    }
  }

  /// A store exchange counts the columns a client leaves out, as a put does.
  #[tokio::test]
  async fn test_store_exchange_counts_left_out_columns() {
    use arrow_schema::{DataType, Field, Schema};

    let store = Arc::new(crate::MemoryStore::new());
    let table = Schema::new(vec![
      null_rows(1).schema().field(0).clone(),
      Field::new("wide", DataType::FixedSizeBinary(1_000), true),
    ]);
    let path = DataPath::new(vec!["wide".to_string()]);
    crate::Store::put(store.as_ref(), path, Arc::new(table), vec![])
      .await
      .unwrap();
    let service = SagittaService::builder(store)
      .build()
      .await
      .with_ipc_limits(crate::IpcLimits {
        max_decompressed_message_bytes: 64 * 1024,
        ..crate::IpcLimits::default()
      });
    for (rows, fits) in [(10, true), (1_000, false)] {
      let segments = ["exchange", "store", "wide"].map(str::to_string);
      let descriptor = FlightDescriptor::new_path(segments.to_vec());
      let messages = futures::stream::iter(batch_messages(descriptor, &null_rows(rows)));
      let result = service
        .do_exchange_inner(messages, &InterceptContext::default())
        .await;
      assert_eq!(result.is_ok(), fits, "{rows} rows: {:?}", result.err());
    }
  }

  /// The columns count for a caller whose own store does not show them the table.
  #[tokio::test]
  async fn test_store_exchange_counts_columns_the_caller_cannot_read() {
    use arrow_schema::{DataType, Field, Schema};

    let (service, inner, _, _, _) = scoped_service().await;
    let service = service.with_ipc_limits(crate::IpcLimits {
      max_decompressed_message_bytes: 64 * 1024,
      ..crate::IpcLimits::default()
    });
    let column = null_rows(1).schema().field(0).clone();
    let wide = Field::new("wide", DataType::FixedSizeBinary(1_000), true);
    let table = Arc::new(Schema::new(vec![column, wide]));
    inner.put(billing(), table, vec![]).await.unwrap();
    let segments = ["exchange", "store", "test", "billing"].map(str::to_string);
    let descriptor = FlightDescriptor::new_path(segments.to_vec());
    let messages = futures::stream::iter(batch_messages(descriptor, &null_rows(1_000)));
    let err = service
      .do_exchange_inner(messages, &caller("bob"))
      .await
      .expect_err("too many rows");
    assert_eq!(err.code(), tonic::Code::InvalidArgument, "{err}");
  }
}
