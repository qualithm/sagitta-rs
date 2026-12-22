//! Queries: planning at `GetFlightInfo` and streaming at `DoGet`.

use std::pin::Pin;
use std::sync::Arc;
use std::time::Instant;

use arrow_array::RecordBatch;
use arrow_flight::error::FlightError;
use arrow_flight::sql::{CommandStatementQuery, TicketStatementQuery};
use arrow_schema::SchemaRef;
use bytes::Bytes;
use datafusion::error::DataFusionError;
use datafusion::execution::SendableRecordBatchStream;
use datafusion::physical_plan::stream::{RecordBatchReceiverStream, RecordBatchStreamAdapter};
use futures::Stream;
use tracing::{debug, info};

use crate::error::{ERROR_DOMAIN, ErrorReason};
use crate::interceptor::InterceptContext;
use crate::sql::engine::{SqlEngine, refuse_transaction};
use crate::sql::error::{SqlError, SqlResult, sql_error};
use crate::statement_cache::{Completion, Redeemed, Repeat};
use crate::statement_log::{statement_fingerprint, statement_kind};

/// Refuse a result whose columns are not the ones `advertised` at `GetFlightInfo`, if any were:
/// the client has already set itself up to read those.
pub(super) fn check_advertised(
  advertised: Option<&SchemaRef>,
  actual: &SchemaRef,
) -> SqlResult<()> {
  match advertised {
    Some(advertised) if !crate::wire::matches_advertised(advertised, actual) => {
      Err(SqlError::SchemaChanged)
    }
    _ => Ok(()),
  }
}

/// `stream` with its first batch already read, so a scan that fails as it opens fails the call
/// with its status rather than the stream.
pub(super) async fn opened(
  mut stream: SendableRecordBatchStream,
) -> SqlResult<SendableRecordBatchStream> {
  let schema = stream.schema();
  let first = match futures::StreamExt::next(&mut stream).await {
    None => {
      let empty = futures::stream::empty();
      return Ok(Box::pin(RecordBatchStreamAdapter::new(schema, empty)));
    }
    Some(Ok(batch)) => batch,
    Some(Err(e)) => return Err(sql_error(e)),
  };
  let rest = futures::StreamExt::chain(futures::stream::iter([Ok(first)]), stream);
  Ok(Box::pin(RecordBatchStreamAdapter::new(schema, rest)))
}

/// Result of executing a SQL query via `CommandStatementQuery`.
#[derive(Debug)]
pub struct QueryResult {
  /// Opaque handle for retrieving data via `DoGet`.
  pub handle: Bytes,
  /// Result schema.
  pub schema: SchemaRef,
  /// Total records (-1 if unknown).
  pub total_records: i64,
}

/// A streaming source of query data.
///
/// This wraps DataFusion's `SendableRecordBatchStream` to provide streaming
/// access to query results without loading all data into memory.
pub struct QueryDataStream {
  inner: SendableRecordBatchStream,
  /// Run when the stream ends without an error.
  completion: Option<Completion>,
  /// Taken when the stream ends without an error.
  repeat: Option<Repeat>,
}

impl QueryDataStream {
  /// Create a new streaming data source.
  pub fn new(stream: SendableRecordBatchStream) -> Self {
    Self {
      inner: stream,
      completion: None,
      repeat: None,
    }
  }

  /// This stream, which leaves no `repeat` to excuse when it ends without an error.
  pub(super) fn taking(mut self, repeat: Option<Repeat>) -> Self {
    self.repeat = repeat;
    self
  }

  /// The stream has ended without an error.
  fn completed(&mut self) {
    // Before the held result goes, or a `DoGet` that finds it gone could still take the repeat.
    if let Some(repeat) = self.repeat.take() {
      repeat.take();
    }
    if let Some(completion) = self.completion.take() {
      completion.run();
    }
  }

  /// This stream, running `completion` when it ends without an error.
  pub(super) fn on_completion(mut self, completion: Option<Completion>) -> Self {
    self.completion = completion;
    self
  }

  /// Every batch of the stream.
  pub(super) async fn collect(mut self) -> SqlResult<Vec<RecordBatch>> {
    let mut batches = Vec::new();
    while let Some(batch) = futures::StreamExt::next(&mut self.inner).await {
      batches.push(batch.map_err(sql_error)?);
    }
    self.completed();
    Ok(batches)
  }
}

/// A query let in under the engine's [`QueryLimits`](crate::QueryLimits). It holds its slot until
/// dropped.
pub(super) struct Admitted {
  pub(super) deadline: Option<tokio::time::Instant>,
  pub(super) slot: Option<tokio::sync::OwnedSemaphorePermit>,
}

impl Admitted {
  /// `work`, or an error once the query's time is up.
  pub(super) async fn within<T>(&self, work: impl Future<Output = T>) -> SqlResult<T> {
    let Some(deadline) = self.deadline else {
      return Ok(work.await);
    };
    let done = tokio::time::timeout_at(deadline, work).await;
    done.map_err(|_| {
      let message = "the query ran past the server's time limit".to_string();
      let reason = ErrorReason::new("QUERY_TIMEOUT", ERROR_DOMAIN);
      SqlError::Store(crate::Error::DeadlineExceeded(message).with_reason(reason))
    })
  }
}

/// `batches`, read in a task of its own that is aborted when the stream returned is dropped. A join
/// can compute for seconds without yielding, and would hold up a timer in the same task.
fn in_its_own_task(mut batches: SendableRecordBatchStream) -> SendableRecordBatchStream {
  let mut task = RecordBatchReceiverStream::builder(batches.schema(), 1);
  let sender = task.tx();
  task.spawn(crate::observed::carry_request(async move {
    while let Some(batch) = futures::StreamExt::next(&mut batches).await {
      if sender.send(batch).await.is_err() {
        break;
      }
    }
    Ok(())
  }));
  task.build()
}

impl QueryDataStream {
  /// This stream, stopped once `admitted`'s time is up, and holding its slot until it ends.
  pub(super) fn admitted(self, admitted: Admitted) -> Self {
    if admitted.deadline.is_none() && admitted.slot.is_none() {
      return self;
    }
    let schema = self.inner.schema();
    let inner = if admitted.deadline.is_some() {
      in_its_own_task(self.inner)
    } else {
      self.inner
    };
    let batches = futures::stream::unfold(Some((inner, admitted)), |state| async move {
      let (mut inner, admitted) = state?;
      let next = futures::StreamExt::next(&mut inner);
      match admitted.within(next).await {
        Ok(batch) => Some((batch?, Some((inner, admitted)))),
        Err(e) => Some((Err(DataFusionError::External(Box::new(e))), None)),
      }
    });
    Self::new(Box::pin(RecordBatchStreamAdapter::new(schema, batches)))
      .on_completion(self.completion)
      .taking(self.repeat)
  }
}

impl Stream for QueryDataStream {
  type Item = Result<RecordBatch, FlightError>;

  fn poll_next(
    mut self: Pin<&mut Self>,
    cx: &mut std::task::Context<'_>,
  ) -> std::task::Poll<Option<Self::Item>> {
    use std::task::Poll;

    match Pin::new(&mut self.inner).poll_next(cx) {
      Poll::Ready(Some(Ok(batch))) => Poll::Ready(Some(Ok(batch))),
      Poll::Ready(Some(Err(e))) => {
        self.completion = None;
        self.repeat = None;
        // An error raised mid-stream keeps its status, as one raised before the first batch
        // does.
        let status = tonic::Status::from(sql_error(e));
        Poll::Ready(Some(Err(FlightError::Tonic(Box::new(status)))))
      }
      Poll::Ready(None) => {
        self.completed();
        Poll::Ready(None)
      }
      Poll::Pending => Poll::Pending,
    }
  }
}

impl SqlEngine {
  /// Execute a statement query command.
  ///
  /// Returns query metadata for GetFlightInfo.
  /// Uses DataFusion to parse and validate the query.
  pub async fn execute_statement_query(
    &self,
    cmd: &CommandStatementQuery,
  ) -> SqlResult<QueryResult> {
    self
      .execute_statement_query_with_context(cmd, &InterceptContext::default())
      .await
  }

  /// Execute a statement query command with request context.
  ///
  /// Identical to [`execute_statement_query`](Self::execute_statement_query),
  /// but forwards `ctx` (the authenticated caller) to a registered interceptor.
  pub async fn execute_statement_query_with_context(
    &self,
    cmd: &CommandStatementQuery,
    ctx: &InterceptContext,
  ) -> SqlResult<QueryResult> {
    let admitted = self.admit().await?;
    admitted.within(self.plan_statement(cmd, ctx)).await?
  }

  async fn plan_statement(
    &self,
    cmd: &CommandStatementQuery,
    ctx: &InterceptContext,
  ) -> SqlResult<QueryResult> {
    refuse_transaction(cmd.transaction_id.as_ref())?;
    let query = &cmd.query;
    let started = Instant::now();
    let statement_fingerprint = statement_fingerprint(query);
    let statement_kind = statement_kind(query);
    debug!(
      statement_kind,
      statement_fingerprint, "statement_query_started"
    );

    // A registered interceptor may claim the query. Hold its result for this
    // caller's DoGet rather than running the query again: built rows when they
    // fit the interception limits, or a stream unpolled until DoGet.
    if let Some(interceptor) = &self.interceptor
      && let Some(interception) = interceptor.intercept_query_with_context(ctx, query).await?
    {
      let schema = interception.schema();
      let total_records = interception.total_records();
      let handle = self
        .statements
        .issue(ctx, query, Some(interception), schema.clone())?;
      info!(
        statement_kind,
        statement_fingerprint,
        duration_ms = started.elapsed().as_millis(),
        "query_intercepted"
      );
      return Ok(QueryResult {
        handle,
        schema,
        total_records,
      });
    }

    // Use DataFusion to validate the query and get the logical plan
    let df = self.plan_client_query(ctx, query).await?;

    let schema = df.schema().inner().clone();

    // The handle names the query held here; it never carries the SQL in the clear.
    let handle = self.statements.issue(ctx, query, None, schema.clone())?;

    // Total records is unknown until execution (-1 per Flight SQL spec)
    info!(
      statement_kind,
      statement_fingerprint,
      duration_ms = started.elapsed().as_millis(),
      "query_validated"
    );

    Ok(QueryResult {
      handle,
      schema,
      total_records: -1,
    })
  }

  /// Get data for a statement query ticket.
  ///
  /// Collects [`get_statement_query_data_stream`](Self::get_statement_query_data_stream).
  ///
  /// # Errors
  ///
  /// Returns [`SqlError::StatementNotFound`] when the ticket's handle is
  /// unknown or expired.
  pub async fn get_statement_query_data(
    &self,
    ticket: &TicketStatementQuery,
  ) -> SqlResult<(SchemaRef, Vec<Arc<RecordBatch>>)> {
    let (schema, stream) = self.get_statement_query_data_stream(ticket).await?;
    let batches = stream.collect().await?;
    Ok((schema, batches.into_iter().map(Arc::new).collect()))
  }

  /// Get a streaming data source for a statement query ticket.
  ///
  /// Executes the query using DataFusion and returns a stream of record batches.
  /// Table scans read lazily as the stream is polled, so a query holds only the batches in
  /// flight plus what its operators buffer, such as a sort or a join's build side.
  pub async fn get_statement_query_data_stream(
    &self,
    ticket: &TicketStatementQuery,
  ) -> SqlResult<(SchemaRef, QueryDataStream)> {
    self
      .get_statement_query_data_stream_with_context(ticket, &InterceptContext::default())
      .await
  }

  /// Get a streaming data source for a statement query ticket with request context.
  ///
  /// Identical to
  /// [`get_statement_query_data_stream`](Self::get_statement_query_data_stream),
  /// but forwards `ctx` (the authenticated caller) to a registered interceptor.
  pub async fn get_statement_query_data_stream_with_context(
    &self,
    ticket: &TicketStatementQuery,
    ctx: &InterceptContext,
  ) -> SqlResult<(SchemaRef, QueryDataStream)> {
    let admitted = self.admit().await?;
    let (schema, stream) = admitted.within(self.open_statement(ticket, ctx)).await??;
    Ok((schema, stream.admitted(admitted)))
  }

  async fn open_statement(
    &self,
    ticket: &TicketStatementQuery,
    ctx: &InterceptContext,
  ) -> SqlResult<(SchemaRef, QueryDataStream)> {
    let Redeemed {
      ctx,
      query,
      advertised,
      repeat,
      held,
    } = self
      .statements
      .redeem_ticket(&ticket.statement_handle, ctx)
      .ok_or_else(|| SqlError::StatementNotFound("unknown or expired handle".to_string()))?;
    let ctx = &ctx;

    let started = Instant::now();
    let statement_fingerprint = statement_fingerprint(&query);
    let statement_kind = statement_kind(&query);
    debug!(
      statement_kind,
      statement_fingerprint, "query_stream_requested"
    );

    // Stream the result the interceptor produced for this caller at
    // GetFlightInfo, which stays held until it is streamed whole. Without one
    // (never held, expired, already streamed, or issued to another caller) the
    // interceptor runs again for this caller, so its checks apply to whoever
    // redeems the ticket.
    let (interception, completion) = match held {
      Some(held) => {
        let completion = self.statements.completion(&ticket.statement_handle, false);
        (Some(held), completion)
      }
      None => {
        let again = InterceptContext {
          reexecution: repeat.as_ref().is_some_and(Repeat::take),
          ..ctx.clone()
        };
        (self.intercept_query(&again, &query).await?, None)
      }
    };
    if let Some(interception) = interception {
      let schema = interception.schema();
      check_advertised(advertised.as_ref(), &schema)?;
      let stream = opened(interception.into_stream()?).await?;
      info!(
        statement_kind,
        statement_fingerprint,
        duration_ms = started.elapsed().as_millis(),
        "query_data_intercepted"
      );
      let stream = QueryDataStream::new(stream)
        .on_completion(completion)
        .taking(repeat);
      return Ok((schema, stream));
    }

    // Execute the query using DataFusion
    let df = self.plan_client_query(ctx, &query).await?;

    let schema = df.schema().inner().clone();
    check_advertised(advertised.as_ref(), &schema)?;

    // Get a streaming result instead of collecting all batches
    let stream = opened(df.execute_stream().await.map_err(sql_error)?).await?;

    info!(
      statement_kind,
      statement_fingerprint,
      duration_ms = started.elapsed().as_millis(),
      "query_stream_started"
    );

    Ok((schema, QueryDataStream::new(stream).taking(repeat)))
  }
}

#[cfg(test)]
mod tests {
  use super::*;
  use crate::sql::testing::*;

  #[tokio::test]
  async fn test_query_paths_still_run_select() {
    use futures::StreamExt;

    let engine = create_test_engine().await;
    let sql = "SELECT id FROM test.\"table\" ORDER BY id";
    let cmd = CommandStatementQuery {
      query: sql.to_string(),
      transaction_id: None,
    };
    let result = engine.execute_statement_query(&cmd).await.unwrap();
    let ticket = TicketStatementQuery {
      statement_handle: result.handle,
    };
    let (_, mut stream) = engine
      .get_statement_query_data_stream(&ticket)
      .await
      .unwrap();
    let mut rows = 0;
    while let Some(batch) = stream.next().await {
      rows += batch.unwrap().num_rows();
    }
    assert_eq!(rows, 3);

    let request = ActionCreatePreparedStatementRequest {
      query: sql.to_string(),
      transaction_id: None,
    };
    let prepared = engine.create_prepared_statement(&request).await.unwrap();
    let (_, batches) = engine
      .get_prepared_statement_data(&prepared.handle)
      .await
      .unwrap();
    assert_eq!(batches.iter().map(|b| b.num_rows()).sum::<usize>(), 3);
  }

  #[tokio::test]
  async fn test_interceptor_resolves_query_schema() {
    let mut engine = create_test_engine().await;
    engine.set_interceptor(Arc::new(MarkerInterceptor));

    let cmd = CommandStatementQuery {
      query: "SELECT * FROM test.table FOR SYSTEM_TIME -- TIMETRAVEL".to_string(),
      transaction_id: None,
    };

    let result = engine.execute_statement_query(&cmd).await.unwrap();
    // The interceptor built the rows, so their count is known.
    assert_eq!(result.total_records, 2);
    assert_eq!(result.schema.fields().len(), 1);
    assert_eq!(result.schema.field(0).name(), "n");
  }

  #[tokio::test]
  async fn test_interceptor_streams_query_data() {
    use futures::TryStreamExt;

    let mut engine = create_test_engine().await;
    engine.set_interceptor(Arc::new(MarkerInterceptor));

    let cmd = CommandStatementQuery {
      query: "SELECT * FROM test.table -- TIMETRAVEL".to_string(),
      transaction_id: None,
    };
    let result = engine.execute_statement_query(&cmd).await.unwrap();

    let ticket = TicketStatementQuery {
      statement_handle: result.handle,
    };
    let (schema, stream) = engine
      .get_statement_query_data_stream(&ticket)
      .await
      .unwrap();

    assert_eq!(schema.field(0).name(), "n");
    let batches: Vec<_> = stream.try_collect().await.unwrap();
    let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(total_rows, 2);
  }

  /// Interceptor that claims every query with a lazy stream of two batches,
  /// the second held back until `release` fires. Counts its calls and the
  /// batches its streams produce.
  #[derive(Default)]
  struct StreamingInterceptor {
    calls: std::sync::atomic::AtomicUsize,
    pulled: Arc<std::sync::atomic::AtomicUsize>,
    release: Arc<tokio::sync::Notify>,
  }

  impl StreamingInterceptor {
    fn calls(&self) -> usize {
      self.calls.load(std::sync::atomic::Ordering::SeqCst)
    }

    fn pulled(&self) -> usize {
      self.pulled.load(std::sync::atomic::Ordering::SeqCst)
    }
  }

  #[async_trait::async_trait]
  impl crate::interceptor::StatementInterceptor for StreamingInterceptor {
    async fn intercept_update(&self, _sql: &str) -> SqlResult<Option<i64>> {
      Ok(None)
    }

    async fn intercept_query(&self, _sql: &str) -> SqlResult<Option<QueryInterception>> {
      self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
      let schema = MarkerInterceptor::intercepted_schema();
      let (pulled, release, batch_schema) =
        (self.pulled.clone(), self.release.clone(), schema.clone());
      let batches = futures::stream::unfold(0_i64, move |n| {
        let (pulled, release, schema) = (pulled.clone(), release.clone(), batch_schema.clone());
        async move {
          if n == 2 {
            return None;
          }
          if n == 1 {
            release.notified().await;
          }
          pulled.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
          let batch =
            RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(vec![n; 1000]))]).unwrap();
          Some((Ok::<_, datafusion::error::DataFusionError>(batch), n + 1))
        }
      });
      Ok(Some(QueryInterception::Stream(Box::pin(
        RecordBatchStreamAdapter::new(schema, batches),
      ))))
    }
  }

  #[tokio::test]
  async fn test_streaming_interception_runs_once_and_streams_at_do_get() {
    use futures::{StreamExt, TryStreamExt};

    let mut engine = create_test_engine().await;
    let interceptor = Arc::new(StreamingInterceptor::default());
    engine.set_interceptor(interceptor.clone());
    // A byte limit below one batch: a stream holds no rows, so it is still held.
    engine.set_interception_limits(InterceptionLimits {
      max_held_bytes: 1,
      ..InterceptionLimits::default()
    });
    let alice = as_user("alice");

    let cmd = CommandStatementQuery {
      query: "SELECT * FROM big".to_string(),
      transaction_id: None,
    };
    let result = engine
      .execute_statement_query_with_context(&cmd, &alice)
      .await
      .unwrap();
    assert_eq!(result.total_records, -1);
    assert_eq!(result.schema, MarkerInterceptor::intercepted_schema());
    assert_eq!(interceptor.pulled(), 0, "GetFlightInfo pulled a batch");

    let ticket = TicketStatementQuery {
      statement_handle: result.handle,
    };
    let (_, mut stream) = engine
      .get_statement_query_data_stream_with_context(&ticket, &alice)
      .await
      .unwrap();
    // The first batch arrives while the second is still held back.
    let first = stream.next().await.unwrap().unwrap();
    assert_eq!(first.num_rows(), 1000);
    assert_eq!(interceptor.pulled(), 1);

    interceptor.release.notify_one();
    let rest: Vec<_> = stream.try_collect().await.unwrap();
    assert_eq!(rest.len(), 1);
    assert_eq!(interceptor.pulled(), 2);
    assert_eq!(interceptor.calls(), 1);
  }

  #[tokio::test]
  async fn test_interception_limits_decide_what_is_held() {
    let defaults = InterceptionLimits::default();
    for (limits, executions) in [
      (defaults, 1),
      (
        InterceptionLimits {
          held_ttl: Duration::ZERO,
          ..defaults
        },
        2,
      ),
      (
        InterceptionLimits {
          max_held: 0,
          ..defaults
        },
        2,
      ),
      (
        InterceptionLimits {
          max_held_bytes: 0,
          ..defaults
        },
        2,
      ),
    ] {
      let mut engine = create_test_engine().await;
      let interceptor = Arc::new(CountingInterceptor::default());
      engine.set_interceptor(interceptor.clone());
      engine.set_interception_limits(limits);
      let alice = as_user("alice");
      let sql = "LATEST readings";
      assert_eq!(
        info_then_get(&engine, sql, &alice, &alice).await.unwrap(),
        3
      );
      assert_eq!(interceptor.executions_of(sql), executions, "{limits:?}");
    }
  }

  #[tokio::test]
  async fn test_batch_interception_reports_its_row_count() {
    let mut engine = create_test_engine().await;
    engine.set_interceptor(Arc::new(CountingInterceptor::default()));
    let cmd = CommandStatementQuery {
      query: "LATEST readings".to_string(),
      transaction_id: None,
    };
    let result = engine
      .execute_statement_query_with_context(&cmd, &as_user("alice"))
      .await
      .unwrap();
    assert_eq!(result.total_records, 3);
  }

  #[tokio::test]
  async fn test_statement_handle_does_not_carry_the_sql() {
    let engine = create_test_engine().await;
    let sql = "SELECT id FROM test.\"table\" ORDER BY id";
    let cmd = CommandStatementQuery {
      query: sql.to_string(),
      transaction_id: None,
    };
    let first = engine.execute_statement_query(&cmd).await.unwrap().handle;
    let second = engine.execute_statement_query(&cmd).await.unwrap().handle;
    assert_ne!(first, second);
    for handle in [&first, &second] {
      assert!(!String::from_utf8_lossy(handle).contains("SELECT"));
      assert!(!handle.windows(5).any(|w| w == b"table"));
    }

    let (_, batches) = engine
      .get_statement_query_data(&TicketStatementQuery {
        statement_handle: first,
      })
      .await
      .unwrap();
    assert_eq!(batches.iter().map(|b| b.num_rows()).sum::<usize>(), 3);
  }

  #[tokio::test]
  async fn test_sql_is_not_a_statement_handle() {
    let engine = create_test_engine().await;
    let forged = TicketStatementQuery {
      statement_handle: Bytes::from("SELECT 1"),
    };
    let err = engine.get_statement_query_data(&forged).await.unwrap_err();
    assert!(matches!(err, SqlError::StatementNotFound(_)), "{err}");
    assert_eq!(tonic::Status::from(err).code(), tonic::Code::NotFound);
  }

  /// Run GetFlightInfo then DoGet for `sql`, returning the streamed row count.
  async fn info_then_get(
    engine: &SqlEngine,
    sql: &str,
    info_ctx: &InterceptContext,
    get_ctx: &InterceptContext,
  ) -> SqlResult<usize> {
    use futures::TryStreamExt;

    let cmd = CommandStatementQuery {
      query: sql.to_string(),
      transaction_id: None,
    };
    let result = engine
      .execute_statement_query_with_context(&cmd, info_ctx)
      .await?;
    let ticket = TicketStatementQuery {
      statement_handle: result.handle,
    };
    let (_, stream) = engine
      .get_statement_query_data_stream_with_context(&ticket, get_ctx)
      .await?;
    let batches: Vec<_> = stream.try_collect().await.unwrap();
    Ok(batches.iter().map(|b| b.num_rows()).sum())
  }

  #[tokio::test]
  async fn test_intercepted_query_executes_once() {
    let mut engine = create_test_engine().await;
    let interceptor = Arc::new(CountingInterceptor::default());
    engine.set_interceptor(interceptor.clone());

    let alice = as_user("alice");
    for sql in [
      "SELECT * FROM readings",
      "LATEST readings",
      "DOWNSAMPLE readings BUCKET 10 AGG last(value)",
    ] {
      let rows = info_then_get(&engine, sql, &alice, &alice).await.unwrap();
      assert_eq!(rows, 3);
      assert_eq!(interceptor.executions_of(sql), 1, "{sql}");
    }
    assert_eq!(engine.statements.held_len(), 0);
  }

  #[tokio::test]
  async fn test_statement_ticket_is_not_found_for_another_principal() {
    use futures::TryStreamExt;

    let mut engine = create_test_engine().await;
    let interceptor = Arc::new(CountingInterceptor::default());
    engine.set_interceptor(interceptor.clone());
    let sql = "SELECT * FROM readings";
    let alice = as_user("alice");

    let cmd = CommandStatementQuery {
      query: sql.to_string(),
      transaction_id: None,
    };
    let handle = engine
      .execute_statement_query_with_context(&cmd, &alice)
      .await
      .unwrap()
      .handle;
    let ticket = TicketStatementQuery {
      statement_handle: handle,
    };

    // Another principal presenting alice's ticket learns nothing from it.
    for other in [
      as_user("bob"),
      as_user("mallory"),
      InterceptContext::default(),
    ] {
      let Err(err) = engine
        .get_statement_query_data_stream_with_context(&ticket, &other)
        .await
      else {
        panic!("{other:?} redeemed alice's statement");
      };
      assert!(matches!(err, SqlError::StatementNotFound(_)), "{err}");
    }

    // Alice still can, and only alice's executions ran.
    let (_, stream) = engine
      .get_statement_query_data_stream_with_context(&ticket, &alice)
      .await
      .unwrap();
    let batches: Vec<_> = stream.try_collect().await.unwrap();
    assert_eq!(batches.iter().map(|b| b.num_rows()).sum::<usize>(), 3);
    let executions = interceptor.executions.lock().unwrap().clone();
    assert!(
      executions
        .iter()
        .all(|(p, _)| p.as_deref() == Some("alice"))
    );
  }

  /// Two engines over one store, as two replicas of a service, sharing `key` when it is given.
  async fn replicas(key: Option<TicketKey>) -> (SqlEngine, SqlEngine) {
    let store = Arc::new(MemoryStore::with_test_fixtures());
    let mut engines = Vec::new();
    for _ in 0..2 {
      let mut engine = SqlEngine::new(store.clone(), "default", "test").await;
      if let Some(key) = &key {
        engine.set_ticket_key(key.clone());
      }
      engines.push(engine);
    }
    let second = engines.pop().unwrap();
    (engines.pop().unwrap(), second)
  }

  fn shared_key() -> TicketKey {
    TicketKey::new(&[9; 32]).unwrap()
  }

  async fn issue(engine: &SqlEngine, sql: &str, ctx: &InterceptContext) -> TicketStatementQuery {
    let cmd = CommandStatementQuery {
      query: sql.to_string(),
      transaction_id: None,
    };
    let result = engine.execute_statement_query_with_context(&cmd, ctx).await;
    TicketStatementQuery {
      statement_handle: result.unwrap().handle,
    }
  }

  async fn redeem(
    engine: &SqlEngine,
    ticket: &TicketStatementQuery,
    ctx: &InterceptContext,
  ) -> SqlResult<usize> {
    use futures::TryStreamExt;

    let (_, stream) = engine
      .get_statement_query_data_stream_with_context(ticket, ctx)
      .await?;
    let batches: Vec<_> = stream
      .try_collect()
      .await
      .map_err(|e| SqlError::QueryExecution(e.to_string()))?;
    Ok(batches.iter().map(|b| b.num_rows()).sum())
  }

  #[tokio::test]
  async fn test_a_ticket_is_redeemed_on_a_second_engine_sharing_the_key() {
    let (first, second) = replicas(Some(shared_key())).await;
    let mut alice = as_user("alice");
    alice.default_schema = Some("test".to_string());
    let ticket = issue(&first, "SELECT id FROM integers", &alice).await;
    let handle = &ticket.statement_handle;
    assert!(!handle.windows(8).any(|w| w == b"integers"));

    // The schema the statement was issued under travels with it.
    let bare = as_user("alice");
    assert_eq!(redeem(&second, &ticket, &bare).await.unwrap(), 100);
    assert_eq!(redeem(&first, &ticket, &bare).await.unwrap(), 100);

    let bob = redeem(&second, &ticket, &as_user("bob")).await;
    assert!(matches!(bob, Err(SqlError::StatementNotFound(_))));
  }

  #[tokio::test]
  async fn test_a_second_engine_refuses_a_ticket_not_sealed_under_its_key() {
    let alice = as_user("alice");
    let refused = |result: SqlResult<usize>| {
      assert!(
        matches!(result, Err(SqlError::StatementNotFound(_))),
        "{result:?}"
      );
    };

    let (first, second) = replicas(None).await;
    let ticket = issue(&first, "SELECT 1", &alice).await;
    assert_eq!(ticket.statement_handle.len(), 16);
    refused(redeem(&second, &ticket, &alice).await);

    let (first, second) = replicas(Some(shared_key())).await;
    let ticket = issue(&first, "SELECT 1", &alice).await;
    let (keyless, _) = replicas(None).await;
    refused(redeem(&keyless, &ticket, &alice).await);
    let (rotated, _) = replicas(Some(TicketKey::new(&[1; 32]).unwrap())).await;
    refused(redeem(&rotated, &ticket, &alice).await);

    // Neither engine takes a changed ticket, the issuer included, nor bare SQL.
    let mut changed = ticket.statement_handle.to_vec();
    *changed.last_mut().unwrap() ^= 1;
    for forged in [
      Bytes::from(changed),
      Bytes::from_static(b"SELECT id FROM test.integers"),
    ] {
      let forged = TicketStatementQuery {
        statement_handle: forged,
      };
      refused(redeem(&first, &forged, &alice).await);
      refused(redeem(&second, &forged, &alice).await);
    }
  }

  #[tokio::test]
  async fn test_a_statement_too_large_to_seal_stays_with_its_issuer() {
    let (first, second) = replicas(Some(shared_key())).await;
    let alice = as_user("alice");
    let sql = format!("SELECT '{}' AS a", "x".repeat(64 * 1024));
    let ticket = issue(&first, &sql, &alice).await;
    assert_eq!(ticket.statement_handle.len(), 16);
    assert_eq!(redeem(&first, &ticket, &alice).await.unwrap(), 1);
    assert!(redeem(&second, &ticket, &alice).await.is_err());
  }

  #[tokio::test]
  async fn test_a_moved_ticket_consults_the_interceptor_and_keeps_its_schema() {
    let (mut first, mut second) = replicas(Some(shared_key())).await;
    let here = Arc::new(CountingInterceptor::default());
    let there = Arc::new(CountingInterceptor::default());
    first.set_interceptor(here.clone());
    second.set_interceptor(there.clone());
    // Limits set after the key keep it.
    second.set_interception_limits(InterceptionLimits::default());
    let alice = as_user("alice");
    let sql = "LATEST readings";

    let ticket = issue(&first, sql, &alice).await;
    assert_eq!(redeem(&first, &ticket, &alice).await.unwrap(), 3);
    assert_eq!((here.executions_of(sql), there.executions_of(sql)), (1, 0));
    assert_eq!(redeem(&second, &ticket, &alice).await.unwrap(), 3);
    assert_eq!((here.executions_of(sql), there.executions_of(sql)), (1, 1));

    // A schema that changed since is refused wherever the ticket is redeemed.
    let (first, second) = replicas(Some(shared_key())).await;
    let update = |query: &str| CommandStatementUpdate {
      query: query.to_string(),
      transaction_id: None,
    };
    for ddl in [
      "CREATE TABLE moved (a BIGINT)",
      "INSERT INTO moved VALUES (1)",
    ] {
      first.execute_statement_update(&update(ddl)).await.unwrap();
    }
    let ticket = issue(&first, "SELECT * FROM moved", &alice).await;
    let alter = update("ALTER TABLE moved ADD COLUMN b BIGINT");
    first.execute_statement_update(&alter).await.unwrap();
    let changed = redeem(&second, &ticket, &alice).await;
    assert!(
      matches!(changed, Err(SqlError::SchemaChanged)),
      "{changed:?}"
    );
  }

  #[tokio::test]
  async fn test_intercepted_query_denied_at_get_flight_info() {
    let mut engine = create_test_engine().await;
    engine.set_interceptor(Arc::new(CountingInterceptor::default()));
    let mallory = as_user("mallory");

    let result = info_then_get(&engine, "SELECT 1", &mallory, &mallory).await;
    assert!(matches!(result, Err(SqlError::InvalidCommand(ref m)) if m == "permission denied"));
    assert_eq!(engine.statements.held_len(), 0);
  }

  #[tokio::test]
  async fn test_unheld_interception_runs_again_at_do_get() {
    let mut engine = create_test_engine().await;
    let interceptor = Arc::new(CountingInterceptor::default());
    engine.set_interceptor(interceptor.clone());
    // A cache that holds nothing: DoGet must produce the result itself.
    engine.set_interception_limits(InterceptionLimits {
      max_held_bytes: 0,
      ..InterceptionLimits::default()
    });
    let sql = "LATEST readings";

    let alice = as_user("alice");
    let rows = info_then_get(&engine, sql, &alice, &alice).await.unwrap();
    assert_eq!(rows, 3);
    assert_eq!(interceptor.executions_of(sql), 2);

    // Another principal cannot redeem alice's statement.
    let denied = info_then_get(&engine, sql, &alice, &as_user("mallory")).await;
    assert!(matches!(denied, Err(SqlError::StatementNotFound(_))));
  }

  /// A `DoGet` dropped part-way starts again from the held result; once one has ended, the ticket
  /// runs the query again as a read of its own.
  #[tokio::test]
  async fn test_redeemed_ticket_runs_again_only_once_streamed_whole() {
    use futures::{StreamExt, TryStreamExt};

    // Under a time limit the batches are read ahead in a task of their own.
    for timeout in [Duration::ZERO, Duration::from_secs(60)] {
      let mut engine = create_test_engine().await;
      let limits = QueryLimits {
        timeout,
        ..QueryLimits::default()
      };
      engine.set_query_limits(limits, None);
      let interceptor = Arc::new(CountingInterceptor::default());
      engine.set_interceptor(interceptor.clone());
      let alice = as_user("alice");
      let cmd = CommandStatementQuery {
        query: "SELECT * FROM readings".to_string(),
        transaction_id: None,
      };
      let result = engine
        .execute_statement_query_with_context(&cmd, &alice)
        .await
        .unwrap();
      let ticket = TicketStatementQuery {
        statement_handle: result.handle,
      };
      let open = async |ctx: &InterceptContext| {
        engine
          .get_statement_query_data_stream_with_context(&ticket, ctx)
          .await
          .map(|(_, stream)| stream)
      };
      let reexecutions = || interceptor.reexecutions.lock().unwrap().clone();

      let mut dropped = open(&alice).await.unwrap();
      assert_eq!(dropped.next().await.unwrap().unwrap().num_rows(), 2);
      tokio::task::yield_now().await;
      drop(dropped);
      assert_eq!(engine.statements.held_len(), 1);
      assert!(open(&as_user("bob")).await.is_err());

      let retried: Vec<_> = open(&alice).await.unwrap().try_collect().await.unwrap();
      assert_eq!(retried.iter().map(|b| b.num_rows()).sum::<usize>(), 3);
      assert_eq!(reexecutions(), [false], "the retry asked the interceptor");
      assert_eq!(engine.statements.held_len(), 0);

      let again: Vec<_> = open(&alice).await.unwrap().try_collect().await.unwrap();
      assert_eq!(again.len(), 2);
      assert_eq!(reexecutions(), [false, false]);
    }
  }

  /// One `GetFlightInfo` excuses one repeat, so a caller that never lets a `DoGet` end cannot keep
  /// reading fresh rows as repeats.
  #[tokio::test]
  async fn test_get_flight_info_excuses_one_repeat() {
    let mut engine = create_test_engine().await;
    let interceptor = Arc::new(CountingInterceptor::default());
    engine.set_interceptor(interceptor.clone());
    let alice = as_user("alice");
    let query = "SELECT * FROM readings".to_string();
    let reexecutions = || interceptor.reexecutions.lock().unwrap().split_off(0);

    let cmd = CommandStatementQuery {
      query: query.clone(),
      transaction_id: None,
    };
    let info = engine.execute_statement_query_with_context(&cmd, &alice);
    let ticket = TicketStatementQuery {
      statement_handle: info.await.unwrap().handle,
    };
    engine.statements.release_held(&alice.principal);
    for _ in 0..3 {
      let opened = engine.get_statement_query_data_stream_with_context(&ticket, &alice);
      drop(opened.await.unwrap());
    }
    assert_eq!(reexecutions(), [false, true, false, false]);

    let request = ActionCreatePreparedStatementRequest {
      query,
      transaction_id: None,
    };
    let created = engine.create_prepared_statement_with_context(&request, &alice);
    let handle = created.await.unwrap().handle;
    reexecutions();
    for _ in 0..2 {
      let cmd = CommandPreparedStatementQuery {
        prepared_statement_handle: handle.clone(),
      };
      let info = engine.execute_prepared_statement_query_with_context(&cmd, &alice);
      info.await.unwrap();
      engine.statements.release_held(&alice.principal);
      for _ in 0..3 {
        let opened = engine.get_prepared_statement_data_stream_with_context(&handle, &alice);
        drop(opened.await.unwrap());
      }
      assert_eq!(reexecutions(), [false, true, false, false]);
    }
  }

  /// Another replica cannot know whether the issuer already sent the rows, so it calls none of its
  /// runs a repeat, and does not use up the issuer's.
  #[tokio::test]
  async fn test_a_ticket_another_replica_issued_is_never_a_repeat() {
    let (mut issuer, mut other) = replicas(Some(shared_key())).await;
    let interceptor = Arc::new(CountingInterceptor::default());
    issuer.set_interceptor(interceptor.clone());
    other.set_interceptor(interceptor.clone());
    let alice = as_user("alice");
    let cmd = CommandStatementQuery {
      query: SELECT_TABLE.to_string(),
      transaction_id: None,
    };
    let info = issuer.execute_statement_query_with_context(&cmd, &alice);
    let ticket = TicketStatementQuery {
      statement_handle: info.await.unwrap().handle,
    };
    let reexecutions = || interceptor.reexecutions.lock().unwrap().split_off(0);
    assert_eq!(reexecutions(), [false]);
    for _ in 0..2 {
      let opened = other.get_statement_query_data_stream_with_context(&ticket, &alice);
      opened.await.unwrap().1.collect().await.unwrap();
      assert_eq!(reexecutions(), [false]);
    }

    issuer.statements.release_held(&alice.principal);
    for repeat in [true, false] {
      let opened = issuer.get_statement_query_data_stream_with_context(&ticket, &alice);
      opened.await.unwrap().1.collect().await.unwrap();
      assert_eq!(reexecutions(), [repeat]);
    }
  }

  #[tokio::test]
  async fn test_interceptor_passes_through_query() {
    let mut engine = create_test_engine().await;
    engine.set_interceptor(Arc::new(MarkerInterceptor));

    // No marker: the interceptor declines and DataFusion plans the query.
    let cmd = CommandStatementQuery {
      query: "SELECT * FROM test.\"table\"".to_string(),
      transaction_id: None,
    };

    let result = engine.execute_statement_query(&cmd).await.unwrap();
    assert_eq!(result.schema.fields().len(), 2);
  }

  #[tokio::test]
  async fn test_execute_statement_query() {
    let engine = create_test_engine().await;

    let cmd = CommandStatementQuery {
      query: "SELECT * FROM test.\"table\"".to_string(),
      transaction_id: None,
    };

    let result = engine.execute_statement_query(&cmd).await.unwrap();
    // DataFusion returns -1 for total_records until execution
    assert_eq!(result.total_records, -1);
    assert_eq!(result.schema.fields().len(), 2);
  }

  #[tokio::test]
  async fn test_inner_join() {
    let engine = create_fixture_engine().await;

    let cmd = CommandStatementQuery {
            query: "SELECT c.name, o.order_id, o.amount FROM test.customers c INNER JOIN test.orders o ON c.customer_id = o.customer_id ORDER BY o.order_id".to_string(),
            transaction_id: None,
        };

    let result = engine.execute_statement_query(&cmd).await.unwrap();
    assert_eq!(result.schema.fields().len(), 3);

    // Execute and verify results
    let ticket = TicketStatementQuery {
      statement_handle: result.handle.clone(),
    };
    let (schema, batches) = engine.get_statement_query_data(&ticket).await.unwrap();
    assert_eq!(schema.fields().len(), 3);

    let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(total_rows, 25); // All 25 orders should have matching customers
  }

  #[tokio::test]
  async fn test_left_join() {
    let engine = create_fixture_engine().await;

    // LEFT JOIN - all customers, even those without orders
    let cmd = CommandStatementQuery {
            query: "SELECT c.customer_id, c.name, o.order_id FROM test.customers c LEFT JOIN test.orders o ON c.customer_id = o.customer_id ORDER BY c.customer_id, o.order_id".to_string(),
            transaction_id: None,
        };

    let result = engine.execute_statement_query(&cmd).await.unwrap();
    assert_eq!(result.schema.fields().len(), 3);

    let ticket = TicketStatementQuery {
      statement_handle: result.handle.clone(),
    };
    let (_, batches) = engine.get_statement_query_data(&ticket).await.unwrap();

    let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
    // All customers have at least one order in our test data
    assert!(total_rows >= 10);
  }

  #[tokio::test]
  async fn test_right_join() {
    let engine = create_fixture_engine().await;

    let cmd = CommandStatementQuery {
            query: "SELECT c.name, o.order_id, o.amount FROM test.customers c RIGHT JOIN test.orders o ON c.customer_id = o.customer_id ORDER BY o.order_id".to_string(),
            transaction_id: None,
        };

    let result = engine.execute_statement_query(&cmd).await.unwrap();
    assert_eq!(result.schema.fields().len(), 3);

    let ticket = TicketStatementQuery {
      statement_handle: result.handle.clone(),
    };
    let (_, batches) = engine.get_statement_query_data(&ticket).await.unwrap();

    let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(total_rows, 25); // All 25 orders
  }

  #[tokio::test]
  async fn test_full_outer_join() {
    let engine = create_fixture_engine().await;

    let cmd = CommandStatementQuery {
            query: "SELECT c.customer_id, c.name, o.order_id FROM test.customers c FULL OUTER JOIN test.orders o ON c.customer_id = o.customer_id ORDER BY c.customer_id".to_string(),
            transaction_id: None,
        };

    let result = engine.execute_statement_query(&cmd).await.unwrap();
    assert_eq!(result.schema.fields().len(), 3);

    let ticket = TicketStatementQuery {
      statement_handle: result.handle.clone(),
    };
    let (_, batches) = engine.get_statement_query_data(&ticket).await.unwrap();

    let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
    // FULL OUTER JOIN includes all rows from both sides
    assert!(total_rows >= 25);
  }

  #[tokio::test]
  async fn test_multi_table_join() {
    let engine = create_fixture_engine().await;

    // Three-way join: customers -> orders -> products
    let cmd = CommandStatementQuery {
            query: "SELECT c.name, o.order_id, p.product_name, p.price FROM test.customers c INNER JOIN test.orders o ON c.customer_id = o.customer_id INNER JOIN test.products p ON o.order_id = p.order_id ORDER BY o.order_id, p.product_id".to_string(),
            transaction_id: None,
        };

    let result = engine.execute_statement_query(&cmd).await.unwrap();
    assert_eq!(result.schema.fields().len(), 4);

    let ticket = TicketStatementQuery {
      statement_handle: result.handle.clone(),
    };
    let (schema, batches) = engine.get_statement_query_data(&ticket).await.unwrap();

    // Verify schema columns
    let field_names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
    assert_eq!(
      field_names,
      vec!["name", "order_id", "product_name", "price"]
    );

    let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(total_rows, 15); // 15 products linked to orders
  }

  #[tokio::test]
  async fn test_join_with_aggregate() {
    let engine = create_fixture_engine().await;

    // Join with GROUP BY and aggregation
    let cmd = CommandStatementQuery {
            query: "SELECT c.name, COUNT(o.order_id) as order_count, SUM(o.amount) as total_amount FROM test.customers c INNER JOIN test.orders o ON c.customer_id = o.customer_id GROUP BY c.name ORDER BY total_amount DESC".to_string(),
            transaction_id: None,
        };

    let result = engine.execute_statement_query(&cmd).await.unwrap();
    assert_eq!(result.schema.fields().len(), 3);

    let ticket = TicketStatementQuery {
      statement_handle: result.handle.clone(),
    };
    let (_, batches) = engine.get_statement_query_data(&ticket).await.unwrap();

    let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(total_rows, 10); // 10 customers, each with aggregated data
  }

  #[tokio::test]
  async fn test_join_with_where_clause() {
    let engine = create_fixture_engine().await;

    let cmd = CommandStatementQuery {
            query: "SELECT c.name, o.order_id, o.amount FROM test.customers c INNER JOIN test.orders o ON c.customer_id = o.customer_id WHERE o.amount > 200 ORDER BY o.amount DESC".to_string(),
            transaction_id: None,
        };

    let result = engine.execute_statement_query(&cmd).await.unwrap();

    let ticket = TicketStatementQuery {
      statement_handle: result.handle.clone(),
    };
    let (_, batches) = engine.get_statement_query_data(&ticket).await.unwrap();

    let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
    // Orders with amount > 200: (2, 250), (5, 300), (8, 200 excluded), (9, 500), etc.
    assert!(total_rows > 0);
    assert!(total_rows < 25); // Should filter out some orders
  }

  #[tokio::test]
  async fn test_self_join_existing_tables() {
    let engine = create_fixture_engine().await;

    // Self-join on test.integers to find pairs
    let cmd = CommandStatementQuery {
            query: "SELECT a.id as id1, b.id as id2, a.value + b.value as combined FROM test.integers a INNER JOIN test.integers b ON a.id < b.id WHERE a.id < 5 AND b.id < 5 ORDER BY a.id, b.id".to_string(),
            transaction_id: None,
        };

    let result = engine.execute_statement_query(&cmd).await.unwrap();
    assert_eq!(result.schema.fields().len(), 3);

    let ticket = TicketStatementQuery {
      statement_handle: result.handle.clone(),
    };
    let (_, batches) = engine.get_statement_query_data(&ticket).await.unwrap();

    let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
    // Pairs where id1 < id2 and both < 5: (0,1), (0,2), (0,3), (0,4), (1,2), (1,3), (1,4), (2,3), (2,4), (3,4)
    assert_eq!(total_rows, 10);
  }

  #[tokio::test]
  async fn test_scalar_subquery_in_select() {
    let engine = create_fixture_engine().await;

    // Scalar subquery in SELECT clause
    let cmd = CommandStatementQuery {
            query: "SELECT customer_id, name, (SELECT COUNT(*) FROM test.orders WHERE test.orders.customer_id = test.customers.customer_id) as order_count FROM test.customers ORDER BY customer_id".to_string(),
            transaction_id: None,
        };

    let result = engine.execute_statement_query(&cmd).await.unwrap();
    assert_eq!(result.schema.fields().len(), 3);

    let ticket = TicketStatementQuery {
      statement_handle: result.handle.clone(),
    };
    let (schema, batches) = engine.get_statement_query_data(&ticket).await.unwrap();

    let field_names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
    assert_eq!(field_names, vec!["customer_id", "name", "order_count"]);

    let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(total_rows, 10); // 10 customers
  }

  #[tokio::test]
  async fn test_subquery_in_where_with_in() {
    let engine = create_fixture_engine().await;

    // Subquery in WHERE clause with IN
    let cmd = CommandStatementQuery {
            query: "SELECT customer_id, name FROM test.customers WHERE customer_id IN (SELECT DISTINCT customer_id FROM test.orders WHERE amount > 200) ORDER BY customer_id".to_string(),
            transaction_id: None,
        };

    let result = engine.execute_statement_query(&cmd).await.unwrap();
    assert_eq!(result.schema.fields().len(), 2);

    let ticket = TicketStatementQuery {
      statement_handle: result.handle.clone(),
    };
    let (_, batches) = engine.get_statement_query_data(&ticket).await.unwrap();

    let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
    // Customers with orders > 200
    assert!(total_rows > 0);
    assert!(total_rows <= 10);
  }

  #[tokio::test]
  async fn test_subquery_in_where_with_exists() {
    let engine = create_fixture_engine().await;

    // Subquery in WHERE clause with EXISTS
    let cmd = CommandStatementQuery {
            query: "SELECT customer_id, name FROM test.customers WHERE EXISTS (SELECT 1 FROM test.orders WHERE test.orders.customer_id = test.customers.customer_id AND amount > 400) ORDER BY customer_id".to_string(),
            transaction_id: None,
        };

    let result = engine.execute_statement_query(&cmd).await.unwrap();
    assert_eq!(result.schema.fields().len(), 2);

    let ticket = TicketStatementQuery {
      statement_handle: result.handle.clone(),
    };
    let (_, batches) = engine.get_statement_query_data(&ticket).await.unwrap();

    let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
    // Customers with orders > 400 (order 9 = 500, order 16 = 425)
    assert!(total_rows > 0);
  }

  #[tokio::test]
  async fn test_subquery_in_where_with_not_exists() {
    let engine = create_fixture_engine().await;

    // NOT EXISTS - but all customers have orders in our test data
    let cmd = CommandStatementQuery {
            query: "SELECT customer_id, name FROM test.customers WHERE NOT EXISTS (SELECT 1 FROM test.orders WHERE test.orders.customer_id = test.customers.customer_id AND amount > 1000) ORDER BY customer_id".to_string(),
            transaction_id: None,
        };

    let result = engine.execute_statement_query(&cmd).await.unwrap();

    let ticket = TicketStatementQuery {
      statement_handle: result.handle.clone(),
    };
    let (_, batches) = engine.get_statement_query_data(&ticket).await.unwrap();

    let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
    // No orders > 1000, so all 10 customers should be returned
    assert_eq!(total_rows, 10);
  }

  #[tokio::test]
  async fn test_subquery_in_from_clause() {
    let engine = create_fixture_engine().await;

    // Derived table (subquery in FROM clause)
    let cmd = CommandStatementQuery {
            query: "SELECT sub.customer_id, sub.total_orders FROM (SELECT customer_id, COUNT(*) as total_orders FROM test.orders GROUP BY customer_id) as sub WHERE sub.total_orders > 2 ORDER BY sub.total_orders DESC".to_string(),
            transaction_id: None,
        };

    let result = engine.execute_statement_query(&cmd).await.unwrap();
    assert_eq!(result.schema.fields().len(), 2);

    let ticket = TicketStatementQuery {
      statement_handle: result.handle.clone(),
    };
    let (schema, batches) = engine.get_statement_query_data(&ticket).await.unwrap();

    let field_names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
    assert_eq!(field_names, vec!["customer_id", "total_orders"]);

    let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
    // Customers with more than 2 orders
    assert!(total_rows > 0);
  }

  #[tokio::test]
  async fn test_subquery_with_comparison() {
    let engine = create_fixture_engine().await;

    // Subquery with comparison operator
    let cmd = CommandStatementQuery {
            query: "SELECT order_id, amount FROM test.orders WHERE amount > (SELECT AVG(amount) FROM test.orders) ORDER BY amount DESC".to_string(),
            transaction_id: None,
        };

    let result = engine.execute_statement_query(&cmd).await.unwrap();
    assert_eq!(result.schema.fields().len(), 2);

    let ticket = TicketStatementQuery {
      statement_handle: result.handle.clone(),
    };
    let (_, batches) = engine.get_statement_query_data(&ticket).await.unwrap();

    let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
    // Orders above average
    assert!(total_rows > 0);
    assert!(total_rows < 25); // Not all orders
  }

  #[tokio::test]
  async fn test_nested_subquery() {
    let engine = create_fixture_engine().await;

    // Nested subquery
    let cmd = CommandStatementQuery {
            query: "SELECT name FROM test.customers WHERE customer_id IN (SELECT customer_id FROM test.orders WHERE order_id IN (SELECT order_id FROM test.products WHERE price > 100)) ORDER BY name".to_string(),
            transaction_id: None,
        };

    let result = engine.execute_statement_query(&cmd).await.unwrap();
    assert_eq!(result.schema.fields().len(), 1);

    let ticket = TicketStatementQuery {
      statement_handle: result.handle.clone(),
    };
    let (_, batches) = engine.get_statement_query_data(&ticket).await.unwrap();

    let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
    // Customers with products priced > 100
    assert!(total_rows > 0);
  }

  #[tokio::test]
  async fn test_simple_cte() {
    let engine = create_fixture_engine().await;

    // Simple CTE
    let cmd = CommandStatementQuery {
            query: "WITH high_value_orders AS (SELECT * FROM test.orders WHERE amount > 200) SELECT order_id, amount FROM high_value_orders ORDER BY amount DESC".to_string(),
            transaction_id: None,
        };

    let result = engine.execute_statement_query(&cmd).await.unwrap();
    assert_eq!(result.schema.fields().len(), 2);

    let ticket = TicketStatementQuery {
      statement_handle: result.handle.clone(),
    };
    let (schema, batches) = engine.get_statement_query_data(&ticket).await.unwrap();

    let field_names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
    assert_eq!(field_names, vec!["order_id", "amount"]);

    let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
    // Orders with amount > 200
    assert!(total_rows > 0);
    assert!(total_rows < 25);
  }

  #[tokio::test]
  async fn test_cte_with_join() {
    let engine = create_fixture_engine().await;

    // CTE joined with another table
    let cmd = CommandStatementQuery {
            query: "WITH customer_totals AS (SELECT customer_id, SUM(amount) as total_spent FROM test.orders GROUP BY customer_id) SELECT c.name, ct.total_spent FROM test.customers c INNER JOIN customer_totals ct ON c.customer_id = ct.customer_id ORDER BY ct.total_spent DESC".to_string(),
            transaction_id: None,
        };

    let result = engine.execute_statement_query(&cmd).await.unwrap();
    assert_eq!(result.schema.fields().len(), 2);

    let ticket = TicketStatementQuery {
      statement_handle: result.handle.clone(),
    };
    let (schema, batches) = engine.get_statement_query_data(&ticket).await.unwrap();

    let field_names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
    assert_eq!(field_names, vec!["name", "total_spent"]);

    let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(total_rows, 10); // 10 customers
  }

  #[tokio::test]
  async fn test_multiple_ctes() {
    let engine = create_fixture_engine().await;

    // Multiple CTEs
    let cmd = CommandStatementQuery {
            query: "WITH order_counts AS (SELECT customer_id, COUNT(*) as order_count FROM test.orders GROUP BY customer_id), order_totals AS (SELECT customer_id, SUM(amount) as total_amount FROM test.orders GROUP BY customer_id) SELECT c.name, oc.order_count, ot.total_amount FROM test.customers c INNER JOIN order_counts oc ON c.customer_id = oc.customer_id INNER JOIN order_totals ot ON c.customer_id = ot.customer_id ORDER BY ot.total_amount DESC".to_string(),
            transaction_id: None,
        };

    let result = engine.execute_statement_query(&cmd).await.unwrap();
    assert_eq!(result.schema.fields().len(), 3);

    let ticket = TicketStatementQuery {
      statement_handle: result.handle.clone(),
    };
    let (schema, batches) = engine.get_statement_query_data(&ticket).await.unwrap();

    let field_names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
    assert_eq!(field_names, vec!["name", "order_count", "total_amount"]);

    let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(total_rows, 10);
  }

  #[tokio::test]
  async fn test_cte_with_aggregation() {
    let engine = create_fixture_engine().await;

    // CTE with aggregation in main query
    let cmd = CommandStatementQuery {
            query: "WITH large_orders AS (SELECT customer_id, amount FROM test.orders WHERE amount > 100) SELECT customer_id, COUNT(*) as large_order_count, AVG(amount) as avg_large_order FROM large_orders GROUP BY customer_id HAVING COUNT(*) > 1 ORDER BY avg_large_order DESC".to_string(),
            transaction_id: None,
        };

    let result = engine.execute_statement_query(&cmd).await.unwrap();
    assert_eq!(result.schema.fields().len(), 3);

    let ticket = TicketStatementQuery {
      statement_handle: result.handle.clone(),
    };
    let (_, batches) = engine.get_statement_query_data(&ticket).await.unwrap();

    let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
    // Customers with more than 1 large order
    assert!(total_rows > 0);
  }

  #[tokio::test]
  async fn test_cte_referenced_multiple_times() {
    let engine = create_fixture_engine().await;

    // CTE referenced multiple times in the query
    let cmd = CommandStatementQuery {
            query: "WITH order_stats AS (SELECT customer_id, SUM(amount) as total, AVG(amount) as avg_amount FROM test.orders GROUP BY customer_id) SELECT s1.customer_id, s1.total, s1.avg_amount, (SELECT MAX(total) FROM order_stats) as max_total FROM order_stats s1 ORDER BY s1.total DESC".to_string(),
            transaction_id: None,
        };

    let result = engine.execute_statement_query(&cmd).await.unwrap();
    assert_eq!(result.schema.fields().len(), 4);

    let ticket = TicketStatementQuery {
      statement_handle: result.handle.clone(),
    };
    let (_, batches) = engine.get_statement_query_data(&ticket).await.unwrap();

    let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(total_rows, 10);
  }

  #[tokio::test]
  async fn test_cte_with_subquery() {
    let engine = create_fixture_engine().await;

    // CTE combined with subquery
    let cmd = CommandStatementQuery {
            query: "WITH top_customers AS (SELECT customer_id FROM test.orders GROUP BY customer_id HAVING SUM(amount) > 300) SELECT name FROM test.customers WHERE customer_id IN (SELECT customer_id FROM top_customers) ORDER BY name".to_string(),
            transaction_id: None,
        };

    let result = engine.execute_statement_query(&cmd).await.unwrap();
    assert_eq!(result.schema.fields().len(), 1);

    let ticket = TicketStatementQuery {
      statement_handle: result.handle.clone(),
    };
    let (_, batches) = engine.get_statement_query_data(&ticket).await.unwrap();

    let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
    // Customers with total orders > 300
    assert!(total_rows > 0);
  }

  #[tokio::test]
  async fn test_cte_column_aliasing() {
    let engine = create_fixture_engine().await;

    // CTE with explicit column aliases
    let cmd = CommandStatementQuery {
            query: "WITH customer_summary (cid, order_total) AS (SELECT customer_id, SUM(amount) FROM test.orders GROUP BY customer_id) SELECT cid, order_total FROM customer_summary WHERE order_total > 200 ORDER BY order_total DESC".to_string(),
            transaction_id: None,
        };

    let result = engine.execute_statement_query(&cmd).await.unwrap();
    assert_eq!(result.schema.fields().len(), 2);

    let ticket = TicketStatementQuery {
      statement_handle: result.handle.clone(),
    };
    let (schema, batches) = engine.get_statement_query_data(&ticket).await.unwrap();

    let field_names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
    assert_eq!(field_names, vec!["cid", "order_total"]);

    let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert!(total_rows > 0);
  }

  #[tokio::test]
  async fn test_query_in_a_transaction_is_refused() {
    let engine = create_test_engine().await;
    let cmd = CommandStatementQuery {
      query: "SELECT id FROM test.\"table\"".to_string(),
      transaction_id: Some(Bytes::from("tx_00000000000000000000000000000000")),
    };

    let err = engine.execute_statement_query(&cmd).await.unwrap_err();

    assert!(matches!(err, SqlError::TransactionsUnsupported), "{err}");
  }

  #[tokio::test]
  async fn test_describe_table() {
    let engine = create_test_engine().await;

    // DESCRIBE is typically implemented via information_schema
    let cmd = CommandStatementQuery {
            query: "SELECT column_name, data_type FROM information_schema.columns WHERE table_schema = 'test' AND table_name = 'table'".to_string(),
            transaction_id: None,
        };
    let result = engine.execute_statement_query(&cmd).await.unwrap();
    assert!(!result.schema.fields().is_empty());

    let ticket = TicketStatementQuery {
      statement_handle: result.handle,
    };
    let (_, batches) = engine.get_statement_query_data(&ticket).await.unwrap();
    let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert!(total_rows >= 2, "test.table should have at least 2 columns");
  }

  #[tokio::test]
  async fn test_select_distinct() {
    let engine = create_test_engine().await;

    let cmd = CommandStatementQuery {
      query: "SELECT DISTINCT value FROM test.\"table\"".to_string(),
      transaction_id: None,
    };
    let result = engine.execute_statement_query(&cmd).await.unwrap();
    assert!(!result.schema.fields().is_empty());
  }

  #[tokio::test]
  async fn test_select_limit() {
    let engine = create_test_engine().await;

    let cmd = CommandStatementQuery {
      query: "SELECT * FROM test.\"table\" LIMIT 2".to_string(),
      transaction_id: None,
    };
    let query_result = engine.execute_statement_query(&cmd).await.unwrap();

    let ticket = TicketStatementQuery {
      statement_handle: query_result.handle,
    };
    let (_, batches) = engine.get_statement_query_data(&ticket).await.unwrap();
    let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert!(total_rows <= 2, "LIMIT 2 should return at most 2 rows");
  }

  #[tokio::test]
  async fn test_select_limit_offset() {
    let engine = create_test_engine().await;

    let cmd = CommandStatementQuery {
      query: "SELECT * FROM test.\"table\" LIMIT 1 OFFSET 1".to_string(),
      transaction_id: None,
    };
    let query_result = engine.execute_statement_query(&cmd).await.unwrap();

    let ticket = TicketStatementQuery {
      statement_handle: query_result.handle,
    };
    let (_, batches) = engine.get_statement_query_data(&ticket).await.unwrap();
    let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert!(
      total_rows <= 1,
      "LIMIT 1 OFFSET 1 should return at most 1 row"
    );
  }

  #[tokio::test]
  async fn test_union() {
    let engine = create_test_engine().await;

    let cmd = CommandStatementQuery {
            query: "SELECT id FROM test.\"table\" WHERE id = 1 UNION SELECT id FROM test.\"table\" WHERE id = 2".to_string(),
            transaction_id: None,
        };
    let result = engine.execute_statement_query(&cmd).await.unwrap();
    assert!(!result.schema.fields().is_empty());
  }

  #[tokio::test]
  async fn test_union_all() {
    let engine = create_test_engine().await;

    let cmd = CommandStatementQuery {
      query: "SELECT id FROM test.\"table\" UNION ALL SELECT id FROM test.\"table\"".to_string(),
      transaction_id: None,
    };
    let result = engine.execute_statement_query(&cmd).await.unwrap();
    assert!(!result.schema.fields().is_empty());
  }

  #[tokio::test]
  async fn test_intersect() {
    let engine = create_test_engine().await;

    let cmd = CommandStatementQuery {
      query: "SELECT id FROM test.\"table\" INTERSECT SELECT id FROM test.\"table\"".to_string(),
      transaction_id: None,
    };
    let result = engine.execute_statement_query(&cmd).await.unwrap();
    assert!(!result.schema.fields().is_empty());
  }

  #[tokio::test]
  async fn test_except() {
    let engine = create_test_engine().await;

    let cmd = CommandStatementQuery {
      query: "SELECT id FROM test.\"table\" EXCEPT SELECT id FROM test.\"table\" WHERE id = 1"
        .to_string(),
      transaction_id: None,
    };
    let result = engine.execute_statement_query(&cmd).await.unwrap();
    assert!(!result.schema.fields().is_empty());
  }

  #[tokio::test]
  async fn test_case_expression() {
    let engine = create_test_engine().await;

    let cmd = CommandStatementQuery {
      query:
        "SELECT id, CASE WHEN value > 15 THEN 'high' ELSE 'low' END as category FROM test.\"table\""
          .to_string(),
      transaction_id: None,
    };
    let result = engine.execute_statement_query(&cmd).await.unwrap();
    assert_eq!(result.schema.fields().len(), 2);
  }

  #[tokio::test]
  async fn test_window_function_row_number() {
    let engine = create_test_engine().await;

    let cmd = CommandStatementQuery {
      query: "SELECT id, ROW_NUMBER() OVER (ORDER BY id) as rn FROM test.\"table\"".to_string(),
      transaction_id: None,
    };
    let result = engine.execute_statement_query(&cmd).await.unwrap();
    assert_eq!(result.schema.fields().len(), 2);
  }

  #[tokio::test]
  async fn test_window_function_rank() {
    let engine = create_test_engine().await;

    let cmd = CommandStatementQuery {
      query: "SELECT id, RANK() OVER (ORDER BY value) as rnk FROM test.\"table\"".to_string(),
      transaction_id: None,
    };
    let result = engine.execute_statement_query(&cmd).await.unwrap();
    assert_eq!(result.schema.fields().len(), 2);
  }

  #[tokio::test]
  async fn test_window_function_lag_lead() {
    let engine = create_test_engine().await;

    let cmd = CommandStatementQuery {
            query: "SELECT id, LAG(value, 1) OVER (ORDER BY id) as prev_val, LEAD(value, 1) OVER (ORDER BY id) as next_val FROM test.\"table\"".to_string(),
            transaction_id: None,
        };
    let result = engine.execute_statement_query(&cmd).await.unwrap();
    assert_eq!(result.schema.fields().len(), 3);
  }

  #[tokio::test]
  async fn test_like_pattern() {
    let engine = create_test_engine().await;

    // Create a table with string data for LIKE testing
    let cmd = CommandStatementUpdate {
            query: "CREATE TABLE strings AS SELECT 'hello' as name UNION ALL SELECT 'world' UNION ALL SELECT 'help'".to_string(),
            transaction_id: None,
        };
    engine.execute_statement_update(&cmd).await.unwrap();

    let cmd = CommandStatementQuery {
      query: "SELECT * FROM strings WHERE name LIKE 'hel%'".to_string(),
      transaction_id: None,
    };
    let result = engine.execute_statement_query(&cmd).await.unwrap();
    assert!(!result.schema.fields().is_empty());
  }

  #[tokio::test]
  async fn test_between_operator() {
    let engine = create_test_engine().await;

    let cmd = CommandStatementQuery {
      query: "SELECT * FROM test.\"table\" WHERE value BETWEEN 10 AND 25".to_string(),
      transaction_id: None,
    };
    let result = engine.execute_statement_query(&cmd).await.unwrap();
    assert!(!result.schema.fields().is_empty());
  }

  #[tokio::test]
  async fn test_coalesce() {
    let engine = create_test_engine().await;

    let cmd = CommandStatementQuery {
      query: "SELECT COALESCE(NULL, value, 0) as val FROM test.\"table\"".to_string(),
      transaction_id: None,
    };
    let result = engine.execute_statement_query(&cmd).await.unwrap();
    assert!(!result.schema.fields().is_empty());
  }

  #[tokio::test]
  async fn test_nullif() {
    let engine = create_test_engine().await;

    let cmd = CommandStatementQuery {
      query: "SELECT NULLIF(value, 10) as val FROM test.\"table\"".to_string(),
      transaction_id: None,
    };
    let result = engine.execute_statement_query(&cmd).await.unwrap();
    assert!(!result.schema.fields().is_empty());
  }

  #[tokio::test]
  async fn test_string_functions() {
    let engine = create_test_engine().await;

    let cmd = CommandStatementQuery {
      query: "SELECT 
                CONCAT('hello', ' ', 'world') as concat_result,
                SUBSTRING('hello world', 1, 5) as substr_result,
                TRIM('  hello  ') as trim_result,
                UPPER('hello') as upper_result,
                LOWER('HELLO') as lower_result
            "
      .to_string(),
      transaction_id: None,
    };
    let result = engine.execute_statement_query(&cmd).await.unwrap();
    assert_eq!(result.schema.fields().len(), 5);
  }

  #[tokio::test]
  async fn test_date_functions() {
    let engine = create_test_engine().await;

    let cmd = CommandStatementQuery {
      query: "SELECT 
                NOW() as now_result,
                CURRENT_DATE as current_date_result
            "
      .to_string(),
      transaction_id: None,
    };
    let result = engine.execute_statement_query(&cmd).await.unwrap();
    assert_eq!(result.schema.fields().len(), 2);
  }

  #[tokio::test]
  async fn test_date_trunc_extract() {
    let engine = create_test_engine().await;

    let cmd = CommandStatementQuery {
      query: "SELECT 
                DATE_TRUNC('month', NOW()) as truncated,
                EXTRACT(YEAR FROM NOW()) as year_val
            "
      .to_string(),
      transaction_id: None,
    };
    let result = engine.execute_statement_query(&cmd).await.unwrap();
    assert_eq!(result.schema.fields().len(), 2);
  }

  #[tokio::test]
  async fn test_math_functions() {
    let engine = create_test_engine().await;

    let cmd = CommandStatementQuery {
      query: "SELECT 
                ABS(-5) as abs_result,
                ROUND(3.7) as round_result,
                FLOOR(3.7) as floor_result,
                CEIL(3.2) as ceil_result,
                10 % 3 as mod_result
            "
      .to_string(),
      transaction_id: None,
    };
    let result = engine.execute_statement_query(&cmd).await.unwrap();
    assert_eq!(result.schema.fields().len(), 5);
  }

  #[tokio::test]
  async fn test_cast_function() {
    let engine = create_test_engine().await;

    let cmd = CommandStatementQuery {
      query: "SELECT 
                CAST(123 AS VARCHAR) as int_to_str,
                CAST('456' AS INT) as str_to_int,
                CAST(1.5 AS INT) as float_to_int
            "
      .to_string(),
      transaction_id: None,
    };
    let result = engine.execute_statement_query(&cmd).await.unwrap();
    assert_eq!(result.schema.fields().len(), 3);
  }

  #[tokio::test]
  async fn test_explain() {
    let engine = create_test_engine().await;

    let cmd = CommandStatementQuery {
      query: "EXPLAIN SELECT * FROM test.\"table\" WHERE id > 1".to_string(),
      transaction_id: None,
    };
    let result = engine.execute_statement_query(&cmd).await.unwrap();
    assert!(!result.schema.fields().is_empty());

    let ticket = TicketStatementQuery {
      statement_handle: result.handle,
    };
    let (_, batches) = engine.get_statement_query_data(&ticket).await.unwrap();
    let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert!(total_rows >= 1, "EXPLAIN should return plan rows");
  }

  #[tokio::test]
  async fn test_explain_analyze() {
    let engine = create_test_engine().await;

    let cmd = CommandStatementQuery {
      query: "EXPLAIN ANALYZE SELECT * FROM test.\"table\"".to_string(),
      transaction_id: None,
    };
    let result = engine.execute_statement_query(&cmd).await.unwrap();
    assert!(!result.schema.fields().is_empty());
  }

  #[tokio::test]
  async fn test_streaming_query_data() {
    use futures::TryStreamExt;

    let engine = create_fixture_engine().await;

    // Query the large test fixture which has 10000 rows
    let cmd = CommandStatementQuery {
      query: "SELECT * FROM test.large".to_string(),
      transaction_id: None,
    };
    let result = engine.execute_statement_query(&cmd).await.unwrap();

    let ticket = TicketStatementQuery {
      statement_handle: result.handle,
    };

    // Use streaming to get the data
    let (schema, stream) = engine
      .get_statement_query_data_stream(&ticket)
      .await
      .unwrap();

    // Verify schema
    assert_eq!(schema.fields().len(), 2);
    assert_eq!(schema.field(0).name(), "id");
    assert_eq!(schema.field(1).name(), "data");

    // Consume the stream and count rows
    let batches: Vec<_> = stream.try_collect().await.unwrap();
    let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(total_rows, 10000);
  }

  #[tokio::test]
  async fn test_select_nested_list_type() {
    // Use with_test_fixtures to get the nested table
    let engine = create_fixture_engine().await;

    // Query the nested table that contains List<Int64> column
    let cmd = CommandStatementQuery {
      query: "SELECT id, items FROM test.nested LIMIT 5".to_string(),
      transaction_id: None,
    };
    let result = engine.execute_statement_query(&cmd).await.unwrap();

    // Verify schema has List type
    let schema = result.schema;
    assert_eq!(schema.fields().len(), 2);
    assert!(matches!(
      schema.field(1).data_type(),
      arrow_schema::DataType::List(_)
    ));
  }

  #[tokio::test]
  async fn test_nested_list_count() {
    use futures::TryStreamExt;

    // Use with_test_fixtures to get the nested table
    let engine = create_fixture_engine().await;

    // Count rows in nested table
    let cmd = CommandStatementQuery {
      query: "SELECT COUNT(*) as cnt FROM test.nested".to_string(),
      transaction_id: None,
    };
    let result = engine.execute_statement_query(&cmd).await.unwrap();

    // Get the batches using streaming
    let ticket = TicketStatementQuery {
      statement_handle: result.handle,
    };
    let (_schema, stream) = engine
      .get_statement_query_data_stream(&ticket)
      .await
      .unwrap();
    let batches: Vec<_> = stream.try_collect().await.unwrap();
    let batch = &batches[0];
    let count_col = batch
      .column(0)
      .as_any()
      .downcast_ref::<arrow_array::Int64Array>()
      .unwrap();
    assert_eq!(count_col.value(0), 50); // 50 rows created in fixture
  }

  #[tokio::test]
  async fn test_nested_list_filter() {
    use futures::TryStreamExt;

    // Use with_test_fixtures to get the nested table
    let engine = create_fixture_engine().await;

    // Filter nested table by id
    let cmd = CommandStatementQuery {
      query: "SELECT id FROM test.nested WHERE id < 10".to_string(),
      transaction_id: None,
    };
    let result = engine.execute_statement_query(&cmd).await.unwrap();

    // Get the batches using streaming
    let ticket = TicketStatementQuery {
      statement_handle: result.handle,
    };
    let (_schema, stream) = engine
      .get_statement_query_data_stream(&ticket)
      .await
      .unwrap();
    let batches: Vec<_> = stream.try_collect().await.unwrap();
    let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(total_rows, 10); // ids 0-9
  }

  #[tokio::test]
  async fn test_opened_fails_the_call_when_the_scan_fails_to_open() {
    let err = opened(refusal_stream(true)).await.err().unwrap();
    assert_eq!(
      tonic::Status::from(err).code(),
      tonic::Code::PermissionDenied
    );
  }

  #[tokio::test]
  async fn test_opened_keeps_an_empty_stream_empty() {
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    let empty: SendableRecordBatchStream = Box::pin(RecordBatchStreamAdapter::new(
      schema,
      futures::stream::empty(),
    ));
    let mut stream = opened(empty).await.unwrap();
    assert!(futures::StreamExt::next(&mut stream).await.is_none());
  }

  #[tokio::test]
  async fn test_query_paths_refuse_ddl_dml_and_statements() {
    let engine = create_test_engine().await;
    let dir = tempfile::tempdir().unwrap();
    let secret = dir.path().join("secret.csv");
    std::fs::write(&secret, "secret\n").unwrap();
    let batch_size = engine.session_ctx().copied_config().batch_size();

    for sql in refused_statements(dir.path(), &secret) {
      let cmd = CommandStatementQuery {
        query: sql.clone(),
        transaction_id: None,
      };
      assert!(
        engine.execute_statement_query(&cmd).await.is_err(),
        "statement query ran: {sql}"
      );

      let forged = TicketStatementQuery {
        statement_handle: Bytes::from(sql.clone()),
      };
      if let Ok((_, mut stream)) = engine.get_statement_query_data_stream(&forged).await {
        use futures::StreamExt;
        while let Some(batch) = stream.next().await {
          assert!(batch.is_err(), "forged ticket ran: {sql}");
        }
        panic!("forged ticket planned: {sql}");
      }

      // A prepared INSERT or CREATE VIEW is legitimate: it runs through the update path, not as a
      // query.
      if !sql.starts_with("INSERT") && !sql.starts_with("CREATE VIEW") {
        let request = ActionCreatePreparedStatementRequest {
          query: sql.clone(),
          transaction_id: None,
        };
        assert!(
          engine.create_prepared_statement(&request).await.is_err(),
          "prepared statement created: {sql}"
        );
      }
    }

    assert_untouched(&engine, dir.path(), batch_size).await;
  }
}
