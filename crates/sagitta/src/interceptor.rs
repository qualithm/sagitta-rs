//! Pluggable statement interception for the SQL engine.

use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::{Array, RecordBatch, UInt64Array};
use arrow_schema::SchemaRef;
use async_trait::async_trait;
use datafusion::arrow::array::ArrayData;
use datafusion::arrow::compute::take_record_batch;
use datafusion::common::ScalarValue;
use datafusion::execution::SendableRecordBatchStream;
use datafusion::physical_plan::memory::MemoryStream;

use crate::sql::{SqlError, SqlResult};

/// The result of an intercepted query.
///
/// Returned by [`StatementInterceptor::intercept_query`] to satisfy a `SELECT`
/// outside the default DataFusion path (for example, a time-travel read
/// against historical state).
#[non_exhaustive]
pub enum QueryInterception {
  /// Rows already built. The engine holds them for the caller's `DoGet` when
  /// they fit its interception limits, and reports their row count.
  Batches {
    /// Arrow schema of the returned batches.
    schema: SchemaRef,
    /// The rows to send back to the client.
    batches: Vec<RecordBatch>,
  },
  /// Rows produced as the stream is polled.
  ///
  /// The engine never polls the stream at `GetFlightInfo`: it holds the stream
  /// for the caller's `DoGet` and sends each batch as it arrives, so the query
  /// runs once and is never built in memory whole. The stream must not start
  /// its work until first polled, since a held stream that is never redeemed
  /// is dropped unpolled.
  Stream(SendableRecordBatchStream),
}

impl QueryInterception {
  /// Rows already built, all of them in `schema`.
  pub fn new(schema: SchemaRef, batches: Vec<RecordBatch>) -> Self {
    Self::Batches { schema, batches }
  }

  /// Arrow schema of the result.
  pub fn schema(&self) -> SchemaRef {
    match self {
      Self::Batches { schema, .. } => schema.clone(),
      Self::Stream(stream) => stream.schema(),
    }
  }

  /// Rows in the result, or `-1` when unknown until it is streamed.
  pub fn total_records(&self) -> i64 {
    match self {
      Self::Batches { batches, .. } => batches.iter().map(|b| b.num_rows() as i64).sum(),
      Self::Stream(_) => -1,
    }
  }

  /// Arrow memory the result keeps alive now: every buffer its batches point
  /// into, each counted once and whole, or nothing for a stream.
  pub(crate) fn held_bytes(&self) -> usize {
    match self {
      Self::Batches { batches, .. } => referenced_bytes(batches),
      Self::Stream(_) => 0,
    }
  }

  /// The result with every batch copied that keeps far more memory alive than
  /// its rows fill, so holding a small slice does not hold the batch it was cut
  /// from.
  pub(crate) fn compacted(self) -> Self {
    match self {
      Self::Batches { schema, batches } => Self::Batches {
        schema,
        batches: batches.into_iter().map(compact_batch).collect(),
      },
      stream @ Self::Stream(_) => stream,
    }
  }

  /// The same result again, so it can be sent more than once, or `None` for a stream, which can
  /// be polled only once.
  pub(crate) fn replay(&self) -> Option<Self> {
    match self {
      Self::Batches { schema, batches } => Some(Self::new(schema.clone(), batches.clone())),
      Self::Stream(_) => None,
    }
  }

  /// The result as a stream of batches.
  pub(crate) fn into_stream(self) -> SqlResult<SendableRecordBatchStream> {
    match self {
      Self::Batches { schema, batches } => Ok(Box::pin(
        MemoryStream::try_new(batches, schema, None)
          .map_err(|e| SqlError::QueryExecution(e.to_string()))?,
      )),
      Self::Stream(stream) => Ok(stream),
    }
  }
}

/// A batch is copied only when it keeps at least this much memory alive.
const COMPACT_MIN_BYTES: usize = 64 * 1024;

/// `batch`, copied when the buffers it points into are more than twice the size
/// of its rows.
fn compact_batch(batch: RecordBatch) -> RecordBatch {
  let held = referenced_bytes(std::slice::from_ref(&batch));
  let used = batch.columns().iter().fold(0, |total: usize, column| {
    let used = column.to_data().get_slice_memory_size();
    total.saturating_add(used.unwrap_or(usize::MAX))
  });
  if held < COMPACT_MIN_BYTES || held / 2 <= used {
    return batch;
  }
  let rows = UInt64Array::from_iter_values(0..batch.num_rows() as u64);
  take_record_batch(&batch, &rows).unwrap_or(batch)
}

/// Bytes of every distinct buffer `batches` point into, each counted whole.
fn referenced_bytes(batches: &[RecordBatch]) -> usize {
  fn add(data: &ArrayData, buffers: &mut HashMap<usize, usize>) {
    for buffer in data
      .buffers()
      .iter()
      .chain(data.nulls().map(|nulls| nulls.buffer()))
    {
      buffers.insert(buffer.data_ptr().as_ptr() as usize, buffer.capacity());
    }
    for child in data.child_data() {
      add(child, buffers);
    }
  }
  let mut buffers = HashMap::new();
  for column in batches.iter().flat_map(RecordBatch::columns) {
    add(&column.to_data(), &mut buffers);
  }
  buffers.values().sum()
}

/// Request context describing the caller that issued a request.
///
/// Passed to the `*_with_context` interceptor methods, to
/// [`Store::for_caller`](crate::Store::for_caller) and to
/// [`Store::ingest_with_context`](crate::Store::ingest_with_context) so an
/// embedder can attribute a statement or write to the authenticated caller.
/// Per-table authorization belongs in [`Store::for_caller`](crate::Store::for_caller):
/// `ListFlights`, `GetFlightInfo`, `PollFlightInfo`, `GetSchema`, `DoGet` with a
/// path ticket, `DoExchange` store mode, `GetTables`, `GetDbSchemas` and every
/// SQL statement the engine plans (queries, updates and prepared statements)
/// read and write through the store it returns, and `DoPut` with a path descriptor
/// through `ingest_with_context`. An interceptor sees only the statement text
/// and a prepared statement's bound values.
///
/// The struct is `#[non_exhaustive]`: construct it with
/// [`InterceptContext::default`] and set the fields you need, so new fields can
/// be added without breaking embedders.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct InterceptContext {
  /// Authenticated principal (username) that issued the statement, if any.
  ///
  /// `None` when the statement was issued anonymously or the engine is invoked
  /// outside an authenticated request.
  pub principal: Option<String>,
  /// Whether the caller is limited to read-only access.
  pub read_only: bool,
  /// The schema a statement's unqualified table names are in, when the caller's Flight session set
  /// one (`SetSessionOptions`); `None` for the server's default schema.
  ///
  /// Set only for a call that runs or prepares a statement. A ticket or prepared statement keeps
  /// the one it was made with. An interceptor that resolves table names itself must use it.
  pub default_schema: Option<String>,
  /// Whether the call needs only the result's schema, not its rows.
  ///
  /// Set when `CreatePreparedStatement` asks a query's schema: the engine keeps
  /// only [`QueryInterception::schema`] and drops the rows unread. An
  /// interceptor may plan the query and return its schema with no batches
  /// instead of running it. sagitta's own calls that run a query leave it `false`; a
  /// context passed to an `execute_*_with_context` or `get_*_data_stream_with_context`
  /// method must leave it `false` too, or its rows may be dropped.
  pub schema_only: bool,
  /// Whether `GetFlightInfo` has already asked the interceptor for this query, and `DoGet` is
  /// asking again because it holds no result to send.
  ///
  /// An interceptor that records each read a caller makes can skip one with this set: the
  /// `GetFlightInfo` was the read. Its access checks must still run. A client can send `DoGet` for one
  /// `GetFlightInfo` many times, each getting what the query returns then, so only the first to ask
  /// again has this set, and none does once a `DoGet` has sent its result whole. The rest are reads of
  /// their own. A ticket another replica issued never has it set, since this one cannot tell whether
  /// its rows were already sent: that read may be recorded twice, never missed. sagitta sets it; a
  /// context passed to one of the engine's methods must leave it `false`.
  pub reexecution: bool,
}

/// A hook consulted by the SQL engine before its default statement handling.
///
/// An interceptor lets an embedder own dialect extensions and custom execution
/// without forking the engine. Each method returns `Ok(None)` to fall through
/// to the engine's built-in behavior, or `Ok(Some(..))` to short-circuit it.
///
/// Prepared statements are intercepted the same way as ad-hoc statements, so
/// an interceptor sees every SQL statement a client sends:
///
/// - `CreatePreparedStatement` consults
///   [`intercept_query_with_context`](Self::intercept_query_with_context) for a
///   query as the creating caller, so a refusal fails the create. The context
///   has [`InterceptContext::schema_only`] set, since only the schema is kept.
/// - `GetFlightInfo` and `DoGet` on a prepared query consult
///   [`intercept_prepared_query_with_context`](Self::intercept_prepared_query_with_context)
///   as the redeeming caller, with the bound values. A result produced at
///   `GetFlightInfo` is held for that caller's `DoGet`, as for an ad-hoc query.
/// - `DoPut(CommandPreparedStatementUpdate)` consults
///   [`intercept_prepared_update_with_context`](Self::intercept_prepared_update_with_context)
///   once per parameter row, before the engine runs that row. An update is not
///   consulted at create, since handling it would execute it.
///
/// A prepared statement reaches an interceptor with its placeholders numbered
/// `$1`, `$2`, …; parameter values are never written into the SQL text.
///
/// # What it does not see
///
/// A call that carries no SQL statement never reaches an interceptor:
/// `ListFlights`, and `GetFlightInfo`, `PollFlightInfo`, `GetSchema`, `DoGet`
/// and `DoPut` on a path; `DoExchange`; the Flight SQL metadata commands, such
/// as `GetTables`; and custom actions. Authorize those in
/// [`Store::for_caller`](crate::Store::for_caller),
/// [`Store::authorize_put`](crate::Store::authorize_put) or the handler.
///
/// # Snapshots
///
/// A ticket returns what the query returns when it is redeemed. Rows returned as
/// [`QueryInterception::Batches`] at `GetFlightInfo` may be held for that
/// caller's `DoGet`; they are dropped when a `DoGet` has produced them to the end or
/// a write of the same caller succeeds, and otherwise when they expire or make
/// room, and the interceptor is then asked again. A result whose columns no longer
/// match the schema `GetFlightInfo` advertised fails with `FAILED_PRECONDITION`
/// instead of being sent.
///
/// # One query, several calls
///
/// An interceptor can be asked more than once for one query a client runs. A `DoGet` that fails or
/// is dropped part-way can be retried with the same ticket. [`QueryInterception::Batches`] are sent
/// again without a call while they are held, which is until the server has produced the last of
/// them: a connection lost after that, as with a result small enough to be buffered whole, is not
/// covered. A [`QueryInterception::Stream`] can be read only once, and another replica holds no
/// result. The interceptor is asked again for each of these. On the replica that issued the ticket
/// the first such call has [`InterceptContext::reexecution`] set, so an interceptor that audits or
/// bills a read can count it once. A read that fails twice, or is retried on another replica, is
/// counted again, rather than a new one missed.
///
/// # Transactions
///
/// The engine has no transactions: a statement that names one is refused before
/// any interceptor sees it, so a claimed update may take effect at once.
#[async_trait]
pub trait StatementInterceptor: Send + Sync {
  /// Consulted before default update (DML/DDL) handling.
  ///
  /// Return `Ok(Some(n))` to report `n` affected rows and skip the engine's own
  /// execution, or `Ok(None)` to let the engine handle the statement.
  ///
  /// # Errors
  ///
  /// Returns an error if the interceptor recognized the statement but failed to
  /// execute it.
  async fn intercept_update(&self, sql: &str) -> SqlResult<Option<i64>>;

  /// Consulted before default query (`SELECT`) handling.
  ///
  /// Return `Ok(Some(interception))` to satisfy the query from the interceptor,
  /// or `Ok(None)` to let DataFusion execute it.
  ///
  /// The engine consults the interceptor at `GetFlightInfo` and holds the
  /// result briefly for that caller's `DoGet`. It consults the interceptor
  /// again at `DoGet` only when no held result matches the redeeming caller's
  /// [`InterceptContext`], so a ticket never bypasses the interceptor's checks.
  /// It can therefore run more than once for one query; override
  /// [`intercept_query_with_context`](Self::intercept_query_with_context) to tell
  /// the later runs by [`InterceptContext::reexecution`].
  /// Return [`QueryInterception::Stream`] for a result that may be large, so
  /// it runs once, at `DoGet`, and is never held whole.
  ///
  /// # Errors
  ///
  /// Returns an error if the interceptor recognized the query but failed to
  /// execute it.
  async fn intercept_query(&self, sql: &str) -> SqlResult<Option<QueryInterception>>;

  /// Context-aware variant of [`intercept_update`](Self::intercept_update).
  ///
  /// The SQL engine calls this method, passing the [`InterceptContext`] for the
  /// request that issued `sql`. The default implementation ignores the context
  /// and delegates to [`intercept_update`](Self::intercept_update), so existing
  /// interceptors keep working unchanged; override it to read the caller.
  ///
  /// # Errors
  ///
  /// Returns an error if the interceptor recognized the statement but failed to
  /// execute it.
  async fn intercept_update_with_context(
    &self,
    ctx: &InterceptContext,
    sql: &str,
  ) -> SqlResult<Option<i64>> {
    let _ = ctx;
    self.intercept_update(sql).await
  }

  /// Context-aware variant of [`intercept_query`](Self::intercept_query).
  ///
  /// The SQL engine calls this method, passing the [`InterceptContext`] for the
  /// request that issued `sql`. The default implementation ignores the context
  /// and delegates to [`intercept_query`](Self::intercept_query), so existing
  /// interceptors keep working unchanged; override it to read the caller.
  ///
  /// # Errors
  ///
  /// Returns an error if the interceptor recognized the query but failed to
  /// execute it.
  async fn intercept_query_with_context(
    &self,
    ctx: &InterceptContext,
    sql: &str,
  ) -> SqlResult<Option<QueryInterception>> {
    let _ = ctx;
    self.intercept_query(sql).await
  }

  /// Consulted before default handling of a prepared query.
  ///
  /// `sql` is the prepared statement with its placeholders numbered `$1`,
  /// `$2`, …, and `parameters` holds the bound value of each, in order. The
  /// default implementation passes `sql` without the values to
  /// [`intercept_query_with_context`](Self::intercept_query_with_context);
  /// override it to check or run the bound values.
  ///
  /// # Errors
  ///
  /// Returns an error if the interceptor recognized the query but failed to
  /// execute it.
  async fn intercept_prepared_query_with_context(
    &self,
    ctx: &InterceptContext,
    sql: &str,
    parameters: &[ScalarValue],
  ) -> SqlResult<Option<QueryInterception>> {
    let _ = parameters;
    self.intercept_query_with_context(ctx, sql).await
  }

  /// Consulted before the engine runs one parameter row of a prepared update.
  ///
  /// `sql` is the prepared statement with its placeholders numbered `$1`,
  /// `$2`, …, and `parameters` holds the row's value for each, in order. The
  /// default implementation passes `sql` without the values to
  /// [`intercept_update_with_context`](Self::intercept_update_with_context);
  /// override it to check or run the bound values.
  ///
  /// # Errors
  ///
  /// Returns an error if the interceptor recognized the statement but failed to
  /// execute it.
  async fn intercept_prepared_update_with_context(
    &self,
    ctx: &InterceptContext,
    sql: &str,
    parameters: &[ScalarValue],
  ) -> SqlResult<Option<i64>> {
    let _ = parameters;
    self.intercept_update_with_context(ctx, sql).await
  }
}

/// Shared handle to a registered [`StatementInterceptor`].
pub type SharedInterceptor = Arc<dyn StatementInterceptor>;
