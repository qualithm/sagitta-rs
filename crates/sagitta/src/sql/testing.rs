//! What the tests of this module share.

pub(super) use std::sync::Arc;
pub(super) use std::time::{Duration, Instant};

pub(super) use arrow_array::Int64Array;
pub(super) use arrow_array::RecordBatch;
pub(super) use arrow_flight::sql::{
  ActionCreatePreparedStatementRequest, CommandPreparedStatementQuery, CommandStatementQuery,
  CommandStatementUpdate, TicketStatementQuery,
};
pub(super) use arrow_schema::DataType;
pub(super) use arrow_schema::{Field, Schema, SchemaRef};
pub(super) use bytes::Bytes;
pub(super) use datafusion::arrow::datatypes::i256;
pub(super) use datafusion::error::DataFusionError;
pub(super) use datafusion::execution::SendableRecordBatchStream;
pub(super) use datafusion::physical_plan::stream::RecordBatchStreamAdapter;

pub(super) use crate::DataPath;
pub(super) use crate::MemoryStore;
pub(super) use crate::Store;
pub(super) use crate::hook_store::HookStore;
pub(super) use crate::interceptor::{InterceptContext, QueryInterception};
pub(super) use crate::metadata::{DEFAULT_CATALOG, DEFAULT_SCHEMA};
pub(super) use crate::sql::dml::*;
pub(super) use crate::sql::engine::*;
pub(super) use crate::sql::error::*;
pub(super) use crate::sql::statement::*;
pub(super) use crate::statement_cache::InterceptionLimits;
pub(super) use crate::ticket_key::TicketKey;

pub(super) async fn create_test_store() -> Arc<dyn Store> {
  let store = Arc::new(MemoryStore::new());

  // Add test table
  let schema = Arc::new(Schema::new(vec![
    Field::new("id", DataType::Int64, false),
    Field::new("value", DataType::Int64, false),
  ]));

  let batch = RecordBatch::try_new(
    schema.clone(),
    vec![
      Arc::new(Int64Array::from(vec![1, 2, 3])),
      Arc::new(Int64Array::from(vec![10, 20, 30])),
    ],
  )
  .unwrap();

  store
    .put(
      DataPath::new(vec!["test".to_string(), "table".to_string()]),
      schema,
      vec![batch],
    )
    .await
    .unwrap();

  store
}

pub(super) async fn create_test_engine() -> SqlEngine {
  SqlEngine::new(create_test_store().await, DEFAULT_CATALOG, DEFAULT_SCHEMA).await
}

pub(super) async fn create_fixture_engine() -> SqlEngine {
  let store: Arc<dyn Store> = Arc::new(MemoryStore::with_test_fixtures());
  SqlEngine::new(store, DEFAULT_CATALOG, DEFAULT_SCHEMA).await
}

/// Statements a client must not run through the query path, each with the
/// files it would read or write.
pub(super) fn refused_statements(dir: &std::path::Path, secret: &std::path::Path) -> Vec<String> {
  vec![
    format!(
      "CREATE EXTERNAL TABLE leak (l VARCHAR) STORED AS CSV LOCATION '{}'",
      secret.display()
    ),
    format!(
      "COPY (SELECT 1 AS a) TO '{}' STORED AS CSV",
      dir.join("out.csv").display()
    ),
    "SET datafusion.execution.batch_size = 1".to_string(),
    "CREATE VIEW v AS SELECT 1 AS a".to_string(),
    "INSERT INTO test.\"table\" VALUES (4, 40)".to_string(),
  ]
}

/// Nothing a refused statement could have done is left behind.
pub(super) async fn assert_untouched(engine: &SqlEngine, dir: &std::path::Path, batch_size: usize) {
  let ctx = engine.session_ctx();
  assert!(!ctx.table_exist("leak").unwrap());
  assert!(!ctx.table_exist("v").unwrap());
  assert!(!dir.join("out.csv").exists());
  assert_eq!(ctx.copied_config().batch_size(), batch_size);
  let rows: usize = ctx
    .sql("SELECT * FROM test.\"table\"")
    .await
    .unwrap()
    .collect()
    .await
    .unwrap()
    .iter()
    .map(|b| b.num_rows())
    .sum();
  assert_eq!(rows, 3);
}

/// Test interceptor that claims statements containing specific markers.
///
/// `DELETE` updates report a fixed affected-row count, `TIMETRAVEL` queries
/// return a fixed single-column batch, and `BOOM` statements fail. Everything
/// else falls through to the engine.
pub(super) struct MarkerInterceptor;

impl MarkerInterceptor {
  pub(super) fn intercepted_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![Field::new("n", DataType::Int64, false)]))
  }
}

#[async_trait::async_trait]
impl crate::interceptor::StatementInterceptor for MarkerInterceptor {
  async fn intercept_update(&self, sql: &str) -> SqlResult<Option<i64>> {
    if sql.contains("BOOM") {
      return Err(SqlError::Internal("boom".to_string()));
    }
    if sql.contains("DELETE") {
      return Ok(Some(7));
    }
    Ok(None)
  }

  async fn intercept_query(&self, sql: &str) -> SqlResult<Option<QueryInterception>> {
    if sql.contains("BOOM") {
      return Err(SqlError::Internal("boom".to_string()));
    }
    if sql.contains("TIMETRAVEL") {
      let schema = Self::intercepted_schema();
      let batch = RecordBatch::try_new(
        schema.clone(),
        vec![Arc::new(Int64Array::from(vec![42, 43]))],
      )
      .unwrap();
      return Ok(Some(QueryInterception::Batches {
        schema,
        batches: vec![batch],
      }));
    }
    Ok(None)
  }
}

/// Interceptor that records the principal it observed for each `DELETE`.
#[derive(Default)]
pub(super) struct RecordingInterceptor {
  pub(super) seen: std::sync::Mutex<Vec<Option<String>>>,
}

#[async_trait::async_trait]
impl crate::interceptor::StatementInterceptor for RecordingInterceptor {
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
      return Ok(Some(1));
    }
    Ok(None)
  }
}

/// Interceptor that claims every query, counts each execution, and denies
/// the principal `mallory`.
#[derive(Default)]
pub(super) struct CountingInterceptor {
  pub(super) executions: std::sync::Mutex<Vec<(Option<String>, String)>>,
  /// [`InterceptContext::reexecution`] in each call.
  pub(super) reexecutions: std::sync::Mutex<Vec<bool>>,
}

impl CountingInterceptor {
  pub(super) fn executions_of(&self, sql: &str) -> usize {
    let executions = self.executions.lock().unwrap();
    executions.iter().filter(|(_, q)| q == sql).count()
  }
}

#[async_trait::async_trait]
impl crate::interceptor::StatementInterceptor for CountingInterceptor {
  async fn intercept_update(&self, _sql: &str) -> SqlResult<Option<i64>> {
    Ok(None)
  }

  async fn intercept_query(&self, sql: &str) -> SqlResult<Option<QueryInterception>> {
    self
      .intercept_query_with_context(&InterceptContext::default(), sql)
      .await
  }

  async fn intercept_query_with_context(
    &self,
    ctx: &InterceptContext,
    sql: &str,
  ) -> SqlResult<Option<QueryInterception>> {
    if ctx.principal.as_deref() == Some("mallory") {
      return Err(SqlError::InvalidCommand("permission denied".into()));
    }
    self
      .executions
      .lock()
      .unwrap()
      .push((ctx.principal.clone(), sql.to_string()));
    self.reexecutions.lock().unwrap().push(ctx.reexecution);
    let schema = MarkerInterceptor::intercepted_schema();
    let batch = |values: Vec<i64>| {
      RecordBatch::try_new(schema.clone(), vec![Arc::new(Int64Array::from(values))]).unwrap()
    };
    let batches = vec![batch(vec![1, 2]), batch(vec![3])];
    Ok(Some(QueryInterception::Batches { schema, batches }))
  }
}

pub(super) fn as_user(name: &str) -> InterceptContext {
  InterceptContext {
    principal: Some(name.to_string()),
    read_only: false,
    ..InterceptContext::default()
  }
}

pub(super) async fn prepare_as(
  engine: &SqlEngine,
  sql: &str,
  ctx: &InterceptContext,
) -> SqlResult<Bytes> {
  let request = ActionCreatePreparedStatementRequest {
    query: sql.to_string(),
    transaction_id: None,
  };
  Ok(
    engine
      .create_prepared_statement_with_context(&request, ctx)
      .await?
      .handle,
  )
}

pub(super) async fn prepared_info(
  engine: &SqlEngine,
  handle: &Bytes,
  ctx: &InterceptContext,
) -> SqlResult<QueryResult> {
  let cmd = CommandPreparedStatementQuery {
    prepared_statement_handle: handle.clone(),
  };
  engine
    .execute_prepared_statement_query_with_context(&cmd, ctx)
    .await
}

pub(super) async fn prepared_get(
  engine: &SqlEngine,
  handle: &Bytes,
  ctx: &InterceptContext,
) -> SqlResult<Vec<RecordBatch>> {
  use futures::TryStreamExt;

  let (_, stream) = engine
    .get_prepared_statement_data_stream_with_context(handle, ctx)
    .await?;
  Ok(stream.try_collect().await.unwrap())
}

pub(super) const SELECT_TABLE: &str = "SELECT * FROM test.\"table\"";

pub(super) async fn run_update(engine: &SqlEngine, query: &str) -> i64 {
  let cmd = CommandStatementUpdate {
    query: query.to_string(),
    transaction_id: None,
  };
  engine
    .execute_statement_update(&cmd)
    .await
    .unwrap()
    .record_count
}

/// Put `test.<name>` with nullable Int64 `columns` and `rows`.
pub(super) async fn put_int_table(
  store: &Arc<dyn Store>,
  name: &str,
  columns: &[&str],
  rows: Vec<Vec<Option<i64>>>,
) {
  let schema = Arc::new(Schema::new(
    columns
      .iter()
      .map(|c| Field::new(*c, DataType::Int64, true))
      .collect::<Vec<_>>(),
  ));
  let arrays = (0..columns.len())
    .map(|i| {
      Arc::new(Int64Array::from(
        rows.iter().map(|row| row[i]).collect::<Vec<_>>(),
      )) as arrow_array::ArrayRef
    })
    .collect();
  let batch = RecordBatch::try_new(schema.clone(), arrays).unwrap();
  store
    .put(
      DataPath::new(vec!["test".to_string(), name.to_string()]),
      schema,
      vec![batch],
    )
    .await
    .unwrap();
}

/// Read `test.<name>`, whose columns are all Int64, as sorted rows.
pub(super) async fn read_int_table(store: &Arc<dyn Store>, name: &str) -> Vec<Vec<Option<i64>>> {
  use arrow_array::Array;
  use futures::TryStreamExt;
  let path = DataPath::new(vec!["test".to_string(), name.to_string()]);
  let stream = store.get_batches(&path).await.unwrap();
  let batches: Vec<RecordBatch> = stream.try_collect().await.unwrap();
  let mut rows = Vec::new();
  for batch in batches {
    let columns: Vec<&Int64Array> = batch
      .columns()
      .iter()
      .map(|c| c.as_any().downcast_ref::<Int64Array>().unwrap())
      .collect();
    for i in 0..batch.num_rows() {
      rows.push(
        columns
          .iter()
          .map(|c| (!c.is_null(i)).then(|| c.value(i)))
          .collect(),
      );
    }
  }
  rows.sort();
  rows
}

/// Put `test.m` with nullable Int64 `columns` and `rows`, and return an
/// engine over it.
pub(super) async fn create_upsert_engine(
  columns: &[&str],
  rows: Vec<Vec<Option<i64>>>,
) -> (Arc<dyn Store>, SqlEngine) {
  let store: Arc<dyn Store> = Arc::new(MemoryStore::new());
  put_int_table(&store, "m", columns, rows).await;
  let engine = SqlEngine::new(store.clone(), DEFAULT_CATALOG, DEFAULT_SCHEMA).await;
  (store, engine)
}

pub(super) async fn read_upsert_rows(store: &Arc<dyn Store>) -> Vec<Vec<Option<i64>>> {
  read_int_table(store, "m").await
}

/// The column names of `test.<name>`.
pub(super) async fn alter_columns(store: &Arc<dyn Store>, name: &str) -> Vec<String> {
  let path = DataPath::new(vec!["test".to_string(), name.to_string()]);
  let schema = store.get_schema(&path).await.unwrap();
  schema.fields().iter().map(|f| f.name().clone()).collect()
}

/// A parameter batch with one nullable column per array, named `$1`, `$2`, ….
pub(super) fn param_batch(columns: Vec<arrow_array::ArrayRef>) -> RecordBatch {
  let fields: Vec<Field> = columns
    .iter()
    .enumerate()
    .map(|(i, column)| Field::new(format!("${}", i + 1), column.data_type().clone(), true))
    .collect();
  RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap()
}

pub(super) fn ints(values: &[i64]) -> arrow_array::ArrayRef {
  Arc::new(Int64Array::from(values.to_vec()))
}

pub(super) async fn prepare(engine: &SqlEngine, sql: &str) -> Bytes {
  prepare_as(engine, sql, &InterceptContext::default())
    .await
    .unwrap()
}

pub(super) fn bind(engine: &SqlEngine, handle: &Bytes, batch: RecordBatch) -> SqlResult<Bytes> {
  engine.bind_parameters(handle, vec![Arc::new(batch)])
}

pub(super) async fn get(engine: &SqlEngine, handle: &Bytes) -> SqlResult<Vec<RecordBatch>> {
  prepared_get(engine, handle, &InterceptContext::default()).await
}

pub(super) const SELECT_BY_ID: &str = "SELECT id FROM test.\"table\" WHERE id = ?";

/// The `(id, value)` rows of `test.table`, ordered by id.
pub(super) async fn table_rows(engine: &SqlEngine) -> Vec<(i64, i64)> {
  let cmd = CommandStatementQuery {
    query: "SELECT id, value FROM test.\"table\" ORDER BY id".to_string(),
    transaction_id: None,
  };
  let handle = engine.execute_statement_query(&cmd).await.unwrap().handle;
  let (_, batches) = engine
    .get_statement_query_data(&TicketStatementQuery {
      statement_handle: handle,
    })
    .await
    .unwrap();
  let column = |batch: &RecordBatch, i: usize| {
    batch
      .column(i)
      .as_any()
      .downcast_ref::<Int64Array>()
      .unwrap()
      .values()
      .to_vec()
  };
  batches
    .iter()
    .flat_map(|batch| column(batch, 0).into_iter().zip(column(batch, 1)))
    .collect()
}

pub(super) const INITIAL_ROWS: [(i64, i64); 3] = [(1, 10), (2, 20), (3, 30)];

pub(super) async fn table_ids(store: &Arc<dyn Store>, name: &str) -> Vec<i64> {
  use futures::TryStreamExt;
  let path = DataPath::new(vec![name.to_string()]);
  let batches: Vec<RecordBatch> = store
    .get_batches(&path)
    .await
    .unwrap()
    .try_collect()
    .await
    .unwrap();
  let mut ids = Vec::new();
  for batch in &batches {
    let col = batch
      .column_by_name("id")
      .unwrap()
      .as_any()
      .downcast_ref::<Int64Array>()
      .unwrap();
    ids.extend(col.iter().flatten());
  }
  ids.sort_unstable();
  ids
}

pub(super) async fn try_update(engine: &SqlEngine, query: &str) -> SqlResult<i64> {
  let cmd = CommandStatementUpdate {
    query: query.to_string(),
    transaction_id: None,
  };
  engine
    .execute_statement_update(&cmd)
    .await
    .map(|r| r.record_count)
}

pub(super) fn refusal_stream(first: bool) -> SendableRecordBatchStream {
  let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
  let batch =
    RecordBatch::try_new(schema.clone(), vec![Arc::new(Int64Array::from(vec![1]))]).unwrap();
  let refusal = datafusion::error::DataFusionError::External(Box::new(
    crate::Error::PermissionDenied("scan is not yours".to_string()),
  ));
  let items = if first {
    vec![Err(refusal)]
  } else {
    vec![Ok(batch), Err(refusal)]
  };
  Box::pin(RecordBatchStreamAdapter::new(
    schema,
    futures::stream::iter(items),
  ))
}

/// The ids a query returns, sorted.
pub(super) async fn query_ids(engine: &SqlEngine, query: &str) -> Vec<i64> {
  let cmd = CommandStatementQuery {
    query: query.to_string(),
    transaction_id: None,
  };
  let info = engine.execute_statement_query(&cmd).await.unwrap();
  let ticket = TicketStatementQuery {
    statement_handle: info.handle,
  };
  let (_, batches) = engine.get_statement_query_data(&ticket).await.unwrap();
  let mut ids: Vec<i64> = batches
    .iter()
    .flat_map(|batch| {
      let ids = batch.column(0).as_any().downcast_ref::<Int64Array>();
      ids.unwrap().iter().flatten().collect::<Vec<_>>()
    })
    .collect();
  ids.sort_unstable();
  ids
}
