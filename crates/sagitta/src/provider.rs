//! DataFusion TableProvider implementation for Store.

use std::sync::Arc;

use crate::DataPath;
use crate::Error;
use crate::Store;
use crate::store::{ScanRequest, conform_batch};
use arrow_array::{RecordBatch, RecordBatchOptions};
use arrow_schema::{Schema, SchemaRef};
use async_trait::async_trait;
use datafusion::catalog::Session;
use datafusion::common::stats::Precision;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{Result as DfResult, ScalarValue, Statistics, internal_err};
use datafusion::datasource::{TableProvider, TableType};
use datafusion::error::DataFusionError;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::logical_expr::TableProviderFilterPushDown;
use datafusion::physical_plan::expressions::Column;
use datafusion::physical_plan::metrics::MetricsSet;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::streaming::{PartitionStream, StreamingTableExec};
use datafusion::physical_plan::{
  DisplayAs, DisplayFormatType, ExecutionPlan, PhysicalExpr, PlanProperties, StatisticsArgs,
};
use datafusion::prelude::Expr;
use futures::TryStreamExt;

/// One scan of a [`Store`] entry, opened through [`Store::scan_stream`] only
/// when the plan executes.
struct StoreScan {
  store: Arc<dyn Store>,
  path: DataPath,
  schema: SchemaRef,
  projection: Option<Vec<usize>>,
  filters: Vec<Expr>,
  limit: Option<usize>,
}

impl std::fmt::Debug for StoreScan {
  fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
    f.debug_struct("StoreScan")
      .field("path", &self.path)
      .field("projection", &self.projection)
      .field("limit", &self.limit)
      .finish()
  }
}

impl PartitionStream for StoreScan {
  fn schema(&self) -> &SchemaRef {
    &self.schema
  }

  fn execute(&self, _ctx: Arc<TaskContext>) -> SendableRecordBatchStream {
    let store = self.store.clone();
    let path = self.path.clone();
    let projection = self.projection.clone();
    let filters = self.filters.clone();
    let limit = self.limit;
    let (table, schema) = (self.path.clone(), self.schema.clone());
    let opened = futures::stream::once(async move {
      let req = ScanRequest::new(projection.as_deref(), &filters, limit);
      store
        .scan_stream(&path, &req)
        .await
        .map_err(|e| DataFusionError::External(Box::new(e)))
    })
    .try_flatten()
    .and_then(move |batch| std::future::ready(conform_scanned(batch, &schema, &table)));
    Box::pin(RecordBatchStreamAdapter::new(self.schema.clone(), opened))
  }
}

/// A store scan that reports the statistics [`Store::scan_statistics`] gave
/// for it, so the optimizer can answer aggregates from exact ones.
#[derive(Debug)]
struct StatisticsExec {
  inner: Arc<dyn ExecutionPlan>,
  /// Statistics for `inner`'s output columns, before its fetch limit.
  statistics: Arc<Statistics>,
}

impl DisplayAs for StatisticsExec {
  fn fmt_as(&self, t: DisplayFormatType, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
    self.inner.fmt_as(t, f)?;
    write!(f, ", store_statistics=true")
  }
}

impl ExecutionPlan for StatisticsExec {
  fn name(&self) -> &str {
    "StatisticsExec"
  }

  fn properties(&self) -> &Arc<PlanProperties> {
    self.inner.properties()
  }

  fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
    vec![]
  }

  fn apply_expressions(
    &self,
    _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> DfResult<TreeNodeRecursion>,
  ) -> DfResult<TreeNodeRecursion> {
    Ok(TreeNodeRecursion::Continue)
  }

  fn with_new_children(
    self: Arc<Self>,
    children: Vec<Arc<dyn ExecutionPlan>>,
  ) -> DfResult<Arc<dyn ExecutionPlan>> {
    if children.is_empty() {
      Ok(self)
    } else {
      internal_err!("StatisticsExec has no children to replace")
    }
  }

  fn execute(
    &self,
    partition: usize,
    ctx: Arc<TaskContext>,
  ) -> DfResult<SendableRecordBatchStream> {
    self.inner.execute(partition, ctx)
  }

  fn metrics(&self) -> Option<MetricsSet> {
    self.inner.metrics()
  }

  fn fetch(&self) -> Option<usize> {
    self.inner.fetch()
  }

  fn with_fetch(&self, limit: Option<usize>) -> Option<Arc<dyn ExecutionPlan>> {
    let inner = self.inner.with_fetch(limit)?;
    Some(Arc::new(Self {
      inner,
      statistics: self.statistics.clone(),
    }))
  }

  fn try_swapping_with_projection(
    &self,
    projection: &ProjectionExec,
  ) -> DfResult<Option<Arc<dyn ExecutionPlan>>> {
    let Some(columns) = projection
      .expr()
      .iter()
      .map(|e| e.expr.downcast_ref::<Column>().map(Column::index))
      .collect::<Option<Vec<usize>>>()
    else {
      return Ok(None);
    };
    let Some(inner) = self.inner.try_swapping_with_projection(projection)? else {
      return Ok(None);
    };
    let statistics = self.statistics.as_ref().clone().project(Some(&columns));
    Ok(Some(Arc::new(Self {
      inner,
      statistics: Arc::new(statistics),
    })))
  }

  fn statistics_from_inputs(
    &self,
    _input_stats: &[Arc<Statistics>],
    _args: &StatisticsArgs,
  ) -> DfResult<Arc<Statistics>> {
    match self.inner.fetch() {
      None => Ok(self.statistics.clone()),
      fetch => Ok(Arc::new(
        self.statistics.as_ref().clone().with_fetch(fetch, 0, 1)?,
      )),
    }
  }
}

/// Fit table-wide `statistics` to a scan's `projection`. Column statistics
/// that do not match `schema` are dropped as unknown, and so is a min or max
/// whose type is not its column's.
fn fit_statistics(
  mut statistics: Statistics,
  schema: &Schema,
  projection: Option<&[usize]>,
) -> Statistics {
  if statistics.column_statistics.len() != schema.fields().len() {
    statistics.column_statistics = Statistics::unknown_column(schema);
  }
  for (column, field) in statistics.column_statistics.iter_mut().zip(schema.fields()) {
    let fits = |value: &Precision<ScalarValue>| {
      value
        .get_value()
        .is_none_or(|v| v.data_type() == *field.data_type())
    };
    if !fits(&column.min_value) {
      column.min_value = Precision::Absent;
    }
    if !fits(&column.max_value) {
      column.max_value = Precision::Absent;
    }
  }
  if projection.is_some() {
    statistics.total_byte_size = statistics.total_byte_size.to_inexact();
  }
  statistics.project(projection.as_ref())
}

/// `batch`, which a scan of `table` returned, in exactly the `schema` the plan was made with:
/// DataFusion reads columns by position and does not check them, so a batch in another order would
/// give wrong rows. With no columns only the row count is kept.
///
/// # Errors
///
/// Returns an internal error naming the table and the column when [`conform_batch`] refuses it.
fn conform_scanned(
  batch: RecordBatch,
  schema: &SchemaRef,
  table: &DataPath,
) -> DfResult<RecordBatch> {
  if batch.schema_ref() == schema {
    return Ok(batch);
  }
  if schema.fields().is_empty() {
    let options = RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));
    return Ok(RecordBatch::try_new_with_options(
      schema.clone(),
      vec![],
      &options,
    )?);
  }
  conform_batch(&batch, schema).map_err(|e| {
    let error = Error::Internal(format!(
      "the store returned a batch that does not fit table {table}: {e}"
    ));
    DataFusionError::External(Box::new(error))
  })
}

/// A DataFusion `TableProvider` backed by a [`Store`] entry.
pub struct StoreTableProvider {
  store: Arc<dyn Store>,
  path: DataPath,
  schema: SchemaRef,
}

impl StoreTableProvider {
  /// Create a new table provider for the given data path.
  ///
  /// # Errors
  ///
  /// Returns an error if the dataset does not exist or its schema cannot be read.
  pub async fn new(store: Arc<dyn Store>, path: DataPath) -> DfResult<Self> {
    let schema = store
      .get_schema(&path)
      .await
      .map_err(|e| datafusion::error::DataFusionError::External(Box::new(e)))?;

    Ok(Self {
      store,
      path,
      schema,
    })
  }

  /// Get the data path for this table.
  pub fn path(&self) -> &DataPath {
    &self.path
  }
}

impl std::fmt::Debug for StoreTableProvider {
  fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
    f.debug_struct("StoreTableProvider")
      .field("path", &self.path)
      .field("schema", &self.schema)
      .finish()
  }
}

#[async_trait]
impl TableProvider for StoreTableProvider {
  fn schema(&self) -> SchemaRef {
    self.schema.clone()
  }

  fn table_type(&self) -> TableType {
    TableType::Base
  }

  /// Report each filter as [`Store::filter_pushdown`] does for this path,
  /// every one `Inexact` by default, so DataFusion forwards the predicates to
  /// [`Self::scan`] (and thus to the [`Store`]) and re-applies all but the
  /// ones the store applies exactly.
  fn supports_filters_pushdown(
    &self,
    filters: &[&Expr],
  ) -> DfResult<Vec<TableProviderFilterPushDown>> {
    let support = self.store.filter_pushdown(&self.path, filters);
    if support.len() != filters.len() {
      return internal_err!(
        "Store::filter_pushdown for table {} returned {} entries for {} filters",
        self.path,
        support.len(),
        filters.len()
      );
    }
    Ok(support)
  }

  /// Plan a lazy scan: nothing is read until the plan executes, and then only
  /// the projected columns, through [`Store::scan_stream`]. An empty
  /// projection, as `COUNT(*)` sends, reaches the store as row counts only.
  /// Statistics from [`Store::scan_statistics`] are read now and reported on
  /// the plan; a store that fails to give them plans without.
  async fn scan(
    &self,
    _state: &dyn Session,
    projection: Option<&[usize]>,
    filters: &[Expr],
    limit: Option<usize>,
  ) -> DfResult<Arc<dyn ExecutionPlan>> {
    let schema = match projection {
      Some(projection) => Arc::new(self.schema.project(projection)?),
      None => self.schema.clone(),
    };
    let scan = StoreScan {
      store: self.store.clone(),
      path: self.path.clone(),
      schema: schema.clone(),
      projection: projection.map(<[usize]>::to_vec),
      filters: filters.to_vec(),
      limit,
    };
    let exec: Arc<dyn ExecutionPlan> = Arc::new(StreamingTableExec::try_new(
      schema,
      vec![Arc::new(scan)],
      None,
      [],
      false,
      limit,
    )?);
    let statistics = match self.store.scan_statistics(&self.path, filters).await {
      Ok(statistics) => statistics,
      Err(error) => {
        tracing::warn!(path = %self.path, error = %error, "scan_statistics_failed");
        None
      }
    };
    let Some(statistics) = statistics else {
      return Ok(exec);
    };
    let statistics = fit_statistics(statistics, &self.schema, projection);
    Ok(Arc::new(StatisticsExec {
      inner: exec,
      statistics: Arc::new(statistics),
    }))
  }
}

#[cfg(test)]
mod tests {
  use std::sync::Mutex as StdMutex;
  use std::sync::atomic::{AtomicUsize, Ordering};

  use super::*;
  use crate::MemoryStore;
  use arrow_array::builder::Int64Builder;
  use arrow_schema::{DataType, Field, Schema};
  use datafusion::common::stats::Precision;
  use datafusion::common::{ColumnStatistics, ScalarValue};
  use datafusion::prelude::SessionContext;

  async fn create_test_store() -> Arc<MemoryStore> {
    let store = Arc::new(MemoryStore::new());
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

    let batch = RecordBatch::try_new(
      schema.clone(),
      vec![
        Arc::new(id_builder.finish()),
        Arc::new(value_builder.finish()),
      ],
    )
    .unwrap();

    store
      .put(DataPath::from(vec!["test", "data"]), schema, vec![batch])
      .await
      .unwrap();

    store
  }

  /// `SELECT *` ordered by `id`, and `SELECT count(*)`, over a table of a nullable `name` and a
  /// non-null `id` whose store streams `batch`.
  async fn scan_drifted(batch: RecordBatch) -> DfResult<(Vec<RecordBatch>, i64)> {
    let declared = Arc::new(Schema::new(vec![
      Field::new("id", DataType::Int64, false),
      Field::new("name", DataType::Utf8, true),
    ]));
    let store = Arc::new(crate::hook_store::HookStore::default());
    let path = DataPath::from(vec!["test", "drift"]);
    store
      .put(path.clone(), declared, vec![])
      .await
      .map_err(|e| DataFusionError::External(Box::new(e)))?;
    store.stream_batches(move || {
      let batches = futures::stream::iter([Ok(batch.clone())]);
      Box::pin(RecordBatchStreamAdapter::new(batch.schema(), batches))
    });
    let provider = StoreTableProvider::new(store, path).await?;
    let ctx = SessionContext::new();
    ctx.register_table("drift", Arc::new(provider))?;
    let rows = ctx.sql("SELECT * FROM drift ORDER BY id").await?;
    let rows = rows.collect().await?;
    let count = ctx.sql("SELECT count(*) FROM drift").await?;
    let count = count.collect().await?;
    let count = count[0].column(0).as_any();
    let count = count.downcast_ref::<arrow_array::Int64Array>().unwrap();
    Ok((rows, count.value(0)))
  }

  fn drifted(fields: Vec<Field>, columns: Vec<arrow_array::ArrayRef>) -> RecordBatch {
    let metadata = std::collections::HashMap::from([("writer".to_string(), "parquet".to_string())]);
    let schema = Schema::new_with_metadata(fields, metadata);
    RecordBatch::try_new(Arc::new(schema), columns).unwrap()
  }

  #[tokio::test]
  async fn test_a_drifted_batch_reads_back_in_the_table_schema() {
    use arrow_array::{Int32Array, Int64Array, StringArray};

    let names = || Arc::new(StringArray::from(vec!["a", "b"]));
    let ids = || Arc::new(Int64Array::from(vec![1, 2]));
    let metadata = std::collections::HashMap::from([("unit".to_string(), "none".to_string())]);
    let batches = [
      // Extra metadata, and a non-null column reported as nullable.
      drifted(
        vec![
          Field::new("id", DataType::Int64, true).with_metadata(metadata),
          Field::new("name", DataType::Utf8, true),
        ],
        vec![ids(), names()],
      ),
      // Another order.
      drifted(
        vec![
          Field::new("name", DataType::Utf8, true),
          Field::new("id", DataType::Int64, false),
        ],
        vec![names(), ids()],
      ),
      // A type that widens without loss.
      drifted(
        vec![
          Field::new("id", DataType::Int32, false),
          Field::new("name", DataType::Utf8, true),
        ],
        vec![Arc::new(Int32Array::from(vec![1, 2])), names()],
      ),
    ];
    for batch in batches {
      let (rows, count) = scan_drifted(batch.clone()).await.unwrap();
      assert_eq!(count, 2, "{batch:?}");
      assert_eq!(rows.len(), 1, "{batch:?}");
      let expected: [arrow_array::ArrayRef; 2] = [ids(), names()];
      assert_eq!(rows[0].columns(), expected);
    }
  }

  #[tokio::test]
  async fn test_a_batch_that_does_not_fit_names_the_table_and_column() {
    use arrow_array::{Int64Array, StringArray};

    let names = || Arc::new(StringArray::from(vec!["a", "b"]));
    let null_id = drifted(
      vec![
        Field::new("id", DataType::Int64, true),
        Field::new("name", DataType::Utf8, true),
      ],
      vec![Arc::new(Int64Array::from(vec![Some(1), None])), names()],
    );
    let text_id = drifted(
      vec![
        Field::new("id", DataType::Utf8, false),
        Field::new("name", DataType::Utf8, true),
      ],
      vec![names(), names()],
    );
    for batch in [null_id, text_id] {
      let error = scan_drifted(batch).await.unwrap_err().to_string();
      assert!(error.contains("drift"), "{error}");
      assert!(error.contains("id"), "{error}");
      assert!(!error.contains("Mismatch between schema"), "{error}");
    }
  }

  /// The next query on a table SQL created reads the schema the store has by then.
  #[tokio::test]
  async fn test_a_schema_the_store_changes_reaches_the_next_query() {
    let store: Arc<dyn Store> = Arc::new(MemoryStore::new());
    let engine = crate::sql::SqlEngine::new(store.clone(), "sagitta", "public").await;
    let cmd = arrow_flight::sql::CommandStatementUpdate {
      query: "CREATE TABLE t AS SELECT 1 AS id".to_string(),
      transaction_id: None,
    };
    engine.execute_statement_update(&cmd).await.unwrap();

    let schema = Arc::new(Schema::new(vec![
      Field::new("note", DataType::Utf8, true),
      Field::new("id", DataType::Int64, false),
    ]));
    let path = DataPath::new(vec!["t".to_string()]);
    store.put(path, schema.clone(), vec![]).await.unwrap();
    let df = engine.session_ctx().sql("SELECT * FROM t").await.unwrap();
    assert_eq!(df.schema().fields(), schema.fields());
  }

  #[tokio::test]
  async fn test_provider_schema() {
    let store = create_test_store().await;
    let provider = StoreTableProvider::new(store, DataPath::from(vec!["test", "data"]))
      .await
      .unwrap();

    assert_eq!(provider.schema().fields().len(), 2);
    assert_eq!(provider.table_type(), TableType::Base);
  }

  #[tokio::test]
  async fn test_provider_scan() {
    let store = create_test_store().await;
    let provider = StoreTableProvider::new(store, DataPath::from(vec!["test", "data"]))
      .await
      .unwrap();

    let ctx = SessionContext::new();
    ctx.register_table("test_data", Arc::new(provider)).unwrap();

    let df = ctx.sql("SELECT * FROM test_data").await.unwrap();
    let batches = df.collect().await.unwrap();

    assert_eq!(batches.len(), 1);
    assert_eq!(batches[0].num_rows(), 10);
  }

  #[tokio::test]
  async fn test_provider_projection() {
    let store = create_test_store().await;
    let provider = StoreTableProvider::new(store, DataPath::from(vec!["test", "data"]))
      .await
      .unwrap();

    let ctx = SessionContext::new();
    ctx.register_table("test_data", Arc::new(provider)).unwrap();

    let df = ctx.sql("SELECT id FROM test_data").await.unwrap();
    let batches = df.collect().await.unwrap();

    assert_eq!(batches[0].num_columns(), 1);
  }

  #[tokio::test]
  async fn test_provider_filter() {
    let store = create_test_store().await;
    let provider = StoreTableProvider::new(store, DataPath::from(vec!["test", "data"]))
      .await
      .unwrap();

    let ctx = SessionContext::new();
    ctx.register_table("test_data", Arc::new(provider)).unwrap();

    let df = ctx
      .sql("SELECT * FROM test_data WHERE id > 5")
      .await
      .unwrap();
    let batches = df.collect().await.unwrap();

    let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(total_rows, 4); // id 6, 7, 8, 9
  }

  #[tokio::test]
  async fn test_provider_advertises_inexact_filter_pushdown() {
    use datafusion::logical_expr::TableProviderFilterPushDown;
    use datafusion::prelude::{col, lit};

    let store = create_test_store().await;
    let provider = StoreTableProvider::new(store, DataPath::from(vec!["test", "data"]))
      .await
      .unwrap();

    let a = col("id").gt(lit(5_i64));
    let b = col("value").lt(lit(900_i64));
    let support = provider.supports_filters_pushdown(&[&a, &b]).unwrap();

    // Inexact pushdown forwards the predicates to the store while DataFusion
    // re-applies them, so correctness never depends on backend pruning.
    assert_eq!(
      support,
      vec![
        TableProviderFilterPushDown::Inexact,
        TableProviderFilterPushDown::Inexact
      ]
    );
  }

  #[tokio::test]
  async fn test_provider_aggregate() {
    let store = create_test_store().await;
    let provider = StoreTableProvider::new(store, DataPath::from(vec!["test", "data"]))
      .await
      .unwrap();

    let ctx = SessionContext::new();
    ctx.register_table("test_data", Arc::new(provider)).unwrap();

    let df = ctx
      .sql("SELECT COUNT(*), SUM(value) FROM test_data")
      .await
      .unwrap();
    let batches = df.collect().await.unwrap();

    assert_eq!(batches.len(), 1);
    assert_eq!(batches[0].num_rows(), 1);
  }

  /// A store over [`MemoryStore`] that streams lazily and counts the batches
  /// pulled from it, the `scan_stream` calls, and the projections asked for.
  /// With `statistics`, it reports them when no filter is pushed and
  /// `filtered_statistics` otherwise, recording the filter count of each
  /// request. With `exact`, it reports every filter `Exact` and applies them
  /// all. It records the limit of each scan.
  struct CountingStore {
    inner: MemoryStore,
    exact: bool,
    wrong_length: std::sync::atomic::AtomicBool,
    limits: StdMutex<Vec<Option<usize>>>,
    pulled: Arc<AtomicUsize>,
    opened: AtomicUsize,
    projections: StdMutex<Vec<Option<Vec<usize>>>>,
    statistics: Option<Statistics>,
    filtered_statistics: Option<Statistics>,
    statistics_filters: StdMutex<Vec<usize>>,
  }

  #[async_trait]
  impl Store for CountingStore {
    fn filter_pushdown(
      &self,
      _path: &DataPath,
      filters: &[&Expr],
    ) -> Vec<TableProviderFilterPushDown> {
      if self.wrong_length.load(Ordering::SeqCst) {
        return vec![];
      }
      let support = if self.exact {
        TableProviderFilterPushDown::Exact
      } else {
        TableProviderFilterPushDown::Inexact
      };
      vec![support; filters.len()]
    }
    async fn scan_statistics(
      &self,
      path: &DataPath,
      filters: &[Expr],
    ) -> crate::Result<Option<Statistics>> {
      let Some(statistics) = &self.statistics else {
        return Ok(None);
      };
      self.inner.get(path).await?;
      self.statistics_filters.lock().unwrap().push(filters.len());
      if filters.is_empty() {
        Ok(Some(statistics.clone()))
      } else {
        Ok(self.filtered_statistics.clone())
      }
    }
    async fn scan_stream(
      &self,
      path: &DataPath,
      req: &ScanRequest<'_>,
    ) -> crate::Result<SendableRecordBatchStream> {
      self.opened.fetch_add(1, Ordering::SeqCst);
      self
        .projections
        .lock()
        .unwrap()
        .push(req.projection.map(<[usize]>::to_vec));
      self.limits.lock().unwrap().push(req.limit);
      let batches = self.get_batches(path).await?;
      if self.exact {
        return crate::project_stream(filter_stream(batches, req.filters), req);
      }
      crate::project_stream(batches, req)
    }
    async fn get_batches(&self, path: &DataPath) -> crate::Result<SendableRecordBatchStream> {
      let batches = self.inner.get_batches(path).await?;
      let schema = batches.schema();
      let pulled = self.pulled.clone();
      let counted = batches.inspect_ok(move |_| {
        pulled.fetch_add(1, Ordering::SeqCst);
      });
      Ok(Box::pin(RecordBatchStreamAdapter::new(schema, counted)))
    }
    async fn list(&self, schema_filter: Option<&str>) -> crate::Result<Vec<crate::Dataset>> {
      self.inner.list(schema_filter).await
    }
    async fn get(&self, path: &DataPath) -> crate::Result<crate::Dataset> {
      self.inner.get(path).await
    }
    async fn get_schema(&self, path: &DataPath) -> crate::Result<SchemaRef> {
      self.inner.get_schema(path).await
    }
    async fn put(
      &self,
      path: DataPath,
      schema: SchemaRef,
      batches: Vec<RecordBatch>,
    ) -> crate::Result<()> {
      self.inner.put(path, schema, batches).await
    }
    async fn append_batches(
      &self,
      path: &DataPath,
      batches: Vec<RecordBatch>,
    ) -> crate::Result<()> {
      self.inner.append_batches(path, batches).await
    }
    async fn truncate(&self, path: &DataPath) -> crate::Result<()> {
      self.inner.truncate(path).await
    }
    async fn update_schema(&self, path: &DataPath, schema: SchemaRef) -> crate::Result<()> {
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

  /// Keep only the rows of `batches` that match every one of `filters`.
  fn filter_stream(
    batches: SendableRecordBatchStream,
    filters: &[Expr],
  ) -> SendableRecordBatchStream {
    let schema = batches.schema();
    let predicate = datafusion::logical_expr::utils::conjunction(filters.to_vec()).unwrap();
    let df_schema = datafusion::common::DFSchema::try_from(schema.clone()).unwrap();
    let predicate = SessionContext::new()
      .create_physical_expr(predicate, &df_schema)
      .unwrap();
    let filtered = batches.map_ok(move |batch| {
      let mask = predicate
        .evaluate(&batch)
        .unwrap()
        .into_array(batch.num_rows())
        .unwrap();
      let mask = datafusion::common::cast::as_boolean_array(&mask).unwrap();
      datafusion::arrow::compute::filter_record_batch(&batch, mask).unwrap()
    });
    Box::pin(RecordBatchStreamAdapter::new(schema, filtered))
  }

  /// A context over a counting store holding four batches of three rows.
  async fn counting_context() -> (SessionContext, Arc<CountingStore>) {
    counting_context_with(None, None).await
  }

  /// [`counting_context`] over a store that reports `statistics`, and
  /// `filtered_statistics` for a filtered scan.
  async fn counting_context_with(
    statistics: Option<Statistics>,
    filtered_statistics: Option<Statistics>,
  ) -> (SessionContext, Arc<CountingStore>) {
    counting_context_over(statistics, filtered_statistics, false).await
  }

  /// [`counting_context_with`] over a store that, with `exact`, applies every
  /// filter exactly.
  async fn counting_context_over(
    statistics: Option<Statistics>,
    filtered_statistics: Option<Statistics>,
    exact: bool,
  ) -> (SessionContext, Arc<CountingStore>) {
    let schema = Arc::new(Schema::new(vec![
      Field::new("id", DataType::Int64, false),
      Field::new("value", DataType::Int64, false),
    ]));
    let batches = (0..4_i64)
      .map(|i| {
        RecordBatch::try_new(
          schema.clone(),
          vec![
            Arc::new(arrow_array::Int64Array::from(vec![
              i * 3,
              i * 3 + 1,
              i * 3 + 2,
            ])),
            Arc::new(arrow_array::Int64Array::from(vec![i, i, i])),
          ],
        )
        .unwrap()
      })
      .collect();
    let store = Arc::new(CountingStore {
      inner: MemoryStore::new(),
      exact,
      wrong_length: std::sync::atomic::AtomicBool::new(false),
      limits: StdMutex::default(),
      pulled: Arc::default(),
      opened: AtomicUsize::new(0),
      projections: StdMutex::default(),
      statistics,
      filtered_statistics,
      statistics_filters: StdMutex::default(),
    });
    let path = DataPath::from(vec!["test", "data"]);
    store.put(path.clone(), schema, batches).await.unwrap();
    let provider = StoreTableProvider::new(store.clone(), path).await.unwrap();
    let ctx = SessionContext::new();
    ctx.register_table("test_data", Arc::new(provider)).unwrap();
    (ctx, store)
  }

  #[tokio::test]
  async fn test_planning_and_explain_read_nothing() {
    let (ctx, store) = counting_context().await;
    let df = ctx
      .sql("SELECT * FROM test_data WHERE id > 2")
      .await
      .unwrap();
    df.create_physical_plan().await.unwrap();
    ctx
      .sql("EXPLAIN SELECT * FROM test_data")
      .await
      .unwrap()
      .collect()
      .await
      .unwrap();
    assert_eq!(store.opened.load(Ordering::SeqCst), 0);
    assert_eq!(store.pulled.load(Ordering::SeqCst), 0);
  }

  #[tokio::test]
  async fn test_limit_pulls_one_batch() {
    let (ctx, store) = counting_context().await;
    let batches = ctx
      .sql("SELECT * FROM test_data LIMIT 1")
      .await
      .unwrap()
      .collect()
      .await
      .unwrap();
    assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
    assert_eq!(store.pulled.load(Ordering::SeqCst), 1);
  }

  #[tokio::test]
  async fn test_count_star_asks_for_row_counts_only() {
    let (ctx, store) = counting_context().await;
    let batches = ctx
      .sql("SELECT COUNT(*) FROM test_data")
      .await
      .unwrap()
      .collect()
      .await
      .unwrap();
    let count = batches[0]
      .column(0)
      .as_any()
      .downcast_ref::<arrow_array::Int64Array>()
      .unwrap()
      .value(0);
    assert_eq!(count, 12);
    assert_eq!(*store.projections.lock().unwrap(), vec![Some(vec![])]);
  }

  #[tokio::test]
  async fn test_projection_reaches_the_store() {
    let (ctx, store) = counting_context().await;
    let batches = ctx
      .sql("SELECT value FROM test_data WHERE id >= 6")
      .await
      .unwrap()
      .collect()
      .await
      .unwrap();
    assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 6);
    let projections = store.projections.lock().unwrap();
    assert_eq!(projections.len(), 1);
    let projection = projections[0].clone().unwrap();
    assert!(projection.contains(&0) && projection.contains(&1));
  }

  #[tokio::test]
  async fn test_scan_error_surfaces_at_execution() {
    let (ctx, store) = counting_context().await;
    store
      .remove(&DataPath::from(vec!["test", "data"]))
      .await
      .unwrap();
    let df = ctx.sql("SELECT * FROM test_data").await.unwrap();
    let err = df.collect().await.unwrap_err();
    assert!(err.to_string().contains("test"), "{err}");
  }

  #[tokio::test]
  async fn test_store_scan_debug_names_the_path() {
    let store: Arc<dyn Store> = Arc::new(MemoryStore::new());
    let scan = StoreScan {
      store,
      path: DataPath::from(vec!["test", "data"]),
      schema: Arc::new(Schema::empty()),
      projection: None,
      filters: vec![],
      limit: Some(1),
    };
    assert!(format!("{scan:?}").contains("StoreScan"));
  }

  /// Statistics for the counting store's rows: `id` runs 0 to 11 and `value`
  /// 0 to 3, marked `precision`.
  fn counting_statistics(precision: fn(usize) -> Precision<usize>) -> Statistics {
    let column = |min: i64, max: i64| {
      let value = |v: i64| match precision(0) {
        Precision::Exact(_) => Precision::Exact(ScalarValue::Int64(Some(v))),
        _ => Precision::Inexact(ScalarValue::Int64(Some(v))),
      };
      ColumnStatistics::new_unknown()
        .with_null_count(precision(0))
        .with_min_value(value(min))
        .with_max_value(value(max))
    };
    let mut statistics = Statistics::new_unknown(&Schema::empty()).with_num_rows(precision(12));
    statistics.column_statistics = vec![column(0, 11), column(0, 3)];
    statistics
  }

  /// The single row of `sql`'s result, as `i64`s.
  async fn one_row(ctx: &SessionContext, sql: &str) -> Vec<i64> {
    let batches = ctx.sql(sql).await.unwrap().collect().await.unwrap();
    assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
    let batch = batches.iter().find(|b| b.num_rows() == 1).unwrap();
    batch
      .columns()
      .iter()
      .map(|c| {
        c.as_any()
          .downcast_ref::<arrow_array::Int64Array>()
          .unwrap()
          .value(0)
      })
      .collect()
  }

  #[tokio::test]
  async fn test_exact_statistics_answer_count_and_max_without_a_scan() {
    let (ctx, store) =
      counting_context_with(Some(counting_statistics(Precision::Exact)), None).await;
    assert_eq!(
      one_row(&ctx, "SELECT COUNT(*) FROM test_data").await,
      vec![12]
    );
    assert_eq!(
      one_row(&ctx, "SELECT MAX(id) FROM test_data").await,
      vec![11]
    );
    assert_eq!(
      one_row(
        &ctx,
        "SELECT COUNT(*), MIN(value), MAX(value) FROM test_data"
      )
      .await,
      vec![12, 0, 3]
    );
    assert_eq!(store.opened.load(Ordering::SeqCst), 0);
    assert_eq!(store.pulled.load(Ordering::SeqCst), 0);
  }

  #[tokio::test]
  async fn test_inexact_statistics_still_scan() {
    let mut statistics = counting_statistics(Precision::Inexact);
    statistics.num_rows = Precision::Inexact(99);
    statistics.column_statistics[0].max_value = Precision::Inexact(ScalarValue::Int64(Some(500)));
    let (ctx, store) = counting_context_with(Some(statistics), None).await;
    assert_eq!(
      one_row(&ctx, "SELECT COUNT(*), MAX(id) FROM test_data").await,
      vec![12, 11]
    );
    assert_eq!(store.opened.load(Ordering::SeqCst), 1);
  }

  #[tokio::test]
  async fn test_exact_filtered_statistics_reach_the_store_and_count_right() {
    // Exact for `id > 5`: as if only files wholly inside the filter survive.
    let mut filtered = counting_statistics(Precision::Exact);
    filtered.num_rows = Precision::Exact(6);
    filtered.column_statistics[0].min_value = Precision::Exact(ScalarValue::Int64(Some(6)));
    filtered.column_statistics[1].min_value = Precision::Exact(ScalarValue::Int64(Some(2)));
    let (ctx, store) =
      counting_context_with(Some(counting_statistics(Precision::Exact)), Some(filtered)).await;
    assert_eq!(
      one_row(&ctx, "SELECT COUNT(*) FROM test_data WHERE id > 5").await,
      vec![6]
    );
    assert_eq!(*store.statistics_filters.lock().unwrap(), vec![1]);
  }

  #[tokio::test]
  async fn test_statistics_scan_returns_rows_and_shows_in_explain() {
    let (ctx, store) =
      counting_context_with(Some(counting_statistics(Precision::Exact)), None).await;
    assert_eq!(
      one_row(&ctx, "SELECT SUM(value) FROM test_data").await,
      vec![18]
    );
    assert_eq!(store.opened.load(Ordering::SeqCst), 1);
    let batches = ctx
      .sql("EXPLAIN SELECT id FROM test_data")
      .await
      .unwrap()
      .collect()
      .await
      .unwrap();
    let plan = datafusion::arrow::util::pretty::pretty_format_batches(&batches)
      .unwrap()
      .to_string();
    assert!(plan.contains("store_statistics=true"), "{plan}");
  }

  #[tokio::test]
  async fn test_statistics_error_plans_without_statistics() {
    let (ctx, store) =
      counting_context_with(Some(counting_statistics(Precision::Exact)), None).await;
    store
      .remove(&DataPath::from(vec!["test", "data"]))
      .await
      .unwrap();
    let df = ctx.sql("SELECT id FROM test_data").await.unwrap();
    let plan = df.clone().create_physical_plan().await.unwrap();
    let shown = datafusion::physical_plan::displayable(plan.as_ref())
      .indent(true)
      .to_string();
    assert!(!shown.contains("store_statistics"), "{shown}");
    let err = df.collect().await.unwrap_err();
    assert!(err.to_string().contains("test"), "{err}");
  }

  #[tokio::test]
  async fn test_limit_reaches_the_scan_with_statistics() {
    let (ctx, store) =
      counting_context_with(Some(counting_statistics(Precision::Exact)), None).await;
    let df = ctx.sql("SELECT * FROM test_data LIMIT 1").await.unwrap();
    let plan = df.clone().create_physical_plan().await.unwrap();
    let shown = datafusion::physical_plan::displayable(plan.as_ref())
      .indent(true)
      .to_string();
    assert!(shown.contains("fetch=1"), "{shown}");
    assert!(shown.contains("store_statistics=true"), "{shown}");
    let batches = df.collect().await.unwrap();
    assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
    assert_eq!(store.pulled.load(Ordering::SeqCst), 1);
  }

  /// Ids of the first column of `batches`, in order.
  fn ids(batches: &[RecordBatch]) -> Vec<i64> {
    batches
      .iter()
      .flat_map(|b| {
        let ids = b
          .column(0)
          .as_any()
          .downcast_ref::<arrow_array::Int64Array>()
          .unwrap();
        ids.values().to_vec()
      })
      .collect()
  }

  #[tokio::test]
  async fn test_exact_filter_drops_the_filter_and_passes_the_limit() {
    let (ctx, store) = counting_context_over(None, None, true).await;
    let df = ctx
      .sql("SELECT id FROM test_data WHERE id >= 4 LIMIT 2")
      .await
      .unwrap();
    let plan = df.clone().create_physical_plan().await.unwrap();
    let shown = datafusion::physical_plan::displayable(plan.as_ref())
      .indent(true)
      .to_string();
    assert!(!shown.contains("FilterExec"), "{shown}");
    let batches = df.collect().await.unwrap();
    let ids = ids(&batches);
    assert_eq!(ids.len(), 2, "{ids:?}");
    assert!(ids.iter().all(|id| *id >= 4), "{ids:?}");
    assert_eq!(*store.limits.lock().unwrap(), vec![Some(2)]);
  }

  #[tokio::test]
  async fn test_exact_filter_on_an_unprojected_column() {
    let (ctx, store) = counting_context_over(None, None, true).await;
    let batches = ctx
      .sql("SELECT id FROM test_data WHERE value >= 2 LIMIT 2")
      .await
      .unwrap()
      .collect()
      .await
      .unwrap();
    let selected = ids(&batches);
    assert_eq!(selected.len(), 2, "{selected:?}");
    assert!(selected.iter().all(|id| *id >= 6), "{selected:?}");
    assert_eq!(store.projections.lock().unwrap()[0], Some(vec![0]));
    assert_eq!(*store.limits.lock().unwrap(), vec![Some(2)]);

    let batches = ctx
      .sql("SELECT COUNT(*) FROM test_data WHERE value >= 2")
      .await
      .unwrap()
      .collect()
      .await
      .unwrap();
    assert_eq!(ids(&batches), vec![6]);
  }

  #[tokio::test]
  async fn test_filter_pushdown_of_the_wrong_length_fails() {
    let (_ctx, store) = counting_context().await;
    store.wrong_length.store(true, Ordering::SeqCst);
    let provider = StoreTableProvider::new(store, DataPath::from(vec!["test", "data"]))
      .await
      .unwrap();
    let filter = datafusion::prelude::col("id").gt(datafusion::prelude::lit(1_i64));
    let err = provider.supports_filters_pushdown(&[&filter]).unwrap_err();
    assert!(err.to_string().contains("Store::filter_pushdown"), "{err}");
  }

  #[tokio::test]
  async fn test_inexact_filter_keeps_the_filter_and_withholds_the_limit() {
    let (ctx, store) = counting_context().await;
    let df = ctx
      .sql("SELECT id FROM test_data WHERE id >= 4 LIMIT 2")
      .await
      .unwrap();
    let plan = df.clone().create_physical_plan().await.unwrap();
    let shown = datafusion::physical_plan::displayable(plan.as_ref())
      .indent(true)
      .to_string();
    assert!(shown.contains("FilterExec"), "{shown}");
    let batches = df.collect().await.unwrap();
    let ids = ids(&batches);
    assert_eq!(ids.len(), 2, "{ids:?}");
    assert!(ids.iter().all(|id| *id >= 4), "{ids:?}");
    assert_eq!(*store.limits.lock().unwrap(), vec![None]);
  }

  fn two_column_schema() -> Schema {
    Schema::new(vec![
      Field::new("id", DataType::Int64, false),
      Field::new("value", DataType::Int64, false),
    ])
  }

  #[test]
  fn test_fit_statistics_projects_and_drops_misfits() {
    let schema = two_column_schema();
    let fitted = fit_statistics(counting_statistics(Precision::Exact), &schema, Some(&[1]));
    assert_eq!(fitted.num_rows, Precision::Exact(12));
    assert_eq!(fitted.column_statistics.len(), 1);
    assert_eq!(
      fitted.column_statistics[0].max_value,
      Precision::Exact(ScalarValue::Int64(Some(3)))
    );

    // Column statistics that do not match the schema are dropped.
    let mismatched = Statistics::new_unknown(&Schema::empty()).with_num_rows(Precision::Exact(12));
    let fitted = fit_statistics(mismatched, &schema, None);
    assert_eq!(fitted.num_rows, Precision::Exact(12));
    assert_eq!(fitted.column_statistics.len(), 2);
    assert_eq!(fitted.column_statistics[0].max_value, Precision::Absent);
  }

  #[test]
  fn test_fit_statistics_drops_a_min_or_max_of_the_wrong_type() {
    let mut statistics = counting_statistics(Precision::Exact);
    statistics.column_statistics[0].min_value =
      Precision::Exact(ScalarValue::Utf8(Some("0".to_string())));
    statistics.column_statistics[1].max_value = Precision::Exact(ScalarValue::Int32(Some(3)));
    let fitted = fit_statistics(statistics, &two_column_schema(), None);
    assert_eq!(fitted.column_statistics[0].min_value, Precision::Absent);
    assert_eq!(
      fitted.column_statistics[0].max_value,
      Precision::Exact(ScalarValue::Int64(Some(11)))
    );
    assert_eq!(
      fitted.column_statistics[1].min_value,
      Precision::Exact(ScalarValue::Int64(Some(0)))
    );
    assert_eq!(fitted.column_statistics[1].max_value, Precision::Absent);
  }

  /// A [`StatisticsExec`] over a two-column store scan with `limit`.
  fn statistics_exec(limit: Option<usize>) -> Arc<StatisticsExec> {
    let schema = Arc::new(two_column_schema());
    let scan = StoreScan {
      store: Arc::new(MemoryStore::new()),
      path: DataPath::from(vec!["test", "data"]),
      schema: schema.clone(),
      projection: None,
      filters: vec![],
      limit,
    };
    let inner = Arc::new(
      StreamingTableExec::try_new(schema, vec![Arc::new(scan)], None, [], false, limit).unwrap(),
    );
    Arc::new(StatisticsExec {
      inner,
      statistics: Arc::new(counting_statistics(Precision::Exact)),
    })
  }

  #[test]
  fn test_statistics_exec_with_fetch_keeps_statistics() {
    let exec = statistics_exec(None);
    let stats = exec
      .statistics_from_inputs(&[], &StatisticsArgs::new())
      .unwrap();
    assert_eq!(stats.num_rows, Precision::Exact(12));
    let fetched = exec.with_fetch(Some(2)).unwrap();
    assert_eq!(fetched.name(), "StatisticsExec");
    assert_eq!(fetched.fetch(), Some(2));
    let stats = fetched
      .statistics_from_inputs(&[], &StatisticsArgs::new())
      .unwrap();
    assert_eq!(stats.num_rows, Precision::Exact(2));
  }

  #[test]
  fn test_statistics_exec_swaps_with_a_column_projection() {
    let exec = statistics_exec(None);
    let input: Arc<dyn ExecutionPlan> = exec.clone();
    let value: Arc<dyn PhysicalExpr> = Arc::new(Column::new("value", 1));
    let projection =
      ProjectionExec::try_new(vec![(value, "value".to_string())], input.clone()).unwrap();
    let swapped = exec
      .try_swapping_with_projection(&projection)
      .unwrap()
      .unwrap();
    assert_eq!(swapped.name(), "StatisticsExec");
    assert_eq!(swapped.schema().field(0).name(), "value");
    let stats = swapped
      .statistics_from_inputs(&[], &StatisticsArgs::new())
      .unwrap();
    assert_eq!(stats.column_statistics.len(), 1);
    assert_eq!(
      stats.column_statistics[0].max_value,
      Precision::Exact(ScalarValue::Int64(Some(3)))
    );

    // A computed column cannot move below the scan.
    let one = datafusion::physical_plan::expressions::lit(ScalarValue::Int64(Some(1)));
    let projection = ProjectionExec::try_new(vec![(one, "one".to_string())], input).unwrap();
    assert!(
      exec
        .try_swapping_with_projection(&projection)
        .unwrap()
        .is_none()
    );
  }

  #[tokio::test]
  async fn test_statistics_exec_delegates_to_its_scan() {
    let exec = statistics_exec(Some(3));
    assert_eq!(exec.name(), "StatisticsExec");
    assert_eq!(exec.fetch(), Some(3));
    assert!(exec.children().is_empty());
    assert!(exec.metrics().is_some());
    let mut visited = 0;
    exec
      .apply_expressions(&mut |_: &Arc<dyn PhysicalExpr>| {
        visited += 1;
        Ok(TreeNodeRecursion::Continue)
      })
      .unwrap();
    assert_eq!(visited, 0);
    #[allow(deprecated)]
    let same = exec.clone().with_new_children(vec![]).unwrap();
    assert_eq!(same.name(), "StatisticsExec");
    #[allow(deprecated)]
    let refused = exec.clone().with_new_children(vec![same]);
    assert!(refused.is_err());
  }

  #[tokio::test]
  async fn test_provider_not_found() {
    let store = Arc::new(MemoryStore::new());
    let result = StoreTableProvider::new(store, DataPath::from(vec!["nonexistent"])).await;
    assert!(result.is_err());
  }
}
