//! Test-only [`Store`] that suspends around every call, as one that does I/O would.

use crate::{DataPath, Dataset, DatasetVersion, MemoryStore, Result, Store};
use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use async_trait::async_trait;
use datafusion::execution::SendableRecordBatchStream;
use datafusion::logical_expr::Expr;
use tokio::task::yield_now;

/// A [`MemoryStore`] whose every method yields before it runs and again before it answers, so a
/// caller dropped between two store calls stops there. [`MemoryStore`] alone answers on the first
/// poll, which leaves such a caller nowhere to stop.
#[derive(Default)]
pub(crate) struct YieldingStore {
  pub(crate) inner: MemoryStore,
}

/// `call`, with a yield on each side of it.
async fn yielding<T>(call: impl Future<Output = T>) -> T {
  yield_now().await;
  let result = call.await;
  yield_now().await;
  result
}

#[async_trait]
impl Store for YieldingStore {
  async fn list(&self, schema_filter: Option<&str>) -> Result<Vec<Dataset>> {
    yielding(self.inner.list(schema_filter)).await
  }
  async fn get(&self, path: &DataPath) -> Result<Dataset> {
    yielding(self.inner.get(path)).await
  }
  async fn get_schema(&self, path: &DataPath) -> Result<SchemaRef> {
    yielding(self.inner.get_schema(path)).await
  }
  async fn get_batches(&self, path: &DataPath) -> Result<SendableRecordBatchStream> {
    yielding(self.inner.get_batches(path)).await
  }
  async fn put(&self, path: DataPath, schema: SchemaRef, batches: Vec<RecordBatch>) -> Result<()> {
    yielding(self.inner.put(path, schema, batches)).await
  }
  async fn version(&self, path: &DataPath) -> Result<Option<DatasetVersion>> {
    yielding(self.inner.version(path)).await
  }
  async fn put_if_version(
    &self,
    path: DataPath,
    expected: &DatasetVersion,
    schema: SchemaRef,
    batches: Vec<RecordBatch>,
  ) -> Result<()> {
    yielding(self.inner.put_if_version(path, expected, schema, batches)).await
  }
  async fn delete_where(&self, path: &DataPath, predicate: &Expr) -> Result<Option<u64>> {
    yielding(self.inner.delete_where(path, predicate)).await
  }
  async fn update_where(
    &self,
    path: &DataPath,
    assignments: &[(String, Expr)],
    predicate: Option<&Expr>,
  ) -> Result<Option<u64>> {
    yielding(self.inner.update_where(path, assignments, predicate)).await
  }
  async fn create_if_absent(
    &self,
    path: DataPath,
    schema: SchemaRef,
    batches: Vec<RecordBatch>,
  ) -> Result<bool> {
    yielding(self.inner.create_if_absent(path, schema, batches)).await
  }
  async fn append_batches(&self, path: &DataPath, batches: Vec<RecordBatch>) -> Result<()> {
    yielding(self.inner.append_batches(path, batches)).await
  }
  async fn truncate(&self, path: &DataPath) -> Result<()> {
    yielding(self.inner.truncate(path)).await
  }
  async fn update_schema(&self, path: &DataPath, schema: SchemaRef) -> Result<()> {
    yielding(self.inner.update_schema(path, schema)).await
  }
  async fn contains(&self, path: &DataPath) -> Result<bool> {
    yielding(self.inner.contains(path)).await
  }
  async fn remove(&self, path: &DataPath) -> Result<()> {
    yielding(self.inner.remove(path)).await
  }
  async fn copy(&self, src: &DataPath, dst: DataPath) -> Result<()> {
    yielding(self.inner.copy(src, dst)).await
  }
  async fn rename(&self, src: &DataPath, dst: DataPath) -> Result<()> {
    yielding(self.inner.rename(src, dst)).await
  }
  async fn create_schema(&self, name: &str) -> Result<()> {
    yielding(self.inner.create_schema(name)).await
  }
  async fn schema_exists(&self, name: &str) -> Result<bool> {
    yielding(self.inner.schema_exists(name)).await
  }
  async fn drop_schema(&self, name: &str) -> Result<bool> {
    yielding(self.inner.drop_schema(name)).await
  }
  async fn list_schemas(&self) -> Result<Vec<String>> {
    yielding(self.inner.list_schemas()).await
  }
}
