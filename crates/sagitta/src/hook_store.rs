//! Test-only [`Store`] whose methods can be made to fail or stream chosen batches.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use crate::{DataPath, Dataset, DatasetVersion, Error, MemoryStore, Result, Store};
use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use async_trait::async_trait;
use datafusion::execution::SendableRecordBatchStream;
use datafusion::logical_expr::Expr;
use tokio::sync::Notify;

type Failure = Box<dyn Fn() -> Error + Send + Sync>;
type BatchStream = Box<dyn Fn() -> SendableRecordBatchStream + Send + Sync>;

/// Holds one call of a method: it says when the call arrives, then waits to let it on.
#[derive(Default)]
pub(crate) struct Gate {
  pub(crate) entered: Notify,
  pub(crate) release: Notify,
}

/// A [`MemoryStore`] that fails the methods named in [`Self::fail`] and streams what
/// [`Self::stream_batches`] returns from `get_batches`.
#[derive(Default)]
pub(crate) struct HookStore {
  pub(crate) inner: MemoryStore,
  failures: Mutex<HashMap<&'static str, (usize, Failure)>>,
  batches: Mutex<Option<BatchStream>>,
  hidden: AtomicBool,
  uncounted: AtomicBool,
  in_place: AtomicBool,
  gates: Mutex<HashMap<&'static str, Arc<Gate>>>,
}

impl HookStore {
  /// Fail every later call of `method` with `error`, until [`Self::restore`].
  pub(crate) fn fail(
    &self,
    method: &'static str,
    error: impl Fn() -> Error + Send + Sync + 'static,
  ) {
    self.fail_times(method, usize::MAX, error);
  }

  /// Fail the next `times` calls of `method` with `error`.
  pub(crate) fn fail_times(
    &self,
    method: &'static str,
    times: usize,
    error: impl Fn() -> Error + Send + Sync + 'static,
  ) {
    let mut failures = self.failures.lock().unwrap();
    failures.insert(method, (times, Box::new(error)));
  }

  /// Stop every failure.
  pub(crate) fn restore(&self) {
    self.failures.lock().unwrap().clear();
  }

  /// Stream what `batches` returns from every later `get_batches` call.
  pub(crate) fn stream_batches(
    &self,
    batches: impl Fn() -> SendableRecordBatchStream + Send + Sync + 'static,
  ) {
    *self.batches.lock().unwrap() = Some(Box::new(batches));
  }

  /// Answer every later `contains` with `false`, as if each dataset were created just after it.
  pub(crate) fn hide_until_create(&self) {
    self.hidden.store(true, Ordering::Relaxed);
  }

  /// Report every later dataset's totals as unknown.
  pub(crate) fn forget_totals(&self) {
    self.uncounted.store(true, Ordering::Relaxed);
  }

  /// Apply `delete_where` and `update_where` from now on, rather than leave the engine to rewrite
  /// the table.
  pub(crate) fn write_rows_in_place(&self) {
    self.in_place.store(true, Ordering::Relaxed);
  }

  fn reported(&self, mut dataset: Dataset) -> Dataset {
    if self.uncounted.load(Ordering::Relaxed) {
      dataset.total_records = None;
      dataset.total_bytes = None;
    }
    dataset
  }

  /// Hold the next call of `method` at the gate returned.
  pub(crate) fn gate(&self, method: &'static str) -> Arc<Gate> {
    let gate = Arc::new(Gate::default());
    self.gates.lock().unwrap().insert(method, gate.clone());
    gate
  }

  async fn pass(&self, method: &'static str) {
    let gate = self.gates.lock().unwrap().remove(method);
    if let Some(gate) = gate {
      gate.entered.notify_one();
      gate.release.notified().await;
    }
  }

  fn check(&self, method: &'static str) -> Result<()> {
    let mut failures = self.failures.lock().unwrap();
    match failures.get_mut(method) {
      Some((times, error)) if *times > 0 => {
        *times -= 1;
        Err(error())
      }
      _ => Ok(()),
    }
  }
}

#[async_trait]
impl Store for HookStore {
  async fn list(&self, schema_filter: Option<&str>) -> Result<Vec<Dataset>> {
    self.check("list")?;
    let datasets = self.inner.list(schema_filter).await?;
    Ok(datasets.into_iter().map(|d| self.reported(d)).collect())
  }
  async fn get(&self, path: &DataPath) -> Result<Dataset> {
    self.check("get")?;
    self.pass("get").await;
    self.inner.get(path).await.map(|d| self.reported(d))
  }
  async fn get_schema(&self, path: &DataPath) -> Result<SchemaRef> {
    self.check("get_schema")?;
    self.inner.get_schema(path).await
  }
  async fn get_batches(&self, path: &DataPath) -> Result<SendableRecordBatchStream> {
    self.check("get_batches")?;
    if let Some(batches) = self.batches.lock().unwrap().as_ref() {
      return Ok(batches());
    }
    self.inner.get_batches(path).await
  }
  async fn put(&self, path: DataPath, schema: SchemaRef, batches: Vec<RecordBatch>) -> Result<()> {
    self.check("put")?;
    self.pass("put").await;
    self.inner.put(path, schema, batches).await
  }
  async fn version(&self, path: &DataPath) -> Result<Option<DatasetVersion>> {
    self.check("version")?;
    self.pass("version").await;
    self.inner.version(path).await
  }
  async fn delete_where(&self, path: &DataPath, predicate: &Expr) -> Result<Option<u64>> {
    if !self.in_place.load(Ordering::Relaxed) {
      return Ok(None);
    }
    self.inner.delete_where(path, predicate).await
  }
  async fn update_where(
    &self,
    path: &DataPath,
    assignments: &[(String, Expr)],
    predicate: Option<&Expr>,
  ) -> Result<Option<u64>> {
    if !self.in_place.load(Ordering::Relaxed) {
      return Ok(None);
    }
    self.inner.update_where(path, assignments, predicate).await
  }
  async fn put_if_version(
    &self,
    path: DataPath,
    expected: &DatasetVersion,
    schema: SchemaRef,
    batches: Vec<RecordBatch>,
  ) -> Result<()> {
    self.check("put")?;
    self.pass("put").await;
    self
      .inner
      .put_if_version(path, expected, schema, batches)
      .await
  }
  async fn create_if_absent(
    &self,
    path: DataPath,
    schema: SchemaRef,
    batches: Vec<RecordBatch>,
  ) -> Result<bool> {
    self.check("put")?;
    self.pass("put").await;
    self.inner.create_if_absent(path, schema, batches).await
  }
  async fn append_batches(&self, path: &DataPath, batches: Vec<RecordBatch>) -> Result<()> {
    self.check("append_batches")?;
    self.inner.append_batches(path, batches).await
  }
  async fn truncate(&self, path: &DataPath) -> Result<()> {
    self.check("truncate")?;
    self.inner.truncate(path).await
  }
  async fn update_schema(&self, path: &DataPath, schema: SchemaRef) -> Result<()> {
    self.check("update_schema")?;
    self.inner.update_schema(path, schema).await
  }
  async fn contains(&self, path: &DataPath) -> Result<bool> {
    self.check("contains")?;
    if self.hidden.load(Ordering::Relaxed) {
      return Ok(false);
    }
    self.inner.contains(path).await
  }
  async fn remove(&self, path: &DataPath) -> Result<()> {
    self.check("remove")?;
    self.inner.remove(path).await
  }
  async fn copy(&self, src: &DataPath, dst: DataPath) -> Result<()> {
    self.inner.copy(src, dst).await
  }
  async fn rename(&self, src: &DataPath, dst: DataPath) -> Result<()> {
    self.inner.rename(src, dst).await
  }
  async fn create_schema(&self, name: &str) -> Result<()> {
    self.check("create_schema")?;
    self.inner.create_schema(name).await
  }
  async fn schema_exists(&self, name: &str) -> Result<bool> {
    self.check("schema_exists")?;
    self.inner.schema_exists(name).await
  }
  async fn drop_schema(&self, name: &str) -> Result<bool> {
    self.check("drop_schema")?;
    self.inner.drop_schema(name).await
  }
  async fn list_schemas(&self) -> Result<Vec<String>> {
    self.check("list_schemas")?;
    self.inner.list_schemas().await
  }
}
