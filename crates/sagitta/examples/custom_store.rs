//! Example: a `Store` of your own, served by sagitta.
//!
//! `Counters` is a read-only table sagitta computes as it is scanned. It refuses every write, so a
//! client gets `PERMISSION_DENIED` from `INSERT` and the rest.

use std::sync::Arc;

use async_trait::async_trait;
use sagitta::arrow_array::{Int64Array, RecordBatch};
use sagitta::arrow_schema::{DataType, Field, Schema, SchemaRef};
use sagitta::datafusion::execution::SendableRecordBatchStream;
use sagitta::datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use sagitta::{Config, DataPath, Dataset, Error, Result, Sagitta, Store};

/// Rows in each batch of the table.
const BATCH_ROWS: i64 = 1024;

/// The table `demo.counters`: the integers from zero to `rows`.
struct Counters {
  rows: i64,
}

impl Counters {
  fn path() -> DataPath {
    DataPath::new(vec!["demo".to_string(), "counters".to_string()])
  }

  fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![Field::new("n", DataType::Int64, false)]))
  }

  fn dataset(&self) -> Dataset {
    Dataset::new(Self::path(), Self::schema()).with_total_records(self.rows as u64)
  }

  fn check(path: &DataPath) -> Result<()> {
    if *path == Self::path() {
      Ok(())
    } else {
      Err(Error::NotFound(path.to_string()))
    }
  }

  fn refuse<T>() -> Result<T> {
    Err(Error::PermissionDenied(
      "this store is read-only".to_string(),
    ))
  }
}

#[async_trait]
impl Store for Counters {
  async fn list(&self, schema_filter: Option<&str>) -> Result<Vec<Dataset>> {
    match schema_filter {
      Some(schema) if schema != "demo" => Ok(vec![]),
      _ => Ok(vec![self.dataset()]),
    }
  }

  async fn get(&self, path: &DataPath) -> Result<Dataset> {
    Self::check(path)?;
    Ok(self.dataset())
  }

  async fn get_schema(&self, path: &DataPath) -> Result<SchemaRef> {
    Self::check(path)?;
    Ok(Self::schema())
  }

  // Each batch is built only when the engine asks for it, so a `LIMIT 1` builds one. A store that
  // can skip columns or rows overrides `scan_stream` too.
  async fn get_batches(&self, path: &DataPath) -> Result<SendableRecordBatchStream> {
    Self::check(path)?;
    let rows = self.rows;
    let starts = (0..rows).step_by(BATCH_ROWS as usize);
    let batches = starts.map(move |start| {
      let end = rows.min(start + BATCH_ROWS);
      let numbers = Arc::new(Int64Array::from_iter_values(start..end));
      Ok(RecordBatch::try_new(Counters::schema(), vec![numbers])?)
    });
    let stream = futures::stream::iter(batches);
    Ok(Box::pin(RecordBatchStreamAdapter::new(
      Self::schema(),
      stream,
    )))
  }

  async fn contains(&self, path: &DataPath) -> Result<bool> {
    Ok(*path == Self::path())
  }

  async fn list_schemas(&self) -> Result<Vec<String>> {
    Ok(vec!["demo".to_string()])
  }

  async fn schema_exists(&self, name: &str) -> Result<bool> {
    Ok(name == "demo")
  }

  async fn put(&self, _: DataPath, _: SchemaRef, _: Vec<RecordBatch>) -> Result<()> {
    Self::refuse()
  }

  async fn append_batches(&self, _: &DataPath, _: Vec<RecordBatch>) -> Result<()> {
    Self::refuse()
  }

  async fn truncate(&self, _: &DataPath) -> Result<()> {
    Self::refuse()
  }

  async fn update_schema(&self, _: &DataPath, _: SchemaRef) -> Result<()> {
    Self::refuse()
  }

  async fn remove(&self, _: &DataPath) -> Result<()> {
    Self::refuse()
  }

  async fn copy(&self, _: &DataPath, _: DataPath) -> Result<()> {
    Self::refuse()
  }

  async fn rename(&self, _: &DataPath, _: DataPath) -> Result<()> {
    Self::refuse()
  }

  async fn create_schema(&self, _: &str) -> Result<()> {
    Self::refuse()
  }

  async fn drop_schema(&self, _: &str) -> Result<bool> {
    Self::refuse()
  }
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
  let mut config = Config::default().with_listen_addr(([127, 0, 0, 1], 50051));
  // Signs in `admin` with the password in SAGITTA_TEST_ADMIN_PASSWORD. For local use only.
  config.enable_test_users = true;
  Sagitta::builder()
    .config(config)
    .store(Arc::new(Counters { rows: 10_000 }))
    .serve()
    .await
}

#[cfg(test)]
mod tests {
  use super::*;
  use futures::TryStreamExt;
  use sagitta::ScanRequest;

  #[tokio::test]
  async fn a_scan_reads_every_row_once() {
    let store = Counters { rows: 2_500 };
    let dataset = store.list(None).await.unwrap().remove(0);
    assert_eq!(dataset.total_records, Some(2_500));
    let request = ScanRequest::default();
    let stream = store.scan_stream(&dataset.path, &request).await.unwrap();
    let batches: Vec<RecordBatch> = stream.try_collect().await.unwrap();
    let sizes: Vec<usize> = batches.iter().map(RecordBatch::num_rows).collect();
    assert_eq!(sizes, [1024, 1024, 452]);
  }

  // Run with `--features testing`.
  #[cfg(feature = "testing")]
  #[tokio::test]
  async fn reads_keep_the_store_contract() {
    let store = Counters { rows: 5 };
    let numbers = Arc::new(Int64Array::from_iter_values(0..5));
    let rows = RecordBatch::try_new(Counters::schema(), vec![numbers]).unwrap();
    sagitta::testing::check_reads(&store, &Counters::path(), &[rows]).await;
  }

  #[tokio::test]
  async fn a_write_is_refused() {
    let store = Counters { rows: 1 };
    let refused = store.append_batches(&Counters::path(), vec![]).await;
    assert!(matches!(refused, Err(Error::PermissionDenied(_))));
    let missing = store.get(&DataPath::new(vec!["other".to_string()])).await;
    assert!(matches!(missing, Err(Error::NotFound(_))));
  }
}
