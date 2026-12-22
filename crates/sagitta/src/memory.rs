//! In-memory storage backend.

use std::collections::hash_map::Entry;
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, RwLock, RwLockReadGuard, RwLockWriteGuard};

use crate::{DataPath, Error, Result};
use arrow_array::builder::{
  BinaryBuilder, BooleanBuilder, Date32Builder, Float32Builder, Float64Builder, Int8Builder,
  Int16Builder, Int32Builder, Int64Builder, ListBuilder, StringBuilder,
  TimestampMicrosecondBuilder, UInt8Builder, UInt16Builder, UInt32Builder, UInt64Builder,
};
use arrow_array::{Array, ArrayRef, BooleanArray, RecordBatch};
use arrow_schema::{DataType, Field, Schema, SchemaRef, TimeUnit};
use async_trait::async_trait;
use datafusion::arrow::compute::{cast, filter_record_batch, interleave, not};
use datafusion::common::DFSchema;
use datafusion::execution::SendableRecordBatchStream;
use datafusion::logical_expr::Expr;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::prelude::SessionContext;
use futures::stream;

use crate::sql::store_error;
use crate::store::{Dataset, DatasetVersion, Store, conform_batch};

/// Entry stored in memory for each dataset.
#[derive(Debug, Clone)]
struct MemoryEntry {
  schema: SchemaRef,
  batches: Vec<Arc<RecordBatch>>,
  /// Rows in `batches`, kept as they change so listing never walks them.
  total_records: u64,
  /// Arrow memory of `batches`, kept the same way.
  total_bytes: u64,
  /// Names this state of the entry, from [`next_version`].
  version: u64,
}

/// A version no entry of any store has had.
fn next_version() -> u64 {
  static LAST: AtomicU64 = AtomicU64::new(0);
  LAST.fetch_add(1, Ordering::Relaxed)
}

impl MemoryEntry {
  fn new(schema: SchemaRef, batches: Vec<RecordBatch>) -> Self {
    let mut entry = Self {
      schema,
      batches: Vec::new(),
      total_records: 0,
      total_bytes: 0,
      version: 0,
    };
    entry.append(batches);
    entry
  }

  /// Hold `batches` in place of what it holds.
  fn replace(&mut self, batches: Vec<Arc<RecordBatch>>) {
    self.clear();
    for batch in batches {
      self.push(batch);
    }
  }

  fn push(&mut self, batch: Arc<RecordBatch>) {
    self.total_records += batch.num_rows() as u64;
    self.total_bytes += batch.get_array_memory_size() as u64;
    self.batches.push(batch);
  }

  fn append(&mut self, batches: Vec<RecordBatch>) {
    for batch in batches {
      self.push(Arc::new(batch));
    }
    self.version = next_version();
  }

  fn clear(&mut self) {
    self.batches.clear();
    self.total_records = 0;
    self.total_bytes = 0;
    self.version = next_version();
  }

  /// The dataset this entry is at `path`.
  fn dataset(&self, path: &DataPath) -> Dataset {
    Dataset::new(path.clone(), self.schema.clone())
      .with_total_records(self.total_records)
      .with_total_bytes(self.total_bytes)
  }
}

/// In-memory storage backend for Sagitta.
///
/// This is the default storage backend, suitable for testing and
/// development. All data is stored in memory and lost on restart.
#[derive(Debug)]
pub struct MemoryStore {
  datasets: RwLock<HashMap<DataPath, MemoryEntry>>,
  schemas: RwLock<HashSet<String>>,
}

impl MemoryStore {
  /// Create a new empty memory store.
  pub fn new() -> Self {
    Self {
      datasets: RwLock::new(HashMap::new()),
      schemas: RwLock::new(HashSet::new()),
    }
  }

  /// Create a memory store pre-populated with test fixtures.
  pub fn with_test_fixtures() -> Self {
    let store = Self::new();
    store.populate_test_fixtures();
    store
  }

  fn populate_test_fixtures(&self) {
    self.create_integers_fixture();
    self.create_strings_fixture();
    self.create_empty_fixture();
    self.create_all_types_fixture();
    self.create_large_fixture();
    self.create_nested_fixture();
    self.create_join_test_fixtures();
  }

  fn put_sync(&self, path: DataPath, schema: SchemaRef, batches: Vec<RecordBatch>) -> Result<()> {
    let mut datasets = self
      .datasets
      .write()
      .map_err(|_| Error::Internal("store lock poisoned".to_string()))?;

    datasets.insert(path, MemoryEntry::new(schema, batches));

    Ok(())
  }

  fn read(&self) -> Result<RwLockReadGuard<'_, HashMap<DataPath, MemoryEntry>>> {
    let poisoned = |_| Error::Internal("store lock poisoned".to_string());
    self.datasets.read().map_err(poisoned)
  }

  fn write(&self) -> Result<RwLockWriteGuard<'_, HashMap<DataPath, MemoryEntry>>> {
    let poisoned = |_| Error::Internal("store lock poisoned".to_string());
    self.datasets.write().map_err(poisoned)
  }

  /// Replace each batch at `path` with what `change` makes of it, `None` leaving it as it is, and
  /// return the rows changed. Reads go on while `change` runs; a write in between starts it over.
  fn change_rows(
    &self,
    path: &DataPath,
    change: impl Fn(&SchemaRef, &RecordBatch) -> Result<Option<(RecordBatch, usize)>>,
  ) -> Result<u64> {
    let not_found = || Error::NotFound(path.to_string());
    loop {
      let entry = self.read()?.get(path).cloned().ok_or_else(not_found)?;
      let mut changed = 0;
      let mut batches = Vec::with_capacity(entry.batches.len());
      for batch in &entry.batches {
        // `update_schema` leaves the batches in the schema they were written in.
        let current = if batch.schema_ref() == &entry.schema {
          batch.as_ref().clone()
        } else {
          conform_batch(batch, &entry.schema).map_err(|e| Error::Internal(e.to_string()))?
        };
        match change(&entry.schema, &current)? {
          Some((new, rows)) => {
            changed += rows as u64;
            if new.num_rows() > 0 {
              batches.push(Arc::new(new));
            }
          }
          None => batches.push(batch.clone()),
        }
      }
      let mut datasets = self.write()?;
      let current = datasets.get_mut(path).ok_or_else(not_found)?;
      if current.version == entry.version {
        if changed > 0 {
          current.replace(batches);
        }
        return Ok(changed);
      }
    }
  }

  fn create_integers_fixture(&self) {
    let schema = Arc::new(Schema::new(vec![
      Field::new("id", DataType::Int64, false),
      Field::new("value", DataType::Int64, false),
    ]));

    let mut id_builder = Int64Builder::new();
    let mut value_builder = Int64Builder::new();

    for i in 0..100 {
      id_builder.append_value(i);
      value_builder.append_value(i * 10);
    }

    let batch = RecordBatch::try_new(
      schema.clone(),
      vec![
        Arc::new(id_builder.finish()),
        Arc::new(value_builder.finish()),
      ],
    )
    .expect("failed to create integers fixture");

    self
      .put_sync(
        DataPath::from(vec!["test", "integers"]),
        schema,
        vec![batch],
      )
      .expect("failed to store integers fixture");
  }

  fn create_strings_fixture(&self) {
    let schema = Arc::new(Schema::new(vec![
      Field::new("id", DataType::Int64, false),
      Field::new("name", DataType::Utf8, false),
    ]));

    let mut id_builder = Int64Builder::new();
    let mut name_builder = StringBuilder::new();

    for i in 0..100 {
      id_builder.append_value(i);
      name_builder.append_value(format!("item_{i}"));
    }

    let batch = RecordBatch::try_new(
      schema.clone(),
      vec![
        Arc::new(id_builder.finish()),
        Arc::new(name_builder.finish()),
      ],
    )
    .expect("failed to create strings fixture");

    self
      .put_sync(DataPath::from(vec!["test", "strings"]), schema, vec![batch])
      .expect("failed to store strings fixture");
  }

  fn create_empty_fixture(&self) {
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));

    // Empty RecordBatch with the schema, but no data
    let batch = RecordBatch::new_empty(schema.clone());

    self
      .put_sync(DataPath::from(vec!["test", "empty"]), schema, vec![batch])
      .expect("failed to store empty fixture");
  }

  fn create_all_types_fixture(&self) {
    let schema = Arc::new(Schema::new(vec![
      Field::new("col_int8", DataType::Int8, false),
      Field::new("col_int16", DataType::Int16, false),
      Field::new("col_int32", DataType::Int32, false),
      Field::new("col_int64", DataType::Int64, false),
      Field::new("col_uint8", DataType::UInt8, false),
      Field::new("col_uint16", DataType::UInt16, false),
      Field::new("col_uint32", DataType::UInt32, false),
      Field::new("col_uint64", DataType::UInt64, false),
      Field::new("col_float32", DataType::Float32, false),
      Field::new("col_float64", DataType::Float64, false),
      Field::new("col_boolean", DataType::Boolean, false),
      Field::new("col_utf8", DataType::Utf8, false),
      Field::new("col_binary", DataType::Binary, false),
      Field::new("col_date32", DataType::Date32, false),
      Field::new(
        "col_timestamp",
        DataType::Timestamp(TimeUnit::Microsecond, None),
        false,
      ),
    ]));

    let mut int8_builder = Int8Builder::new();
    let mut int16_builder = Int16Builder::new();
    let mut int32_builder = Int32Builder::new();
    let mut int64_builder = Int64Builder::new();
    let mut uint8_builder = UInt8Builder::new();
    let mut uint16_builder = UInt16Builder::new();
    let mut uint32_builder = UInt32Builder::new();
    let mut uint64_builder = UInt64Builder::new();
    let mut float32_builder = Float32Builder::new();
    let mut float64_builder = Float64Builder::new();
    let mut boolean_builder = BooleanBuilder::new();
    let mut utf8_builder = StringBuilder::new();
    let mut binary_builder = BinaryBuilder::new();
    let mut date32_builder = Date32Builder::new();
    let mut timestamp_builder = TimestampMicrosecondBuilder::new();

    for i in 0..10 {
      int8_builder.append_value(i as i8);
      int16_builder.append_value(i as i16);
      int32_builder.append_value(i);
      int64_builder.append_value(i as i64);
      uint8_builder.append_value(i as u8);
      uint16_builder.append_value(i as u16);
      uint32_builder.append_value(i as u32);
      uint64_builder.append_value(i as u64);
      float32_builder.append_value(i as f32 * 1.5);
      float64_builder.append_value(i as f64 * 1.5);
      boolean_builder.append_value(i % 2 == 0);
      utf8_builder.append_value(format!("row_{i}"));
      binary_builder.append_value(vec![i as u8; 4]);
      date32_builder.append_value(19000 + i); // days since epoch
      timestamp_builder.append_value((i as i64) * 1_000_000); // microseconds
    }

    let batch = RecordBatch::try_new(
      schema.clone(),
      vec![
        Arc::new(int8_builder.finish()),
        Arc::new(int16_builder.finish()),
        Arc::new(int32_builder.finish()),
        Arc::new(int64_builder.finish()),
        Arc::new(uint8_builder.finish()),
        Arc::new(uint16_builder.finish()),
        Arc::new(uint32_builder.finish()),
        Arc::new(uint64_builder.finish()),
        Arc::new(float32_builder.finish()),
        Arc::new(float64_builder.finish()),
        Arc::new(boolean_builder.finish()),
        Arc::new(utf8_builder.finish()),
        Arc::new(binary_builder.finish()),
        Arc::new(date32_builder.finish()),
        Arc::new(timestamp_builder.finish()),
      ],
    )
    .expect("failed to create all_types fixture");

    self
      .put_sync(
        DataPath::from(vec!["test", "all_types"]),
        schema,
        vec![batch],
      )
      .expect("failed to store all_types fixture");
  }

  fn create_large_fixture(&self) {
    let schema = Arc::new(Schema::new(vec![
      Field::new("id", DataType::Int64, false),
      Field::new("data", DataType::Binary, false),
    ]));

    let mut id_builder = Int64Builder::new();
    let mut data_builder = BinaryBuilder::new();

    for i in 0..10_000 {
      id_builder.append_value(i);
      // 64 bytes of data per row
      data_builder.append_value(vec![(i % 256) as u8; 64]);
    }

    let batch = RecordBatch::try_new(
      schema.clone(),
      vec![
        Arc::new(id_builder.finish()),
        Arc::new(data_builder.finish()),
      ],
    )
    .expect("failed to create large fixture");

    self
      .put_sync(DataPath::from(vec!["test", "large"]), schema, vec![batch])
      .expect("failed to store large fixture");
  }

  fn create_nested_fixture(&self) {
    let schema = Arc::new(Schema::new(vec![
      Field::new("id", DataType::Int64, false),
      Field::new(
        "items",
        DataType::List(Arc::new(Field::new_list_field(DataType::Int64, true))),
        false,
      ),
    ]));

    let mut id_builder = Int64Builder::new();
    let mut list_builder = ListBuilder::new(Int64Builder::new());

    for i in 0..50 {
      id_builder.append_value(i);
      // Each row has i+1 items in the list
      for j in 0..=i {
        list_builder.values().append_value(j * 10);
      }
      list_builder.append(true);
    }

    let batch = RecordBatch::try_new(
      schema.clone(),
      vec![
        Arc::new(id_builder.finish()),
        Arc::new(list_builder.finish()),
      ],
    )
    .expect("failed to create nested fixture");

    self
      .put_sync(DataPath::from(vec!["test", "nested"]), schema, vec![batch])
      .expect("failed to store nested fixture");
  }

  /// Create test fixtures for JOIN operations testing.
  ///
  /// Creates three related tables:
  /// - test/customers: customer_id, name
  /// - test/orders: order_id, customer_id, amount
  /// - test/products: product_id, order_id, product_name, price
  fn create_join_test_fixtures(&self) {
    // Customers table
    let customers_schema = Arc::new(Schema::new(vec![
      Field::new("customer_id", DataType::Int64, false),
      Field::new("name", DataType::Utf8, false),
    ]));

    let mut customer_id_builder = Int64Builder::new();
    let mut name_builder = StringBuilder::new();

    // Create 10 customers
    for i in 1..=10 {
      customer_id_builder.append_value(i);
      name_builder.append_value(format!("Customer {i}"));
    }

    let customers_batch = RecordBatch::try_new(
      customers_schema.clone(),
      vec![
        Arc::new(customer_id_builder.finish()),
        Arc::new(name_builder.finish()),
      ],
    )
    .expect("failed to create customers fixture");

    self
      .put_sync(
        DataPath::from(vec!["test", "customers"]),
        customers_schema,
        vec![customers_batch],
      )
      .expect("failed to store customers fixture");

    // Orders table
    let orders_schema = Arc::new(Schema::new(vec![
      Field::new("order_id", DataType::Int64, false),
      Field::new("customer_id", DataType::Int64, false),
      Field::new("amount", DataType::Float64, false),
    ]));

    let mut order_id_builder = Int64Builder::new();
    let mut order_customer_id_builder = Int64Builder::new();
    let mut amount_builder = Float64Builder::new();

    // Create 25 orders (some customers have multiple orders)
    let order_data = [
      (1, 1, 100.0),
      (2, 1, 250.0),
      (3, 2, 75.0),
      (4, 2, 150.0),
      (5, 3, 300.0),
      (6, 4, 50.0),
      (7, 4, 125.0),
      (8, 4, 200.0),
      (9, 5, 500.0),
      (10, 6, 80.0),
      (11, 7, 175.0),
      (12, 7, 225.0),
      (13, 8, 350.0),
      (14, 9, 90.0),
      (15, 9, 110.0),
      (16, 10, 425.0),
      (17, 1, 60.0),
      (18, 3, 180.0),
      (19, 5, 275.0),
      (20, 6, 95.0),
      (21, 8, 320.0),
      (22, 10, 150.0),
      (23, 2, 85.0),
      (24, 4, 115.0),
      (25, 7, 190.0),
    ];

    for (order_id, customer_id, amount) in order_data {
      order_id_builder.append_value(order_id);
      order_customer_id_builder.append_value(customer_id);
      amount_builder.append_value(amount);
    }

    let orders_batch = RecordBatch::try_new(
      orders_schema.clone(),
      vec![
        Arc::new(order_id_builder.finish()),
        Arc::new(order_customer_id_builder.finish()),
        Arc::new(amount_builder.finish()),
      ],
    )
    .expect("failed to create orders fixture");

    self
      .put_sync(
        DataPath::from(vec!["test", "orders"]),
        orders_schema,
        vec![orders_batch],
      )
      .expect("failed to store orders fixture");

    // Products table (order line items)
    let products_schema = Arc::new(Schema::new(vec![
      Field::new("product_id", DataType::Int64, false),
      Field::new("order_id", DataType::Int64, false),
      Field::new("product_name", DataType::Utf8, false),
      Field::new("price", DataType::Float64, false),
    ]));

    let mut product_id_builder = Int64Builder::new();
    let mut product_order_id_builder = Int64Builder::new();
    let mut product_name_builder = StringBuilder::new();
    let mut price_builder = Float64Builder::new();

    // Create products linked to orders
    let product_data = [
      (1, 1, "Widget A", 50.0),
      (2, 1, "Widget B", 50.0),
      (3, 2, "Gadget X", 125.0),
      (4, 2, "Gadget Y", 125.0),
      (5, 3, "Widget A", 75.0),
      (6, 4, "Gadget X", 75.0),
      (7, 4, "Gadget Y", 75.0),
      (8, 5, "Premium Kit", 300.0),
      (9, 6, "Widget A", 50.0),
      (10, 7, "Widget B", 62.5),
      (11, 7, "Gadget X", 62.5),
      (12, 8, "Premium Kit", 200.0),
      (13, 9, "Ultra Package", 500.0),
      (14, 10, "Widget A", 40.0),
      (15, 10, "Widget B", 40.0),
    ];

    for (product_id, order_id, product_name, price) in product_data {
      product_id_builder.append_value(product_id);
      product_order_id_builder.append_value(order_id);
      product_name_builder.append_value(product_name);
      price_builder.append_value(price);
    }

    let products_batch = RecordBatch::try_new(
      products_schema.clone(),
      vec![
        Arc::new(product_id_builder.finish()),
        Arc::new(product_order_id_builder.finish()),
        Arc::new(product_name_builder.finish()),
        Arc::new(price_builder.finish()),
      ],
    )
    .expect("failed to create products fixture");

    self
      .put_sync(
        DataPath::from(vec!["test", "products"]),
        products_schema,
        vec![products_batch],
      )
      .expect("failed to store products fixture");
  }
}

impl Default for MemoryStore {
  fn default() -> Self {
    Self::new()
  }
}

/// `expr` ready to run on batches of `schema`.
fn compile(
  context: &SessionContext,
  schema: &SchemaRef,
  expr: &Expr,
) -> Result<Arc<dyn PhysicalExpr>> {
  let schema = DFSchema::try_from(schema.as_ref().clone()).map_err(store_error)?;
  context
    .create_physical_expr(expr.clone(), &schema)
    .map_err(store_error)
}

/// The value of `expr` for each row of `batch`.
fn evaluate(expr: &Arc<dyn PhysicalExpr>, batch: &RecordBatch) -> Result<ArrayRef> {
  expr
    .evaluate(batch)
    .and_then(|value| value.into_array(batch.num_rows()))
    .map_err(store_error)
}

/// The rows of `batch` that `predicate` is true for: never null.
fn matches(predicate: &Arc<dyn PhysicalExpr>, batch: &RecordBatch) -> Result<BooleanArray> {
  let value = cast(&evaluate(predicate, batch)?, &DataType::Boolean)?;
  let value = value
    .as_any()
    .downcast_ref::<BooleanArray>()
    .ok_or_else(|| Error::Internal("a predicate is not boolean".to_string()))?;
  Ok(value.iter().map(|v| Some(v == Some(true))).collect())
}

#[async_trait]
impl Store for MemoryStore {
  async fn list(&self, schema_filter: Option<&str>) -> Result<Vec<Dataset>> {
    let datasets = self
      .datasets
      .read()
      .map_err(|e| Error::Internal(format!("failed to acquire read lock: {}", e)))?;

    Ok(
      datasets
        .iter()
        .filter(|(path, _)| match schema_filter {
          None => true,
          Some(filter) => path
            .segments()
            .first()
            .map(|s| s == filter)
            .unwrap_or(false),
        })
        .map(|(path, entry)| entry.dataset(path))
        .collect(),
    )
  }

  async fn get(&self, path: &DataPath) -> Result<Dataset> {
    let datasets = self
      .datasets
      .read()
      .map_err(|e| Error::Internal(format!("failed to acquire read lock: {}", e)))?;

    let entry = datasets
      .get(path)
      .ok_or_else(|| Error::NotFound(path.to_string()))?;

    Ok(entry.dataset(path))
  }

  async fn get_schema(&self, path: &DataPath) -> Result<SchemaRef> {
    let datasets = self
      .datasets
      .read()
      .map_err(|e| Error::Internal(format!("failed to acquire read lock: {}", e)))?;

    let entry = datasets
      .get(path)
      .ok_or_else(|| Error::NotFound(path.to_string()))?;

    Ok(entry.schema.clone())
  }

  async fn get_batches(&self, path: &DataPath) -> Result<SendableRecordBatchStream> {
    let (schema, arc_batches) = {
      let datasets = self
        .datasets
        .read()
        .map_err(|e| Error::Internal(format!("failed to acquire read lock: {}", e)))?;

      let entry = datasets
        .get(path)
        .ok_or_else(|| Error::NotFound(path.to_string()))?;

      (entry.schema.clone(), entry.batches.clone())
    };

    let owned: Vec<RecordBatch> = arc_batches.iter().map(|b| b.as_ref().clone()).collect();
    let batch_stream = stream::iter(owned.into_iter().map(Ok));
    Ok(Box::pin(RecordBatchStreamAdapter::new(
      schema,
      batch_stream,
    )))
  }

  async fn put(&self, path: DataPath, schema: SchemaRef, batches: Vec<RecordBatch>) -> Result<()> {
    self.put_sync(path, schema, batches)
  }

  async fn version(&self, path: &DataPath) -> Result<Option<DatasetVersion>> {
    let datasets = self.read()?;
    let entry = datasets
      .get(path)
      .ok_or_else(|| Error::NotFound(path.to_string()))?;
    Ok(Some(DatasetVersion::new(entry.version.to_string())))
  }

  async fn put_if_version(
    &self,
    path: DataPath,
    expected: &DatasetVersion,
    schema: SchemaRef,
    batches: Vec<RecordBatch>,
  ) -> Result<()> {
    let mut datasets = self.write()?;
    match datasets.get_mut(&path) {
      Some(entry) if entry.version.to_string() == expected.as_str() => {
        *entry = MemoryEntry::new(schema, batches);
        Ok(())
      }
      _ => Err(Error::Aborted(format!(
        "another write changed {path}; run the statement again"
      ))),
    }
  }

  async fn delete_where(&self, path: &DataPath, predicate: &Expr) -> Result<Option<u64>> {
    let context = SessionContext::new();
    let deleted = self.change_rows(path, |schema, batch| {
      let matched = matches(&compile(&context, schema, predicate)?, batch)?;
      let rows = matched.true_count();
      if rows == 0 {
        return Ok(None);
      }
      let kept = filter_record_batch(batch, &not(&matched)?)?;
      Ok(Some((kept, rows)))
    })?;
    Ok(Some(deleted))
  }

  async fn update_where(
    &self,
    path: &DataPath,
    assignments: &[(String, Expr)],
    predicate: Option<&Expr>,
  ) -> Result<Option<u64>> {
    let context = SessionContext::new();
    let updated = self.change_rows(path, |schema, batch| {
      let matched = match predicate {
        Some(predicate) => matches(&compile(&context, schema, predicate)?, batch)?,
        None => BooleanArray::from(vec![true; batch.num_rows()]),
      };
      let rows = matched.true_count();
      if rows == 0 {
        return Ok(None);
      }
      let old = filter_record_batch(batch, &matched)?;
      let mut fields: Vec<Field> = schema.fields().iter().map(|f| f.as_ref().clone()).collect();
      let mut columns = old.columns().to_vec();
      for (name, value) in assignments {
        let index = schema.index_of(name)?;
        let value = evaluate(&compile(&context, schema, value)?, &old)?;
        fields[index] = Field::new(name, value.data_type().clone(), true);
        columns[index] = value;
      }
      let new = RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)?;
      let new = conform_batch(&new, schema)?;

      // Each row from `new` where it matched, else from `batch`.
      let mut next = 0;
      let source: Vec<(usize, usize)> = (0..batch.num_rows())
        .map(|row| {
          if matched.value(row) {
            next += 1;
            (1, next - 1)
          } else {
            (0, row)
          }
        })
        .collect();
      let columns = batch
        .columns()
        .iter()
        .zip(new.columns())
        .map(|(old, new)| interleave(&[old.as_ref(), new.as_ref()], &source))
        .collect::<std::result::Result<Vec<_>, _>>()?;
      Ok(Some((RecordBatch::try_new(schema.clone(), columns)?, rows)))
    })?;
    Ok(Some(updated))
  }

  async fn create_if_absent(
    &self,
    path: DataPath,
    schema: SchemaRef,
    batches: Vec<RecordBatch>,
  ) -> Result<bool> {
    let mut datasets = self
      .datasets
      .write()
      .map_err(|_| Error::Internal("store lock poisoned".to_string()))?;
    let Entry::Vacant(slot) = datasets.entry(path) else {
      return Ok(false);
    };
    slot.insert(MemoryEntry::new(schema, batches));
    Ok(true)
  }

  async fn append_batches(&self, path: &DataPath, batches: Vec<RecordBatch>) -> Result<()> {
    let mut datasets = self
      .datasets
      .write()
      .map_err(|_| Error::Internal("store lock poisoned".to_string()))?;

    let entry = datasets
      .get_mut(path)
      .ok_or_else(|| Error::NotFound(path.to_string()))?;

    // A batch in any other shape would make every later read of the table fail.
    let fits = |batch: &RecordBatch| {
      let fields = batch.schema_ref().fields();
      fields.len() == entry.schema.fields().len()
        && fields
          .iter()
          .zip(entry.schema.fields())
          .zip(batch.columns())
          .all(|((got, want), column)| {
            got.name() == want.name()
              && got.data_type() == want.data_type()
              && (want.is_nullable() || column.null_count() == 0)
          })
    };
    if !batches.iter().all(fits) {
      return Err(Error::InvalidRequest(format!(
        "batch does not match the schema of {path}"
      )));
    }

    entry.append(batches);

    Ok(())
  }

  async fn truncate(&self, path: &DataPath) -> Result<()> {
    let mut datasets = self
      .datasets
      .write()
      .map_err(|_| Error::Internal("store lock poisoned".to_string()))?;

    let entry = datasets
      .get_mut(path)
      .ok_or_else(|| Error::NotFound(path.to_string()))?;

    entry.clear();

    Ok(())
  }

  async fn update_schema(&self, path: &DataPath, schema: SchemaRef) -> Result<()> {
    let mut datasets = self
      .datasets
      .write()
      .map_err(|_| Error::Internal("store lock poisoned".to_string()))?;

    let entry = datasets
      .get_mut(path)
      .ok_or_else(|| Error::NotFound(path.to_string()))?;

    entry.schema = schema;
    entry.version = next_version();

    Ok(())
  }

  async fn contains(&self, path: &DataPath) -> Result<bool> {
    let datasets = self
      .datasets
      .read()
      .map_err(|e| Error::Internal(format!("failed to acquire read lock: {}", e)))?;

    Ok(datasets.contains_key(path))
  }

  async fn remove(&self, path: &DataPath) -> Result<()> {
    let mut datasets = self
      .datasets
      .write()
      .map_err(|_| Error::Internal("store lock poisoned".to_string()))?;

    datasets
      .remove(path)
      .ok_or_else(|| Error::NotFound(path.to_string()))?;

    Ok(())
  }

  async fn copy(&self, src: &DataPath, dst: DataPath) -> Result<()> {
    let entry = {
      let datasets = self
        .datasets
        .read()
        .map_err(|e| Error::Internal(format!("failed to acquire read lock: {}", e)))?;

      datasets
        .get(src)
        .cloned()
        .ok_or_else(|| Error::NotFound(src.to_string()))?
    };
    let entry = MemoryEntry {
      version: next_version(),
      ..entry
    };

    let mut datasets = self
      .datasets
      .write()
      .map_err(|_| Error::Internal("store lock poisoned".to_string()))?;

    datasets.insert(dst, entry);

    Ok(())
  }

  async fn rename(&self, src: &DataPath, dst: DataPath) -> Result<()> {
    let mut datasets = self
      .datasets
      .write()
      .map_err(|_| Error::Internal("store lock poisoned".to_string()))?;

    let mut entry = datasets
      .remove(src)
      .ok_or_else(|| Error::NotFound(src.to_string()))?;
    entry.version = next_version();

    datasets.insert(dst, entry);

    Ok(())
  }

  async fn create_schema(&self, name: &str) -> Result<()> {
    let mut schemas = self
      .schemas
      .write()
      .map_err(|_| Error::Internal("store lock poisoned".to_string()))?;

    if !schemas.insert(name.to_string()) {
      return Err(Error::AlreadyExists(format!("schema {name}")));
    }

    Ok(())
  }

  async fn drop_schema(&self, name: &str) -> Result<bool> {
    let mut schemas = self
      .schemas
      .write()
      .map_err(|_| Error::Internal("store lock poisoned".to_string()))?;

    Ok(schemas.remove(name))
  }

  async fn list_schemas(&self) -> Result<Vec<String>> {
    let schemas = self
      .schemas
      .read()
      .map_err(|e| Error::Internal(format!("failed to acquire read lock: {}", e)))?;

    Ok(schemas.iter().cloned().collect())
  }

  async fn schema_exists(&self, name: &str) -> Result<bool> {
    let schemas = self
      .schemas
      .read()
      .map_err(|e| Error::Internal(format!("failed to acquire read lock: {}", e)))?;

    Ok(schemas.contains(name))
  }
}

#[cfg(test)]
mod tests {
  use super::*;
  use futures::TryStreamExt;

  fn create_test_batch(schema: SchemaRef, num_rows: i64) -> RecordBatch {
    use arrow_array::builder::Int64Builder;

    let mut id_builder = Int64Builder::new();
    for i in 0..num_rows {
      id_builder.append_value(i);
    }

    RecordBatch::try_new(schema, vec![Arc::new(id_builder.finish())])
      .expect("failed to create test batch")
  }

  fn test_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]))
  }

  fn test_path() -> DataPath {
    DataPath::from(vec!["test", "table"])
  }

  /// What `dataset` reports, and what its batches hold.
  async fn totals(store: &MemoryStore, path: &DataPath) -> [(Option<u64>, Option<u64>); 3] {
    use futures::TryStreamExt;

    let listed = store.list(None).await.unwrap();
    let listed = listed.iter().find(|d| &d.path == path).unwrap();
    let got = store.get(path).await.unwrap();
    let stream = store.get_batches(path).await.unwrap();
    let batches: Vec<RecordBatch> = stream.try_collect().await.unwrap();
    let rows = batches.iter().map(|b| b.num_rows() as u64).sum();
    let bytes = batches.iter().map(|b| b.get_array_memory_size() as u64);
    [
      (listed.total_records, listed.total_bytes),
      (got.total_records, got.total_bytes),
      (Some(rows), Some(bytes.sum())),
    ]
  }

  #[tokio::test]
  async fn test_cached_totals_follow_every_write() {
    let store = MemoryStore::with_test_fixtures();
    let source = DataPath::from(vec!["test", "integers"]);
    let schema = store.get_schema(&source).await.unwrap();
    let batch = store.datasets.read().unwrap()[&source].batches[0]
      .as_ref()
      .clone();
    let path = DataPath::from(vec!["totals"]);
    let moved = DataPath::from(vec!["moved"]);

    let two = vec![batch.clone(), batch.slice(0, 7)];
    store.put(path.clone(), schema.clone(), two).await.unwrap();
    let [listed, got, held] = totals(&store, &path).await;
    assert_eq!((listed, got), (held, held));
    assert_eq!(held.0, Some(107));

    let more = vec![batch.clone()];
    store.append_batches(&path, more.clone()).await.unwrap();
    let [listed, got, held] = totals(&store, &path).await;
    assert_eq!((listed, got), (held, held));
    assert_eq!(held.0, Some(207));

    store.copy(&path, moved.clone()).await.unwrap();
    assert_eq!(totals(&store, &moved).await, [held; 3]);

    store.truncate(&path).await.unwrap();
    assert_eq!(totals(&store, &path).await, [(Some(0), Some(0)); 3]);
    assert_eq!(totals(&store, &moved).await, [held; 3]);

    store.append_batches(&path, more.clone()).await.unwrap();
    assert_eq!(totals(&store, &path).await[0].0, Some(100));
    store
      .put(path.clone(), schema.clone(), vec![])
      .await
      .unwrap();
    assert_eq!(totals(&store, &path).await, [(Some(0), Some(0)); 3]);

    let new = DataPath::from(vec!["new"]);
    assert!(
      store
        .create_if_absent(new.clone(), schema, more)
        .await
        .unwrap()
    );
    let [listed, got, held] = totals(&store, &new).await;
    assert_eq!((listed, got), (held, held));
  }

  /// `test.integers` in two batches: ids 0 to 49, then 50 to 99.
  async fn split_integers() -> (MemoryStore, DataPath) {
    let store = MemoryStore::with_test_fixtures();
    let path = DataPath::from(vec!["test", "integers"]);
    let schema = store.get_schema(&path).await.unwrap();
    let batch = store.batches(&path)[0].as_ref().clone();
    let halves = vec![batch.slice(0, 50), batch.slice(50, 50)];
    store.put(path.clone(), schema, halves).await.unwrap();
    (store, path)
  }

  impl MemoryStore {
    fn batches(&self, path: &DataPath) -> Vec<Arc<RecordBatch>> {
      self.datasets.read().unwrap()[path].batches.clone()
    }
  }

  #[tokio::test]
  async fn test_row_level_changes_touch_only_the_batches_they_match() {
    use datafusion::prelude::{col, lit};

    let (store, path) = split_integers().await;
    let before = store.batches(&path);
    let at = store.version(&path).await.unwrap();

    let none = store.delete_where(&path, &col("id").eq(lit(500_i64))).await;
    assert_eq!(none.unwrap(), Some(0));
    assert_eq!(store.version(&path).await.unwrap(), at, "nothing changed");

    let set = [("value".to_string(), col("id") + lit(1_i64))];
    let updated = store
      .update_where(&path, &set, Some(&col("id").gt_eq(lit(98_i64))))
      .await;
    assert_eq!(updated.unwrap(), Some(2));
    let after = store.batches(&path);
    assert!(Arc::ptr_eq(&before[0], &after[0]));
    assert_eq!(after[1].slice(0, 48), before[1].slice(0, 48));
    let values = after[1].column(1).as_any();
    let values = values.downcast_ref::<arrow_array::Int64Array>().unwrap();
    assert_eq!(values.values()[47..], [970, 99, 100]);
    assert_ne!(store.version(&path).await.unwrap(), at);

    let deleted = store.delete_where(&path, &col("id").lt(lit(50_i64))).await;
    assert_eq!(deleted.unwrap(), Some(50));
    let left = store.batches(&path);
    assert_eq!(left.len(), 1);
    assert!(Arc::ptr_eq(&left[0], &after[1]));
    let [listed, got, held] = totals(&store, &path).await;
    assert_eq!((listed, got), (held, held));

    // A value that does not fit its column changes nothing.
    let set = [(
      "value".to_string(),
      lit(datafusion::common::ScalarValue::Int64(None)),
    )];
    let refused = store.update_where(&path, &set, None).await.unwrap_err();
    assert!(matches!(refused, Error::InvalidRequest(_)), "{refused:?}");
    assert!(Arc::ptr_eq(&store.batches(&path)[0], &left[0]));

    let missing = DataPath::from(vec!["missing"]);
    let refused = store.delete_where(&missing, &lit(true)).await.unwrap_err();
    assert!(matches!(refused, Error::NotFound(_)), "{refused:?}");
  }

  #[tokio::test]
  async fn test_row_level_changes_follow_a_schema_changed_since_the_rows_were_written() {
    use datafusion::prelude::{col, lit};

    let (store, path) = split_integers().await;
    let schema = Arc::new(Schema::new(vec![
      Field::new("id", DataType::Int64, false),
      Field::new("value", DataType::Float64, false),
      Field::new("note", DataType::Int64, true),
    ]));
    store.update_schema(&path, schema.clone()).await.unwrap();

    let set = [("note".to_string(), col("id"))];
    let updated = store
      .update_where(&path, &set, Some(&col("value").eq(lit(990.0))))
      .await;
    assert_eq!(updated.unwrap(), Some(1));
    let changed = store.batches(&path)[1].clone();
    assert_eq!(changed.schema(), schema);
    assert_eq!(changed.column(2).null_count(), 49);

    let deleted = store.delete_where(&path, &col("note").is_null()).await;
    assert_eq!(deleted.unwrap(), Some(99));
  }

  /// Every write makes an earlier version stale, one that removes the dataset and makes it again
  /// included.
  #[tokio::test]
  async fn test_put_if_version_refuses_a_dataset_changed_since() {
    let (store, path) = split_integers().await;
    let schema = store.get_schema(&path).await.unwrap();
    let batches: Vec<RecordBatch> = store
      .batches(&path)
      .iter()
      .map(|b| b.as_ref().clone())
      .collect();
    let other = DataPath::from(vec!["other"]);

    for write in 0..7 {
      let at = store.version(&path).await.unwrap().unwrap();
      match write {
        0 => {
          store
            .put(path.clone(), schema.clone(), batches.clone())
            .await
        }
        1 => store.append_batches(&path, batches.clone()).await,
        2 => store.truncate(&path).await,
        3 => store.update_schema(&path, schema.clone()).await,
        4 => {
          store.remove(&path).await.unwrap();
          store
            .put(path.clone(), schema.clone(), batches.clone())
            .await
        }
        5 => {
          store.copy(&path, other.clone()).await.unwrap();
          store.copy(&other, path.clone()).await
        }
        _ => {
          store.rename(&path, other.clone()).await.unwrap();
          store.rename(&other, path.clone()).await
        }
      }
      .unwrap();
      let held = store.batches(&path);
      let refused = store
        .put_if_version(path.clone(), &at, schema.clone(), vec![])
        .await
        .unwrap_err();
      assert!(matches!(refused, Error::Aborted(_)), "{write}: {refused:?}");
      assert_eq!(store.batches(&path), held, "{write}");
    }

    let at = store.version(&path).await.unwrap().unwrap();
    store
      .put_if_version(path.clone(), &at, schema.clone(), vec![])
      .await
      .unwrap();
    assert!(store.batches(&path).is_empty());

    let at = store.version(&path).await.unwrap().unwrap();
    store.remove(&path).await.unwrap();
    let refused = store
      .put_if_version(path.clone(), &at, schema, vec![])
      .await;
    assert!(matches!(refused, Err(Error::Aborted(_))), "{refused:?}");
    assert!(!store.contains(&path).await.unwrap());
  }

  #[tokio::test]
  async fn test_new_store_is_empty() {
    let store = MemoryStore::new();
    let datasets = store.list(None).await.unwrap();
    assert!(datasets.is_empty());
  }

  #[tokio::test]
  async fn test_put_and_get_info() {
    let store = MemoryStore::new();
    let schema = test_schema();
    let path = test_path();
    let batch = create_test_batch(schema.clone(), 10);

    store
      .put(path.clone(), schema.clone(), vec![batch])
      .await
      .unwrap();

    let info = store.get(&path).await.unwrap();
    assert_eq!(info.path, path);
    assert_eq!(info.total_records, Some(10));
    assert_eq!(info.schema, schema);
  }

  #[tokio::test]
  async fn test_put_and_get_schema() {
    let store = MemoryStore::new();
    let schema = test_schema();
    let path = test_path();
    let batch = create_test_batch(schema.clone(), 5);

    store
      .put(path.clone(), schema.clone(), vec![batch])
      .await
      .unwrap();

    let retrieved = store.get_schema(&path).await.unwrap();
    assert_eq!(retrieved, schema);
  }

  #[tokio::test]
  async fn test_put_and_get_batches() {
    let store = MemoryStore::new();
    let schema = test_schema();
    let path = test_path();
    let batch = create_test_batch(schema.clone(), 25);

    store.put(path.clone(), schema, vec![batch]).await.unwrap();

    let stream = store.get_batches(&path).await.unwrap();
    let batches: Vec<RecordBatch> = stream.try_collect().await.unwrap();
    assert_eq!(batches.len(), 1);
    assert_eq!(batches[0].num_rows(), 25);
  }

  #[tokio::test]
  async fn test_put_multiple_batches() {
    let store = MemoryStore::new();
    let schema = test_schema();
    let path = test_path();
    let batch1 = create_test_batch(schema.clone(), 10);
    let batch2 = create_test_batch(schema.clone(), 15);

    store
      .put(path.clone(), schema, vec![batch1, batch2])
      .await
      .unwrap();

    let info = store.get(&path).await.unwrap();
    assert_eq!(info.total_records, Some(25));

    let stream = store.get_batches(&path).await.unwrap();
    let batches: Vec<RecordBatch> = stream.try_collect().await.unwrap();
    assert_eq!(batches.len(), 2);
  }

  #[tokio::test]
  async fn test_list_with_data() {
    let store = MemoryStore::new();
    let schema = test_schema();

    store
      .put(
        DataPath::from(vec!["a"]),
        schema.clone(),
        vec![create_test_batch(schema.clone(), 5)],
      )
      .await
      .unwrap();
    store
      .put(
        DataPath::from(vec!["b"]),
        schema.clone(),
        vec![create_test_batch(schema.clone(), 10)],
      )
      .await
      .unwrap();

    let datasets = store.list(None).await.unwrap();
    assert_eq!(datasets.len(), 2);
  }

  #[tokio::test]
  async fn test_list_with_schema_filter() {
    let store = MemoryStore::new();
    let schema = test_schema();

    store
      .put(
        DataPath::from(vec!["schema_a", "t1"]),
        schema.clone(),
        vec![create_test_batch(schema.clone(), 5)],
      )
      .await
      .unwrap();
    store
      .put(
        DataPath::from(vec!["schema_b", "t2"]),
        schema.clone(),
        vec![create_test_batch(schema.clone(), 5)],
      )
      .await
      .unwrap();

    let datasets = store.list(Some("schema_a")).await.unwrap();
    assert_eq!(datasets.len(), 1);
    assert_eq!(datasets[0].path, DataPath::from(vec!["schema_a", "t1"]));
  }

  #[tokio::test]
  async fn test_contains_existing() {
    let store = MemoryStore::new();
    let schema = test_schema();
    let path = test_path();

    store
      .put(
        path.clone(),
        schema.clone(),
        vec![create_test_batch(schema, 1)],
      )
      .await
      .unwrap();

    assert!(store.contains(&path).await.unwrap());
  }

  #[tokio::test]
  async fn test_contains_non_existing() {
    let store = MemoryStore::new();
    let path = test_path();

    assert!(!store.contains(&path).await.unwrap());
  }

  #[tokio::test]
  async fn test_remove_existing() {
    let store = MemoryStore::new();
    let schema = test_schema();
    let path = test_path();

    store
      .put(
        path.clone(),
        schema.clone(),
        vec![create_test_batch(schema, 1)],
      )
      .await
      .unwrap();

    assert!(store.contains(&path).await.unwrap());
    store.remove(&path).await.unwrap();
    assert!(!store.contains(&path).await.unwrap());
  }

  #[tokio::test]
  async fn test_remove_non_existing_returns_error() {
    let store = MemoryStore::new();
    let path = test_path();

    let result = store.remove(&path).await;
    assert!(result.is_err());
  }

  #[tokio::test]
  async fn test_get_not_found() {
    let store = MemoryStore::new();
    let path = test_path();

    let result = store.get(&path).await;
    assert!(result.is_err());
  }

  #[tokio::test]
  async fn test_get_schema_not_found() {
    let store = MemoryStore::new();
    let path = test_path();

    let result = store.get_schema(&path).await;
    assert!(result.is_err());
  }

  #[tokio::test]
  async fn test_get_batches_not_found() {
    let store = MemoryStore::new();
    let path = test_path();

    let result = store.get_batches(&path).await;
    assert!(result.is_err());
  }

  #[tokio::test]
  async fn test_put_overwrites_existing() {
    let store = MemoryStore::new();
    let schema = test_schema();
    let path = test_path();

    store
      .put(
        path.clone(),
        schema.clone(),
        vec![create_test_batch(schema.clone(), 10)],
      )
      .await
      .unwrap();
    store
      .put(
        path.clone(),
        schema.clone(),
        vec![create_test_batch(schema, 50)],
      )
      .await
      .unwrap();

    let info = store.get(&path).await.unwrap();
    assert_eq!(info.total_records, Some(50));
  }

  #[tokio::test]
  async fn test_empty_batch_has_zero_records() {
    let store = MemoryStore::new();
    let schema = test_schema();
    let path = test_path();
    let batch = RecordBatch::new_empty(schema.clone());

    store.put(path.clone(), schema, vec![batch]).await.unwrap();

    let info = store.get(&path).await.unwrap();
    assert_eq!(info.total_records, Some(0));
  }

  #[tokio::test]
  async fn test_copy() {
    let store = MemoryStore::new();
    let schema = test_schema();
    let src = test_path();
    let dst = DataPath::from(vec!["test", "copy"]);

    store
      .put(
        src.clone(),
        schema.clone(),
        vec![create_test_batch(schema, 10)],
      )
      .await
      .unwrap();

    store.copy(&src, dst.clone()).await.unwrap();

    assert!(store.contains(&src).await.unwrap());
    assert!(store.contains(&dst).await.unwrap());
    assert_eq!(store.get(&dst).await.unwrap().total_records, Some(10));
  }

  #[tokio::test]
  async fn test_rename() {
    let store = MemoryStore::new();
    let schema = test_schema();
    let src = test_path();
    let dst = DataPath::from(vec!["test", "renamed"]);

    store
      .put(
        src.clone(),
        schema.clone(),
        vec![create_test_batch(schema, 10)],
      )
      .await
      .unwrap();

    store.rename(&src, dst.clone()).await.unwrap();

    assert!(!store.contains(&src).await.unwrap());
    assert!(store.contains(&dst).await.unwrap());
    assert_eq!(store.get(&dst).await.unwrap().total_records, Some(10));
  }

  #[tokio::test]
  async fn test_update_schema() {
    let store = MemoryStore::new();
    let path = test_path();
    let schema = Arc::new(Schema::new(vec![
      Field::new("id", DataType::Int64, false),
      Field::new("value", DataType::Int64, false),
    ]));
    let new_schema = Arc::new(Schema::new(vec![
      Field::new("id", DataType::Int64, false),
      Field::new("value", DataType::Int64, false),
      Field::new("extra", DataType::Utf8, true),
    ]));

    store.put(path.clone(), schema, vec![]).await.unwrap();

    store
      .update_schema(&path, new_schema.clone())
      .await
      .unwrap();
    assert_eq!(store.get_schema(&path).await.unwrap(), new_schema);
  }

  #[tokio::test]
  async fn test_with_test_fixtures_populates_data() {
    let store = MemoryStore::with_test_fixtures();
    let datasets = store.list(None).await.unwrap();

    assert!(datasets.len() >= 6);
    assert!(
      store
        .contains(&DataPath::from(vec!["test", "integers"]))
        .await
        .unwrap()
    );
    assert!(
      store
        .contains(&DataPath::from(vec!["test", "strings"]))
        .await
        .unwrap()
    );
    assert!(
      store
        .contains(&DataPath::from(vec!["test", "empty"]))
        .await
        .unwrap()
    );
    assert!(
      store
        .contains(&DataPath::from(vec!["test", "all_types"]))
        .await
        .unwrap()
    );
    assert!(
      store
        .contains(&DataPath::from(vec!["test", "large"]))
        .await
        .unwrap()
    );
    assert!(
      store
        .contains(&DataPath::from(vec!["test", "nested"]))
        .await
        .unwrap()
    );
  }

  #[tokio::test]
  async fn test_integers_fixture_has_correct_records() {
    let store = MemoryStore::with_test_fixtures();
    let path = DataPath::from(vec!["test", "integers"]);

    let info = store.get(&path).await.unwrap();
    assert_eq!(info.total_records, Some(100));

    let schema = store.get_schema(&path).await.unwrap();
    assert_eq!(schema.fields().len(), 2);
  }

  #[tokio::test]
  async fn test_large_fixture_has_correct_records() {
    let store = MemoryStore::with_test_fixtures();
    let path = DataPath::from(vec!["test", "large"]);

    let info = store.get(&path).await.unwrap();
    assert_eq!(info.total_records, Some(10_000));
  }

  #[test]
  fn test_default_creates_empty_store() {
    let store = MemoryStore::default();
    assert!(std::format!("{:?}", store).contains("MemoryStore"));
  }

  #[tokio::test]
  async fn test_append_batches_success() {
    let store = MemoryStore::new();
    let schema = test_schema();
    let path = test_path();

    store
      .put(
        path.clone(),
        schema.clone(),
        vec![create_test_batch(schema.clone(), 5)],
      )
      .await
      .unwrap();

    store
      .append_batches(&path, vec![create_test_batch(schema, 3)])
      .await
      .unwrap();

    let info = store.get(&path).await.unwrap();
    assert_eq!(info.total_records, Some(8));
  }

  #[tokio::test]
  async fn test_append_batches_not_found() {
    let store = MemoryStore::new();
    let path = test_path();
    let schema = test_schema();

    let result = store
      .append_batches(&path, vec![create_test_batch(schema, 3)])
      .await;
    assert!(result.is_err());
  }

  #[tokio::test]
  async fn test_append_batches_refuses_a_batch_off_the_schema() {
    let store = MemoryStore::new();
    let path = test_path();
    let schema = test_schema();
    store
      .put(
        path.clone(),
        schema.clone(),
        vec![create_test_batch(schema.clone(), 2)],
      )
      .await
      .unwrap();

    let renamed = Arc::new(Schema::new(vec![Field::new(
      "other",
      schema.field(0).data_type().clone(),
      true,
    )]));
    let retyped = Arc::new(Schema::new(vec![Field::new(
      schema.field(0).name(),
      DataType::Int32,
      true,
    )]));
    let nulls = RecordBatch::try_new(
      Arc::new(Schema::new(vec![Field::new(
        schema.field(0).name(),
        schema.field(0).data_type().clone(),
        true,
      )])),
      vec![arrow_array::new_null_array(schema.field(0).data_type(), 1)],
    )
    .unwrap();
    for batch in [
      create_test_batch(renamed, 1),
      RecordBatch::try_new(
        retyped,
        vec![Arc::new(arrow_array::Int32Array::from(vec![1]))],
      )
      .unwrap(),
      nulls,
    ] {
      let result = store.append_batches(&path, vec![batch]).await;
      assert!(
        matches!(result, Err(Error::InvalidRequest(_))),
        "{result:?}"
      );
    }
    assert_eq!(store.get(&path).await.unwrap().total_records, Some(2));
  }

  #[tokio::test]
  async fn test_truncate_success() {
    let store = MemoryStore::new();
    let schema = test_schema();
    let path = test_path();

    store
      .put(
        path.clone(),
        schema.clone(),
        vec![create_test_batch(schema, 10)],
      )
      .await
      .unwrap();

    store.truncate(&path).await.unwrap();

    let info = store.get(&path).await.unwrap();
    assert_eq!(info.total_records, Some(0));
    // Schema should still be present
    assert!(store.get_schema(&path).await.is_ok());
  }

  #[tokio::test]
  async fn test_truncate_not_found() {
    let store = MemoryStore::new();
    let result = store.truncate(&test_path()).await;
    assert!(result.is_err());
  }

  fn one_row(id: i64) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    let ids = Arc::new(arrow_array::Int64Array::from(vec![id]));
    RecordBatch::try_new(schema, vec![ids]).unwrap()
  }

  #[tokio::test]
  async fn test_create_if_absent_never_overwrites() {
    let store = MemoryStore::new();
    let path = DataPath::from(vec!["t"]);
    for (id, created) in [(1, true), (2, false)] {
      let batch = one_row(id);
      let result = store.create_if_absent(path.clone(), batch.schema(), vec![batch]);
      assert_eq!(result.await.unwrap(), created);
    }
    let stored: Vec<RecordBatch> = store
      .get_batches(&path)
      .await
      .unwrap()
      .try_collect()
      .await
      .unwrap();
    assert_eq!(stored, [one_row(1)]);
  }

  /// Writers that create one dataset together each keep their row, and so do writers that skip the
  /// engine's lock by creating it directly.
  #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
  async fn test_concurrent_first_writes_keep_every_row() {
    const WRITERS: i64 = 8;
    for direct in [false, true] {
      for _ in 0..300 {
        let store = Arc::new(MemoryStore::new());
        let start = Arc::new(tokio::sync::Barrier::new(WRITERS as usize));
        let mut writers = tokio::task::JoinSet::new();
        for id in 0..WRITERS {
          let (store, start) = (store.clone(), start.clone());
          writers.spawn(async move {
            let (path, batch) = (DataPath::from(vec!["t"]), one_row(id));
            start.wait().await;
            if direct {
              let batches = vec![batch.clone()];
              let created = store.create_if_absent(path.clone(), batch.schema(), batches);
              if !created.await.unwrap() {
                store.append_batches(&path, vec![batch]).await.unwrap();
              }
            } else {
              let metadata = bytes::Bytes::new();
              let ingested = store.ingest(&path, batch.schema(), vec![batch], metadata);
              ingested.await.unwrap();
            }
          });
        }
        while let Some(written) = writers.join_next().await {
          written.unwrap();
        }
        let dataset = store.get(&DataPath::from(vec!["t"])).await.unwrap();
        assert_eq!(dataset.total_records, Some(WRITERS as u64));
      }
    }
  }

  #[tokio::test]
  async fn test_create_schema_success() {
    let store = MemoryStore::new();
    store.create_schema("myschema").await.unwrap();
    assert!(store.schema_exists("myschema").await.unwrap());
  }

  #[tokio::test]
  async fn test_create_schema_duplicate_error() {
    let store = MemoryStore::new();
    store.create_schema("duplicate").await.unwrap();
    let err = store.create_schema("duplicate").await.unwrap_err();
    assert!(matches!(err, Error::AlreadyExists(_)), "{err}");
  }

  #[tokio::test]
  async fn test_a_poisoned_lock_is_internal_not_retryable() {
    let store = Arc::new(MemoryStore::new());
    let poisoner = store.clone();
    let _ = std::thread::spawn(move || {
      let _datasets = poisoner.datasets.write().unwrap();
      let _schemas = poisoner.schemas.write().unwrap();
      panic!("poison the store's locks");
    })
    .join();

    let path = DataPath::new(vec!["poisoned".to_string()]);
    let other = DataPath::new(vec!["other".to_string()]);
    let schema = Arc::new(arrow_schema::Schema::empty());
    let errors = [
      store
        .put(path.clone(), schema.clone(), vec![])
        .await
        .unwrap_err(),
      store
        .create_if_absent(path.clone(), schema.clone(), vec![])
        .await
        .unwrap_err(),
      store.append_batches(&path, vec![]).await.unwrap_err(),
      store.truncate(&path).await.unwrap_err(),
      store
        .update_schema(&path, schema.clone())
        .await
        .unwrap_err(),
      store.remove(&path).await.unwrap_err(),
      store.copy(&path, other.clone()).await.unwrap_err(),
      store.rename(&path, other).await.unwrap_err(),
      store.create_schema("s").await.unwrap_err(),
      store.drop_schema("s").await.unwrap_err(),
    ];
    for err in errors {
      assert!(matches!(err, Error::Internal(_)), "{err}");
    }
  }

  #[tokio::test]
  async fn test_drop_schema_existing() {
    let store = MemoryStore::new();
    store.create_schema("todrop").await.unwrap();
    let dropped = store.drop_schema("todrop").await.unwrap();
    assert!(dropped);
    assert!(!store.schema_exists("todrop").await.unwrap());
  }

  #[tokio::test]
  async fn test_drop_schema_non_existing() {
    let store = MemoryStore::new();
    let dropped = store.drop_schema("nothere").await.unwrap();
    assert!(!dropped);
  }

  #[tokio::test]
  async fn test_list_schemas() {
    let store = MemoryStore::new();
    store.create_schema("alpha").await.unwrap();
    store.create_schema("beta").await.unwrap();

    let mut schemas = store.list_schemas().await.unwrap();
    schemas.sort();
    assert!(schemas.contains(&"alpha".to_string()));
    assert!(schemas.contains(&"beta".to_string()));
  }

  #[tokio::test]
  async fn test_schema_exists_false() {
    let store = MemoryStore::new();
    assert!(!store.schema_exists("absent").await.unwrap());
  }

  #[tokio::test]
  async fn test_memory_store_begin_transaction() {
    let store = MemoryStore::new();
    let id = store.begin_transaction().await.unwrap();
    assert!(id.is_empty());
  }

  #[tokio::test]
  async fn test_memory_store_commit_transaction() {
    let store = MemoryStore::new();
    let id = store.begin_transaction().await.unwrap();
    store.commit_transaction(&id).await.unwrap();
  }

  #[tokio::test]
  async fn test_memory_store_rollback_transaction() {
    let store = MemoryStore::new();
    let id = store.begin_transaction().await.unwrap();
    store.rollback_transaction(&id).await.unwrap();
  }

  #[tokio::test]
  async fn test_copy_not_found() {
    let store = MemoryStore::new();
    let src = DataPath::from(vec!["no", "src"]);
    let dst = DataPath::from(vec!["no", "dst"]);
    let result = store.copy(&src, dst).await;
    assert!(result.is_err());
  }

  #[tokio::test]
  async fn test_rename_not_found() {
    let store = MemoryStore::new();
    let src = DataPath::from(vec!["no", "src"]);
    let dst = DataPath::from(vec!["no", "dst"]);
    let result = store.rename(&src, dst).await;
    assert!(result.is_err());
  }

  #[tokio::test]
  async fn test_update_schema_not_found() {
    let store = MemoryStore::new();
    let result = store.update_schema(&test_path(), test_schema()).await;
    assert!(result.is_err());
  }
}
