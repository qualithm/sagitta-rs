//! Checks for a [`Store`] of your own, behind the `testing` feature.

use std::cmp::Ordering;
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use arrow_array::{Array, ArrayRef, Int64Array, RecordBatch, StringArray, UInt32Array};
use arrow_schema::{ArrowError, DataType, Field, Schema, SchemaRef};
use bytes::Bytes;
use datafusion::arrow::util::display::{ArrayFormatter, FormatOptions};
use datafusion::common::stats::Precision;
use datafusion::common::{Column, ScalarValue};
use datafusion::execution::SendableRecordBatchStream;
use datafusion::logical_expr::TableProviderFilterPushDown;
use datafusion::prelude::{Expr, col, lit};
use futures::future::{BoxFuture, join_all};
use futures::{FutureExt, StreamExt, TryStreamExt};

use crate::store::{ScanRequest, Store, conform_batch};
use crate::{DataPath, Error};

/// What a check found wrong, or nothing.
type Checked = std::result::Result<(), String>;

/// One check, of an empty store.
type Check = fn(Arc<dyn Store>) -> BoxFuture<'static, Checked>;

/// A dataset's rows as text, sorted: a store may return them in any order.
type Rows = Vec<Vec<String>>;

/// How many writers race in a check of concurrent writes.
const WRITERS: i64 = 8;

/// How long one check may take before it counts as stuck.
const CHECK_TIMEOUT: Duration = Duration::from_secs(60);

/// Return what is wrong from the check it is in, unless the condition holds.
macro_rules! ensure {
  ($condition:expr, $($message:tt)+) => {
    if !$condition {
      return Err(format!($($message)+));
    }
  };
}

/// Run the documented [`Store`] contract against the stores `empty` makes, each empty and apart from
/// the others.
///
/// Call it from a test on a multi-thread runtime, so that the concurrent writes run at once:
///
/// ```
/// use std::sync::Arc;
///
/// use sagitta::testing::check_store;
/// use sagitta::{MemoryStore, Store};
///
/// # #[tokio::main]
/// # async fn main() {
/// check_store(|| async { Arc::new(MemoryStore::new()) as Arc<dyn Store> }).await;
/// # }
/// ```
///
/// It covers what each method returns and the error each misuse gets, writes that take effect whole
/// or not at all, concurrent writers, and projections, filters and limits on
/// [`Store::scan_stream`]. A method whose default opts out, such as [`Store::version`], is checked
/// only where the store implements it.
///
/// It leaves out three things:
///
/// - the methods that receive a caller, which are the store's own policy
/// - the deprecated `scan` methods
/// - whether [`Store::create_if_absent`] is atomic on its own, which its default is not:
///   [`check_atomic_create`] checks a store that says it is
///
/// A store that cannot be written to takes [`check_reads`] instead.
///
/// # Panics
///
/// Panics when a check fails or runs for more than a minute, naming every check that did and the
/// first thing each found.
pub async fn check_store<F>(empty: impl Fn() -> F)
where
  F: Future<Output = Arc<dyn Store>>,
{
  let checks: [(&str, Check); 19] = [
    ("a missing dataset", |s| missing_dataset(s).boxed()),
    ("put", |s| put(s).boxed()),
    ("put of no rows", |s| put_no_rows(s).boxed()),
    ("list", |s| list(s).boxed()),
    ("reads", |s| written_reads(s).boxed()),
    ("filters", |s| null_filters(s).boxed()),
    ("append_batches", |s| append(s).boxed()),
    ("a refused write", |s| refused_write(s).boxed()),
    ("create_if_absent", |s| create(s).boxed()),
    ("ingest", |s| ingest(s).boxed()),
    ("concurrent first writes", |s| first_writes(s).boxed()),
    ("version and put_if_version", |s| versions(s).boxed()),
    ("truncate and remove", |s| truncate_and_remove(s).boxed()),
    ("copy and rename", |s| copy_and_rename(s).boxed()),
    ("update_schema", |s| update_schema(s).boxed()),
    ("delete_where", |s| delete_where(s).boxed()),
    ("update_where", |s| update_where(s).boxed()),
    ("a scan during a write", |s| scan_during_write(s).boxed()),
    ("schemas and transactions", |s| schemas(s).boxed()),
  ];
  let mut failures = Vec::new();
  for (name, check) in checks {
    let checked = tokio::time::timeout(CHECK_TIMEOUT, check(empty().await)).await;
    match checked {
      Ok(Ok(())) => {}
      Ok(Err(failure)) => failures.push(format!("{name}: {failure}")),
      Err(_) => failures.push(format!("{name}: it did not finish")),
    }
  }
  assert!(
    failures.is_empty(),
    "the store breaks its contract:\n- {}",
    failures.join("\n- ")
  );
}

/// Check that [`Store::create_if_absent`] on `store`, which is empty, is one atomic step: of many
/// callers at once, one creates the dataset, and its rows are the ones held.
///
/// Only a store that other processes write to needs this; the default method does not pass. Call it
/// from a test on a multi-thread runtime:
///
/// ```
/// use std::sync::Arc;
///
/// use sagitta::MemoryStore;
/// use sagitta::testing::check_atomic_create;
///
/// # #[tokio::main]
/// # async fn main() {
/// check_atomic_create(Arc::new(MemoryStore::new())).await;
/// # }
/// ```
///
/// # Panics
///
/// Panics when the check fails.
pub async fn check_atomic_create(store: Arc<dyn Store>) {
  if let Err(failure) = atomic_create(store).await {
    panic!("create_if_absent is not atomic: {failure}");
  }
}

/// Run the reading half of the [`Store`] contract against the dataset at `path`, which holds
/// `expected`: for a store that is filled some other way than through [`Store::put`].
///
/// `expected` is every row, in any order, and at least one batch, whose schema is the dataset's.
///
/// ```
/// use sagitta::testing::check_reads;
/// use sagitta::{DataPath, MemoryStore};
/// # use sagitta::Store;
/// # use sagitta::arrow_array::{Int64Array, RecordBatch};
/// # #[tokio::main]
/// # async fn main() {
/// # let numbers = Int64Array::from(vec![1, 2, 3]);
/// # let rows = RecordBatch::try_from_iter([("n", std::sync::Arc::new(numbers) as _)]).unwrap();
/// # let path = DataPath::new(vec!["demo".to_string(), "numbers".to_string()]);
/// # let store = MemoryStore::new();
/// # store.put(path.clone(), rows.schema(), vec![rows.clone()]).await.unwrap();
/// check_reads(&store, &path, &[rows]).await;
/// # }
/// ```
///
/// # Panics
///
/// Panics when a check fails or `expected` is empty.
pub async fn check_reads(store: &dyn Store, path: &DataPath, expected: &[RecordBatch]) {
  assert!(!expected.is_empty(), "expected holds no batch");
  if let Err(failure) = reads(store, path, expected).await {
    panic!("the store breaks its contract: {failure}");
  }
}

fn path(table: &str) -> DataPath {
  DataPath::new(vec!["contract".to_string(), table.to_string()])
}

/// The schema the checks write with: a required column and two that take nulls.
fn schema() -> SchemaRef {
  Arc::new(Schema::new(vec![
    Field::new("id", DataType::Int64, false),
    Field::new("name", DataType::Utf8, true),
    Field::new("size", DataType::Int64, true),
  ]))
}

fn people(rows: &[(i64, Option<&str>, Option<i64>)]) -> RecordBatch {
  let ids: Int64Array = rows.iter().map(|r| Some(r.0)).collect();
  let names: StringArray = rows.iter().map(|r| r.1).collect();
  let sizes: Int64Array = rows.iter().map(|r| r.2).collect();
  let columns: Vec<ArrayRef> = vec![Arc::new(ids), Arc::new(names), Arc::new(sizes)];
  RecordBatch::try_new(schema(), columns).expect("the columns match the schema")
}

/// One batch of rows with these ids and nothing else.
fn ids(ids: &[i64]) -> RecordBatch {
  let rows: Vec<_> = ids.iter().map(|id| (*id, None, None)).collect();
  people(&rows)
}

/// A batch that is not in [`schema`].
fn misfit() -> RecordBatch {
  let other: ArrayRef = Arc::new(StringArray::from(vec!["x"]));
  RecordBatch::try_from_iter([("other", other)]).expect("one column")
}

fn text(batches: &[RecordBatch]) -> std::result::Result<Rows, ArrowError> {
  let options = FormatOptions::default().with_null("null");
  let mut rows = Vec::new();
  for batch in batches {
    let columns = batch
      .columns()
      .iter()
      .map(|column| ArrayFormatter::try_new(column, &options))
      .collect::<std::result::Result<Vec<_>, _>>()?;
    for row in 0..batch.num_rows() {
      rows.push(columns.iter().map(|c| c.value(row).to_string()).collect());
    }
  }
  rows.sort();
  Ok(rows)
}

/// `result`, or a failure that says what `call` returned.
fn ok<T>(call: &str, result: crate::Result<T>) -> std::result::Result<T, String> {
  result.map_err(|e| format!("{call} failed: {e}"))
}

/// Check that `call` was refused as a dataset that does not exist.
fn not_found<T>(call: &str, result: crate::Result<T>) -> Checked {
  match result {
    Err(e) if matches!(e.kind(), Error::NotFound(_)) => Ok(()),
    Err(e) => Err(format!("{call} returned {e:?}, not NotFound")),
    Ok(_) => Err(format!("{call} succeeded, not NotFound")),
  }
}

/// The rows of `stream`, fitted to `schema` as the engine fits them.
async fn collect(
  stream: SendableRecordBatchStream,
  schema: &SchemaRef,
) -> std::result::Result<Vec<RecordBatch>, String> {
  let batches: Vec<RecordBatch> = stream
    .try_collect()
    .await
    .map_err(|e| format!("a batch failed: {e}"))?;
  batches
    .iter()
    .map(|batch| {
      ok(
        "a batch does not fit the schema: conform_batch",
        conform_batch(batch, schema),
      )
    })
    .collect()
}

/// Check that the dataset at `path` holds exactly `expected`, in `schema`.
async fn holds(
  store: &dyn Store,
  path: &DataPath,
  schema: &SchemaRef,
  expected: &[RecordBatch],
) -> Checked {
  let stored = ok("get_schema", store.get_schema(path).await)?;
  ensure!(
    same_columns(&stored, schema),
    "get_schema returned {stored:?}, not {schema:?}"
  );
  let stream = ok("get_batches", store.get_batches(path).await)?;
  let rows = text(&collect(stream, schema).await?).map_err(|e| e.to_string())?;
  let expected = text(expected).map_err(|e| e.to_string())?;
  ensure!(rows == expected, "{path} holds {rows:?}, not {expected:?}");
  Ok(())
}

/// Whether two schemas have the same columns, whatever their metadata.
fn same_columns(a: &SchemaRef, b: &SchemaRef) -> bool {
  let column = |f: &Arc<Field>| (f.name().clone(), f.data_type().clone(), f.is_nullable());
  a.fields()
    .iter()
    .map(column)
    .eq(b.fields().iter().map(column))
}

/// Put `batches` at `contract.t`.
async fn filled(store: &dyn Store, batches: &[RecordBatch]) -> Checked {
  ok(
    "put",
    store.put(path("t"), schema(), batches.to_vec()).await,
  )
}

async fn written_reads(store: Arc<dyn Store>) -> Checked {
  let batches = [
    people(&[(1, Some("a"), Some(10)), (2, None, None)]),
    people(&[(3, Some("c"), Some(30)), (4, Some("d"), Some(40))]),
  ];
  filled(&*store, &batches).await?;
  reads(&*store, &path("t"), &batches).await
}

async fn missing_dataset(store: Arc<dyn Store>) -> Checked {
  let t = path("t");
  let request = ScanRequest::default();
  let datasets = ok("list", store.list(None).await)?;
  ensure!(datasets.is_empty(), "a new store lists {}", datasets.len());
  ensure!(
    !ok("contains", store.contains(&t).await)?,
    "contains is true"
  );
  not_found("get", store.get(&t).await)?;
  not_found("get_schema", store.get_schema(&t).await)?;
  not_found("get_batches", store.get_batches(&t).await)?;
  not_found("scan_stream", store.scan_stream(&t, &request).await)?;
  not_found(
    "append_batches",
    store.append_batches(&t, vec![ids(&[1])]).await,
  )?;
  not_found("truncate", store.truncate(&t).await)?;
  not_found("update_schema", store.update_schema(&t, schema()).await)?;
  not_found("remove", store.remove(&t).await)?;
  not_found("copy", store.copy(&t, path("u")).await)?;
  not_found("rename", store.rename(&t, path("u")).await)?;
  // The defaults of these answer without looking.
  let every = lit(true);
  match store.version(&t).await {
    Ok(None) => {}
    version => not_found("version", version)?,
  }
  match store.delete_where(&t, &every).await {
    Ok(None) => {}
    deleted => not_found("delete_where", deleted)?,
  }
  let set = [("size".to_string(), lit(1_i64))];
  match store.update_where(&t, &set, None).await {
    Ok(None) => {}
    updated => not_found("update_where", updated)?,
  }
  ensure!(
    !ok("contains", store.contains(&t).await)?,
    "a refused call created the dataset"
  );
  Ok(())
}

async fn put(store: Arc<dyn Store>) -> Checked {
  let t = path("t");
  let first = [ids(&[1, 2]), people(&[(3, Some("c"), Some(30))])];
  filled(&*store, &first).await?;
  holds(&*store, &t, &schema(), &first).await?;
  ensure!(
    ok("contains", store.contains(&t).await)?,
    "contains is false"
  );

  // A path with fewer segments is another dataset.
  let short = DataPath::new(vec!["t".to_string()]);
  ok(
    "put",
    store.put(short.clone(), schema(), vec![ids(&[9])]).await,
  )?;
  holds(&*store, &t, &schema(), &first).await?;
  holds(&*store, &short, &schema(), &[ids(&[9])]).await?;

  // Overwriting replaces the rows and the schema.
  let number: ArrayRef = Arc::new(Int64Array::from(vec![7]));
  let other = RecordBatch::try_from_iter([("n", number)]).map_err(|e| e.to_string())?;
  let replaced = store.put(t.clone(), other.schema(), vec![other.clone()]);
  ok("put over a dataset", replaced.await)?;
  holds(&*store, &t, &other.schema(), &[other]).await
}

async fn put_no_rows(store: Arc<dyn Store>) -> Checked {
  let t = path("t");
  filled(&*store, &[]).await?;
  ensure!(
    ok("contains", store.contains(&t).await)?,
    "a dataset with no rows does not exist"
  );
  holds(&*store, &t, &schema(), &[]).await?;
  let total = ok("get", store.get(&t).await)?.total_records;
  ensure!(
    matches!(total, None | Some(0)),
    "total_records is {total:?}"
  );
  ok(
    "append_batches",
    store.append_batches(&t, vec![ids(&[1])]).await,
  )?;
  holds(&*store, &t, &schema(), &[ids(&[1])]).await
}

async fn list(store: Arc<dyn Store>) -> Checked {
  let other = DataPath::new(vec!["elsewhere".to_string(), "t".to_string()]);
  filled(&*store, &[ids(&[1, 2])]).await?;
  ok("put", store.put(other.clone(), schema(), vec![]).await)?;

  let mut listed = ok("list", store.list(None).await)?;
  listed.sort_by_key(|d| d.path.segments().to_vec());
  let paths: Vec<&DataPath> = listed.iter().map(|d| &d.path).collect();
  ensure!(paths == [&path("t"), &other], "list returned {paths:?}");
  let dataset = &listed[0];
  ensure!(
    same_columns(&dataset.schema, &schema()),
    "list returned the schema {:?}",
    dataset.schema
  );
  let total = dataset.total_records;
  ensure!(
    matches!(total, None | Some(2)),
    "list counts {total:?} rows of 2"
  );

  // The filter is a hint: what it names is listed, whatever else is.
  let narrowed = ok("list", store.list(Some("contract")).await)?;
  ensure!(
    narrowed.iter().any(|d| d.path == path("t")),
    "list with a filter leaves out a dataset it names"
  );
  Ok(())
}

async fn append(store: Arc<dyn Store>) -> Checked {
  let t = path("t");
  filled(&*store, &[ids(&[1])]).await?;
  let more = vec![ids(&[2]), people(&[(3, Some("c"), Some(30))])];
  ok(
    "append_batches",
    store.append_batches(&t, more.clone()).await,
  )?;
  ok(
    "append_batches of none",
    store.append_batches(&t, vec![]).await,
  )?;
  let all = [vec![ids(&[1])], more].concat();
  holds(&*store, &t, &schema(), &all).await?;
  let total = ok("get", store.get(&t).await)?.total_records;
  ensure!(
    matches!(total, None | Some(3)),
    "get counts {total:?} rows of 3"
  );
  Ok(())
}

/// A store may take a batch that does not match, but one it refuses must change nothing.
async fn refused_write(store: Arc<dyn Store>) -> Checked {
  let t = path("t");
  let before = [ids(&[1, 2])];
  let mixed = || vec![ids(&[3]), misfit()];
  for call in ["put", "put_if_version", "append_batches"] {
    filled(&*store, &before).await?;
    let written = match call {
      "put" => store.put(t.clone(), schema(), mixed()).await,
      "put_if_version" => match ok("version", store.version(&t).await)? {
        Some(at) => {
          store
            .put_if_version(t.clone(), &at, schema(), mixed())
            .await
        }
        None => continue,
      },
      _ => store.append_batches(&t, mixed()).await,
    };
    let Err(e) = written else { continue };
    ensure!(
      matches!(e.kind(), Error::InvalidRequest(_)),
      "{call} of a batch off the schema returned {e:?}, not InvalidRequest"
    );
    let held = holds(&*store, &t, &schema(), &before).await;
    held.map_err(|e| format!("a refused {call} changed the dataset: {e}"))?;
  }

  let created = store.create_if_absent(path("u"), schema(), mixed()).await;
  ensure!(
    created.is_ok() || !ok("contains", store.contains(&path("u")).await)?,
    "a refused create_if_absent left a dataset"
  );
  Ok(())
}

async fn create(store: Arc<dyn Store>) -> Checked {
  let t = path("t");
  let first = store.create_if_absent(t.clone(), schema(), vec![ids(&[1])]);
  ensure!(ok("create_if_absent", first.await)?, "it created nothing");
  let second = store.create_if_absent(t.clone(), schema(), vec![ids(&[2])]);
  ensure!(
    !ok("create_if_absent", second.await)?,
    "it says it created a dataset that was there"
  );
  holds(&*store, &t, &schema(), &[ids(&[1])]).await
}

async fn ingest(store: Arc<dyn Store>) -> Checked {
  let t = path("t");
  let ingest = |batches| store.ingest(&t, schema(), batches, Bytes::new());
  ok("the first ingest", ingest(vec![ids(&[1])]).await)?;

  // The client's columns come in its own order, and may leave out one that takes nulls.
  let row = people(&[(2, None, Some(20))]);
  let reordered = row.project(&[2, 0]).map_err(|e| e.to_string())?;
  ok("ingest of reordered columns", ingest(vec![reordered]).await)?;
  let both = [ids(&[1]), row];
  holds(&*store, &t, &schema(), &both).await?;

  // One batch that does not fit refuses the whole call.
  match ingest(vec![ids(&[3]), misfit()]).await {
    Err(e) if matches!(e.kind(), Error::InvalidRequest(_)) => {}
    Err(e) => return Err(format!("a misfit returned {e:?}, not InvalidRequest")),
    Ok(_) => return Err("it took a batch that does not fit".to_string()),
  }
  let held = holds(&*store, &t, &schema(), &both).await;
  held.map_err(|e| format!("a refused ingest changed the dataset: {e}"))
}

/// Many writers ingest into a dataset none has made yet, and no row is lost.
async fn first_writes(store: Arc<dyn Store>) -> Checked {
  let writers = (0..WRITERS).map(|id| {
    let store = Arc::clone(&store);
    tokio::spawn(async move {
      let batch = vec![ids(&[id])];
      store
        .ingest(&path("t"), schema(), batch, Bytes::new())
        .await
    })
  });
  for written in join_all(writers).await {
    ok("ingest", written.map_err(|e| e.to_string())?)?;
  }
  let every: Vec<i64> = (0..WRITERS).collect();
  holds(&*store, &path("t"), &schema(), &[ids(&every)]).await
}

async fn atomic_create(store: Arc<dyn Store>) -> Checked {
  let writers = (0..WRITERS).map(|id| {
    let store = Arc::clone(&store);
    tokio::spawn(async move {
      let created = store.create_if_absent(path("t"), schema(), vec![ids(&[id])]);
      (id, created.await)
    })
  });
  let mut won = Vec::new();
  for created in join_all(writers).await {
    let (id, created) = created.map_err(|e| e.to_string())?;
    if ok("create_if_absent", created)? {
      won.push(id);
    }
  }
  ensure!(
    won.len() == 1,
    "{} callers say they created the dataset",
    won.len()
  );
  holds(&*store, &path("t"), &schema(), &[ids(&won)]).await
}

/// Every write gives the dataset a version it has not had.
async fn versions(store: Arc<dyn Store>) -> Checked {
  let t = path("t");
  filled(&*store, &[ids(&[1])]).await?;
  let Some(mut current) = ok("version", store.version(&t).await)? else {
    return Ok(());
  };
  let again = ok("version", store.version(&t).await)?;
  ensure!(
    again.as_ref() == Some(&current),
    "the version changed without a write"
  );
  let mut seen = vec![current.clone()];
  let set = [("size".to_string(), lit(1_i64))];
  for write in [
    "append_batches",
    "delete_where",
    "update_where",
    "update_schema",
    "put_if_version",
    "copy",
    "rename",
    "truncate",
    "remove and put",
    "put",
  ] {
    let wrote = match write {
      "append_batches" => {
        ok(write, store.append_batches(&t, vec![ids(&[2])]).await)?;
        true
      }
      "delete_where" => {
        let one = col("id").eq(lit(2_i64));
        ok(write, store.delete_where(&t, &one).await)?.is_some()
      }
      "update_where" => ok(write, store.update_where(&t, &set, None).await)?.is_some(),
      "update_schema" => store.update_schema(&t, wider()).await.is_ok(),
      "put_if_version" => {
        let written = store.put_if_version(t.clone(), &current, schema(), vec![ids(&[1])]);
        ok(write, written.await)?;
        true
      }
      "copy" | "rename" => {
        ok("put", store.put(path("u"), schema(), vec![ids(&[5])]).await)?;
        ok(
          write,
          match write {
            "copy" => store.copy(&path("u"), t.clone()).await,
            _ => store.rename(&path("u"), t.clone()).await,
          },
        )?;
        true
      }
      "truncate" => {
        ok(write, store.truncate(&t).await)?;
        true
      }
      "remove and put" => {
        ok("remove", store.remove(&t).await)?;
        filled(&*store, &[ids(&[6])]).await?;
        true
      }
      _ => {
        filled(&*store, &[ids(&[1])]).await?;
        true
      }
    };
    if !wrote {
      continue;
    }
    let version = ok("version", store.version(&t).await)?;
    current = version.ok_or_else(|| format!("no version after {write}"))?;
    ensure!(
      !seen.contains(&current),
      "{write} left or brought back the version {current:?}"
    );
    seen.push(current.clone());
  }

  for stale in &seen[..seen.len() - 1] {
    let written = store.put_if_version(t.clone(), stale, schema(), vec![ids(&[9])]);
    aborted("put_if_version at an old version", written.await)?;
  }
  holds(&*store, &t, &schema(), &[ids(&[1])]).await?;

  // One of the writers that read the same version wins.
  let writers = (0..WRITERS).map(|id| {
    let (store, current) = (Arc::clone(&store), current.clone());
    tokio::spawn(async move {
      let batch = vec![ids(&[id])];
      let written = store.put_if_version(path("t"), &current, schema(), batch);
      (id, written.await)
    })
  });
  let mut won = Vec::new();
  for written in join_all(writers).await {
    match written.map_err(|e| e.to_string())? {
      (id, Ok(())) => won.push(id),
      (_, lost) => aborted("put_if_version against another writer", lost)?,
    }
  }
  ensure!(
    won.len() == 1,
    "{} writers replaced the same version",
    won.len()
  );
  holds(&*store, &t, &schema(), &[ids(&won)]).await?;

  ok("remove", store.remove(&t).await)?;
  let gone = store.put_if_version(t.clone(), &current, schema(), vec![]);
  aborted("put_if_version of a removed dataset", gone.await)?;
  ensure!(
    !ok("contains", store.contains(&t).await)?,
    "put_if_version brought a removed dataset back"
  );
  Ok(())
}

fn aborted(call: &str, result: crate::Result<()>) -> Checked {
  match result {
    Err(e) if matches!(e.kind(), Error::Aborted(_)) => Ok(()),
    Err(e) => Err(format!("{call} returned {e:?}, not Aborted")),
    Ok(()) => Err(format!("{call} succeeded, not Aborted")),
  }
}

async fn truncate_and_remove(store: Arc<dyn Store>) -> Checked {
  let t = path("t");
  filled(&*store, &[ids(&[1, 2])]).await?;
  ok("put", store.put(path("u"), schema(), vec![ids(&[5])]).await)?;
  ok("truncate", store.truncate(&t).await)?;
  holds(&*store, &t, &schema(), &[]).await?;
  ok("remove", store.remove(&t).await)?;
  ensure!(
    !ok("contains", store.contains(&t).await)?,
    "a removed dataset is still there"
  );
  not_found("get after remove", store.get(&t).await)?;
  not_found("a second remove", store.remove(&t).await)?;
  holds(&*store, &path("u"), &schema(), &[ids(&[5])]).await
}

/// What was at the destination goes, its schema included.
async fn copy_and_rename(store: Arc<dyn Store>) -> Checked {
  let (t, u) = (path("t"), path("u"));
  let other = misfit();
  let replace_u = || store.put(u.clone(), other.schema(), vec![other.clone()]);
  filled(&*store, &[ids(&[1])]).await?;
  ok("put", replace_u().await)?;
  ok("copy", store.copy(&t, u.clone()).await)?;
  holds(&*store, &u, &schema(), &[ids(&[1])]).await?;
  // The two are apart from then on.
  ok(
    "append_batches",
    store.append_batches(&t, vec![ids(&[2])]).await,
  )?;
  holds(&*store, &u, &schema(), &[ids(&[1])]).await?;

  ok("put", replace_u().await)?;
  ok("rename", store.rename(&t, u.clone()).await)?;
  holds(&*store, &u, &schema(), &[ids(&[1, 2])]).await?;
  not_found("get after rename", store.get(&t).await)
}

/// [`schema`] with a column added that takes nulls.
fn wider() -> SchemaRef {
  let mut fields: Vec<Arc<Field>> = schema().fields().iter().cloned().collect();
  fields.push(Arc::new(Field::new("added", DataType::Int64, true)));
  Arc::new(Schema::new(fields))
}

/// A store may refuse a change it cannot make, and must then keep the schema it has.
async fn update_schema(store: Arc<dyn Store>) -> Checked {
  let t = path("t");
  filled(&*store, &[ids(&[1])]).await?;
  let expected = match store.update_schema(&t, wider()).await {
    Ok(()) => wider(),
    Err(_) => schema(),
  };
  let row = ok("conform_batch", conform_batch(&ids(&[1]), &expected))?;
  holds(&*store, &t, &expected, &[row]).await
}

/// Rows on both sides of `size > 15`, and one it is null for.
fn sized() -> RecordBatch {
  people(&[
    (1, Some("a"), Some(10)),
    (2, Some("b"), Some(20)),
    (3, Some("c"), None),
    (4, Some("d"), Some(40)),
  ])
}

fn large() -> Expr {
  col("size").gt(lit(15_i64))
}

async fn delete_where(store: Arc<dyn Store>) -> Checked {
  let t = path("t");
  filled(&*store, &[sized()]).await?;
  let Some(deleted) = ok("delete_where", store.delete_where(&t, &large()).await)? else {
    let held = holds(&*store, &t, &schema(), &[sized()]).await;
    return held.map_err(|e| format!("it returned None but changed the dataset: {e}"));
  };
  ensure!(deleted == 2, "it says it deleted {deleted} rows of 2");
  let kept = people(&[(1, Some("a"), Some(10)), (3, Some("c"), None)]);
  holds(&*store, &t, &schema(), &[kept]).await
}

async fn update_where(store: Arc<dyn Store>) -> Checked {
  let t = path("t");
  filled(&*store, &[sized()]).await?;
  // Each value is computed from the row as it was, so this swaps the two.
  let swap = [
    ("id".to_string(), col("size")),
    ("size".to_string(), col("id")),
  ];
  let updated = store.update_where(&t, &swap, Some(&large())).await;
  let Some(updated) = ok("update_where", updated)? else {
    let held = holds(&*store, &t, &schema(), &[sized()]).await;
    return held.map_err(|e| format!("it returned None but changed the dataset: {e}"));
  };
  ensure!(updated == 2, "it says it updated {updated} rows of 2");
  let swapped = [people(&[
    (1, Some("a"), Some(10)),
    (20, Some("b"), Some(2)),
    (3, Some("c"), None),
    (40, Some("d"), Some(4)),
  ])];
  holds(&*store, &t, &schema(), &swapped).await?;

  // `id` takes no nulls, and one row's `size` is null.
  let refused = store.update_where(&t, &swap[..1], None).await;
  match refused {
    Ok(None) => {}
    Err(e) if matches!(e.kind(), Error::InvalidRequest(_)) => {}
    refused => {
      return Err(format!(
        "a null for a required column returned {refused:?}, not InvalidRequest"
      ));
    }
  }
  let held = holds(&*store, &t, &schema(), &swapped).await;
  held.map_err(|e| format!("a refused update changed the dataset: {e}"))
}

/// A scan opened before a write reads the dataset as it was before it or after it.
async fn scan_during_write(store: Arc<dyn Store>) -> Checked {
  let t = path("t");
  let old = [ids(&[1, 2]), ids(&[3, 4]), ids(&[5, 6])];
  let new = [ids(&[11, 12]), ids(&[13, 14])];
  for (write, after) in [
    ("put", new.to_vec()),
    ("append_batches", [&old[..], &new[..]].concat()),
    ("truncate", vec![]),
  ] {
    filled(&*store, &old).await?;
    let request = ScanRequest::default();
    let mut scan = ok("scan_stream", store.scan_stream(&t, &request).await)?;
    let mut read = Vec::new();
    if let Some(batch) = scan.next().await {
      let batch = batch.map_err(|e| format!("a batch failed: {e}"))?;
      read.push(ok("conform_batch", conform_batch(&batch, &schema()))?);
    }
    // In a task of its own: a store may hold the write until the scan ends.
    let writing = tokio::spawn({
      let (store, t, new) = (Arc::clone(&store), t.clone(), new.to_vec());
      async move {
        match write {
          "put" => store.put(t, schema(), new).await,
          "append_batches" => store.append_batches(&t, new).await,
          _ => store.truncate(&t).await,
        }
      }
    });
    tokio::time::sleep(Duration::from_millis(20)).await;
    let rest = collect(scan, &schema()).await;
    read.extend(rest.map_err(|e| format!("a scan during {write}: {e}"))?);
    ok(write, writing.await.map_err(|e| e.to_string())?)?;

    let rows = text(&read).map_err(|e| e.to_string())?;
    let whole = [text(&old), text(&after)];
    ensure!(
      whole.iter().any(|w| w.as_ref().is_ok_and(|w| *w == rows)),
      "a scan during {write} read {rows:?}, which the dataset never held"
    );
    holds(&*store, &t, &schema(), &after).await?;
  }
  Ok(())
}

async fn schemas(store: Arc<dyn Store>) -> Checked {
  let name = "contract";
  let exists = async || ok("schema_exists", store.schema_exists(name).await);
  ensure!(!exists().await?, "a schema exists before it is created");
  ok("create_schema", store.create_schema(name).await)?;
  ensure!(exists().await?, "a created schema does not exist");
  let listed = ok("list_schemas", store.list_schemas().await)?;
  ensure!(listed == [name], "list_schemas returned {listed:?}");
  match store.create_schema(name).await {
    Err(e) if matches!(e.kind(), Error::AlreadyExists(_)) => {}
    again => {
      return Err(format!(
        "creating a schema twice returned {again:?}, not AlreadyExists"
      ));
    }
  }

  // Dropping a schema takes its name, not what is in it.
  filled(&*store, &[ids(&[1])]).await?;
  let dropped = ok("drop_schema", store.drop_schema(name).await)?;
  ensure!(dropped, "drop_schema says the schema was never created");
  ensure!(!exists().await?, "a dropped schema still exists");
  holds(&*store, &path("t"), &schema(), &[ids(&[1])]).await?;
  let again = ok("drop_schema", store.drop_schema("never").await)?;
  ensure!(!again, "drop_schema says it dropped a schema never created");

  transactions(&*store).await
}

/// The transaction hooks, which a store may leave out: the defaults return an empty id.
async fn transactions(store: &dyn Store) -> Checked {
  let begin = async || match store.begin_transaction().await {
    Err(e) if matches!(e.kind(), Error::Unimplemented(_)) => Ok(None),
    begun => ok("begin_transaction", begun).map(Some),
  };
  let Some(id) = begin().await? else {
    return Ok(());
  };
  ok("commit_transaction", store.commit_transaction(&id).await)?;
  if id.is_empty() {
    return Ok(());
  }
  aborted("a second commit", store.commit_transaction(&id).await)?;
  if let Some(id) = begin().await? {
    let ended = store.rollback_transaction(&id).await;
    ok("rollback_transaction", ended)?;
  }
  let unknown = Bytes::from_static(b"never begun");
  not_found(
    "rollback of an unknown transaction",
    store.rollback_transaction(&unknown).await,
  )
}

/// The reading half: what each read returns for a dataset that holds `expected`.
async fn reads(store: &dyn Store, path: &DataPath, expected: &[RecordBatch]) -> Checked {
  let schema = expected[0].schema();
  let rows: usize = expected.iter().map(RecordBatch::num_rows).sum();
  holds(store, path, &schema, expected).await?;
  ensure!(
    ok("contains", store.contains(path).await)?,
    "contains is false"
  );
  let dataset = ok("get", store.get(path).await)?;
  ensure!(dataset.path == *path, "get returned {}", dataset.path);
  ensure!(
    same_columns(&dataset.schema, &schema),
    "get returned the schema {:?}, not {schema:?}",
    dataset.schema
  );
  let total = dataset.total_records;
  ensure!(
    total.is_none_or(|total| total == rows as u64),
    "get counts {total:?} rows of {rows}"
  );
  let listed = ok("list", store.list(None).await)?;
  ensure!(
    listed.iter().any(|d| d.path == *path),
    "list leaves out {path}"
  );
  projections(store, path, expected).await?;
  filters(store, path, expected).await?;
  statistics(store, path, &[], expected).await
}

/// Every column, each one alone, all of them reversed, and none.
async fn projections(store: &dyn Store, path: &DataPath, expected: &[RecordBatch]) -> Checked {
  let width = expected[0].num_columns();
  let rows: usize = expected.iter().map(RecordBatch::num_rows).sum();
  let mut wanted: Vec<Option<Vec<usize>>> = vec![None, Some((0..width).rev().collect())];
  wanted.extend((0..width).map(|column| Some(vec![column])));
  for projection in &wanted {
    let project = |batch: &RecordBatch| match projection {
      Some(columns) => batch.project(columns),
      None => Ok(batch.clone()),
    };
    let batches: std::result::Result<Vec<_>, _> = expected.iter().map(project).collect();
    let batches = batches.map_err(|e| e.to_string())?;
    let all = text(&batches).map_err(|e| e.to_string())?;
    for limit in [None, Some(0), Some(1), Some(rows)] {
      let request = ScanRequest::new(projection.as_deref(), &[], limit);
      let scan = format!("scan_stream of {projection:?} with the limit {limit:?}");
      let stream = ok(&scan, store.scan_stream(path, &request).await)?;
      let read = collect(stream, &batches[0].schema()).await;
      let read = read.map_err(|e| format!("{scan}: {e}"))?;
      let read = text(&read).map_err(|e| e.to_string())?;
      ensure!(
        read.len() >= limit.unwrap_or(rows).min(rows) && within(&read, &all),
        "{scan} read {read:?} of {all:?}"
      );
    }
  }

  for limit in [None, Some(1)] {
    let counted = count(store, path, &[], limit).await?;
    ensure!(
      counted <= rows && counted >= limit.unwrap_or(rows).min(rows),
      "scan_stream of no column with the limit {limit:?} counted {counted} rows of {rows}"
    );
  }
  Ok(())
}

/// Whether every row of `rows` is in `all`, as many times at most. Both are sorted.
fn within(rows: &Rows, all: &Rows) -> bool {
  let mut all = all.iter();
  rows.iter().all(|row| all.any(|other| other == row))
}

/// The rows a scan of no column counts.
async fn count(
  store: &dyn Store,
  path: &DataPath,
  filters: &[Expr],
  limit: Option<usize>,
) -> std::result::Result<usize, String> {
  let request = ScanRequest::new(Some(&[]), filters, limit);
  let stream = ok(
    "scan_stream of no column",
    store.scan_stream(path, &request).await,
  )?;
  let read: std::result::Result<Vec<RecordBatch>, _> = stream.try_collect().await;
  let read = read.map_err(|e| format!("scan_stream of no column: {e}"))?;
  ensure!(
    read.iter().all(|batch| batch.num_columns() == 0),
    "scan_stream of no column returned columns"
  );
  Ok(read.iter().map(RecordBatch::num_rows).sum())
}

/// `column = value` for the last row's value in the first column that has one, so a store that cut
/// the rows off before it filtered them would miss it.
async fn filters(store: &dyn Store, path: &DataPath, expected: &[RecordBatch]) -> Checked {
  let last = expected.iter().rfind(|batch| batch.num_rows() > 0);
  let value = last.and_then(|batch| {
    let columns = batch.columns().iter().enumerate();
    columns
      .filter(|(_, column)| !column.data_type().is_nested())
      .find_map(|(i, column)| {
        let value = ScalarValue::try_from_array(column, batch.num_rows() - 1).ok()?;
        (!value.is_null()).then_some((i, value))
      })
  });
  let Some((column, value)) = value else {
    return Ok(());
  };
  let schema = expected[0].schema();
  let name = Column::from_name(schema.field(column).name());
  let filter = Expr::Column(name).eq(Expr::Literal(value.clone(), None));
  let mut matching = Vec::new();
  for batch in expected {
    let keep: Vec<u32> = (0..batch.num_rows())
      .filter(|row| {
        ScalarValue::try_from_array(batch.column(column), *row).is_ok_and(|v| v == value)
      })
      .map(|row| row as u32)
      .collect();
    let taken = datafusion::arrow::compute::take_record_batch(batch, &UInt32Array::from(keep));
    matching.push(taken.map_err(|e| e.to_string())?);
  }
  filtered(store, path, filter, &matching, expected).await
}

/// Filters over a column with a null. `DELETE` sends the second kind, which a null row matches.
async fn null_filters(store: Arc<dyn Store>) -> Checked {
  let t = path("t");
  let all = [sized()];
  filled(&*store, &all).await?;
  let above = [people(&[
    (2, Some("b"), Some(20)),
    (4, Some("d"), Some(40)),
  ])];
  filtered(&*store, &t, large(), &above, &all).await?;
  let rest = [people(&[(1, Some("a"), Some(10)), (3, Some("c"), None)])];
  filtered(&*store, &t, large().is_not_true(), &rest, &all).await
}

/// Check a scan of the rows `all` that `filter` is pushed down to, when `matching` are the ones it
/// is true for.
async fn filtered(
  store: &dyn Store,
  path: &DataPath,
  filter: Expr,
  matching: &[RecordBatch],
  all: &[RecordBatch],
) -> Checked {
  let answers = store.filter_pushdown(path, &[&filter, &filter]);
  ensure!(
    answers.len() == 2,
    "filter_pushdown gave {} answers for 2 filters",
    answers.len()
  );
  if answers[0] == TableProviderFilterPushDown::Unsupported {
    return Ok(());
  }
  let schema = all[0].schema();
  let filters = [filter];
  let filter = &filters[0];
  statistics(store, path, &filters, matching).await?;

  let wanted = text(matching).map_err(|e| e.to_string())?;
  let all = text(all).map_err(|e| e.to_string())?;
  let scan = async |limit| {
    let request = ScanRequest::new(None, &filters, limit);
    let stream = ok(
      "scan_stream with a filter",
      store.scan_stream(path, &request).await,
    )?;
    text(&collect(stream, &schema).await?).map_err(|e| e.to_string())
  };
  let read = scan(None).await?;
  ensure!(
    within(&wanted, &read) && within(&read, &all),
    "scan_stream with {filter} read {read:?}, which leaves out rows that match"
  );
  if answers[0] != TableProviderFilterPushDown::Exact {
    return Ok(());
  }
  ensure!(
    read == wanted,
    "scan_stream reports {filter} exact but read {read:?}"
  );
  // The limit reaches the store only with exact filters, and counts the rows that match.
  let read = scan(Some(1)).await?;
  ensure!(
    read.len() >= wanted.len().min(1) && within(&read, &wanted),
    "scan_stream with {filter} and the limit 1 read {read:?} of {wanted:?}"
  );
  // The filter's column is not among those read.
  let counted = count(store, path, &filters, None).await?;
  ensure!(
    counted == wanted.len(),
    "scan_stream of no column counts {counted} rows that match {filter}, not {}",
    wanted.len()
  );
  Ok(())
}

/// Statistics marked exact answer a query without a scan, so they must be those of `rows`, the ones
/// that match `filters`.
async fn statistics(
  store: &dyn Store,
  path: &DataPath,
  filters: &[Expr],
  rows: &[RecordBatch],
) -> Checked {
  let found = ok(
    "scan_statistics",
    store.scan_statistics(path, filters).await,
  )?;
  let Some(found) = found else {
    return Ok(());
  };
  let total: usize = rows.iter().map(RecordBatch::num_rows).sum();
  if let Precision::Exact(counted) = found.num_rows {
    ensure!(
      counted == total,
      "scan_statistics counts exactly {counted} rows of {total}"
    );
  }
  let schema = rows[0].schema();
  // The engine keeps only the row count when these do not line up.
  if found.column_statistics.len() != schema.fields().len() {
    return Ok(());
  }
  for (i, column) in found.column_statistics.iter().enumerate() {
    let name = schema.field(i).name();
    let mut values = Vec::new();
    for batch in rows {
      for row in 0..batch.num_rows() {
        let value = ScalarValue::try_from_array(batch.column(i), row);
        values.push(value.map_err(|e| e.to_string())?);
      }
    }
    let nulls = values.iter().filter(|value| value.is_null()).count();
    if let Precision::Exact(counted) = column.null_count {
      ensure!(
        counted == nulls,
        "scan_statistics counts exactly {counted} nulls of {nulls} in {name}"
      );
    }
    values.retain(|value| !value.is_null());
    for (bound, end, beyond) in [
      (&column.min_value, "min", Ordering::Less),
      (&column.max_value, "max", Ordering::Greater),
    ] {
      // The engine drops a bound of another type.
      let Precision::Exact(bound) = bound else {
        continue;
      };
      if bound.is_null() || bound.data_type() != *schema.field(i).data_type() {
        continue;
      }
      let passed = values.iter().any(|v| v.partial_cmp(bound) == Some(beyond));
      ensure!(
        !passed && values.contains(bound),
        "scan_statistics gives {bound} as the exact {end} of {name}"
      );
    }
  }
  Ok(())
}

#[cfg(test)]
mod tests {
  use std::panic::AssertUnwindSafe;

  use async_trait::async_trait;
  use datafusion::common::Statistics;
  use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
  use tokio::sync::RwLock;

  use super::*;
  use crate::{Dataset, DatasetVersion, MemoryStore, Result, project_stream};

  /// One way a store can break its contract.
  #[derive(Clone, Copy, Debug, PartialEq)]
  enum Fault {
    None,
    MissingIsInternal,
    CountsWrong,
    ListForgets,
    PutHalf,
    AppendHalf,
    CreateReplaces,
    TruncateRemoves,
    RenameCopies,
    SchemaTwice,
    DropSchemaRemoves,
    ProjectionIgnored,
    LimitShort,
    ExactIgnored,
    StatisticsWrong,
    VersionStays,
    VersionUnchecked,
    DeletesNulls,
    EmptyIsMissing,
    IngestHalf,
    IngestRaces,
    CreateRaces,
    ScanIsLive,
    LimitBeforeFilter,
    ExactDropsNulls,
    UpdatesInTurn,
    SchemaHalfChanged,
    /// Not a fault: a write waits until the scans open on the store end.
    ScanHoldsWrites,
  }

  /// A store that keeps every default a method has, but for the one its fault is in.
  struct Faulty {
    inner: Arc<MemoryStore>,
    fault: Fault,
    scans: Arc<RwLock<()>>,
  }

  impl Faulty {
    fn is(&self, fault: Fault) -> bool {
      self.fault == fault
    }

    /// The lock a write takes: scans hold it only in the store that makes writes wait.
    async fn write(&self) -> tokio::sync::RwLockWriteGuard<'_, ()> {
      self.scans.write().await
    }

    fn fits(batches: &[RecordBatch], schema: &SchemaRef) -> usize {
      let fits = |b: &&RecordBatch| b.schema_ref().fields() == schema.fields();
      batches.iter().take_while(fits).count()
    }
  }

  #[async_trait]
  impl Store for Faulty {
    async fn list(&self, schema_filter: Option<&str>) -> Result<Vec<Dataset>> {
      let mut listed = self.inner.list(schema_filter).await?;
      if self.is(Fault::ListForgets) {
        listed.pop();
      }
      Ok(listed)
    }

    async fn get(&self, path: &DataPath) -> Result<Dataset> {
      match self.inner.get(path).await {
        Err(_) if self.is(Fault::MissingIsInternal) => Err(Error::Internal("lost".to_string())),
        Ok(dataset) if self.is(Fault::CountsWrong) => Ok(dataset.with_total_records(99)),
        got => got,
      }
    }

    async fn get_schema(&self, path: &DataPath) -> Result<SchemaRef> {
      self.inner.get_schema(path).await
    }

    async fn get_batches(&self, path: &DataPath) -> Result<SendableRecordBatchStream> {
      self.inner.get_batches(path).await
    }

    async fn scan_stream(
      &self,
      path: &DataPath,
      req: &ScanRequest<'_>,
    ) -> Result<SendableRecordBatchStream> {
      let schema = self.inner.get_schema(path).await?;
      let batches: SendableRecordBatchStream = match self.fault {
        Fault::ScanIsLive => {
          let (inner, path) = (Arc::clone(&self.inner), path.clone());
          let live = futures::stream::unfold(0, move |n| {
            let (inner, path) = (Arc::clone(&inner), path.clone());
            async move {
              let batches = inner.get_batches(&path).await.ok()?;
              let batch = batches.skip(n).next().await?;
              Some((batch, n + 1))
            }
          });
          Box::pin(RecordBatchStreamAdapter::new(schema.clone(), live))
        }
        Fault::ScanHoldsWrites => {
          let held = Arc::clone(&self.scans).read_owned().await;
          let batches = self.inner.get_batches(path).await?;
          let batches = batches.inspect(move |_| {
            let _ = &held;
          });
          Box::pin(RecordBatchStreamAdapter::new(schema.clone(), batches))
        }
        _ => self.inner.get_batches(path).await?,
      };
      if matches!(
        self.fault,
        Fault::LimitBeforeFilter | Fault::ExactDropsNulls
      ) && !req.filters.is_empty()
      {
        let early = match self.fault {
          Fault::LimitBeforeFilter => req.limit,
          _ => None,
        };
        let read = project_stream(batches, &ScanRequest::new(None, &[], early))?;
        let read: Vec<RecordBatch> = read.try_collect().await.unwrap();
        let kept = MemoryStore::new();
        kept.put(path.clone(), schema, read).await?;
        for filter in req.filters {
          let mut drop = filter.clone().is_not_true();
          if self.is(Fault::ExactDropsNulls) {
            drop = drop.or(col("size").is_null());
          }
          kept.delete_where(path, &drop).await?;
        }
        let batches = kept.get_batches(path).await?;
        return project_stream(batches, &ScanRequest::new(req.projection, &[], req.limit));
      }
      let limit = match req.limit {
        Some(limit) if self.is(Fault::LimitShort) => Some(limit.saturating_sub(1)),
        limit => limit,
      };
      let projection = req
        .projection
        .filter(|_| !self.is(Fault::ProjectionIgnored));
      project_stream(batches, &ScanRequest::new(projection, &[], limit))
    }

    fn filter_pushdown(&self, _: &DataPath, filters: &[&Expr]) -> Vec<TableProviderFilterPushDown> {
      let answer = match self.fault {
        Fault::ExactIgnored | Fault::LimitBeforeFilter | Fault::ExactDropsNulls => {
          TableProviderFilterPushDown::Exact
        }
        _ => TableProviderFilterPushDown::Inexact,
      };
      vec![answer; filters.len()]
    }

    async fn scan_statistics(&self, path: &DataPath, _: &[Expr]) -> Result<Option<Statistics>> {
      if !self.is(Fault::StatisticsWrong) {
        return Ok(None);
      }
      let schema = self.inner.get_schema(path).await?;
      let mut statistics = Statistics::new_unknown(&schema);
      statistics.column_statistics[0].max_value = Precision::Exact(ScalarValue::Int64(Some(1)));
      Ok(Some(statistics))
    }

    async fn put(
      &self,
      path: DataPath,
      schema: SchemaRef,
      mut batches: Vec<RecordBatch>,
    ) -> Result<()> {
      let _writes = self.write().await;
      if self.is(Fault::EmptyIsMissing) && batches.is_empty() {
        return Ok(());
      }
      let fit = Self::fits(&batches, &schema);
      let refused = fit < batches.len();
      if refused && self.is(Fault::PutHalf) {
        batches.truncate(fit);
        self.inner.put(path.clone(), schema, batches).await?;
      } else if !refused {
        return self.inner.put(path, schema, batches).await;
      }
      Err(Error::InvalidRequest(format!(
        "a batch does not fit {path}"
      )))
    }

    async fn version(&self, path: &DataPath) -> Result<Option<DatasetVersion>> {
      match self.fault {
        Fault::VersionStays => Ok(Some(DatasetVersion::new("1"))),
        Fault::VersionUnchecked => self.inner.version(path).await,
        _ => Ok(None),
      }
    }

    async fn delete_where(&self, path: &DataPath, predicate: &Expr) -> Result<Option<u64>> {
      if !self.is(Fault::DeletesNulls) {
        return Ok(None);
      }
      let or_null = predicate.clone().is_not_false();
      self.inner.delete_where(path, &or_null).await
    }

    async fn create_if_absent(
      &self,
      path: DataPath,
      schema: SchemaRef,
      batches: Vec<RecordBatch>,
    ) -> Result<bool> {
      if self.contains(&path).await? && !self.is(Fault::CreateReplaces) {
        return Ok(false);
      }
      if self.is(Fault::CreateRaces) {
        tokio::time::sleep(Duration::from_millis(20)).await;
      }
      self.put(path, schema, batches).await?;
      Ok(true)
    }

    async fn ingest(
      &self,
      path: &DataPath,
      schema: SchemaRef,
      batches: Vec<RecordBatch>,
      _: Bytes,
    ) -> Result<Bytes> {
      let _lock = match self.fault {
        Fault::IngestRaces => None,
        _ => Some(crate::store::lock_table(path).await),
      };
      let held = self.contains(path).await?;
      if self.is(Fault::IngestRaces) {
        tokio::time::sleep(Duration::from_millis(20)).await;
      }
      let mut fit = Vec::new();
      for batch in &batches {
        match conform_batch(batch, &schema) {
          Err(e) if !self.is(Fault::IngestHalf) => return Err(e),
          Err(e) => {
            self.append_batches(path, fit).await?;
            return Err(e);
          }
          Ok(batch) => fit.push(batch),
        }
      }
      if held {
        self.append_batches(path, fit).await?;
      } else {
        self.put(path.clone(), schema, fit).await?;
      }
      Ok(Bytes::new())
    }

    async fn append_batches(&self, path: &DataPath, mut batches: Vec<RecordBatch>) -> Result<()> {
      let _writes = self.write().await;
      let fit = Self::fits(&batches, &self.inner.get_schema(path).await?);
      if fit < batches.len() && self.is(Fault::AppendHalf) {
        batches.truncate(fit);
        self.inner.append_batches(path, batches).await?;
        return Err(Error::InvalidRequest("a batch does not fit".to_string()));
      }
      self.inner.append_batches(path, batches).await
    }

    async fn update_where(
      &self,
      path: &DataPath,
      assignments: &[(String, Expr)],
      predicate: Option<&Expr>,
    ) -> Result<Option<u64>> {
      if !self.is(Fault::UpdatesInTurn) {
        return Ok(None);
      }
      let mut updated = None;
      for assignment in assignments {
        let one = std::slice::from_ref(assignment);
        updated = self.inner.update_where(path, one, predicate).await?;
      }
      Ok(updated)
    }

    async fn truncate(&self, path: &DataPath) -> Result<()> {
      let _writes = self.write().await;
      if self.is(Fault::TruncateRemoves) {
        return self.inner.remove(path).await;
      }
      self.inner.truncate(path).await
    }

    async fn update_schema(&self, path: &DataPath, schema: SchemaRef) -> Result<()> {
      self.inner.get(path).await?;
      if self.is(Fault::SchemaHalfChanged) {
        self.inner.update_schema(path, schema).await?;
      }
      Err(Error::Unimplemented("the schema is fixed".to_string()))
    }

    async fn contains(&self, path: &DataPath) -> Result<bool> {
      self.inner.contains(path).await
    }

    async fn remove(&self, path: &DataPath) -> Result<()> {
      self.inner.remove(path).await
    }

    async fn copy(&self, src: &DataPath, dst: DataPath) -> Result<()> {
      self.inner.copy(src, dst).await
    }

    async fn rename(&self, src: &DataPath, dst: DataPath) -> Result<()> {
      if self.is(Fault::RenameCopies) {
        return self.inner.copy(src, dst).await;
      }
      self.inner.rename(src, dst).await
    }

    async fn create_schema(&self, name: &str) -> Result<()> {
      match self.inner.create_schema(name).await {
        Err(_) if self.is(Fault::SchemaTwice) => Ok(()),
        created => created,
      }
    }

    async fn drop_schema(&self, name: &str) -> Result<bool> {
      if self.is(Fault::DropSchemaRemoves) {
        for dataset in self.inner.list(Some(name)).await? {
          self.inner.remove(&dataset.path).await?;
        }
      }
      self.inner.drop_schema(name).await
    }

    async fn list_schemas(&self) -> Result<Vec<String>> {
      self.inner.list_schemas().await
    }

    async fn schema_exists(&self, name: &str) -> Result<bool> {
      self.inner.schema_exists(name).await
    }
  }

  fn faulty(fault: Fault) -> Arc<dyn Store> {
    Arc::new(Faulty {
      inner: Arc::new(MemoryStore::new()),
      fault,
      scans: Arc::default(),
    })
  }

  async fn failure(check: impl Future<Output = ()>) -> String {
    let panicked = AssertUnwindSafe(check).catch_unwind().await;
    let panicked = panicked.expect_err("the check passed");
    panicked.downcast_ref::<String>().unwrap().clone()
  }

  #[tokio::test(flavor = "multi_thread")]
  async fn test_the_memory_store_keeps_the_contract() {
    check_store(|| async { Arc::new(MemoryStore::new()) as Arc<dyn Store> }).await;
    check_atomic_create(Arc::new(MemoryStore::new())).await;
  }

  #[tokio::test(flavor = "multi_thread")]
  async fn test_stores_that_use_what_the_contract_allows_pass() {
    check_store(|| async { faulty(Fault::None) }).await;
    check_store(|| async { faulty(Fault::ScanHoldsWrites) }).await;
  }

  #[tokio::test(flavor = "multi_thread")]
  async fn test_a_create_that_is_not_atomic_is_found() {
    let message = failure(check_atomic_create(faulty(Fault::CreateRaces))).await;
    assert!(
      message.contains("callers say they created the dataset"),
      "{message}"
    );
  }

  #[tokio::test(flavor = "multi_thread")]
  async fn test_each_fault_is_named() {
    for (fault, check) in [
      (Fault::MissingIsInternal, "a missing dataset: get returned"),
      (Fault::CountsWrong, "append_batches: get counts"),
      (Fault::ListForgets, "list: list returned"),
      (Fault::PutHalf, "a refused put changed the dataset"),
      (
        Fault::AppendHalf,
        "a refused append_batches changed the dataset",
      ),
      (Fault::CreateReplaces, "create_if_absent: it says"),
      (Fault::TruncateRemoves, "truncate and remove: get_schema"),
      (Fault::RenameCopies, "copy and rename: get after rename"),
      (Fault::SchemaTwice, "creating a schema twice"),
      (
        Fault::DropSchemaRemoves,
        "schemas and transactions: get_schema",
      ),
      (Fault::ProjectionIgnored, "reads: scan_stream of"),
      (Fault::LimitShort, "with the limit Some(1) read []"),
      (Fault::ExactIgnored, "exact but read"),
      (Fault::StatisticsWrong, "as the exact max of id"),
      (Fault::EmptyIsMissing, "put of no rows: a dataset"),
      (Fault::IngestHalf, "a refused ingest changed the dataset"),
      (Fault::IngestRaces, "concurrent first writes: contract/t"),
      (Fault::ScanIsLive, "a scan during put read"),
      (Fault::LimitBeforeFilter, "and the limit 1 read []"),
      (Fault::ExactDropsNulls, "IS NOT TRUE"),
      (Fault::UpdatesInTurn, "update_where: contract/t holds"),
      (Fault::SchemaHalfChanged, "update_schema: get_schema"),
      (Fault::VersionStays, "left or brought back the version"),
      (
        Fault::VersionUnchecked,
        "put_if_version at an old version succeeded",
      ),
      (Fault::DeletesNulls, "delete_where: it says it deleted 3"),
    ] {
      let message = failure(check_store(|| async move { faulty(fault) })).await;
      assert!(message.contains(check), "{fault:?}: {message}");
    }
  }

  #[tokio::test]
  async fn test_check_reads_finds_a_wrong_row() {
    let store = MemoryStore::new();
    filled(&store, &[ids(&[1, 2])]).await.unwrap();
    let t = path("t");
    check_reads(&store, &t, &[ids(&[2]), ids(&[1])]).await;
    let message = failure(check_reads(&store, &t, &[ids(&[1, 3])])).await;
    assert!(message.contains("contract/t holds"), "{message}");
  }

  /// A column keeps its case and its dots in the filter the store gets.
  #[tokio::test]
  async fn test_check_reads_names_columns_as_they_are() {
    let faulty = Faulty {
      inner: Arc::new(MemoryStore::new()),
      fault: Fault::LimitBeforeFilter,
      scans: Arc::default(),
    };
    let one: ArrayRef = Arc::new(Int64Array::from(vec![1]));
    let rows = RecordBatch::try_from_iter([("Some.Id", one)]).unwrap();
    let t = path("t");
    let put = faulty.put(t.clone(), rows.schema(), vec![rows.clone()]);
    put.await.unwrap();
    check_reads(&faulty, &t, &[rows]).await;
  }
}
