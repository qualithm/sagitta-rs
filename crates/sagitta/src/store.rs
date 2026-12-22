//! Storage backend trait definition.

use std::collections::HashMap;
use std::sync::{Arc, LazyLock, Mutex as StdMutex, PoisonError, Weak};

use tokio::sync::{Mutex as AsyncMutex, OwnedMutexGuard};

use crate::interceptor::InterceptContext;
use crate::{DataPath, Error, Result};
use arrow_array::{Array, ArrayRef, RecordBatch, RecordBatchOptions, new_null_array};
use arrow_schema::{DataType, SchemaRef};
use async_trait::async_trait;
use bytes::Bytes;
use datafusion::arrow::compute::{CastOptions, cast_with_options};
use datafusion::common::Statistics;
use datafusion::execution::SendableRecordBatchStream;
use datafusion::logical_expr::TableProviderFilterPushDown;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::prelude::Expr;
use futures::{StreamExt, TryStreamExt};

/// What a scan reads: the columns, the predicates offered for pruning, and a
/// row limit.
#[derive(Debug, Clone, Copy, Default)]
#[non_exhaustive]
pub struct ScanRequest<'a> {
  /// The column indices to return, in this order; `None` returns every
  /// column. An empty projection asks for row counts only: batches with no
  /// columns and the scanned number of rows.
  pub projection: Option<&'a [usize]>,
  /// Predicates DataFusion offered for pushdown. The engine re-applies every
  /// filter, so a store may honour any subset, except those
  /// [`Store::filter_pushdown`] reported `Exact`, which the store must apply
  /// before it projects: they may name columns outside `projection`.
  pub filters: &'a [Expr],
  /// The most rows the caller needs; a store may return more.
  pub limit: Option<usize>,
}

impl<'a> ScanRequest<'a> {
  /// A request for `projection` of the rows `filters` may match, up to
  /// `limit` rows.
  pub fn new(projection: Option<&'a [usize]>, filters: &'a [Expr], limit: Option<usize>) -> Self {
    Self {
      projection,
      filters,
      limit,
    }
  }
}

/// Metadata about a stored dataset.
///
/// Built with [`Dataset::new`] and the `with_*` setters, so a field added later breaks no store:
///
/// ```
/// use sagitta::arrow_schema::{Schema, SchemaRef};
/// use sagitta::{DataPath, Dataset};
///
/// let path = DataPath::new(vec!["sales".to_string()]);
/// let dataset = Dataset::new(path, SchemaRef::new(Schema::empty())).with_total_records(3);
/// assert_eq!(dataset.total_records, Some(3));
/// assert_eq!(dataset.total_bytes, None);
/// ```
///
/// ```compile_fail,E0639
/// # use sagitta::arrow_schema::{Schema, SchemaRef};
/// # use sagitta::{DataPath, Dataset};
/// let dataset = Dataset {
///   path: DataPath::new(vec!["sales".to_string()]),
///   schema: SchemaRef::new(Schema::empty()),
///   total_records: None,
///   total_bytes: None,
///   created_at: None,
///   updated_at: None,
///   tags: Default::default(),
/// };
/// ```
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct Dataset {
  /// The data path.
  pub path: DataPath,
  /// The Arrow schema.
  pub schema: SchemaRef,
  /// Total number of records, or `None` when the store does not know it cheaply. A client gets
  /// Flight's `-1`, unknown, rather than a count it could read as an empty table.
  pub total_records: Option<u64>,
  /// Total size in bytes (approximate), or `None` when unknown.
  pub total_bytes: Option<u64>,
  /// Unix timestamp (seconds) when the dataset was created, if known.
  pub created_at: Option<i64>,
  /// Unix timestamp (seconds) when the dataset was last modified, if known.
  pub updated_at: Option<i64>,
  /// Arbitrary key-value metadata tags.
  pub tags: std::collections::HashMap<String, String>,
}

impl Dataset {
  /// The dataset at `path`, with its totals and times unknown and no tags.
  pub fn new(path: DataPath, schema: SchemaRef) -> Self {
    Self {
      path,
      schema,
      total_records: None,
      total_bytes: None,
      created_at: None,
      updated_at: None,
      tags: HashMap::new(),
    }
  }

  /// Set the number of records.
  #[must_use]
  pub fn with_total_records(mut self, total_records: u64) -> Self {
    self.total_records = Some(total_records);
    self
  }

  /// Set the approximate size in bytes.
  #[must_use]
  pub fn with_total_bytes(mut self, total_bytes: u64) -> Self {
    self.total_bytes = Some(total_bytes);
    self
  }

  /// Set when the dataset was created, as a Unix timestamp in seconds.
  #[must_use]
  pub fn with_created_at(mut self, created_at: i64) -> Self {
    self.created_at = Some(created_at);
    self
  }

  /// Set when the dataset was last modified, as a Unix timestamp in seconds.
  #[must_use]
  pub fn with_updated_at(mut self, updated_at: i64) -> Self {
    self.updated_at = Some(updated_at);
    self
  }

  /// Set the metadata tags.
  #[must_use]
  pub fn with_tags(mut self, tags: HashMap<String, String>) -> Self {
    self.tags = tags;
    self
  }
}

/// Names the state a dataset was in, as [`Store::version`] returns it.
///
/// Opaque to the engine, which only hands it back to [`Store::put_if_version`]: a commit number, a
/// snapshot id or an ETag all serve. Every write must change it, and a dataset removed and made
/// again must not get an old one back.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct DatasetVersion(String);

impl DatasetVersion {
  /// The version `id` names.
  pub fn new(id: impl Into<String>) -> Self {
    Self(id.into())
  }

  /// The name given to [`new`](Self::new).
  pub fn as_str(&self) -> &str {
    &self.0
  }
}

/// Trait for storage backends.
///
/// This trait abstracts over different storage implementations,
/// allowing Sagitta to use in-memory storage, persistent storage,
/// or other backends. `examples/custom_store.rs` in the repository is a small
/// one. A method added after a release ships with a default implementation, so a
/// store keeps compiling when it takes a new sagitta. To test one against what is
/// written here, enable the `testing` feature and call `sagitta::testing::check_store`.
///
/// # Implementing a store
///
/// ## Which call reaches which method
///
/// | Call | Methods |
/// | --- | --- |
/// | `ListFlights`, `GetDbSchemas`, `GetTables` | [`list`](Self::list), [`list_schemas`](Self::list_schemas) |
/// | `GetFlightInfo`, `PollFlightInfo` on a path | [`get`](Self::get) |
/// | `GetSchema` | [`get_schema`](Self::get_schema) |
/// | `DoGet` on a path | [`get_schema`](Self::get_schema), [`get_batches`](Self::get_batches) |
/// | `DoPut` on a path, the demo `DoExchange` store mode | [`authorize_put`](Self::authorize_put), [`ingest_with_context`](Self::ingest_with_context) |
/// | Any SQL statement, planned | [`list`](Self::list), [`list_schemas`](Self::list_schemas), [`get_schema`](Self::get_schema), [`scan_statistics`](Self::scan_statistics) |
/// | `SELECT` | [`scan_stream`](Self::scan_stream) |
/// | `INSERT` | [`append_batches`](Self::append_batches) |
/// | `INSERT OVERWRITE` | [`put`](Self::put), whole table |
/// | `UPDATE` | [`update_where`](Self::update_where), or a rewrite |
/// | `DELETE` with a `WHERE` | [`delete_where`](Self::delete_where), or a rewrite |
/// | `MERGE`, `INSERT ... ON CONFLICT`, `ALTER TABLE` | a rewrite |
/// | `DELETE` without one, `TRUNCATE` | [`get`](Self::get), [`truncate`](Self::truncate) |
/// | `CREATE TABLE` | [`contains`](Self::contains), [`create_if_absent`](Self::create_if_absent) |
/// | `CREATE OR REPLACE TABLE` | [`put`](Self::put), whole table |
/// | `DROP TABLE` | [`contains`](Self::contains), [`remove`](Self::remove) |
/// | `CREATE SCHEMA` | [`schema_exists`](Self::schema_exists), [`create_schema`](Self::create_schema) |
/// | `DROP SCHEMA` | [`list`](Self::list), [`drop_schema`](Self::drop_schema), and [`remove`](Self::remove) per table with `CASCADE` |
///
/// A rewrite takes the table's [`version`](Self::version), reads the table, and writes
/// all of it back with [`put_if_version`](Self::put_if_version), or with
/// [`put`](Self::put) where the store keeps no versions. `INSERT OVERWRITE` and
/// `CREATE OR REPLACE TABLE` do the same when their query reads the table they replace.
///
/// So unless a store implements [`update_where`](Self::update_where), a one-row `UPDATE`
/// writes the whole table. Views live in the
/// engine and never reach a store, and nothing calls [`copy`](Self::copy),
/// [`rename`](Self::rename), [`update_schema`](Self::update_schema) or the
/// transaction hooks.
///
/// ## Atomicity
///
/// One [`put`](Self::put), [`append_batches`](Self::append_batches) or
/// [`truncate`](Self::truncate) must take effect whole or not at all, and a scan
/// must see the table as it was before or after one. The engine holds a table's
/// lock from a statement's read to its write, but only within this process. A
/// store that other processes write to detects a write in between by implementing
/// [`version`](Self::version) and [`put_if_version`](Self::put_if_version), whose
/// [`Error::Aborted`] tells the client to run the statement again.
///
/// A write the server starts runs to its end: a client that cancels, times out
/// or disconnects loses only the answer. So no method that writes is dropped
/// midway unless the process stops. An interceptor that would rather stop its own
/// update then waits for [`client_gone`](crate::client_gone).
///
/// ## Names
///
/// A two-segment path `[schema, table]` is the SQL table `schema.table`, a
/// one-segment path is a table in the default schema, and `[catalog, schema,
/// table]` is one when `catalog` is the server's own. When several paths name one
/// table, SQL uses the first in that order. Any other path is served by path only.
///
/// ## Who is calling
///
/// [`for_caller`](Self::for_caller), [`authorize_put`](Self::authorize_put) and
/// [`ingest_with_context`](Self::ingest_with_context) receive the caller. Every
/// other method runs without one, on the store `for_caller` returned.
///
/// ## Errors
///
/// Each [`Error`] reaches the client as the gRPC code of the same name, with its
/// message: `NotFound`, `AlreadyExists`, `PermissionDenied`, `Unauthenticated`, `Unimplemented`,
/// `Aborted`, `Unavailable`, `DeadlineExceeded`, `Cancelled` and
/// `ResourceExhausted`. `InvalidRequest` is `INVALID_ARGUMENT`. `Internal`,
/// `Arrow` and `Flight` are `INTERNAL`, with the detail only in the server's log.
#[async_trait]
pub trait Store: Send + Sync {
  /// The store a request from this caller reads and writes through.
  ///
  /// The server calls this once per request with the authenticated caller
  /// (`ctx.principal` is the username) and uses the store it returns for
  /// `ListFlights`, `GetFlightInfo`, `PollFlightInfo`, `GetSchema`, `DoGet`
  /// with a path ticket, `DoExchange` store mode, and the Flight SQL
  /// `GetTables` and `GetDbSchemas` commands; the other metadata commands read
  /// no stored data and never call it. The SQL engine calls it for every
  /// statement it plans after any interceptor passes: each query (`SELECT`,
  /// `information_schema` included) at `GetFlightInfo` and again at `DoGet`,
  /// each update statement (`INSERT`, `UPDATE`, `DELETE`, `MERGE`, upserts,
  /// `CREATE TABLE`, `CREATE TABLE AS`, `ALTER TABLE` and `DROP TABLE`), and
  /// prepared statements at `CreatePreparedStatement` (planning a query, or
  /// checking an update's target table) and at each execution. Those
  /// statements plan, read and write only through the returned store, and a
  /// refusal from listing or scanning it reaches the client with its status.
  /// A statement planned over a returned store does not see views registered
  /// on the engine's context, but keeps the UDFs and table functions a
  /// [`SessionExtension`](crate::SessionExtension) registered, unchanged: a
  /// table function that captured this store still reads it. Each such plan
  /// lists the returned store once ([`Self::list`] and [`Self::list_schemas`]),
  /// at `GetFlightInfo` and again at `DoGet`; returning `None` plans on the
  /// engine's context with no listing. A backend that authorizes per table returns a store that
  /// lists only what the caller may see and refuses the rest with
  /// [`Error::PermissionDenied`]. `GetDbSchemas` lists the schemas of the
  /// tables the returned store lists plus whatever its [`Self::list_schemas`]
  /// returns, so filter that too to hide explicitly created schemas.
  ///
  /// `DoPut` writes go through [`Self::ingest_with_context`] instead.
  ///
  /// The default returns `None`, meaning this store, unchanged.
  ///
  /// # Errors
  ///
  /// Returns [`Error::PermissionDenied`] or [`Error::Unauthenticated`] if the caller may use no
  /// store at all.
  async fn for_caller(&self, ctx: &InterceptContext) -> Result<Option<Arc<dyn Store>>> {
    let _ = ctx;
    Ok(None)
  }

  /// List all available datasets, optionally narrowed by their first path segment.
  ///
  /// When `schema_filter` is `Some`, only datasets whose first path segment
  /// equals it are returned. `ListFlights` passes the first segment of its
  /// criteria here and matches the rest itself, so a store may also ignore the
  /// filter and return every dataset. Listing every schema of the SQL catalog
  /// takes `None`.
  ///
  /// This must be cheap: `ListFlights` and `GetTables` call it, and so does
  /// planning a SQL statement, at `GetFlightInfo` and again at `DoGet` when
  /// [`for_caller`](Self::for_caller) returns a store. Read no data to answer it,
  /// and leave [`Dataset::total_records`] and [`Dataset::total_bytes`] `None`
  /// where the store does not keep them.
  ///
  /// # Errors
  ///
  /// Returns [`Error::Unavailable`] or [`Error::Internal`] if the underlying
  /// storage cannot be read.
  async fn list(&self, schema_filter: Option<&str>) -> Result<Vec<Dataset>>;

  /// Get metadata for a specific dataset.
  ///
  /// # Errors
  ///
  /// Returns `Error::NotFound` if the dataset does not exist.
  async fn get(&self, path: &DataPath) -> Result<Dataset>;

  /// Get the schema for a dataset.
  ///
  /// # Errors
  ///
  /// Returns `Error::NotFound` if the dataset does not exist.
  async fn get_schema(&self, path: &DataPath) -> Result<SchemaRef>;

  /// Get all record batches for a dataset as a streaming source.
  ///
  /// # Errors
  ///
  /// Returns `Error::NotFound` if the dataset does not exist.
  async fn get_batches(&self, path: &DataPath) -> Result<SendableRecordBatchStream>;

  /// Scan a dataset with optional column projection.
  ///
  /// When `projection` is `Some`, the store returns only the listed column
  /// indices, which allows backends to avoid loading unreferenced columns.
  /// Callers must not reference columns outside the original schema.
  ///
  /// The default implementation calls [`Self::get_batches`] and applies the
  /// projection in memory.
  ///
  /// # Errors
  ///
  /// Returns `Error::NotFound` if the dataset does not exist.
  #[deprecated(since = "0.18.0", note = "implement and call `scan_stream`")]
  async fn scan(
    &self,
    path: &DataPath,
    projection: Option<&[usize]>,
  ) -> Result<Vec<Arc<RecordBatch>>> {
    let stream = self.get_batches(path).await?;
    let batches: Vec<RecordBatch> = stream
      .try_collect()
      .await
      .map_err(|e| Error::Arrow(Box::new(e.into())))?;

    match projection {
      None => Ok(batches.into_iter().map(Arc::new).collect()),
      Some(proj) => batches
        .into_iter()
        .map(|batch| {
          batch
            .project(proj)
            .map(Arc::new)
            .map_err(|e| Error::Arrow(Box::new(e)))
        })
        .collect(),
    }
  }

  /// Scan a dataset with optional projection and a row limit.
  ///
  /// Backends that support predicate pushdown or native limit pruning (e.g.
  /// Lance, Parquet with row-group skipping) **should override this method**
  /// to push `limit` down into the storage layer and avoid reading
  /// unnecessary data.
  ///
  /// The default implementation delegates to [`Self::scan`] and truncates
  /// the result to `limit` rows in memory.
  ///
  /// # Errors
  ///
  /// Returns `Error::NotFound` if the dataset does not exist.
  #[deprecated(since = "0.18.0", note = "implement and call `scan_stream`")]
  #[allow(deprecated)]
  async fn scan_with_limit(
    &self,
    path: &DataPath,
    projection: Option<&[usize]>,
    limit: Option<usize>,
  ) -> Result<Vec<Arc<RecordBatch>>> {
    let batches = self.scan(path, projection).await?;

    let limit = match limit {
      None => return Ok(batches),
      Some(0) => return Ok(vec![]),
      Some(n) => n,
    };

    let mut result = Vec::new();
    let mut remaining = limit;
    for batch in batches {
      if remaining == 0 {
        break;
      }
      if batch.num_rows() <= remaining {
        remaining -= batch.num_rows();
        result.push(batch);
      } else {
        result.push(Arc::new(batch.slice(0, remaining)));
        remaining = 0;
      }
    }
    Ok(result)
  }

  /// Scan a dataset with optional projection, pushed-down filter expressions,
  /// and a row limit.
  ///
  /// `filters` are the predicate expressions DataFusion offered for pushdown
  /// via the table provider; a backend may use them to skip files, row
  /// groups, or partitions it can prove cannot match. Pushdown is **best
  /// effort and inexact**: the query engine re-applies every filter above the
  /// scan, so a backend may honor any subset (including none) and return a
  /// superset of the matching rows without affecting correctness.
  ///
  /// `limit` counts rows that match every filter, so a backend may stop at
  /// `limit` rows only when it applies every filter exactly; one that applies
  /// some filters inexactly, or none, must not cut its output at `limit`.
  ///
  /// The default implementation ignores `filters` and delegates to
  /// [`Self::scan_with_limit`]. Backends with statistics (e.g. min/max bounds
  /// per file) **should override this method** to prune before reading.
  ///
  /// # Errors
  ///
  /// Returns `Error::NotFound` if the dataset does not exist.
  #[deprecated(since = "0.18.0", note = "implement and call `scan_stream`")]
  #[allow(deprecated)]
  async fn scan_with_filters(
    &self,
    path: &DataPath,
    projection: Option<&[usize]>,
    filters: &[Expr],
    limit: Option<usize>,
  ) -> Result<Vec<Arc<RecordBatch>>> {
    let _ = filters;
    self.scan_with_limit(path, projection, limit).await
  }

  /// Scan a dataset as a stream, reading only what `req` asks for.
  ///
  /// The SQL engine calls this when a query executes, never while it plans,
  /// and stops polling once it has the rows it needs, so a backend that reads
  /// lazily as the stream is polled holds only the batches in flight. Batches
  /// carry `req.projection`'s columns; for an empty projection they carry no
  /// columns, only row counts. `req.filters` and `req.limit` are hints, as on
  /// [`Self::scan_with_filters`].
  ///
  /// The engine fits each batch to [`Self::get_schema`] with [`conform_batch`]:
  /// columns may come in any order and carry other metadata, report a non-null
  /// column as nullable, or have a type that casts without loss. A null in a
  /// non-null column, or a value that does not cast, fails the query with an
  /// internal error that names the table and column in the server's log.
  ///
  /// The default implementation calls [`Self::scan_with_filters`], so it
  /// reads the whole result before the first batch; for an empty projection
  /// it reads the first column and keeps only the row counts. Backends that
  /// can read lazily should override this method; [`project_stream`] narrows
  /// a full-width stream.
  ///
  /// # Errors
  ///
  /// Returns `Error::NotFound` if the dataset does not exist, or the error
  /// the scan fails with.
  #[allow(deprecated)]
  async fn scan_stream(
    &self,
    path: &DataPath,
    req: &ScanRequest<'_>,
  ) -> Result<SendableRecordBatchStream> {
    let schema = self.get_schema(path).await?;
    let counts_only = req.projection.is_some_and(<[usize]>::is_empty);
    let first_column = [0];
    let projection = if counts_only && !schema.fields().is_empty() {
      Some(&first_column[..])
    } else {
      req.projection
    };
    let batches = self
      .scan_with_filters(path, projection, req.filters, req.limit)
      .await?;
    let read_schema = match projection {
      Some(projection) => Arc::new(schema.project(projection)?),
      None => schema,
    };
    let batches = futures::stream::iter(batches.into_iter().map(|b| Ok(Arc::unwrap_or_clone(b))));
    let stream: SendableRecordBatchStream =
      Box::pin(RecordBatchStreamAdapter::new(read_schema, batches));
    if counts_only {
      return project_stream(stream, &ScanRequest::new(Some(&[]), &[], None));
    }
    Ok(stream)
  }

  /// Statistics for the rows a scan of `path` with `filters` pushed down
  /// would read: the row count and, per column of the dataset's full schema
  /// in schema order, min, max and null count.
  ///
  /// The SQL engine calls this while it plans a scan, and answers `COUNT(*)`,
  /// `MIN` and `MAX` from statistics marked exact without opening the scan.
  /// Mark a value exact only when it holds for exactly the rows the scan
  /// would return: with filters, only when every file or partition the scan
  /// keeps lies wholly inside them; otherwise mark it inexact. Statistics
  /// whose column count differs from the schema keep only the row count, and
  /// a min or max whose type is not its column's is dropped. Statistics are
  /// read at planning, so an exact answer reflects the table at that time.
  ///
  /// The default returns `None`: no statistics, so every aggregate scans.
  ///
  /// # Errors
  ///
  /// Returns the error reading the statistics fails with; the SQL engine
  /// then plans the scan without statistics.
  async fn scan_statistics(&self, path: &DataPath, filters: &[Expr]) -> Result<Option<Statistics>> {
    let _ = (path, filters);
    Ok(None)
  }

  /// How this store applies each of `filters` on a scan of `path`: one entry
  /// per filter, in order.
  ///
  /// The SQL engine calls this while it plans a scan. `Inexact` filters
  /// reach [`Self::scan_stream`] as hints and the engine re-applies them.
  /// `Exact` filters reach it too, but the engine drops its own filter over
  /// the scan, so a query's `LIMIT` reaches [`ScanRequest::limit`] once every
  /// filter is exact. `Unsupported` filters never reach the store.
  ///
  /// A store that reports a filter `Exact` must return only rows that match
  /// it, on every scan of `path` that carries it: the engine does not check
  /// them, and a row that does not match reaches the client. Report `Exact`
  /// only for filters the store evaluates row by row, such as a time range
  /// or key equality, never for one it uses only to skip files.
  ///
  /// An exact filter may name columns the scan's projection leaves out, so
  /// apply it before projecting; with an empty projection, as
  /// `COUNT(*) ... WHERE` sends, count only the matching rows. Evaluate it with
  /// SQL's null semantics: `DELETE` pushes `pred IS NOT TRUE`, which keeps the
  /// rows where `pred` is null.
  ///
  /// The default reports every filter `Inexact`.
  fn filter_pushdown(
    &self,
    path: &DataPath,
    filters: &[&Expr],
  ) -> Vec<TableProviderFilterPushDown> {
    let _ = path;
    vec![TableProviderFilterPushDown::Inexact; filters.len()]
  }

  /// Store a dataset with its schema and data.
  ///
  /// Overwrites any existing dataset at the given path, unconditionally: it
  /// checks no version. Callers pass batches that already match `schema` (see
  /// [`conform_batch`]), and an implementation may refuse one that does not. SQL
  /// statements that rewrite a table (UPDATE, DELETE, ALTER TABLE, MERGE, upserts)
  /// read it and write it back with one `put`, or
  /// [`put_if_version`](Self::put_if_version) where the store keeps versions, so an
  /// implementation must leave the existing dataset intact when the write fails.
  ///
  /// The SQL engine serialises writes per table within one process: each
  /// such statement holds the table's write lock from its read to its `put`,
  /// and SQL INSERT, CREATE and DROP TABLE and the default [`Self::ingest`]
  /// take the same lock, so no other write lands in between. Writers in other
  /// processes, and an overridden `ingest`, are not covered;
  /// [`put_if_version`](Self::put_if_version) detects those.
  ///
  /// # Errors
  ///
  /// Returns [`Error::InvalidRequest`] for batches that do not match `schema`, and
  /// [`Error::Unavailable`] or [`Error::Internal`] if the write fails.
  async fn put(&self, path: DataPath, schema: SchemaRef, batches: Vec<RecordBatch>) -> Result<()>;

  /// The version the dataset at `path` is at now, or `None` when the store keeps none.
  ///
  /// A statement that reads a table and writes it back calls this before it reads
  /// anything it writes back, fails with `ABORTED` if the schema is no longer the one it
  /// was planned on, and hands the answer to
  /// [`put_if_version`](Self::put_if_version). Implement both or neither. The default
  /// returns `None`, and such a statement then writes with [`put`](Self::put): a write
  /// another process makes in between is lost.
  ///
  /// # Errors
  ///
  /// Returns `Error::NotFound` if the dataset does not exist.
  async fn version(&self, path: &DataPath) -> Result<Option<DatasetVersion>> {
    let _ = path;
    Ok(None)
  }

  /// [`put`](Self::put), but only while the dataset is still at `expected`.
  ///
  /// The check and the write must be one atomic step, and a refused write must
  /// leave the dataset as it is. The engine does not try again: the statement
  /// fails with `ABORTED`, and the client decides whether to run it again.
  ///
  /// The default calls [`put`](Self::put). The engine never reaches it on a store
  /// whose [`version`](Self::version) is the default.
  ///
  /// # Errors
  ///
  /// Returns [`Error::Aborted`] when the dataset is at another version or gone, and
  /// otherwise as [`put`](Self::put).
  async fn put_if_version(
    &self,
    path: DataPath,
    expected: &DatasetVersion,
    schema: SchemaRef,
    batches: Vec<RecordBatch>,
  ) -> Result<()> {
    let _ = expected;
    self.put(path, schema, batches).await
  }

  /// Remove the rows of the dataset at `path` that match `predicate`, returning how
  /// many there were, or `None` to have the engine read the table and write back the
  /// rows it keeps.
  ///
  /// SQL `DELETE` with a `WHERE` calls this first, holding the table's lock, when the
  /// predicate reads nothing but the table's own columns. `predicate` names those
  /// columns without a table, has its types already coerced, holds no subquery or async
  /// function, and may call any other function a
  /// [`SessionExtension`](crate::SessionExtension) registered. A row matches only
  /// when it is true, so one it is null for stays. Return `None` before changing
  /// anything, such as for an expression the store cannot evaluate.
  ///
  /// The change must take effect whole or not at all. The default returns `None`.
  ///
  /// # Errors
  ///
  /// Returns `Error::NotFound` if the dataset does not exist, [`Error::Aborted`] when
  /// another write got in the way, or the error the write fails with.
  async fn delete_where(&self, path: &DataPath, predicate: &Expr) -> Result<Option<u64>> {
    let _ = (path, predicate);
    Ok(None)
  }

  /// Set columns of the rows of the dataset at `path` that match `predicate`, or of
  /// every row without one, returning how many matched, or `None` to have the engine
  /// read the table and write it back changed.
  ///
  /// SQL `UPDATE` calls this first, as `DELETE` does
  /// [`delete_where`](Self::delete_where), with expressions of the same kind. Each of
  /// `assignments` is a column and its new value, computed from the row as it was, so
  /// `SET a = b, b = a` swaps them. Compute values only for the rows that match, store
  /// them in the column's own type as [`conform_batch`] does, and refuse the whole
  /// change when one does not fit.
  ///
  /// The default returns `None`.
  ///
  /// # Errors
  ///
  /// As [`delete_where`](Self::delete_where), and [`Error::InvalidRequest`] for a value
  /// that does not fit its column.
  async fn update_where(
    &self,
    path: &DataPath,
    assignments: &[(String, Expr)],
    predicate: Option<&Expr>,
  ) -> Result<Option<u64>> {
    let _ = (path, assignments, predicate);
    Ok(None)
  }

  /// Create the dataset at `path` unless there is one, returning whether it did.
  ///
  /// SQL `CREATE TABLE` and the default [`Self::ingest`] create a dataset with
  /// this. The default checks [`Self::contains`] and then calls [`Self::put`],
  /// which is not atomic: a writer in between is overwritten. The engine's table
  /// lock keeps its own writers out, so only a backend that other processes, or
  /// callers outside the engine, write to needs to override it with one
  /// conditional write.
  ///
  /// # Errors
  ///
  /// Returns [`Error::Unavailable`] or [`Error::Internal`] if the check or the write fails.
  async fn create_if_absent(
    &self,
    path: DataPath,
    schema: SchemaRef,
    batches: Vec<RecordBatch>,
  ) -> Result<bool> {
    if self.contains(&path).await? {
      return Ok(false);
    }
    self.put(path, schema, batches).await?;
    Ok(true)
  }

  /// Append record batches to an existing dataset.
  ///
  /// Callers pass batches that already match the dataset schema (see
  /// [`conform_batch`]), and an implementation may refuse one that does not.
  ///
  /// # Errors
  ///
  /// Returns [`Error::NotFound`] if the dataset does not exist, and
  /// [`Error::InvalidRequest`] for a batch that does not match its schema.
  async fn append_batches(&self, path: &DataPath, batches: Vec<RecordBatch>) -> Result<()>;

  /// Ingest record batches into a dataset, carrying opaque request metadata and
  /// returning opaque response metadata.
  ///
  /// This is the streaming-append entry point behind Flight `DoPut` with a
  /// PATH descriptor (reached through [`Self::ingest_with_context`]): the
  /// first message's `app_metadata` is passed through as
  /// `request_metadata`, and the returned bytes are sent back to the client as
  /// the `PutResult.app_metadata`. Both are opaque to the framework, so an
  /// application can layer its own protocol on top — for example a
  /// deduplication key in and a durability watermark out.
  ///
  /// The client's batches may name their columns in any order. The default
  /// implementation conforms each one to the dataset schema with
  /// [`conform_batch`] (to `schema` on the first write, which creates the
  /// dataset), refusing the whole call with [`Error::InvalidRequest`] if any
  /// does not fit. It appends under the table's write lock (see [`Self::put`])
  /// and returns empty metadata. A first write goes through
  /// [`Self::create_if_absent`], so with an atomic one no writer's rows are lost
  /// even without the lock. Backends that need request or response
  /// metadata override this method, and should conform the same way.
  ///
  /// A store that overrides `Store::ingest` applies its own limits to any columns it adds to a
  /// client's batches.
  ///
  /// # Errors
  ///
  /// Returns [`Error::InvalidRequest`] for batches that cannot be conformed to the dataset
  /// schema, and [`Error::Unavailable`] or [`Error::Internal`] if the write fails.
  async fn ingest(
    &self,
    path: &DataPath,
    schema: SchemaRef,
    batches: Vec<RecordBatch>,
    request_metadata: Bytes,
  ) -> Result<Bytes> {
    let _ = request_metadata;
    let _write = lock_table(path).await;
    let conformed = |schema: &SchemaRef| {
      batches
        .iter()
        .map(|batch| conform_batch(batch, schema))
        .collect::<Result<Vec<_>>>()
    };
    if !self.contains(path).await? {
      let created = conformed(&schema)?;
      if self.create_if_absent(path.clone(), schema, created).await? {
        return Ok(Bytes::new());
      }
    }
    let table = self.get_schema(path).await?;
    crate::service::check_append(path, &batches, &table)?;
    let appended = conformed(&table)?;
    self.append_batches(path, appended).await?;
    Ok(Bytes::new())
  }

  /// Authorize a write to `path` for the caller described by `ctx`, before
  /// any record batch is read.
  ///
  /// Flight `DoPut` with a PATH descriptor calls this on the store itself,
  /// and the demo `exchange/store` mode on the store [`Self::for_caller`]
  /// returns, each the same store its ingest then runs on. Both call it once
  /// the descriptor is read and the caller may write at all, so a refused
  /// caller never makes the server decode or buffer its stream. SQL writes
  /// carry no client batches and are not covered: they run on the store
  /// [`Self::for_caller`] returns, which checks them. Return
  /// [`Error::PermissionDenied`] to refuse; the client receives it as
  /// `PermissionDenied` with the error's message.
  ///
  /// The default implementation allows every write. [`Self::ingest_with_context`]
  /// still runs afterwards with the decoded batches.
  ///
  /// # Errors
  ///
  /// Returns [`Error::PermissionDenied`] if the caller may not write to `path`.
  async fn authorize_put(&self, ctx: &InterceptContext, path: &DataPath) -> Result<()> {
    let _ = (ctx, path);
    Ok(())
  }

  /// Ingest record batches on behalf of the caller described by `ctx`.
  ///
  /// Flight `DoPut` with a PATH descriptor calls this method, not
  /// [`Self::ingest`], so a backend can authorize each write against the
  /// authenticated caller: `ctx.principal` is the caller's username. The
  /// server refuses an unauthenticated or read-only caller before this method
  /// runs, so `ctx.read_only` is always `false` here. Return
  /// [`Error::PermissionDenied`] to refuse the write; the client receives it
  /// as `PermissionDenied` with the error's message.
  ///
  /// The default implementation ignores `ctx` and calls [`Self::ingest`].
  /// Backends that check per-table permissions override this method; the
  /// other RPCs and SQL update statements reach the store [`Self::for_caller`]
  /// returns.
  ///
  /// # Errors
  ///
  /// Returns [`Error::PermissionDenied`] if the caller may not write to `path`, and what
  /// [`Self::ingest`] returns if the write fails.
  async fn ingest_with_context(
    &self,
    ctx: &InterceptContext,
    path: &DataPath,
    schema: SchemaRef,
    batches: Vec<RecordBatch>,
    request_metadata: Bytes,
  ) -> Result<Bytes> {
    let _ = ctx;
    self.ingest(path, schema, batches, request_metadata).await
  }

  /// Truncate a dataset, removing all data but keeping the schema.
  ///
  /// # Errors
  ///
  /// Returns [`Error::NotFound`] if the dataset does not exist.
  async fn truncate(&self, path: &DataPath) -> Result<()>;

  /// Update the schema for an existing dataset.
  ///
  /// The new schema must be compatible with the existing data, or the
  /// implementation may error. Callers are responsible for migrating data
  /// when making incompatible changes.
  ///
  /// # Errors
  ///
  /// Returns `Error::NotFound` if the dataset does not exist.
  async fn update_schema(&self, path: &DataPath, schema: SchemaRef) -> Result<()>;

  /// Check whether a dataset exists.
  ///
  /// # Errors
  ///
  /// Returns [`Error::Unavailable`] or [`Error::Internal`] if the underlying storage cannot be
  /// read.
  async fn contains(&self, path: &DataPath) -> Result<bool>;

  /// Remove a dataset.
  ///
  /// # Errors
  ///
  /// Returns `Error::NotFound` if the dataset does not exist.
  async fn remove(&self, path: &DataPath) -> Result<()>;

  /// Copy a dataset to a new path.
  ///
  /// If a dataset already exists at `dst`, it is overwritten.
  ///
  /// # Errors
  ///
  /// Returns `Error::NotFound` if the source dataset does not exist.
  async fn copy(&self, src: &DataPath, dst: DataPath) -> Result<()>;

  /// Rename (move) a dataset to a new path.
  ///
  /// If a dataset already exists at `dst`, it is overwritten.
  ///
  /// # Errors
  ///
  /// Returns `Error::NotFound` if the source dataset does not exist.
  async fn rename(&self, src: &DataPath, dst: DataPath) -> Result<()>;

  /// Create a named schema.
  ///
  /// # Errors
  ///
  /// Returns [`Error::AlreadyExists`] if the schema already exists.
  async fn create_schema(&self, name: &str) -> Result<()>;

  /// Drop a named schema, returning whether it had been created.
  ///
  /// This removes only the schema's name, never the datasets under it. SQL
  /// `DROP SCHEMA` is refused while [`Self::list`] shows a dataset there; with
  /// `CASCADE` the engine calls [`Self::remove`] for each one first. The steps
  /// are not one transaction: one that fails leaves the datasets after it, and
  /// the schema, in place.
  ///
  /// # Errors
  ///
  /// Returns [`Error::Unavailable`] or [`Error::Internal`] if the underlying storage cannot be
  /// read.
  async fn drop_schema(&self, name: &str) -> Result<bool>;

  /// List explicitly created schema names.
  ///
  /// # Errors
  ///
  /// Returns [`Error::Unavailable`] or [`Error::Internal`] if the underlying storage cannot be
  /// read.
  async fn list_schemas(&self) -> Result<Vec<String>>;

  /// Check whether a named schema has been explicitly created.
  ///
  /// # Errors
  ///
  /// Returns [`Error::Unavailable`] or [`Error::Internal`] if the underlying storage cannot be
  /// read.
  async fn schema_exists(&self, name: &str) -> Result<bool>;

  // -------------------------------------------------------------------------
  // Transaction hooks
  // -------------------------------------------------------------------------
  // Optional hooks for storage backends that support native transactions. The
  // SQL engine refuses Flight SQL transactions and does not call them, since the
  // write methods take no transaction to tie a write to one.

  /// Begin a storage-level transaction.
  ///
  /// Returns an opaque transaction ID that must be passed to
  /// [`commit_transaction`](Self::commit_transaction) or
  /// [`rollback_transaction`](Self::rollback_transaction).
  ///
  /// The default implementation is a no-op and returns an empty ID.
  ///
  /// # Errors
  ///
  /// Returns [`Error::Unimplemented`] if the backend has no transactions, or
  /// [`Error::Unavailable`] if it cannot start one.
  async fn begin_transaction(&self) -> Result<Bytes> {
    Ok(Bytes::new())
  }

  /// Commit a storage-level transaction.
  ///
  /// The default implementation is a no-op.
  ///
  /// # Errors
  ///
  /// Returns `Error::Aborted` if the transaction has already been ended or
  /// if a conflict was detected.
  async fn commit_transaction(&self, _id: &Bytes) -> Result<()> {
    Ok(())
  }

  /// Roll back a storage-level transaction, discarding all changes.
  ///
  /// The default implementation is a no-op.
  ///
  /// # Errors
  ///
  /// Returns [`Error::NotFound`] if the transaction is unknown, or
  /// [`Error::Unavailable`] if the backend cannot roll it back.
  async fn rollback_transaction(&self, _id: &Bytes) -> Result<()> {
    Ok(())
  }
}

/// The store `ctx`'s caller uses: what [`Store::for_caller`] returns, or
/// `store` itself when it returns `None`.
///
/// # Errors
///
/// Returns the error [`Store::for_caller`] returns.
pub async fn store_for_caller(
  store: &Arc<dyn Store>,
  ctx: &InterceptContext,
) -> Result<Arc<dyn Store>> {
  Ok(
    store
      .for_caller(ctx)
      .await?
      .unwrap_or_else(|| store.clone()),
  )
}

/// `batches` narrowed to `req`'s projection and cut off after `req.limit`
/// rows, lazily: each batch is read only when the returned stream is polled,
/// and the input is not polled again once the limit is met. `req.filters` is
/// ignored.
///
/// # Errors
///
/// Returns an error if the projection names a column `batches` lacks.
pub fn project_stream(
  batches: SendableRecordBatchStream,
  req: &ScanRequest<'_>,
) -> Result<SendableRecordBatchStream> {
  let schema = batches.schema();
  let projection = req.projection.map(<[usize]>::to_vec);
  let out_schema = match &projection {
    Some(projection) => Arc::new(schema.project(projection)?),
    None => schema,
  };
  let projected = batches.map(move |batch| match &projection {
    Some(projection) => batch.and_then(|b| b.project(projection).map_err(Into::into)),
    None => batch,
  });
  let Some(limit) = req.limit else {
    return Ok(Box::pin(RecordBatchStreamAdapter::new(
      out_schema, projected,
    )));
  };
  let limited = futures::stream::unfold(
    (Box::pin(projected), limit),
    |(mut input, remaining)| async move {
      if remaining == 0 {
        return None;
      }
      match input.next().await? {
        Ok(batch) => {
          let rows = batch.num_rows().min(remaining);
          Some((Ok(batch.slice(0, rows)), (input, remaining - rows)))
        }
        Err(e) => Some((Err(e), (input, 0))),
      }
    },
  );
  Ok(Box::pin(RecordBatchStreamAdapter::new(out_schema, limited)))
}

/// `batch` in `schema`'s columns, matched by name: each column cast to the
/// dataset type, and a nullable column the batch lacks filled with nulls.
///
/// A cast must keep every value. A type pair that always does (string to
/// string, integer widening, smaller numbers to a wider float, a `Null`
/// column) casts outright, and a string column is parsed. Any other pair is
/// kept only when every value casts back to itself, so `1.5` for an integer
/// column, an overflowing integer, or a precision-losing float is refused
/// while `2.0` for an integer column is stored as `2`.
///
/// Every framework write path calls this before `put`, `append_batches` or
/// `ingest`, so a stored batch always reads back with the dataset schema.
///
/// # Errors
///
/// Returns [`Error::InvalidRequest`] for a column the schema lacks, a missing
/// non-nullable column, a value that does not cast or would lose data, or a
/// null in a non-nullable column.
pub fn conform_batch(batch: &RecordBatch, schema: &SchemaRef) -> Result<RecordBatch> {
  let source = batch.schema();
  if let Some(unknown) = source
    .fields()
    .iter()
    .find(|field| schema.field_with_name(field.name()).is_err())
  {
    return Err(Error::InvalidRequest(format!(
      "column {} is not in the dataset schema",
      unknown.name()
    )));
  }
  let columns = schema
    .fields()
    .iter()
    .map(|field| {
      let Ok(index) = source.index_of(field.name()) else {
        if field.is_nullable() {
          return Ok(new_null_array(field.data_type(), batch.num_rows()));
        }
        return Err(Error::InvalidRequest(format!(
          "missing non-nullable column {}",
          field.name()
        )));
      };
      let column = conform_column(batch.column(index), field.data_type())
        .map_err(|e| Error::InvalidRequest(format!("column {}: {e}", field.name())))?;
      if !field.is_nullable() && column.null_count() > 0 {
        return Err(Error::InvalidRequest(format!(
          "column {} is non-nullable but has nulls",
          field.name()
        )));
      }
      Ok(column)
    })
    .collect::<Result<Vec<_>>>()?;
  let options = RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));
  RecordBatch::try_new_with_options(schema.clone(), columns, &options)
    .map_err(|e| Error::InvalidRequest(e.to_string()))
}

/// `column` cast to `to`, refusing a value that does not fit or would lose
/// data.
fn conform_column(column: &ArrayRef, to: &DataType) -> std::result::Result<ArrayRef, String> {
  let from = column.data_type();
  if from == to {
    return Ok(column.clone());
  }
  let options = CastOptions {
    safe: false,
    ..CastOptions::default()
  };
  let cast = cast_with_options(column, to, &options).map_err(|e| e.to_string())?;
  if lossless_cast(from, to) || is_string(from) {
    return Ok(cast);
  }
  let lossy = || format!("cannot cast {from} to {to} without losing data");
  let back = cast_with_options(&cast, from, &options).map_err(|_| lossy())?;
  if back.as_ref() != column.as_ref() {
    return Err(lossy());
  }
  Ok(cast)
}

fn is_string(t: &DataType) -> bool {
  matches!(t, DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View)
}

/// Whether casting `from` to `to` keeps every value of any column, given that
/// an integer cast refuses a value that overflows.
fn lossless_cast(from: &DataType, to: &DataType) -> bool {
  match (from, to) {
    (from, to) if from == to => true,
    (DataType::Null, _) => true,
    (DataType::Dictionary(_, values), to) => is_string(values) && is_string(to),
    (from, to) if is_string(from) && is_string(to) => true,
    (from, to) if from.is_integer() && to.is_integer() => true,
    (
      DataType::Int8
      | DataType::Int16
      | DataType::Int32
      | DataType::UInt8
      | DataType::UInt16
      | DataType::UInt32
      | DataType::Float16
      | DataType::Float32,
      DataType::Float64,
    )
    | (
      DataType::Int8 | DataType::Int16 | DataType::UInt8 | DataType::UInt16 | DataType::Float16,
      DataType::Float32,
    ) => true,
    _ => false,
  }
}

/// Per-table write locks for the whole process, by table path. An entry
/// lives while a writer holds or waits for its lock.
static TABLE_LOCKS: LazyLock<StdMutex<HashMap<DataPath, Weak<AsyncMutex<()>>>>> =
  LazyLock::new(|| StdMutex::new(HashMap::new()));

/// Wait for and hold `path`'s write lock until the guard drops.
///
/// Every read-modify-write of a table and every append to it takes this lock,
/// so no acknowledged write lands between a statement's read and its `put`.
pub(crate) async fn lock_table(path: &DataPath) -> OwnedMutexGuard<()> {
  let lock = {
    let mut locks = TABLE_LOCKS.lock().unwrap_or_else(PoisonError::into_inner);
    locks.retain(|_, lock| lock.strong_count() > 0);
    match locks.get(path).and_then(Weak::upgrade) {
      Some(lock) => lock,
      None => {
        let lock = Arc::new(AsyncMutex::new(()));
        locks.insert(path.clone(), Arc::downgrade(&lock));
        lock
      }
    }
  };
  lock.lock_owned().await
}

#[cfg(test)]
#[allow(deprecated)]
mod tests {
  use std::sync::atomic::{AtomicUsize, Ordering};

  use super::*;
  use crate::MemoryStore;
  use arrow_array::{Float64Array, Int64Array};
  use arrow_schema::{DataType, Field, Schema};

  fn test_path() -> DataPath {
    DataPath::from(vec!["test", "tbl"])
  }

  async fn collect_stream(stream: SendableRecordBatchStream) -> Vec<RecordBatch> {
    stream.try_collect().await.unwrap()
  }

  #[tokio::test]
  async fn test_default_scan_stream_projects_and_limits() {
    let store = make_store_with_data().await;
    let req = ScanRequest::new(Some(&[1]), &[], Some(2));
    let stream = store.scan_stream(&test_path(), &req).await.unwrap();
    assert_eq!(stream.schema().field(0).name(), "val");
    let batches = collect_stream(stream).await;
    assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 2);
    assert_eq!(batches[0].num_columns(), 1);
  }

  #[tokio::test]
  async fn test_default_scan_statistics_reports_none() {
    let store = make_store_with_data().await;
    let stats = store.scan_statistics(&test_path(), &[]).await.unwrap();
    assert!(stats.is_none());
  }

  #[tokio::test]
  async fn test_default_scan_stream_empty_projection_counts_rows() {
    let store = make_store_with_data().await;
    let req = ScanRequest::new(Some(&[]), &[], None);
    let stream = store.scan_stream(&test_path(), &req).await.unwrap();
    assert!(stream.schema().fields().is_empty());
    let batches = collect_stream(stream).await;
    assert!(batches.iter().all(|b| b.num_columns() == 0));
    assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 5);
  }

  #[tokio::test]
  async fn test_default_scan_stream_whole_table() {
    let store = make_store_with_data().await;
    let stream = store
      .scan_stream(&test_path(), &ScanRequest::default())
      .await
      .unwrap();
    let batches = collect_stream(stream).await;
    assert_eq!(batches[0].num_columns(), 2);
    assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 5);
  }

  #[tokio::test]
  async fn test_default_scan_stream_not_found() {
    let store = MemoryStore::new();
    let result = store
      .scan_stream(&test_path(), &ScanRequest::default())
      .await;
    assert!(matches!(result, Err(Error::NotFound(_))));
  }

  #[tokio::test]
  async fn test_project_stream_stops_polling_at_the_limit() {
    let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, false)]));
    let pulled = Arc::new(AtomicUsize::new(0));
    let counter = pulled.clone();
    let batch_schema = schema.clone();
    let batches = futures::stream::iter(0..4).map(move |i| {
      counter.fetch_add(1, Ordering::SeqCst);
      RecordBatch::try_new(
        batch_schema.clone(),
        vec![Arc::new(Int64Array::from(vec![i, i, i]))],
      )
      .map_err(datafusion::error::DataFusionError::from)
    });
    let input: SendableRecordBatchStream = Box::pin(RecordBatchStreamAdapter::new(schema, batches));
    let stream = project_stream(input, &ScanRequest::new(None, &[], Some(4))).unwrap();
    let batches = collect_stream(stream).await;
    assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 4);
    assert_eq!(pulled.load(Ordering::SeqCst), 2);
  }

  #[tokio::test]
  async fn test_project_stream_refuses_an_unknown_column() {
    let store = make_store_with_data().await;
    let input = store.get_batches(&test_path()).await.unwrap();
    let result = project_stream(input, &ScanRequest::new(Some(&[7]), &[], None));
    assert!(result.is_err());
  }

  #[tokio::test]
  async fn test_project_stream_passes_errors_through() {
    let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, false)]));
    let batches = futures::stream::iter([Err(datafusion::error::DataFusionError::Execution(
      "boom".to_string(),
    ))]);
    let input: SendableRecordBatchStream = Box::pin(RecordBatchStreamAdapter::new(schema, batches));
    let mut stream = project_stream(input, &ScanRequest::new(Some(&[0]), &[], Some(1))).unwrap();
    assert!(stream.next().await.unwrap().is_err());
    assert!(stream.next().await.is_none());
  }

  #[tokio::test]
  async fn test_default_scan_with_empty_projection_keeps_row_counts() {
    let store = make_store_with_data().await;
    let batches = store.scan(&test_path(), Some(&[])).await.unwrap();
    assert_eq!(batches[0].num_columns(), 0);
    assert_eq!(batches[0].num_rows(), 5);
  }

  async fn make_store_with_data() -> Arc<MemoryStore> {
    let store = Arc::new(MemoryStore::new());
    let schema = Arc::new(Schema::new(vec![
      Field::new("id", DataType::Int64, false),
      Field::new("val", DataType::Int64, false),
    ]));
    let batch = arrow_array::RecordBatch::try_new(
      schema.clone(),
      vec![
        Arc::new(Int64Array::from(vec![1, 2, 3, 4, 5])),
        Arc::new(Int64Array::from(vec![10, 20, 30, 40, 50])),
      ],
    )
    .unwrap();
    store.put(test_path(), schema, vec![batch]).await.unwrap();
    store
  }

  #[tokio::test]
  async fn test_default_scan_no_projection() {
    let store = make_store_with_data().await;
    let batches = store.scan(&test_path(), None).await.unwrap();
    let total: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(total, 5);
  }

  #[tokio::test]
  async fn test_default_scan_with_projection() {
    let store = make_store_with_data().await;
    let batches = store.scan(&test_path(), Some(&[0])).await.unwrap();
    assert_eq!(batches[0].num_columns(), 1);
    assert_eq!(batches[0].schema().field(0).name(), "id");
  }

  #[tokio::test]
  async fn test_default_scan_with_limit_none() {
    let store = make_store_with_data().await;
    let batches = store
      .scan_with_limit(&test_path(), None, None)
      .await
      .unwrap();
    let total: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(total, 5);
  }

  #[tokio::test]
  async fn test_default_scan_with_limit_zero() {
    let store = make_store_with_data().await;
    let batches = store
      .scan_with_limit(&test_path(), None, Some(0))
      .await
      .unwrap();
    assert!(batches.is_empty());
  }

  #[tokio::test]
  async fn test_default_scan_with_limit_partial() {
    let store = make_store_with_data().await;
    let batches = store
      .scan_with_limit(&test_path(), None, Some(3))
      .await
      .unwrap();
    let total: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(total, 3);
  }

  #[tokio::test]
  async fn test_default_scan_with_limit_exceeds_rows() {
    let store = make_store_with_data().await;
    let batches = store
      .scan_with_limit(&test_path(), None, Some(100))
      .await
      .unwrap();
    let total: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(total, 5);
  }

  #[tokio::test]
  async fn test_default_begin_transaction_returns_empty() {
    let store = MemoryStore::new();
    let txn_id = store.begin_transaction().await.unwrap();
    assert!(txn_id.is_empty());
  }

  #[tokio::test]
  async fn test_default_commit_transaction_succeeds() {
    let store = MemoryStore::new();
    let txn_id = store.begin_transaction().await.unwrap();
    assert!(store.commit_transaction(&txn_id).await.is_ok());
  }

  #[tokio::test]
  async fn test_default_rollback_transaction_succeeds() {
    let store = MemoryStore::new();
    let txn_id = store.begin_transaction().await.unwrap();
    assert!(store.rollback_transaction(&txn_id).await.is_ok());
  }

  fn conform_target() -> SchemaRef {
    Arc::new(Schema::new(vec![
      Field::new("id", DataType::Int32, false),
      Field::new("note", DataType::Utf8, true),
    ]))
  }

  fn int64(values: Vec<Option<i64>>) -> ArrayRef {
    Arc::new(Int64Array::from(values))
  }

  fn batch_of(columns: Vec<(&str, ArrayRef)>) -> RecordBatch {
    RecordBatch::try_from_iter(columns).unwrap()
  }

  #[test]
  fn test_conform_batch_matches_columns_by_name_and_casts() {
    let notes: ArrayRef = Arc::new(arrow_array::StringArray::from(vec!["a", "b"]));
    let batch = batch_of(vec![("note", notes), ("id", int64(vec![Some(1), Some(2)]))]);
    let conformed = conform_batch(&batch, &conform_target()).unwrap();
    assert_eq!(conformed.schema(), conform_target());
    let ids = conformed
      .column(0)
      .as_any()
      .downcast_ref::<arrow_array::Int32Array>()
      .unwrap();
    assert_eq!(ids.values(), &[1, 2]);

    // A nullable column the batch lacks is filled with nulls.
    let batch = batch_of(vec![("id", int64(vec![Some(7)]))]);
    let conformed = conform_batch(&batch, &conform_target()).unwrap();
    assert_eq!(conformed.column(1).null_count(), 1);
  }

  #[test]
  fn test_conform_batch_refuses_what_does_not_fit() {
    let notes: ArrayRef = Arc::new(arrow_array::StringArray::from(vec!["a"]));
    let fraction: ArrayRef = Arc::new(Float64Array::from(vec![1.5]));
    let cases = [
      (
        batch_of(vec![("note", notes)]),
        "missing non-nullable column id",
      ),
      (
        batch_of(vec![
          ("id", int64(vec![Some(1)])),
          ("extra", int64(vec![Some(1)])),
        ]),
        "column extra is not in the dataset schema",
      ),
      (
        batch_of(vec![("id", int64(vec![None]))]),
        "column id is non-nullable but has nulls",
      ),
      (
        batch_of(vec![("id", fraction)]),
        "column id: cannot cast Float64 to Int32 without losing data",
      ),
    ];
    for (batch, message) in cases {
      let result = conform_batch(&batch, &conform_target());
      assert!(
        matches!(&result, Err(Error::InvalidRequest(m)) if m == message),
        "{batch:?}: {result:?}"
      );
    }

    // An integer that overflows the column type fails the value cast.
    let batch = batch_of(vec![("id", int64(vec![Some(i64::MAX)]))]);
    let result = conform_batch(&batch, &conform_target());
    assert!(
      matches!(
        &result,
        Err(Error::InvalidRequest(m))
          if m.starts_with("column id: ") && m.contains(&i64::MAX.to_string())
      ),
      "{result:?}"
    );
  }

  #[test]
  fn test_conform_batch_checks_values_of_a_cast_that_may_lose_data() {
    let target = Arc::new(Schema::new(vec![
      Field::new("i", DataType::Int64, true),
      Field::new("f", DataType::Float32, true),
      Field::new("d", DataType::Float64, true),
    ]));
    let floats = |v: f64| Arc::new(Float64Array::from(vec![v])) as ArrayRef;

    // Whole floats and exactly representable integers are kept.
    let batch = batch_of(vec![
      ("i", floats(2.0)),
      ("f", floats(0.5)),
      ("d", int64(vec![Some(100)])),
    ]);
    let conformed = conform_batch(&batch, &target).unwrap();
    assert_eq!(
      conformed
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap()
        .value(0),
      2
    );
    assert_eq!(
      conformed
        .column(2)
        .as_any()
        .downcast_ref::<Float64Array>()
        .unwrap()
        .value(0)
        .to_bits(),
      100.0_f64.to_bits()
    );

    let cases = [
      (
        batch_of(vec![("i", floats(1.5))]),
        "column i: cannot cast Float64 to Int64 without losing data",
      ),
      (
        batch_of(vec![("f", floats(0.1))]),
        "column f: cannot cast Float64 to Float32 without losing data",
      ),
      (
        batch_of(vec![("d", int64(vec![Some((1 << 53) + 1)]))]),
        "column d: cannot cast Int64 to Float64 without losing data",
      ),
    ];
    for (batch, message) in cases {
      let result = conform_batch(&batch, &target);
      assert!(
        matches!(&result, Err(Error::InvalidRequest(m)) if m == message),
        "{batch:?}: {result:?}"
      );
    }
  }

  #[test]
  fn test_conform_batch_keeps_lossless_casts() {
    let target = Arc::new(Schema::new(vec![
      Field::new("wide", DataType::Int64, true),
      Field::new("float", DataType::Float64, true),
      Field::new("small", DataType::Float32, true),
      Field::new("text", DataType::LargeUtf8, true),
      Field::new("empty", DataType::Int32, true),
    ]));
    let batch = batch_of(vec![
      (
        "wide",
        Arc::new(arrow_array::Int16Array::from(vec![-3])) as ArrayRef,
      ),
      (
        "float",
        Arc::new(arrow_array::Float32Array::from(vec![0.25])) as ArrayRef,
      ),
      (
        "small",
        Arc::new(arrow_array::UInt8Array::from(vec![200])) as ArrayRef,
      ),
      (
        "text",
        Arc::new(arrow_array::StringArray::from(vec!["héllo"])) as ArrayRef,
      ),
      (
        "empty",
        Arc::new(arrow_array::NullArray::new(1)) as ArrayRef,
      ),
    ]);
    let conformed = conform_batch(&batch, &target).unwrap();
    assert_eq!(conformed.schema(), target);
    let column = |i: usize| conformed.column(i).as_any();
    assert_eq!(column(0).downcast_ref::<Int64Array>().unwrap().value(0), -3);
    assert_eq!(
      column(1)
        .downcast_ref::<Float64Array>()
        .unwrap()
        .value(0)
        .to_bits(),
      0.25_f64.to_bits()
    );
    assert_eq!(
      column(2)
        .downcast_ref::<arrow_array::Float32Array>()
        .unwrap()
        .value(0)
        .to_bits(),
      200.0_f32.to_bits()
    );
    assert_eq!(
      column(3)
        .downcast_ref::<arrow_array::LargeStringArray>()
        .unwrap()
        .value(0),
      "héllo"
    );
    assert_eq!(conformed.column(4).null_count(), 1);
  }

  #[test]
  fn test_lossless_cast_refuses_narrowing_floats_and_cross_kind_pairs() {
    let dictionary = DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8));
    assert!(lossless_cast(&dictionary, &DataType::Utf8));
    assert!(!lossless_cast(&dictionary, &DataType::Int64));
    for (from, to) in [
      (DataType::Float64, DataType::Float32),
      (DataType::Float32, DataType::Int64),
      (DataType::Int64, DataType::Float64),
      (DataType::Int32, DataType::Float32),
      (DataType::Utf8, DataType::Int64),
      (DataType::Int64, DataType::Utf8),
    ] {
      assert!(!lossless_cast(&from, &to), "{from} -> {to}");
    }
  }

  #[tokio::test]
  async fn test_default_ingest_conforms_by_name_and_refuses_misfits() {
    let store = make_store_with_data().await;
    let schema = store.get_schema(&test_path()).await.unwrap();

    let reordered = batch_of(vec![
      ("val", int64(vec![Some(60)])),
      ("id", int64(vec![Some(6)])),
    ]);
    store
      .ingest(
        &test_path(),
        reordered.schema(),
        vec![reordered],
        Bytes::new(),
      )
      .await
      .unwrap();

    let missing = batch_of(vec![("id", int64(vec![Some(7)]))]);
    let result = store
      .ingest(&test_path(), missing.schema(), vec![missing], Bytes::new())
      .await;
    assert!(
      matches!(&result, Err(Error::InvalidRequest(m)) if m == "missing non-nullable column val"),
      "{result:?}"
    );

    // A fraction for an integer column is refused, not truncated.
    let fractional = batch_of(vec![
      ("id", Arc::new(Float64Array::from(vec![1.5])) as ArrayRef),
      ("val", int64(vec![Some(1)])),
    ]);
    let result = store
      .ingest(
        &test_path(),
        fractional.schema(),
        vec![fractional],
        Bytes::new(),
      )
      .await;
    assert!(
      matches!(
        &result,
        Err(Error::InvalidRequest(m))
          if m == "column id: cannot cast Float64 to Int64 without losing data"
      ),
      "{result:?}"
    );

    let batches: Vec<RecordBatch> = store
      .get_batches(&test_path())
      .await
      .unwrap()
      .try_collect()
      .await
      .unwrap();
    assert_eq!(batches.len(), 2);
    let last = &batches[1];
    assert_eq!(last.schema(), schema);
    let ids = last
      .column(0)
      .as_any()
      .downcast_ref::<Int64Array>()
      .unwrap();
    assert_eq!(ids.value(0), 6);

    // The first write creates the dataset in the client's schema.
    let path = DataPath::from(vec!["test", "fresh"]);
    let fresh = batch_of(vec![("id", int64(vec![Some(1)]))]);
    store
      .ingest(&path, fresh.schema(), vec![fresh.clone()], Bytes::new())
      .await
      .unwrap();
    assert_eq!(store.get_schema(&path).await.unwrap(), fresh.schema());
  }
}
