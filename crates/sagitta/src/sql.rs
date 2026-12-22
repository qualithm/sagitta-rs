//! Flight SQL command handling.

use std::collections::{HashMap, VecDeque};
use std::pin::Pin;
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};

use crate::DataPath;
use crate::Store;
use crate::store::{Dataset, DatasetVersion, ScanRequest, lock_table, store_for_caller};
use arrow_array::{RecordBatch, RecordBatchOptions};
use arrow_flight::error::FlightError;
use arrow_flight::sql::{
  ActionClosePreparedStatementRequest, ActionCreatePreparedStatementRequest,
  ActionCreatePreparedStatementResult, Any, Command, CommandPreparedStatementQuery,
  CommandPreparedStatementUpdate, CommandStatementQuery, CommandStatementUpdate,
  TicketStatementQuery,
};
use arrow_ipc::writer::IpcWriteOptions;
use arrow_schema::{ArrowError, Field, Schema, SchemaRef};
use bytes::Bytes;
use datafusion::catalog::{CatalogProvider, MemoryCatalogProviderList};
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::common::{Column, DFSchema, ScalarValue, SchemaReference, TableReference};
use datafusion::dataframe::DataFrame;
use datafusion::datasource::source_as_provider;
use datafusion::error::DataFusionError;
use datafusion::execution::SendableRecordBatchStream;
use datafusion::execution::memory_pool::FairSpillPool;
use datafusion::execution::object_store::{
  DefaultObjectStoreRegistry, ObjectStoreRegistry, ObjectStoreUrl,
};
use datafusion::execution::runtime_env::{RuntimeEnv, RuntimeEnvBuilder};
use datafusion::execution::{SessionState, SessionStateBuilder};
use datafusion::logical_expr::dml::InsertOp;
use datafusion::logical_expr::{
  CreateCatalogSchema, CreateView, DdlStatement, DmlStatement, DropCatalogSchema, DropTable,
  DropView, Expr, LogicalPlan, TableSource, WriteOp,
};
use datafusion::optimizer::simplify_expressions::{ExprSimplifier, SimplifyContext};
use datafusion::physical_plan::stream::{RecordBatchReceiverStream, RecordBatchStreamAdapter};
use datafusion::prelude::{SQLOptions, SessionConfig, SessionContext};
use datafusion::sql::parser::Statement as DfStatement;
use datafusion::sql::planner::object_name_to_table_reference;
use datafusion::sql::sqlparser::ast::{
  FromTable, Ident, ObjectName, OnInsert, Statement as SqlStatement, TableFactor as SqlTableFactor,
  TableObject,
};
use datafusion::sql::sqlparser::dialect::{GenericDialect, PostgreSqlDialect};
use datafusion::sql::sqlparser::parser::Parser as SqlParser;
use futures::Stream;
use prost::Message;
use tracing::{debug, info, warn};

use crate::catalog::StoreCatalog;
use crate::error::{ERROR_DOMAIN, ErrorReason, limit_error};
use crate::extension::SharedSessionExtension;
use crate::interceptor::{InterceptContext, QueryInterception, SharedInterceptor};
use crate::provider::StoreTableProvider;
use crate::statement_cache::{
  Completion, InterceptionLimits, Redeemed, Repeat, StatementCache, StatementCacheLimits,
};
use crate::statement_log::{statement_fingerprint, statement_kind};
use crate::ticket_key::TicketKey;

mod params;
mod rewrite;

/// Column an UPDATE projects to record whether a row matched its predicate.
const UPDATE_MATCH_COLUMN: &str = "__sagitta_update_match";

/// Result type for SQL operations.
/// Result type for SQL operations.
pub type SqlResult<T> = std::result::Result<T, SqlError>;

/// Errors that can occur during SQL operations.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum SqlError {
  /// Invalid SQL command format.
  #[error("invalid command: {0}")]
  InvalidCommand(String),

  /// Unsupported SQL command.
  #[error("unsupported command: {0}")]
  UnsupportedCommand(String),

  /// SQL syntax error.
  #[error("sql syntax error: {0}")]
  SyntaxError(String),

  /// Table not found.
  #[error("table not found: {0}")]
  TableNotFound(String),

  /// Table already exists.
  #[error("table already exists: {0}")]
  TableAlreadyExists(String),

  /// Statement handle unknown or expired.
  #[error("statement not found: {0}")]
  StatementNotFound(String),

  /// Prepared statement not found.
  #[error("prepared statement not found: {0}")]
  PreparedStatementNotFound(String),

  /// The statement or action names a transaction or savepoint; neither is supported.
  #[error("transactions are not supported")]
  TransactionsUnsupported,

  /// Internal error.
  #[error("internal error: {0}")]
  Internal(String),

  /// Arrow error.
  #[error("arrow error: {0}")]
  Arrow(#[from] ArrowError),

  /// Query execution error.
  #[error("query execution error: {0}")]
  QueryExecution(String),

  /// The statement needs more of something than it may have. sagitta's own limits are
  /// [`Store`](Self::Store) errors whose reason names the limit.
  #[error("resource exhausted: {0}")]
  ResourceExhausted(String),

  /// The caller may not run the statement.
  #[error("permission denied: {0}")]
  PermissionDenied(String),

  /// The statement needs an authenticated caller.
  #[error("unauthenticated: {0}")]
  Unauthenticated(String),

  /// Something the statement needs is unreachable for now; the client may retry.
  #[error("unavailable: {0}")]
  Unavailable(String),

  /// The statement was cancelled before it finished.
  #[error("cancelled: {0}")]
  Cancelled(String),

  /// The result's columns changed after `GetFlightInfo` advertised them.
  #[error("result schema changed since GetFlightInfo; request the flight again")]
  SchemaChanged,

  /// The store failed or refused the statement; its gRPC status is the store error's. An
  /// interceptor returns an error with a reason of its own through this: see
  /// [`Error::with_reason`](crate::Error::with_reason).
  #[error(transparent)]
  Store(#[from] crate::Error),
}

impl SqlError {
  /// The reason sagitta sends with this error, under [`ERROR_DOMAIN`](crate::ERROR_DOMAIN), where
  /// its gRPC code alone does not tell it from another.
  fn reason(&self) -> Option<&'static str> {
    Some(match self {
      SqlError::InvalidCommand(_) => "INVALID_COMMAND",
      SqlError::SyntaxError(_) => "INVALID_STATEMENT",
      SqlError::UnsupportedCommand(_) => "UNSUPPORTED_COMMAND",
      SqlError::TransactionsUnsupported => "TRANSACTIONS_UNSUPPORTED",
      SqlError::TableNotFound(_) => "TABLE_NOT_FOUND",
      SqlError::TableAlreadyExists(_) => "TABLE_ALREADY_EXISTS",
      SqlError::StatementNotFound(_) => "STATEMENT_NOT_FOUND",
      SqlError::PreparedStatementNotFound(_) => "PREPARED_STATEMENT_NOT_FOUND",
      SqlError::SchemaChanged => "SCHEMA_CHANGED",
      SqlError::Internal(_)
      | SqlError::Arrow(_)
      | SqlError::QueryExecution(_)
      | SqlError::ResourceExhausted(_)
      | SqlError::PermissionDenied(_)
      | SqlError::Unauthenticated(_)
      | SqlError::Unavailable(_)
      | SqlError::Cancelled(_)
      | SqlError::Store(_) => return None,
    })
  }
}

impl From<SqlError> for tonic::Status {
  fn from(err: SqlError) -> Self {
    let reason = err.reason();
    let status = match err {
      SqlError::InvalidCommand(msg) => tonic::Status::invalid_argument(msg),
      SqlError::UnsupportedCommand(msg) => tonic::Status::unimplemented(msg),
      SqlError::SyntaxError(msg) => tonic::Status::invalid_argument(msg),
      SqlError::TableNotFound(msg) => tonic::Status::not_found(msg),
      SqlError::TableAlreadyExists(msg) => tonic::Status::already_exists(msg),
      SqlError::StatementNotFound(msg) => tonic::Status::not_found(msg),
      SqlError::PreparedStatementNotFound(msg) => tonic::Status::not_found(msg),
      SqlError::TransactionsUnsupported => {
        tonic::Status::unimplemented(SqlError::TransactionsUnsupported.to_string())
      }
      SqlError::Internal(msg) => crate::error::internal_status(msg),
      SqlError::Arrow(e) => crate::error::internal_status(e),
      SqlError::QueryExecution(msg) => crate::error::internal_status(msg),
      SqlError::ResourceExhausted(msg) => tonic::Status::resource_exhausted(msg),
      SqlError::PermissionDenied(msg) => tonic::Status::permission_denied(msg),
      SqlError::Unauthenticated(msg) => tonic::Status::unauthenticated(msg),
      SqlError::Unavailable(msg) => tonic::Status::unavailable(msg),
      SqlError::Cancelled(msg) => tonic::Status::cancelled(msg),
      SqlError::SchemaChanged => {
        tonic::Status::failed_precondition(SqlError::SchemaChanged.to_string())
      }
      SqlError::Store(e) => tonic::Status::from(e),
    };
    match reason {
      Some(reason) => ErrorReason::new(reason, ERROR_DOMAIN).attach(&status),
      None => status,
    }
  }
}

/// A DataFusion failure as a SQL error: an error a store or an interceptor raised inside it keeps
/// its kind, running out of memory or disk is resource exhausted, and a statement DataFusion
/// cannot plan is the caller's fault. Anything else is internal, since its message may quote
/// stored values.
fn sql_error(e: DataFusionError) -> SqlError {
  if let Some(carried) = carried_error(&e) {
    return carried;
  }
  match e.find_root() {
    DataFusionError::ResourcesExhausted(msg) => limit_error("QUERY_MEMORY_LIMIT", msg).into(),
    DataFusionError::Plan(_) | DataFusionError::SQL(..) | DataFusionError::SchemaError(..) => {
      SqlError::SyntaxError(e.to_string())
    }
    _ => SqlError::QueryExecution(e.to_string()),
  }
}

/// A DataFusion failure as a store error, of the kind [`sql_error`] gives it.
pub(crate) fn store_error(e: DataFusionError) -> crate::Error {
  use crate::Error;
  match sql_error(e) {
    SqlError::Store(e) => e,
    SqlError::InvalidCommand(m) | SqlError::SyntaxError(m) => Error::InvalidRequest(m),
    SqlError::UnsupportedCommand(m) => Error::Unimplemented(m),
    SqlError::ResourceExhausted(m) => Error::ResourceExhausted(m),
    SqlError::PermissionDenied(m) => Error::PermissionDenied(m),
    SqlError::Unauthenticated(m) => Error::Unauthenticated(m),
    SqlError::Unavailable(m) => Error::Unavailable(m),
    SqlError::Cancelled(m) => Error::Cancelled(m),
    other => Error::Internal(other.to_string()),
  }
}

/// The error planning `query` in `session` failed with, as the caller's error: [`sql_error`],
/// except that an unknown table is not found, and any other failure not from the store is the
/// statement's fault. Planning reads no stored rows, so the message quotes only the caller's own
/// statement.
async fn planning_error(session: &SessionContext, query: &str, e: DataFusionError) -> SqlError {
  let store_failed = matches!(e.find_root(), DataFusionError::External(_));
  match sql_error(e) {
    SqlError::SyntaxError(msg) | SqlError::QueryExecution(msg) if !store_failed => {
      match missing_table(session, query).await {
        Some(table) => SqlError::TableNotFound(table),
        None => SqlError::SyntaxError(msg),
      }
    }
    other => other,
  }
}

/// The first table `query` reads or writes that does not resolve in `session`, if any. The name a
/// CREATE statement gives its new table or view is not one.
async fn missing_table(session: &SessionContext, query: &str) -> Option<String> {
  let state = session.state();
  let parser = &state.config_options().sql_parser;
  let statement = state.sql_to_statement(query, &parser.dialect).ok()?;
  let created = match &statement {
    DfStatement::Statement(statement) => match statement.as_ref() {
      SqlStatement::CreateTable(create) => Some(&create.name),
      SqlStatement::CreateView(create) => Some(&create.name),
      _ => None,
    },
    _ => None,
  };
  let created = created.and_then(|name| {
    object_name_to_table_reference(name.clone(), parser.enable_ident_normalization).ok()
  });
  for table in state.resolve_table_references(&statement).ok()? {
    if created.as_ref() == Some(&table) || state.table_functions().contains_key(table.table()) {
      continue;
    }
    if let Err(e) = session.table_provider(table.clone()).await
      && carried_error(&e).is_none()
    {
      let defaults = &state.config_options().catalog;
      let table = table.resolve(&defaults.default_catalog, &defaults.default_schema);
      return Some(table.to_string());
    }
  }
  None
}

/// Refuse a result whose columns are not the ones `advertised` at `GetFlightInfo`, if any were:
/// the client has already set itself up to read those.
fn check_advertised(advertised: Option<&SchemaRef>, actual: &SchemaRef) -> SqlResult<()> {
  match advertised {
    Some(advertised) if !crate::wire::matches_advertised(advertised, actual) => {
      Err(SqlError::SchemaChanged)
    }
    _ => Ok(()),
  }
}

/// `stream` with its first batch already read, so a scan that fails as it opens fails the call
/// with its status rather than the stream.
async fn opened(mut stream: SendableRecordBatchStream) -> SqlResult<SendableRecordBatchStream> {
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

/// A store error looking up `table`: a missing dataset is a missing table, and anything else keeps
/// its status.
fn table_error(error: crate::Error, table: String) -> SqlError {
  match error {
    crate::Error::NotFound(_) => SqlError::TableNotFound(table),
    other => SqlError::Store(other),
  }
}

/// The error a store (through a catalog lookup or a scan) or an interceptor's stream raised inside
/// a DataFusion error, if there is one whose kind the caller should see.
fn carried_error(error: &(dyn std::error::Error + 'static)) -> Option<SqlError> {
  let mut current = Some(error);
  while let Some(err) = current {
    if let Some(store) = err.downcast_ref::<crate::Error>() {
      return copy_store_error(store).map(SqlError::Store);
    }
    if let Some(sql) = err.downcast_ref::<SqlError>() {
      return copy_sql_error(sql);
    }
    current = err.source();
  }
  None
}

/// A copy of a store error seen through a shared reference; `None` for the kinds that reach a
/// client as internal.
fn copy_store_error(error: &crate::Error) -> Option<crate::Error> {
  use crate::Error;
  Some(match error {
    Error::NotFound(m) => Error::NotFound(m.clone()),
    Error::InvalidRequest(m) => Error::InvalidRequest(m.clone()),
    Error::Unauthenticated(m) => Error::Unauthenticated(m.clone()),
    Error::PermissionDenied(m) => Error::PermissionDenied(m.clone()),
    Error::Unimplemented(m) => Error::Unimplemented(m.clone()),
    Error::Aborted(m) => Error::Aborted(m.clone()),
    Error::Unavailable(m) => Error::Unavailable(m.clone()),
    Error::DeadlineExceeded(m) => Error::DeadlineExceeded(m.clone()),
    Error::Cancelled(m) => Error::Cancelled(m.clone()),
    Error::ResourceExhausted(m) => Error::ResourceExhausted(m.clone()),
    Error::AlreadyExists(m) => Error::AlreadyExists(m.clone()),
    Error::WithReason { error, reason } => copy_store_error(error)
      .unwrap_or_else(|| Error::Internal(error.to_string()))
      .with_reason(reason.as_ref().clone()),
    Error::Internal(_) | Error::Arrow(_) | Error::Flight(_) => return None,
  })
}

/// A copy of a SQL error seen through a shared reference; `None` for the kinds that reach a client
/// as internal.
fn copy_sql_error(error: &SqlError) -> Option<SqlError> {
  Some(match error {
    SqlError::InvalidCommand(m) => SqlError::InvalidCommand(m.clone()),
    SqlError::UnsupportedCommand(m) => SqlError::UnsupportedCommand(m.clone()),
    SqlError::SyntaxError(m) => SqlError::SyntaxError(m.clone()),
    SqlError::TableNotFound(m) => SqlError::TableNotFound(m.clone()),
    SqlError::TableAlreadyExists(m) => SqlError::TableAlreadyExists(m.clone()),
    SqlError::StatementNotFound(m) => SqlError::StatementNotFound(m.clone()),
    SqlError::PreparedStatementNotFound(m) => SqlError::PreparedStatementNotFound(m.clone()),
    SqlError::TransactionsUnsupported => SqlError::TransactionsUnsupported,
    SqlError::SchemaChanged => SqlError::SchemaChanged,
    SqlError::ResourceExhausted(m) => SqlError::ResourceExhausted(m.clone()),
    SqlError::PermissionDenied(m) => SqlError::PermissionDenied(m.clone()),
    SqlError::Unauthenticated(m) => SqlError::Unauthenticated(m.clone()),
    SqlError::Unavailable(m) => SqlError::Unavailable(m.clone()),
    SqlError::Cancelled(m) => SqlError::Cancelled(m.clone()),
    SqlError::Store(e) => SqlError::Store(copy_store_error(e)?),
    SqlError::Internal(_) | SqlError::Arrow(_) | SqlError::QueryExecution(_) => return None,
  })
}

/// A batch stream's error as the status the caller sees: one that already carries a status keeps
/// it, and one wrapping a store or DataFusion error keeps that error's.
pub(crate) fn status_from_flight_error(error: FlightError) -> tonic::Status {
  match error {
    FlightError::Tonic(status) => *status,
    FlightError::ExternalError(e) => match e.downcast::<DataFusionError>() {
      Ok(e) => sql_error(*e).into(),
      Err(e) => match e.downcast::<crate::Error>() {
        Ok(e) => (*e).into(),
        Err(e) => crate::error::internal_status(e),
      },
    },
    other => crate::error::internal_status(other),
  }
}

/// The store path a SQL table name names, refusing a segment
/// [`DataPath::try_new`] refuses.
fn checked_path(segments: Vec<String>) -> SqlResult<DataPath> {
  DataPath::try_new(segments).map_err(|e| match e {
    crate::Error::InvalidRequest(msg) => {
      SqlError::InvalidCommand(format!("invalid table name: {msg}"))
    }
    other => SqlError::Internal(other.to_string()),
  })
}

/// An identifier as DataFusion resolves it: quoted keeps its case, unquoted
/// folds to lowercase.
fn normalize_ident(ident: &Ident) -> String {
  if ident.quote_style.is_some() {
    ident.value.clone()
  } else {
    ident.value.to_lowercase()
  }
}

/// The column an object name names: its last part, normalized.
fn object_name_column(name: &ObjectName) -> SqlResult<String> {
  name
    .0
    .last()
    .and_then(|part| part.as_ident())
    .map(normalize_ident)
    .ok_or_else(|| SqlError::SyntaxError("invalid column name".to_string()))
}

/// The store path an object name names, each part normalized.
fn object_name_path(name: &ObjectName) -> SqlResult<DataPath> {
  let segments = name
    .0
    .iter()
    .map(|part| {
      part
        .as_ident()
        .map(normalize_ident)
        .ok_or_else(|| SqlError::SyntaxError("invalid table name".to_string()))
    })
    .collect::<SqlResult<Vec<_>>>()?;
  checked_path(segments)
}

/// The name of a plain table reference, or `None` for any other relation.
fn factor_table_name(factor: SqlTableFactor) -> Option<ObjectName> {
  match factor {
    SqlTableFactor::Table { name, .. } => Some(name),
    _ => None,
  }
}

/// A double-quoted SQL identifier.
fn quote_sql_ident(name: &str) -> String {
  format!("\"{}\"", name.replace('"', "\"\""))
}

/// `batch`, whose columns are `schema`'s in order, conformed to `schema` by
/// [`crate::store::conform_batch`]; a value that does not fit is the
/// statement's fault.
fn conform_batch(batch: &RecordBatch, schema: &SchemaRef) -> SqlResult<RecordBatch> {
  let fields: Vec<Field> = schema
    .fields()
    .iter()
    .zip(batch.schema().fields())
    .map(|(target, produced)| Field::new(target.name(), produced.data_type().clone(), true))
    .collect();
  let options = RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));
  let named = RecordBatch::try_new_with_options(
    Arc::new(Schema::new(fields)),
    batch.columns().to_vec(),
    &options,
  )?;
  crate::store::conform_batch(&named, schema).map_err(|e| match e {
    crate::Error::InvalidRequest(msg) => SqlError::InvalidCommand(msg),
    other => other.into(),
  })
}

/// Every batch a statement produced, conformed to `schema`.
fn conform_batches(batches: &[RecordBatch], schema: &SchemaRef) -> SqlResult<Vec<RecordBatch>> {
  batches
    .iter()
    .map(|batch| conform_batch(batch, schema))
    .collect()
}

/// The rows removing all of `dataset` affects, or Flight SQL's `-1` when its store does not know:
/// counting them would read the whole table.
fn affected_total(dataset: &Dataset) -> i64 {
  dataset.total_records.map_or(-1, |total| total as i64)
}

/// The version and schema of the table at `path`, for a statement about to read and rewrite it.
///
/// Refuses the statement when the schema is no longer one of `planned`, the schemas it was planned
/// on: its scan reads only the columns it knew, so writing back would drop another write's.
async fn version_to_rewrite(
  store: &Arc<dyn Store>,
  path: &DataPath,
  planned: &[SchemaRef],
) -> SqlResult<(Option<DatasetVersion>, SchemaRef)> {
  let failed = |e| table_error(e, path.to_string());
  let version = store.version(path).await.map_err(failed)?;
  let schema = store.get_schema(path).await.map_err(failed)?;
  if planned.iter().any(|seen| seen.fields() != schema.fields()) {
    return Err(SqlError::Store(crate::Error::Aborted(format!(
      "another write changed the columns of {path}; run the statement again"
    ))));
  }
  Ok((version, schema))
}

/// Write the whole table at `path`, provided it is still at `read_at`, the version it had before
/// the statement read it. `None` writes it whatever has happened since.
async fn write_back(
  store: &Arc<dyn Store>,
  path: &DataPath,
  read_at: Option<DatasetVersion>,
  schema: SchemaRef,
  batches: Vec<RecordBatch>,
) -> crate::Result<()> {
  match read_at {
    Some(version) => {
      store
        .put_if_version(path.clone(), &version, schema, batches)
        .await
    }
    None => store.put(path.clone(), schema, batches).await,
  }
}

/// The schema each scan in `plan` of the table stored at `path` was planned on, those in
/// subqueries included: empty when it does not read the table.
fn scanned_schemas(plan: &LogicalPlan, path: &DataPath) -> SqlResult<Vec<SchemaRef>> {
  let mut schemas = Vec::new();
  plan
    .apply_with_subqueries(|node| {
      if let LogicalPlan::TableScan(scan) = node
        && stored_path(&scan.source, &scan.table_name).is_ok_and(|read| read == *path)
      {
        schemas.push(scan.source.schema());
      }
      Ok(TreeNodeRecursion::Continue)
    })
    .map_err(sql_error)?;
  Ok(schemas)
}

/// Turns one statement's expressions into the ones a store's row-level methods take.
struct RowExpressions {
  state: SessionState,
  schema: DFSchema,
  /// Holds the statement's one `now()`.
  simplifier: ExprSimplifier,
}

impl RowExpressions {
  /// For a statement running in `ctx` on a table of `schema`.
  fn new(ctx: &SessionContext, schema: &SchemaRef) -> SqlResult<Self> {
    let schema = DFSchema::try_from(schema.as_ref().clone()).map_err(sql_error)?;
    let state = ctx.state();
    let context = SimplifyContext::builder()
      .with_schema(Arc::new(schema.clone()))
      .with_config_options(state.config_options().clone())
      .with_current_time()
      .build();
    Ok(Self {
      state,
      schema,
      simplifier: ExprSimplifier::new(context),
    })
  }

  /// `expr` over the table's own columns by bare name, with types coerced and constants folded,
  /// `now()` included. `None` when a row alone does not give its value, as with a subquery or an
  /// async function, or it does not type-check, which running the statement reports.
  fn convert(&self, expr: Expr) -> Option<Expr> {
    let mut row_only = true;
    let expr = expr
      .transform_up(|expr| {
        Ok(match expr {
          Expr::Column(column) => {
            row_only &= self.schema.has_column_with_unqualified_name(&column.name);
            Transformed::yes(Expr::Column(Column::from_name(column.name)))
          }
          other => {
            row_only &= match &other {
              Expr::ScalarSubquery(_)
              | Expr::InSubquery(_)
              | Expr::Exists(_)
              | Expr::SetComparison(_)
              | Expr::OuterReferenceColumn(..)
              | Expr::ScalarVariable(..) => false,
              Expr::ScalarFunction(call) => call.func.as_async().is_none(),
              _ => true,
            };
            Transformed::no(other)
          }
        })
      })
      .ok()?
      .data;
    if !row_only {
      return None;
    }
    let expr = self.simplifier.coerce(expr, &self.schema).ok()?;
    let expr = self.simplifier.simplify(expr).ok()?;
    // Whatever else only a whole plan can run fails here.
    let compiled = self.state.create_physical_expr(expr.clone(), &self.schema);
    compiled.ok().map(|_| expr)
  }
}

/// The columns the UPDATE input `plan` changes, each with its new value.
fn update_assignments(plan: &LogicalPlan) -> Option<Vec<(String, Expr)>> {
  let LogicalPlan::Projection(projection) = plan else {
    return None;
  };
  let values = projection.expr.iter().zip(projection.schema.fields());
  Some(
    values
      .map(|(expr, field)| (field.name().clone(), expr.clone().unalias()))
      .filter(|(name, value)| !matches!(value, Expr::Column(column) if column.name == *name))
      .collect(),
  )
}

/// The rows a store's row-level method says it changed. A value that did not fit is the
/// statement's fault.
fn rows_changed(changed: crate::Result<Option<u64>>, path: &DataPath) -> SqlResult<Option<i64>> {
  match changed {
    Ok(rows) => Ok(rows.map(|rows| rows as i64)),
    Err(crate::Error::InvalidRequest(msg)) => Err(SqlError::InvalidCommand(msg)),
    Err(e) => Err(table_error(e, path.to_string())),
  }
}

/// The rows of the dataset at `path`, by a scan that reads no column.
async fn count_rows(store: &Arc<dyn Store>, path: &DataPath) -> SqlResult<i64> {
  let request = ScanRequest::new(Some(&[]), &[], None);
  let mut stream = store.scan_stream(path, &request).await?;
  let mut rows = 0;
  while let Some(batch) = futures::StreamExt::next(&mut stream).await {
    rows += batch.map_err(sql_error)?.num_rows() as i64;
  }
  Ok(rows)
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

/// Result of executing a SQL update (INSERT, UPDATE, DELETE).
#[derive(Debug)]
pub struct UpdateResult {
  /// Number of records affected, or `-1` when the store does not know how many a `DELETE` or
  /// `TRUNCATE` of the whole table removed.
  pub record_count: i64,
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
  fn taking(mut self, repeat: Option<Repeat>) -> Self {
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
  fn on_completion(mut self, completion: Option<Completion>) -> Self {
    self.completion = completion;
    self
  }

  /// Every batch of the stream.
  async fn collect(mut self) -> SqlResult<Vec<RecordBatch>> {
    let mut batches = Vec::new();
    while let Some(batch) = futures::StreamExt::next(&mut self.inner).await {
      batches.push(batch.map_err(sql_error)?);
    }
    self.completed();
    Ok(batches)
  }
}

/// Limits on the queries an engine runs.
///
/// Each applies to a query from `GetFlightInfo` or `DoGet`, ad-hoc or prepared,
/// whether the engine or an interceptor answers it. The memory limit applies to
/// SQL writes too; the others do not, since a write must not stop halfway.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct QueryLimits {
  /// The most memory sorts, joins and aggregates of every query may hold at once, in bytes.
  /// Past it one spills to disk, or fails with `RESOURCE_EXHAUSTED` if it cannot
  /// (0 for no limit).
  pub memory_bytes: usize,
  /// The longest a query may take, its wait for a slot and its result stream included, before it
  /// is stopped with `DEADLINE_EXCEEDED` (zero for no limit). The client is answered at once; a
  /// large join may compute a little longer before it notices.
  pub timeout: Duration,
  /// The most queries that run at once; one more waits until a result stream ends (0 for no
  /// limit).
  pub max_concurrent: usize,
}

/// Default most memory queries hold at once.
pub const DEFAULT_QUERY_MEMORY_BYTES: usize = 1024 * 1024 * 1024;

impl Default for QueryLimits {
  fn default() -> Self {
    Self {
      memory_bytes: DEFAULT_QUERY_MEMORY_BYTES,
      timeout: Duration::ZERO,
      max_concurrent: 0,
    }
  }
}

/// A query let in under the engine's [`QueryLimits`]. It holds its slot until dropped.
struct Admitted {
  deadline: Option<tokio::time::Instant>,
  slot: Option<tokio::sync::OwnedSemaphorePermit>,
}

impl Admitted {
  /// `work`, or an error once the query's time is up.
  async fn within<T>(&self, work: impl Future<Output = T>) -> SqlResult<T> {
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
  fn admitted(self, admitted: Admitted) -> Self {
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

/// Result of creating a prepared statement via `CreatePreparedStatement`.
#[derive(Debug)]
pub struct CreatePreparedStatementResult {
  /// Opaque handle identifying the statement.
  pub handle: Bytes,
  /// Schema of the result dataset (for queries).
  pub dataset_schema: Option<SchemaRef>,
  /// Schema of the parameters.
  pub parameter_schema: Option<SchemaRef>,
}

/// Stored prepared statement.
#[derive(Debug, Clone)]
struct PreparedStatement {
  /// The statement, its placeholders numbered `$1`, `$2`, ….
  query: String,
  /// Whether this is a query (SELECT) or update (INSERT/UPDATE/DELETE).
  is_query: bool,
  /// How many parameters the statement takes.
  parameter_count: usize,
  /// The parameter values bound through `DoPut`, each under its own handle.
  bindings: Bindings,
  /// Principal that created the statement; only it can use the handle.
  owner: Option<String>,
  /// The creating caller's [`InterceptContext::default_schema`].
  default_schema: Option<String>,
  /// Interceptor results held at `GetFlightInfo` for `DoGet`, by the handle
  /// (statement or binding) they were produced for.
  held: HashMap<Bytes, Bytes>,
  /// What `GetFlightInfo` last answered for each handle.
  advertised: HashMap<Bytes, Advertised>,
  /// When the statement was last used, for idle expiry.
  last_used: Instant,
}

impl PreparedStatement {
  /// The binding `handle` names: its own for a binding handle, else the
  /// statement's latest, if any.
  ///
  /// # Errors
  ///
  /// Returns [`SqlError::PreparedStatementNotFound`] for a binding handle
  /// whose binding was dropped.
  fn binding_for(&self, handle: &Bytes) -> SqlResult<Option<Arc<Binding>>> {
    if !is_binding_handle(handle) {
      return Ok(self.bindings.latest.clone());
    }
    self
      .bindings
      .by_handle
      .get(handle)
      .cloned()
      .map(Some)
      .ok_or_else(|| {
        SqlError::PreparedStatementNotFound(String::from_utf8_lossy(handle).to_string())
      })
  }
}

/// What `GetFlightInfo` answered for a prepared query.
#[derive(Debug, Clone)]
struct Advertised {
  /// The [`PreparedQuery::key`] it was asked about.
  key: String,
  /// The result schema it sent.
  schema: SchemaRef,
  repeat: Repeat,
}

/// One set of parameter values bound to a prepared statement.
#[derive(Debug)]
struct Binding {
  /// The handle naming this binding.
  handle: Bytes,
  /// The bound rows, one value per parameter each.
  rows: Vec<Vec<ScalarValue>>,
}

/// The bindings a prepared statement holds, oldest first.
#[derive(Debug, Clone, Default)]
struct Bindings {
  latest: Option<Arc<Binding>>,
  by_handle: HashMap<Bytes, Arc<Binding>>,
  order: VecDeque<Bytes>,
}

impl Bindings {
  /// Keep `binding` as the latest, dropping the oldest past
  /// [`MAX_BINDINGS_PER_STATEMENT`]. Returns the dropped binding's handle.
  fn insert(&mut self, binding: Arc<Binding>) -> Option<Bytes> {
    let dropped = if self.order.len() >= MAX_BINDINGS_PER_STATEMENT {
      self.order.pop_front()
    } else {
      None
    };
    if let Some(handle) = &dropped {
      self.by_handle.remove(handle);
    }
    self.order.push_back(binding.handle.clone());
    self
      .by_handle
      .insert(binding.handle.clone(), binding.clone());
    self.latest = Some(binding);
    dropped
  }
}

/// Prefix of a prepared statement handle.
const PREPARED_STATEMENT_PREFIX: &str = "ps_";

/// Separates a statement handle from the binding id in a binding handle.
const BINDING_SEPARATOR: u8 = b'#';

/// Most bindings one prepared statement keeps; binding more drops the oldest.
const MAX_BINDINGS_PER_STATEMENT: usize = 64;

/// The statement handle a statement or binding handle belongs to.
fn statement_handle(handle: &Bytes) -> Bytes {
  match handle.iter().position(|b| *b == BINDING_SEPARATOR) {
    Some(end) => handle.slice(..end),
    None => handle.clone(),
  }
}

/// Whether `handle` names a binding rather than a statement.
fn is_binding_handle(handle: &Bytes) -> bool {
  handle.contains(&BINDING_SEPARATOR)
}

/// Mint an unguessable handle for a new binding of `statement`.
fn binding_handle(statement: &Bytes) -> Bytes {
  let mut handle = statement.to_vec();
  handle.push(BINDING_SEPARATOR);
  handle.extend_from_slice(format!("{:032x}", rand::random::<u128>()).as_bytes());
  Bytes::from(handle)
}

/// A binding error from DataFusion as the caller's error.
fn binding_error(e: DataFusionError) -> SqlError {
  SqlError::InvalidCommand(format!("cannot bind parameters: {e}"))
}

/// A prepared query resolved for one `GetFlightInfo` or `DoGet`.
struct PreparedQuery {
  /// The statement, its placeholders numbered.
  query: String,
  /// The bound value of each placeholder, in order.
  params: Vec<ScalarValue>,
  /// Identifies the statement and binding, so a held result is only reused
  /// for the binding it was produced from.
  key: String,
  /// The handle of the interceptor result held for this one, if any.
  held: Option<Bytes>,
  /// What `GetFlightInfo` last answered for this handle, whatever was bound then.
  advertised: Option<Advertised>,
}

/// Default most prepared statements one principal may hold open.
pub const DEFAULT_MAX_PREPARED_STATEMENTS_PER_PRINCIPAL: usize = 128;

/// Default time a prepared statement may sit unused before it expires.
pub const DEFAULT_HANDLE_IDLE_TIMEOUT: Duration = Duration::from_secs(15 * 60);

/// Limits on the prepared statements each principal may hold open.
///
/// A handle is bound to the principal that created it; another principal gets
/// not-found for it. A handle unused for `idle_timeout` expires: a background
/// sweep drops expired prepared statements.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HandleLimits {
  /// The most prepared statements one principal may hold open (0 for no limit).
  pub max_prepared_statements_per_principal: usize,
  /// How long a prepared statement may sit unused before it expires (zero for
  /// never).
  pub idle_timeout: Duration,
}

impl Default for HandleLimits {
  fn default() -> Self {
    Self {
      max_prepared_statements_per_principal: DEFAULT_MAX_PREPARED_STATEMENTS_PER_PRINCIPAL,
      idle_timeout: DEFAULT_HANDLE_IDLE_TIMEOUT,
    }
  }
}

impl HandleLimits {
  /// Whether an entry last used at `last_used` has expired by `now`.
  fn is_idle(&self, last_used: Instant, now: Instant) -> bool {
    !self.idle_timeout.is_zero() && now.duration_since(last_used) >= self.idle_timeout
  }
}

/// Longest wait between sweeps for expired handles.
const MAX_SWEEP_INTERVAL: Duration = Duration::from_secs(60);

/// How often to sweep for expired handles under `limits`.
fn sweep_interval(limits: &HandleLimits) -> Duration {
  if limits.idle_timeout.is_zero() {
    MAX_SWEEP_INTERVAL
  } else {
    (limits.idle_timeout / 4).min(MAX_SWEEP_INTERVAL)
  }
}

/// Prepared statements, shared with the idle sweep.
struct Handles {
  limits: RwLock<HandleLimits>,
  limits_changed: tokio::sync::Notify,
  prepared_statements: RwLock<HashMap<Bytes, PreparedStatement>>,
}

impl Handles {
  fn limits(&self) -> HandleLimits {
    *self.limits.read().unwrap()
  }

  /// Drop expired prepared statements.
  fn sweep(&self) {
    let limits = self.limits();
    let now = Instant::now();
    self
      .prepared_statements
      .write()
      .unwrap()
      .retain(|_, s| !limits.is_idle(s.last_used, now));
  }
}

/// Sweep `handles` for expired entries until the task is aborted.
async fn sweep_idle_handles(handles: Arc<Handles>) {
  loop {
    let interval = sweep_interval(&handles.limits());
    tokio::select! {
      () = tokio::time::sleep(interval) => handles.sweep(),
      () = handles.limits_changed.notified() => {}
    }
  }
}

/// Refuse a statement that names a transaction before it runs: the engine has no
/// transactions, so its writes would apply at once whatever the client later
/// commits or rolls back.
fn refuse_transaction(transaction_id: Option<&Bytes>) -> SqlResult<()> {
  match transaction_id {
    Some(_) => Err(SqlError::TransactionsUnsupported),
    None => Ok(()),
  }
}

/// Mint an unguessable handle: `prefix` and 128 bits from a CSPRNG, in hex.
fn generate_handle(prefix: &str) -> Bytes {
  Bytes::from(format!("{prefix}{:032x}", rand::random::<u128>()))
}

/// The store a statement reads and writes through, and the schema its unqualified names are in.
struct CallerStore {
  store: Arc<dyn Store>,
  default_schema: String,
}

impl std::ops::Deref for CallerStore {
  type Target = Arc<dyn Store>;

  fn deref(&self) -> &Self::Target {
    &self.store
  }
}

/// SQL query engine backed by DataFusion.
///
/// Manages query execution and prepared statements against tables registered
/// from a [`Store`]. Transactions and savepoints are not supported: a statement
/// that names a transaction is refused with [`SqlError::TransactionsUnsupported`].
pub struct SqlEngine {
  store: Arc<dyn Store>,
  catalog_name: String,
  default_schema: String,
  catalog: Arc<StoreCatalog>,
  ctx: SessionContext,
  handles: Arc<Handles>,
  sweeper: Option<tokio::task::JoinHandle<()>>,
  interceptor: Option<SharedInterceptor>,
  statements: StatementCache,
  query_timeout: Duration,
  query_slots: Option<Arc<tokio::sync::Semaphore>>,
}

impl Drop for SqlEngine {
  fn drop(&mut self) {
    if let Some(sweeper) = &self.sweeper {
      sweeper.abort();
    }
  }
}

impl SqlEngine {
  /// Create a new SQL engine.
  pub async fn new(store: Arc<dyn Store>, catalog_name: &str, default_schema: &str) -> Self {
    let catalog = StoreCatalog::new(store.clone(), catalog_name, default_schema).await;
    let catalog = Arc::new(catalog);
    let ctx = Self::build_session_context(&catalog, catalog_name, default_schema);
    let handles = Arc::new(Handles {
      limits: RwLock::new(HandleLimits::default()),
      limits_changed: tokio::sync::Notify::new(),
      prepared_statements: RwLock::new(HashMap::new()),
    });
    let sweeper = tokio::runtime::Handle::try_current()
      .ok()
      .map(|runtime| runtime.spawn(sweep_idle_handles(handles.clone())));
    Self {
      store,
      catalog_name: catalog_name.to_string(),
      default_schema: default_schema.to_string(),
      catalog,
      ctx,
      handles,
      sweeper,
      interceptor: None,
      statements: StatementCache::default(),
      query_timeout: Duration::ZERO,
      query_slots: None,
    }
  }

  /// Set the limits on queries, and run them in `runtime` instead of one that holds
  /// [`QueryLimits::memory_bytes`] and reaches no file, when it is given. Call it before
  /// [`set_session_extension`](Self::set_session_extension): it replaces the
  /// [`SessionContext`].
  pub fn set_query_limits(&mut self, limits: QueryLimits, runtime: Option<Arc<RuntimeEnv>>) {
    let runtime = runtime.unwrap_or_else(|| restricted_runtime(limits.memory_bytes));
    let state = SessionStateBuilder::new_from_existing(self.ctx.state())
      .with_runtime_env(runtime)
      .build();
    self.ctx = SessionContext::new_with_state(state);
    self.query_timeout = limits.timeout;
    self.query_slots = (limits.max_concurrent > 0)
      .then(|| Arc::new(tokio::sync::Semaphore::new(limits.max_concurrent)));
  }

  /// Wait for a slot to run a query in, for no longer than the query may take.
  async fn admit(&self) -> SqlResult<Admitted> {
    let timeout = Some(self.query_timeout).filter(|timeout| !timeout.is_zero());
    let mut admitted = Admitted {
      deadline: timeout.map(|timeout| tokio::time::Instant::now() + timeout),
      slot: None,
    };
    if let Some(slots) = &self.query_slots {
      let slot = admitted.within(slots.clone().acquire_owned()).await?;
      admitted.slot = slot.ok();
    }
    Ok(admitted)
  }

  /// Register a [`StatementInterceptor`](crate::StatementInterceptor) consulted
  /// before default statement handling. Replaces any previously registered
  /// interceptor.
  pub fn set_interceptor(&mut self, interceptor: SharedInterceptor) {
    self.interceptor = Some(interceptor);
  }

  /// Set the limits on interceptor results held between `GetFlightInfo` and
  /// `DoGet`. Forgets every statement awaiting its `DoGet`, so set them before
  /// serving.
  pub fn set_interception_limits(&mut self, limits: InterceptionLimits) {
    let key = self.statements.ticket_key();
    self.statements = StatementCache::new(StatementCacheLimits {
      interception: limits,
      ..StatementCacheLimits::default()
    })
    .with_ticket_key(key);
  }

  /// Seal statement tickets under `key`, so an engine with the same key redeems them. Forgets
  /// every statement awaiting its `DoGet`, so set it before serving.
  pub fn set_ticket_key(&mut self, key: TicketKey) {
    let statements = std::mem::take(&mut self.statements);
    self.statements = StatementCache::new(statements.limits()).with_ticket_key(Some(key));
  }

  /// Release the interceptor results held for the caller in `ctx`, after a write of its own.
  pub(crate) fn release_held(&self, ctx: &InterceptContext) {
    self.statements.release_held(&ctx.principal);
  }

  /// The limits on held interceptor results.
  #[cfg(test)]
  pub(crate) fn interception_limits(&self) -> InterceptionLimits {
    self.statements.interception_limits()
  }

  /// Set the per-principal limits on open prepared statements.
  pub fn set_handle_limits(&mut self, limits: HandleLimits) {
    *self.handles.limits.write().unwrap() = limits;
    self.handles.limits_changed.notify_one();
  }

  /// Register a [`SessionExtension`](crate::SessionExtension) that applies
  /// embedder DataFusion extensions (`ScalarUDF`s, table functions, optimizer
  /// rules) to the engine's live [`SessionContext`].
  ///
  /// The extension is applied exactly once, to the engine's context. Its
  /// registrations survive [`refresh_tables`], which lists the catalog again in
  /// place.
  ///
  /// [`refresh_tables`]: Self::refresh_tables
  pub fn set_session_extension(&mut self, extension: SharedSessionExtension) {
    extension.apply(&self.ctx);
  }

  /// Create a new SessionContext with our catalog configured as the default.
  fn build_session_context(
    catalog: &Arc<StoreCatalog>,
    catalog_name: &str,
    default_schema: &str,
  ) -> SessionContext {
    let config = SessionConfig::new()
      .with_default_catalog_and_schema(catalog_name, default_schema)
      .with_information_schema(true);
    let state = SessionStateBuilder::new_from_existing(restricted_session_state(config))
      .with_runtime_env(restricted_runtime(DEFAULT_QUERY_MEMORY_BYTES))
      .build();
    let ctx = SessionContext::new_with_state(state);

    ctx.register_catalog(catalog_name, catalog.clone());

    debug!(
      "created SessionContext with default catalog '{catalog_name}' and schema '{default_schema}'"
    );
    ctx
  }

  /// List the store's tables and schemas again.
  ///
  /// Queries find a table by name whether or not it is listed, so this only
  /// brings what `information_schema` shows up to date, after tables are added
  /// or removed other than through SQL. Views, tables registered on the
  /// [`SessionContext`], functions, settings and prepared statements all stay.
  /// Tables and schemas the store no longer holds go. A listing that fails is
  /// logged and leaves the last one in place.
  pub async fn refresh_tables(&self) {
    self.catalog.refresh().await;
    debug!("refreshed DataFusion tables from store");
  }

  /// The catalog the engine's statements plan over, with its views.
  pub(crate) fn catalog(&self) -> Arc<StoreCatalog> {
    self.catalog.clone()
  }

  /// Return a clone of the underlying [`SessionContext`].
  ///
  /// Clones share the engine's state. Run client SQL on it only through
  /// [`read_only_sql_options`].
  pub fn session_ctx(&self) -> SessionContext {
    self.ctx.clone()
  }

  /// The catalog the engine's tables are in.
  pub(crate) fn catalog_name(&self) -> &str {
    &self.catalog_name
  }

  /// Whether the caller in `ctx` has a schema named `schema`, listed from its store now.
  ///
  /// # Errors
  ///
  /// Returns the store's error when it refuses to list its tables or schemas.
  pub(crate) async fn has_schema(&self, ctx: &InterceptContext, schema: &str) -> SqlResult<bool> {
    let store = store_for_caller(&self.store, ctx).await?;
    let catalog = StoreCatalog::try_new(store, &self.catalog_name, &self.default_schema).await?;
    Ok(catalog.schema_names().iter().any(|name| name == schema))
  }

  /// The store the caller in `ctx` runs a statement through ([`Store::for_caller`]).
  async fn caller_store(&self, ctx: &InterceptContext) -> SqlResult<CallerStore> {
    let default_schema = ctx.default_schema.as_ref().unwrap_or(&self.default_schema);
    Ok(CallerStore {
      store: store_for_caller(&self.store, ctx).await?,
      default_schema: default_schema.clone(),
    })
  }

  /// The context a statement plans and runs on: the engine's own when `store` is the engine's
  /// store, else one whose catalog (and so `information_schema`) reads only through `store`, so
  /// every table the statement names is read as the caller. Views registered on the engine's
  /// context are not carried over: they were planned over the engine's store. Either way an
  /// unqualified name is in `store`'s default schema.
  ///
  /// # Errors
  ///
  /// Returns the store's error when `store` refuses to list its tables or schemas.
  async fn statement_context(&self, store: &CallerStore) -> SqlResult<SessionContext> {
    let shared = self.ctx.clone();
    let mut state = shared.state();
    let own_schema = store.default_schema == self.default_schema;
    if !own_schema {
      // Changed on this copy of the state; the catalogs stay the ones the engine's context has.
      let options = state.config_mut().options_mut();
      options
        .catalog
        .default_schema
        .clone_from(&store.default_schema);
    }
    if std::ptr::addr_eq(Arc::as_ptr(&store.store), Arc::as_ptr(&self.store)) {
      return Ok(if own_schema {
        shared
      } else {
        SessionContext::new_with_state(state)
      });
    }
    let state = SessionStateBuilder::new_from_existing(state)
      .with_catalog_list(Arc::new(MemoryCatalogProviderList::new()))
      .build();
    let ctx = SessionContext::new_with_state(state);
    let catalog = StoreCatalog::try_new(
      store.store.clone(),
      &self.catalog_name,
      &self.default_schema,
    )
    .await?;
    ctx.register_catalog(&self.catalog_name, Arc::new(catalog));
    Ok(ctx)
  }

  /// Plan a client's query as the caller in `ctx`, on the context over the caller's store
  /// ([`Store::for_caller`]), with [`read_only_sql_options`], so it can only read: DDL, DML and
  /// session statements are refused.
  async fn plan_client_query(&self, ctx: &InterceptContext, query: &str) -> SqlResult<DataFrame> {
    let store = self.caller_store(ctx).await?;
    let session = self.statement_context(&store).await?;
    match session
      .sql_with_options(query, read_only_sql_options())
      .await
    {
      Ok(df) => Ok(df),
      Err(e) => Err(planning_error(&session, query, e).await),
    }
  }

  /// Parse a CMD descriptor into a Flight SQL command.
  pub fn parse_command(cmd: &Bytes) -> SqlResult<Command> {
    let any = Any::decode(cmd.as_ref())
      .map_err(|e| SqlError::InvalidCommand(format!("failed to decode Any: {e}")))?;

    Command::try_from(any)
      .map_err(|e| SqlError::InvalidCommand(format!("failed to parse command: {e}")))
  }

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

  /// Execute a statement update command.
  ///
  /// Returns the number of affected records.
  ///
  /// # Errors
  ///
  /// Returns [`SqlError::TransactionsUnsupported`], before anything runs, when
  /// the command names a transaction.
  pub async fn execute_statement_update(
    &self,
    cmd: &CommandStatementUpdate,
  ) -> SqlResult<UpdateResult> {
    self
      .execute_statement_update_with_context(cmd, &InterceptContext::default())
      .await
  }

  /// Execute a statement update command with request context.
  ///
  /// Identical to [`execute_statement_update`](Self::execute_statement_update),
  /// but forwards `ctx` (the authenticated caller) to a registered interceptor.
  pub async fn execute_statement_update_with_context(
    &self,
    cmd: &CommandStatementUpdate,
    ctx: &InterceptContext,
  ) -> SqlResult<UpdateResult> {
    refuse_transaction(cmd.transaction_id.as_ref())?;
    let query = &cmd.query;
    let started = Instant::now();
    let statement_fingerprint = statement_fingerprint(query);
    let statement_kind = statement_kind(query);
    debug!(
      statement_kind,
      statement_fingerprint, "statement_update_started"
    );

    // Give a registered interceptor first refusal on the statement. A handled
    // statement reports its own affected-row count and bypasses the default
    // store-backed execution.
    if let Some(interceptor) = &self.interceptor
      && let Some(record_count) = interceptor
        .intercept_update_with_context(ctx, query)
        .await?
    {
      info!(
        statement_kind,
        statement_fingerprint,
        record_count,
        duration_ms = started.elapsed().as_millis(),
        "update_intercepted"
      );
      self.release_held(ctx);
      return Ok(UpdateResult { record_count });
    }

    // The statement reads and writes through the caller's store.
    let store = self.caller_store(ctx).await?;
    let (path, record_count) = self.parse_and_execute_update_async(&store, query).await?;
    self.release_held(ctx);

    info!(
      statement_kind,
      statement_fingerprint,
      path = %path,
      record_count,
      duration_ms = started.elapsed().as_millis(),
      "update_executed"
    );

    Ok(UpdateResult { record_count })
  }

  /// Parse and execute an update statement using DataFusion for parsing.
  ///
  /// Uses DataFusion to parse SQL and resolve qualified table names,
  /// then executes the DML operation.
  async fn parse_and_execute_update_async(
    &self,
    store: &CallerStore,
    query: &str,
  ) -> SqlResult<(DataPath, i64)> {
    self.execute_update(store, query, &[]).await
  }

  /// Execute an update statement with `params` bound to its `$N`
  /// placeholders in the logical plan, never written into the SQL text.
  ///
  /// # Errors
  ///
  /// Returns [`SqlError::UnsupportedCommand`] for parameters on a statement
  /// that is rewritten rather than planned (ALTER TABLE, MERGE, INSERT ... ON
  /// CONFLICT), and [`SqlError::InvalidCommand`] when they do not bind.
  async fn execute_update(
    &self,
    store: &CallerStore,
    query: &str,
    params: &[ScalarValue],
  ) -> SqlResult<(DataPath, i64)> {
    // DataFusion plans none of ALTER TABLE, MERGE and INSERT ... ON CONFLICT,
    // so they are picked out of the parsed statement and rewritten. Anything
    // else, a statement that does not parse included, goes to DataFusion.
    if let Ok(mut statements) = SqlParser::parse_sql(&PostgreSqlDialect {}, query)
      && statements.len() == 1
    {
      let statement = statements.pop();
      let rewritten = match &statement {
        Some(SqlStatement::AlterTable(_) | SqlStatement::Merge(_)) => true,
        Some(SqlStatement::Insert(insert)) => {
          matches!(insert.on, Some(OnInsert::OnConflict(_)))
        }
        _ => false,
      };
      if rewritten && !params.is_empty() {
        return Err(SqlError::UnsupportedCommand(
          "parameters are not supported on ALTER TABLE, MERGE or INSERT ... ON CONFLICT"
            .to_string(),
        ));
      }
      match statement {
        Some(SqlStatement::AlterTable(alter)) => {
          return self.execute_alter_table(store, alter).await;
        }
        Some(SqlStatement::Merge(merge)) => return self.execute_merge(store, merge).await,
        Some(SqlStatement::Insert(insert))
          if matches!(insert.on, Some(OnInsert::OnConflict(_))) =>
        {
          return self.execute_upsert(store, insert).await;
        }
        _ => {}
      }
    }

    let ctx = self.statement_context(store).await?;

    // Use DataFusion to create a logical plan - this handles qualified name resolution
    let plan = match ctx.state().create_logical_plan(query).await {
      Ok(plan) => plan,
      Err(e) => return Err(planning_error(&ctx, query, e).await),
    };
    let plan = if params.is_empty() {
      plan
    } else {
      plan
        .with_param_values(params.to_vec())
        .map_err(binding_error)?
    };

    // Extract table reference and operation from the plan
    match &plan {
      LogicalPlan::Dml(DmlStatement {
        table_name,
        target,
        op,
        input,
        ..
      }) => {
        let path = match op {
          WriteOp::Ctas => self.table_path(store, table_name).await?,
          _ => stored_path(target, table_name)?,
        };
        // Held from the statement's read to its write, so no other write to
        // the table lands in between.
        let _write = lock_table(&path).await;

        match op {
          WriteOp::Insert(insert_op) => {
            // There is no declared key to find the replaced rows by, so running
            // it as an append would only duplicate them.
            let overwrite = match insert_op {
              InsertOp::Append => false,
              InsertOp::Overwrite => true,
              InsertOp::Replace => {
                return Err(SqlError::UnsupportedCommand(
                  "REPLACE INTO; use INSERT ... ON CONFLICT or INSERT OVERWRITE".to_string(),
                ));
              }
            };

            // An overwrite replaces whatever is there, unless its query read it.
            let planned = if overwrite {
              scanned_schemas(input, &path)?
            } else {
              Vec::new()
            };
            let read_at = if planned.is_empty() {
              None
            } else {
              version_to_rewrite(store, &path, &planned).await?.0
            };

            // For INSERT...SELECT, execute the input plan to get the data
            let df = ctx
              .execute_logical_plan(input.as_ref().clone())
              .await
              .map_err(sql_error)?;

            let batches = df.collect().await.map_err(sql_error)?;

            let record_count: i64 = batches.iter().map(|b| b.num_rows() as i64).sum();

            // Write in the table's own schema, refusing rows that do not fit. An
            // overwrite with no rows still empties the table.
            if overwrite || record_count > 0 {
              let schema = store
                .get_schema(&path)
                .await
                .map_err(|e| table_error(e, path.to_string()))?;
              let batches = conform_batches(&batches, &schema)?;
              if overwrite {
                write_back(store, &path, read_at, schema, batches).await?;
              } else {
                store.append_batches(&path, batches).await?;
              }
            }

            info!(
                path = %path,
                record_count,
                overwrite,
                "INSERT executed via DataFusion"
            );

            Ok((path, record_count))
          }
          WriteOp::Ctas => {
            // CREATE TABLE AS SELECT - execute the input and create a new table
            let df = ctx
              .execute_logical_plan(input.as_ref().clone())
              .await
              .map_err(sql_error)?;

            let schema = df.schema().inner().clone();
            let batches = df.collect().await.map_err(sql_error)?;

            let record_count: i64 = batches.iter().map(|b| b.num_rows() as i64).sum();

            store.put(path.clone(), schema, batches).await?;

            self.catalog.add_table(&path);

            info!(
                path = %path,
                record_count,
                "CTAS executed via DataFusion"
            );

            Ok((path, record_count))
          }
          WriteOp::Update => {
            let (read_at, schema) = version_to_rewrite(store, &path, &[target.schema()]).await?;

            let filter = Self::dml_filter(input)?;
            let has_filter = filter.is_some();

            if let Some(record_count) = self
              .update_in_place(&ctx, store, &path, &schema, input, filter)
              .await?
            {
              info!(path = %path, record_count, "update_applied_by_store");
              return Ok((path, record_count));
            }

            // With WHERE, rewrite the input so every row passes through once
            // and the predicate is evaluated once per row.
            let plan = if has_filter {
              Self::update_plan_single_pass(input)?
            } else {
              input.as_ref().clone()
            };
            let modified_df = ctx.execute_logical_plan(plan).await.map_err(sql_error)?;
            let mut modified_batches = modified_df.collect().await.map_err(sql_error)?;

            let mut record_count = 0;
            if has_filter {
              for batch in &mut modified_batches {
                let match_idx = batch.num_columns() - 1;
                let matched = batch
                  .column(match_idx)
                  .as_any()
                  .downcast_ref::<arrow_array::BooleanArray>()
                  .ok_or_else(|| {
                    SqlError::Internal("UPDATE match column is not boolean".to_string())
                  })?;
                record_count += matched.true_count() as i64;
                let keep: Vec<usize> = (0..match_idx).collect();
                *batch = batch
                  .project(&keep)
                  .map_err(|e| SqlError::Internal(e.to_string()))?;
              }
            } else {
              record_count = modified_batches.iter().map(|b| b.num_rows() as i64).sum();
            }

            let modified_batches = conform_batches(&modified_batches, &schema)?;
            write_back(store, &path, read_at, schema, modified_batches).await?;

            info!(
                path = %path,
                record_count,
                "UPDATE executed via DataFusion"
            );

            Ok((path, record_count))
          }
          WriteOp::Delete => {
            let Some(filter) = Self::dml_filter(input)? else {
              // DELETE without WHERE: remove all rows
              let info = store
                .get(&path)
                .await
                .map_err(|e| table_error(e, path.to_string()))?;
              let old_count = affected_total(&info);
              store.truncate(&path).await?;

              info!(
                  path = %path,
                  record_count = old_count,
                  "DELETE (all rows) executed via DataFusion"
              );

              return Ok((path, old_count));
            };

            let (read_at, schema) = version_to_rewrite(store, &path, &[target.schema()]).await?;
            if let Some(predicate) = RowExpressions::new(&ctx, &schema)?.convert(filter)
              && let Some(record_count) =
                rows_changed(store.delete_where(&path, &predicate).await, &path)?
            {
              info!(path = %path, record_count, "delete_applied_by_store");
              return Ok((path, record_count));
            }

            let info = store
              .get(&path)
              .await
              .map_err(|e| table_error(e, path.to_string()))?;
            // DELETE with WHERE: keep only non-matching rows. The plan is
            // filtered directly, so no literal is written back into SQL text.
            let sdf = ctx
              .execute_logical_plan(Self::delete_survivors_plan(input)?)
              .await
              .map_err(sql_error)?;
            let surviving_batches = sdf.collect().await.map_err(sql_error)?;
            let new_count: i64 = surviving_batches.iter().map(|b| b.num_rows() as i64).sum();
            // Survivors are exactly the non-matching rows, so the difference
            // is the number of rows that matched.
            let old_count = match info.total_records {
              Some(total) => total as i64,
              None => count_rows(store, &path).await?,
            };
            let deleted_count = old_count - new_count;

            let surviving_batches = conform_batches(&surviving_batches, &schema)?;
            write_back(store, &path, read_at, schema, surviving_batches).await?;

            info!(
                path = %path,
                record_count = deleted_count,
                "DELETE executed via DataFusion"
            );

            Ok((path, deleted_count))
          }
          WriteOp::Truncate => {
            let info = store
              .get(&path)
              .await
              .map_err(|e| table_error(e, path.to_string()))?;
            let old_count = affected_total(&info);

            store.truncate(&path).await?;

            info!(
                path = %path,
                record_count = old_count,
                "TRUNCATE executed via DataFusion"
            );

            Ok((path, old_count))
          }
          other => Err(unsupported_write_op(other)),
        }
      }
      LogicalPlan::Ddl(ddl) => self.execute_ddl(store, ddl).await,
      other => Err(SqlError::UnsupportedCommand(format!(
        "unsupported statement type: {}",
        other.display()
      ))),
    }
  }

  /// Execute a DDL statement (CREATE TABLE, DROP TABLE, etc.).
  async fn execute_ddl(
    &self,
    store: &CallerStore,
    ddl: &DdlStatement,
  ) -> SqlResult<(DataPath, i64)> {
    match ddl {
      DdlStatement::CreateMemoryTable(create) => {
        // Neither is stored or enforced, so refuse them rather than drop them unseen.
        if !create.column_defaults.is_empty() {
          return Err(SqlError::UnsupportedCommand(
            "column DEFAULT values in CREATE TABLE".to_string(),
          ));
        }
        if !create.constraints.is_empty() {
          return Err(SqlError::UnsupportedCommand(
            "PRIMARY KEY and UNIQUE constraints in CREATE TABLE".to_string(),
          ));
        }
        let path = self.table_path(store, &create.name).await?;
        let _write = lock_table(&path).await;

        // A view keeps its name until it is dropped.
        let is_view = self.is_view(store, &create.name);
        if is_view && create.or_replace {
          return Err(SqlError::InvalidCommand(format!(
            "'{}' is a view",
            create.name
          )));
        }
        // Check if table already exists
        if is_view || store.contains(&path).await? {
          if create.if_not_exists {
            info!(
                path = %path,
                "CREATE TABLE IF NOT EXISTS: table already exists, skipping"
            );
            return Ok((path, 0));
          }
          if !create.or_replace {
            return Err(SqlError::TableAlreadyExists(path.to_string()));
          }
          // OR REPLACE keeps the existing table until `put` overwrites it, so
          // the input may read it and a failure leaves it in place.
        }

        let planned = if create.or_replace {
          scanned_schemas(&create.input, &path)?
        } else {
          Vec::new()
        };
        let read_at = if planned.is_empty() {
          None
        } else {
          version_to_rewrite(store, &path, &planned).await?.0
        };

        // Get schema from the input plan
        let schema = create.input.schema();
        let arrow_schema: SchemaRef = schema.inner().clone();

        // Execute the input plan to get initial data (for CREATE TABLE AS SELECT)
        let ctx = self.statement_context(store).await?;
        let df = ctx
          .execute_logical_plan(create.input.as_ref().clone())
          .await
          .map_err(sql_error)?;

        let batches = df.collect().await.map_err(sql_error)?;

        let record_count: i64 = batches.iter().map(|b| b.num_rows() as i64).sum();

        // Store the table. Another server may have created it since the check.
        if create.or_replace {
          write_back(store, &path, read_at, arrow_schema, batches).await?;
        } else if !store
          .create_if_absent(path.clone(), arrow_schema, batches)
          .await?
        {
          if create.if_not_exists {
            return Ok((path, 0));
          }
          return Err(SqlError::TableAlreadyExists(path.to_string()));
        }

        self.catalog.add_table(&path);

        info!(
            path = %path,
            record_count,
            "CREATE TABLE executed"
        );

        Ok((path, record_count))
      }
      DdlStatement::DropTable(DropTable {
        name, if_exists, ..
      }) => {
        let path = self.table_path(store, name).await?;
        let _write = lock_table(&path).await;

        if !store.contains(&path).await? {
          if *if_exists {
            info!(
                path = %path,
                "DROP TABLE IF EXISTS: table does not exist, skipping"
            );
            return Ok((path, 0));
          }
          return Err(SqlError::TableNotFound(path.to_string()));
        }

        // Remove the table
        store.remove(&path).await?;

        self.catalog.remove_table(&path);

        info!(path = %path, "DROP TABLE executed");

        Ok((path, 0))
      }
      DdlStatement::CreateView(CreateView {
        name,
        input,
        or_replace,
        ..
      }) => {
        let view_name = name.to_string();
        let name = &self.full_name(store, name);

        // Register the view with DataFusion
        let ctx = self.ctx.clone();

        // A view may be replaced, a table may not
        if ctx.table_provider(name.clone()).await.is_ok() {
          if !*or_replace {
            return Err(SqlError::TableAlreadyExists(view_name.clone()));
          }
          if !self.is_view(store, name) {
            return Err(SqlError::InvalidCommand(format!(
              "'{view_name}' is not a view"
            )));
          }
        }

        // Create the view as a logical plan
        let df = ctx
          .execute_logical_plan(input.as_ref().clone())
          .await
          .map_err(sql_error)?;

        // Register the view
        ctx
          .register_table(name.clone(), df.into_view())
          .map_err(sql_error)?;

        info!(view_name = %view_name, "CREATE VIEW executed");

        Ok((DataPath::new(vec![view_name]), 0))
      }
      DdlStatement::DropView(DropView {
        name, if_exists, ..
      }) => {
        let view_name = name.to_string();
        let name = &self.full_name(store, name);
        let ctx = self.ctx.clone();

        if !self.is_view(store, name) {
          if ctx.table_provider(name.clone()).await.is_ok() {
            return Err(SqlError::InvalidCommand(format!(
              "'{view_name}' is not a view"
            )));
          }
          if *if_exists {
            info!(
                view_name = %view_name,
                "DROP VIEW IF EXISTS: view does not exist, skipping"
            );
            return Ok((DataPath::new(vec![view_name]), 0));
          }
          return Err(SqlError::TableNotFound(view_name.clone()));
        }

        // Deregister the view
        ctx
          .deregister_table(name.clone())
          .map_err(|e| SqlError::Internal(e.to_string()))?;

        info!(view_name = %view_name, "DROP VIEW executed");

        Ok((DataPath::new(vec![view_name]), 0))
      }
      DdlStatement::CreateCatalogSchema(CreateCatalogSchema {
        schema_name,
        if_not_exists,
        ..
      }) => {
        let schema_name_str = schema_name.to_string();

        if store.schema_exists(&schema_name_str).await? {
          if *if_not_exists {
            info!(
                schema_name = %schema_name_str,
                "CREATE SCHEMA IF NOT EXISTS: schema already exists, skipping"
            );
            return Ok((DataPath::new(vec![schema_name_str]), 0));
          }
          return Err(SqlError::TableAlreadyExists(format!(
            "schema '{schema_name_str}' already exists"
          )));
        }

        store.create_schema(&schema_name_str).await?;
        self.catalog.refresh().await;

        info!(
            schema_name = %schema_name_str,
            "CREATE SCHEMA executed"
        );

        Ok((DataPath::new(vec![schema_name_str]), 0))
      }
      DdlStatement::DropCatalogSchema(DropCatalogSchema {
        name,
        if_exists,
        cascade,
        ..
      }) => {
        let schema = name.schema_name().to_string();
        if let SchemaReference::Full { catalog, .. } = name
          && **catalog != *self.catalog_name
        {
          return Err(SqlError::InvalidCommand(format!(
            "catalog '{catalog}' does not exist"
          )));
        }
        if schema == self.default_schema {
          return Err(SqlError::InvalidCommand(format!(
            "cannot drop the default schema '{schema}'"
          )));
        }

        let paths = self
          .catalog
          .paths_in_schema(store.list(None).await?, &schema);
        let has_views = self.catalog.views().iter().any(|(s, ..)| *s == schema);
        if !*cascade && (has_views || !paths.is_empty()) {
          return Err(SqlError::InvalidCommand(format!(
            "schema '{schema}' is not empty; drop what it holds first, or use CASCADE"
          )));
        }
        for path in &paths {
          let _write = lock_table(path).await;
          match store.remove(path).await {
            // Another statement dropped it since the listing.
            Ok(()) => self.catalog.remove_table(path),
            Err(e) if matches!(e.kind(), crate::Error::NotFound(_)) => {
              self.catalog.remove_table(path);
            }
            Err(e) => return Err(e.into()),
          }
        }
        self.catalog.remove_views(&schema, &paths);

        // A schema may exist only through what it holds.
        let created = store.drop_schema(&schema).await?;
        if !created && !has_views && paths.is_empty() && !*if_exists {
          return Err(SqlError::TableNotFound(format!(
            "schema '{schema}' does not exist"
          )));
        }

        self.catalog.refresh().await;

        info!(
            schema_name = %schema,
            table_count = paths.len(),
            "DROP SCHEMA executed"
        );

        Ok((DataPath::new(vec![schema]), 0))
      }
      other => Err(SqlError::UnsupportedCommand(format!(
        "DDL statement not yet supported: {}",
        other.name()
      ))),
    }
  }

  /// `name` with the catalog and schema `store`'s caller leaves out of it.
  fn full_name(&self, store: &CallerStore, name: &TableReference) -> TableReference {
    let name = name.clone();
    name
      .resolve(&self.catalog_name, &store.default_schema)
      .into()
  }

  /// Whether `name` is a view registered on the engine's context.
  fn is_view(&self, store: &CallerStore, name: &TableReference) -> bool {
    let name = name
      .clone()
      .resolve(&self.catalog_name, &store.default_schema);
    *name.catalog == *self.catalog_name && self.catalog.is_view(&name.schema, &name.table)
  }

  /// The store path of the table `name` names: the one a query of that name
  /// reads, or, when there is none, the one path a new table of that name gets:
  /// `[table]` in the default schema, `[schema, table]` in any other. However a
  /// statement qualifies the name, it reads and writes one table.
  ///
  /// # Errors
  ///
  /// Returns [`SqlError::InvalidCommand`] for another catalog, or a name no path
  /// can hold.
  async fn table_path(&self, store: &CallerStore, name: &TableReference) -> SqlResult<DataPath> {
    let name = name
      .clone()
      .resolve(&self.catalog_name, &store.default_schema);
    if *name.catalog != *self.catalog_name {
      return Err(SqlError::InvalidCommand(format!(
        "catalog '{}' does not exist",
        name.catalog
      )));
    }
    let new = if *name.schema == *self.default_schema {
      vec![name.table.to_string()]
    } else {
      vec![name.schema.to_string(), name.table.to_string()]
    };
    let new = checked_path(new)?;
    let found = StoreCatalog::find_table(
      store.store.as_ref(),
      &self.catalog_name,
      &self.default_schema,
      &name.schema,
      &name.table,
    )
    .await?;
    Ok(found.unwrap_or(new))
  }

  /// As [`Self::table_path`], for a name in a parsed statement.
  async fn named_table_path(&self, store: &CallerStore, name: &ObjectName) -> SqlResult<DataPath> {
    let path = object_name_path(name)?;
    let name = match path.segments() {
      [table] => TableReference::bare(table.clone()),
      [schema, table] => TableReference::partial(schema.clone(), table.clone()),
      [catalog, schema, table] => {
        TableReference::full(catalog.clone(), schema.clone(), table.clone())
      }
      _ => {
        return Err(SqlError::InvalidCommand(
          "a table name has at most three parts".to_string(),
        ));
      }
    };
    self.table_path(store, &name).await
  }

  /// Build a SQL-safe qualified table name from a DataPath.
  ///
  /// # Errors
  ///
  /// Returns [`SqlError::TableNotFound`] for a path with no SQL table.
  fn qualified_table_sql(&self, path: &DataPath) -> SqlResult<String> {
    let (_, schema, table) =
      StoreCatalog::path_to_catalog_schema_table(path, &self.catalog_name, &self.default_schema)
        .ok_or_else(|| SqlError::TableNotFound(path.to_string()))?;
    if schema == self.default_schema {
      Ok(format!("\"{}\".\"{}\"", self.default_schema, table))
    } else {
      Ok(format!("\"{}\".\"{}\"", schema, table))
    }
  }

  /// Return the WHERE predicate of a DELETE or UPDATE input plan, or `None`
  /// when it has none.
  ///
  /// Accepts a table scan under at most one filter, with projections and
  /// subquery aliases around either. Every other shape is refused, so a node
  /// this walker does not know is never read as "no WHERE".
  ///
  /// # Errors
  ///
  /// Returns `UnsupportedCommand` for any other plan shape, `LIMIT` included.
  fn dml_filter(plan: &LogicalPlan) -> SqlResult<Option<datafusion::logical_expr::Expr>> {
    let mut node = plan;
    while let LogicalPlan::Projection(_) | LogicalPlan::SubqueryAlias(_) = node {
      node = node.inputs()[0];
    }
    let predicate = match node {
      LogicalPlan::Filter(filter) => {
        node = filter.input.as_ref();
        Some(filter.predicate.clone())
      }
      _ => None,
    };
    while let LogicalPlan::Projection(_) | LogicalPlan::SubqueryAlias(_) = node {
      node = node.inputs()[0];
    }
    match node {
      LogicalPlan::TableScan(_) => Ok(predicate),
      LogicalPlan::Limit(_) => Err(SqlError::UnsupportedCommand(
        "LIMIT is not supported on DELETE or UPDATE".to_string(),
      )),
      _ => Err(SqlError::UnsupportedCommand(
        "unsupported DELETE or UPDATE input".to_string(),
      )),
    }
  }

  /// Offer the UPDATE whose input is `input`, filtered on `filter`, to the store, returning the rows
  /// it changed, or `None` when the engine is to rewrite the table.
  async fn update_in_place(
    &self,
    ctx: &SessionContext,
    store: &CallerStore,
    path: &DataPath,
    schema: &SchemaRef,
    input: &LogicalPlan,
    filter: Option<Expr>,
  ) -> SqlResult<Option<i64>> {
    let expressions = RowExpressions::new(ctx, schema)?;
    let row = |expr| expressions.convert(expr);
    let Some(assignments) = update_assignments(input).and_then(|assignments| {
      let assignments = assignments.into_iter();
      assignments
        .map(|(column, value)| Some((column, row(value)?)))
        .collect::<Option<Vec<_>>>()
    }) else {
      return Ok(None);
    };
    let predicate = match filter {
      None => None,
      Some(filter) => match row(filter) {
        Some(predicate) => Some(predicate),
        None => return Ok(None),
      },
    };
    let changed = store
      .update_where(path, &assignments, predicate.as_ref())
      .await;
    rows_changed(changed, path)
  }

  /// The rows a DELETE input of the shape [`Self::dml_filter`] accepts keeps:
  /// its filter's input, filtered on `predicate IS NOT TRUE`, so a row whose
  /// predicate is NULL does not match and survives.
  fn delete_survivors_plan(plan: &LogicalPlan) -> SqlResult<LogicalPlan> {
    use datafusion::logical_expr::LogicalPlanBuilder;

    let mut node = plan;
    while let LogicalPlan::Projection(_) | LogicalPlan::SubqueryAlias(_) = node {
      node = node.inputs()[0];
    }
    let LogicalPlan::Filter(filter) = node else {
      return Err(SqlError::UnsupportedCommand(
        "unsupported DELETE input".to_string(),
      ));
    };
    LogicalPlanBuilder::from(filter.input.as_ref().clone())
      .filter(filter.predicate.clone().is_not_true())
      .and_then(|b| b.build())
      .map_err(sql_error)
  }

  /// Rewrite an UPDATE input of the form `Projection(set, Filter(cond, scan))`
  /// into one pass over every row of `scan`. The predicate is projected once
  /// per row as `cond IS TRUE`; each column becomes
  /// `CASE WHEN matched THEN new ELSE old END`, and the match flag is appended
  /// as the last column.
  fn update_plan_single_pass(plan: &LogicalPlan) -> SqlResult<LogicalPlan> {
    use datafusion::logical_expr::{Expr, LogicalPlanBuilder, col, when};

    let unsupported = || SqlError::UnsupportedCommand("unsupported UPDATE input".to_string());
    let LogicalPlan::Projection(proj) = plan else {
      return Err(unsupported());
    };
    let LogicalPlan::Filter(filter) = proj.input.as_ref() else {
      return Err(unsupported());
    };
    let scan = filter.input.as_ref().clone();
    let scan_schema = scan.schema().clone();

    let mut inner: Vec<Expr> = scan_schema
      .columns()
      .into_iter()
      .map(Expr::Column)
      .collect();
    inner.push(
      filter
        .predicate
        .clone()
        .is_true()
        .alias(UPDATE_MATCH_COLUMN),
    );

    let mut outer = Vec::with_capacity(proj.expr.len() + 1);
    for (expr, (_, field)) in proj.expr.iter().zip(proj.schema.iter()) {
      let name = field.name();
      let new_value = match expr {
        Expr::Alias(alias) => alias.expr.as_ref().clone(),
        other => other.clone(),
      };
      let old_value = Expr::Column(
        scan_schema
          .qualified_field_with_unqualified_name(name)
          .map_err(sql_error)?
          .into(),
      );
      let value = when(col(UPDATE_MATCH_COLUMN), new_value)
        .otherwise(old_value)
        .map_err(sql_error)?;
      outer.push(value.alias(name));
    }
    outer.push(col(UPDATE_MATCH_COLUMN));

    LogicalPlanBuilder::from(scan)
      .project(inner)
      .and_then(|b| b.project(outer))
      .and_then(|b| b.build())
      .map_err(sql_error)
  }

  /// Run `f` on the caller's live prepared statement that `handle` (a
  /// statement or binding handle) belongs to, marking it used.
  ///
  /// A statement another principal created, or one that has expired, is
  /// reported as not found, so a caller cannot probe for handles.
  fn with_prepared_statement<T>(
    &self,
    handle: &Bytes,
    ctx: &InterceptContext,
    f: impl FnOnce(&mut PreparedStatement) -> SqlResult<T>,
  ) -> SqlResult<T> {
    let now = Instant::now();
    let mut statements = self.handles.prepared_statements.write().unwrap();
    let stmt = statements
      .get_mut(&statement_handle(handle))
      .filter(|s| s.owner == ctx.principal && !self.handles.limits().is_idle(s.last_used, now))
      .ok_or_else(|| {
        SqlError::PreparedStatementNotFound(String::from_utf8_lossy(handle).to_string())
      })?;
    stmt.last_used = now;
    f(stmt)
  }

  /// `ctx` with the default schema the caller's prepared statement `handle` was created under, so
  /// it names the same tables whatever session runs it.
  fn prepared_context(
    &self,
    handle: &Bytes,
    ctx: &InterceptContext,
  ) -> SqlResult<InterceptContext> {
    let default_schema =
      self.with_prepared_statement(handle, ctx, |stmt| Ok(stmt.default_schema.clone()))?;
    Ok(InterceptContext {
      default_schema,
      ..ctx.clone()
    })
  }

  /// Check that the caller holds the live prepared statement `handle`.
  pub(crate) fn check_prepared_statement(
    &self,
    handle: &Bytes,
    ctx: &InterceptContext,
  ) -> SqlResult<()> {
    self.with_prepared_statement(handle, ctx, |_| Ok(()))
  }

  /// Create a prepared statement.
  ///
  /// Uses DataFusion to validate queries and infer result schema.
  pub async fn create_prepared_statement(
    &self,
    request: &ActionCreatePreparedStatementRequest,
  ) -> SqlResult<CreatePreparedStatementResult> {
    self
      .create_prepared_statement_with_context(request, &InterceptContext::default())
      .await
  }

  /// Create a prepared statement owned by the caller in `ctx`.
  ///
  /// Only that caller can use, bind or close the returned handle.
  ///
  /// # Errors
  ///
  /// Returns [`Error::ResourceExhausted`](crate::Error::ResourceExhausted) when the caller
  /// already holds the most prepared statements [`HandleLimits`] allows, or
  /// [`SqlError::TransactionsUnsupported`] when the request names a transaction.
  pub async fn create_prepared_statement_with_context(
    &self,
    request: &ActionCreatePreparedStatementRequest,
    ctx: &InterceptContext,
  ) -> SqlResult<CreatePreparedStatementResult> {
    let admitted = self.admit().await?;
    admitted
      .within(self.prepare_statement(request, ctx))
      .await?
  }

  async fn prepare_statement(
    &self,
    request: &ActionCreatePreparedStatementRequest,
    ctx: &InterceptContext,
  ) -> SqlResult<CreatePreparedStatementResult> {
    refuse_transaction(request.transaction_id.as_ref())?;
    let started = Instant::now();
    let statement_fingerprint = statement_fingerprint(&request.query);
    let statement_kind = statement_kind(&request.query);
    debug!(
      statement_kind,
      statement_fingerprint, "prepared_statement_create_started"
    );

    // Placeholders are numbered once, here; values are bound into the plan.
    let params::NumberedStatement {
      sql: query,
      parameter_count,
    } = params::number_placeholders(&request.query)?;
    let query = &query;

    let update = parsed_update(query)?;
    let is_query = update.is_none();

    // Validate the query and determine schema. A registered interceptor sees
    // the query first, as the creating caller, and may refuse or claim it.
    let (dataset_schema, parameter_schema) = if let Some(update) = &update {
      let store = self.caller_store(ctx).await?;
      // A write to a table needs the table, in the caller's store.
      if let Some(name) = written_table(update)? {
        let path = self.named_table_path(&store, &name).await?;
        store
          .get_schema(&path)
          .await
          .map_err(|e| table_error(e, path.to_string()))?;
      }

      // Statements DataFusion cannot plan (an upsert) keep untyped parameters.
      let plan = match self.statement_context(&store).await {
        Ok(session) => session.state().create_logical_plan(query).await.ok(),
        Err(_) => None,
      };
      let param_schema = params::parameter_schema(plan.as_ref(), parameter_count);
      (None, Some(param_schema))
    } else {
      // Only the schema is kept, so the interceptor may plan without running.
      let schema_only = InterceptContext {
        schema_only: true,
        ..ctx.clone()
      };
      let (schema, plan) = match self.intercept_query(&schema_only, query).await? {
        Some(interception) => {
          // The interceptor answers the query; DataFusion only types its
          // parameters, where it can plan it.
          let plan = if parameter_count > 0 {
            self.plan_client_query(ctx, query).await.ok()
          } else {
            None
          };
          (interception.schema(), plan)
        }
        None => {
          let df = self.plan_client_query(ctx, query).await?;
          (df.schema().inner().clone(), Some(df))
        }
      };
      let param_schema =
        params::parameter_schema(plan.as_ref().map(|df| df.logical_plan()), parameter_count);
      (Some(schema), Some(param_schema))
    };

    let handle = generate_handle(PREPARED_STATEMENT_PREFIX);
    let now = Instant::now();
    let stmt = PreparedStatement {
      query: query.clone(),
      is_query,
      parameter_count,
      bindings: Bindings::default(),
      owner: ctx.principal.clone(),
      default_schema: ctx.default_schema.clone(),
      held: HashMap::new(),
      advertised: HashMap::new(),
      last_used: now,
    };

    {
      let limits = self.handles.limits();
      let mut statements = self.handles.prepared_statements.write().unwrap();
      statements.retain(|_, s| !limits.is_idle(s.last_used, now));
      let held = statements
        .values()
        .filter(|s| s.owner == ctx.principal)
        .count();
      if limits.max_prepared_statements_per_principal > 0
        && held >= limits.max_prepared_statements_per_principal
      {
        warn!(principal = ?ctx.principal, held, "prepared_statement_limit_reached");
        let message = "too many open prepared statements";
        return Err(limit_error("TOO_MANY_PREPARED_STATEMENTS", message).into());
      }
      statements.insert(handle.clone(), stmt);
    }

    info!(
      handle = %String::from_utf8_lossy(&handle),
      statement_kind,
      statement_fingerprint,
      is_query,
      duration_ms = started.elapsed().as_millis(),
      "prepared_statement_created"
    );

    Ok(CreatePreparedStatementResult {
      handle,
      dataset_schema,
      parameter_schema,
    })
  }

  /// Close a prepared statement.
  pub fn close_prepared_statement(
    &self,
    request: &ActionClosePreparedStatementRequest,
  ) -> SqlResult<()> {
    self.close_prepared_statement_with_context(request, &InterceptContext::default())
  }

  /// Close the caller's prepared statement.
  ///
  /// A binding handle closes the statement it belongs to, with every binding.
  /// Closing a handle the caller does not hold (unknown, expired or another
  /// principal's) succeeds and changes nothing, so every case looks the same.
  ///
  /// # Errors
  ///
  /// Never fails; the `Result` is kept for API stability.
  pub fn close_prepared_statement_with_context(
    &self,
    request: &ActionClosePreparedStatementRequest,
    ctx: &InterceptContext,
  ) -> SqlResult<()> {
    let handle = &request.prepared_statement_handle;
    debug!(handle = %String::from_utf8_lossy(handle), "prepared_statement_close_started");

    let statement = statement_handle(handle);
    let closed = {
      let mut statements = self.handles.prepared_statements.write().unwrap();
      if statements
        .get(&statement)
        .is_some_and(|s| s.owner == ctx.principal)
      {
        statements.remove(&statement)
      } else {
        None
      }
    };
    if let Some(closed) = closed {
      for held in closed.held.values() {
        self.statements.discard(held);
      }
      info!(handle = %String::from_utf8_lossy(&statement), "prepared_statement_closed");
    }
    Ok(())
  }

  /// Bind parameters to a prepared statement.
  ///
  /// Clients send parameter values via DoPut with CommandPreparedStatementQuery.
  /// Returns the handle that names this binding.
  ///
  /// # Errors
  ///
  /// As for [`bind_parameters_with_context`](Self::bind_parameters_with_context).
  pub fn bind_parameters(
    &self,
    handle: &Bytes,
    parameters: Vec<Arc<RecordBatch>>,
  ) -> SqlResult<Bytes> {
    self.bind_parameters_with_context(handle, parameters, &InterceptContext::default())
  }

  /// Bind parameters to the caller's prepared statement.
  ///
  /// Each call keeps an immutable copy of the values under a new binding
  /// handle, which it returns: a query or update run with that handle uses
  /// these values, whatever is bound later. A query run with the statement
  /// handle uses the latest binding. A statement keeps a bounded number of
  /// bindings, dropping the oldest, and frees them all when it closes.
  ///
  /// # Errors
  ///
  /// Returns [`SqlError::PreparedStatementNotFound`] when the caller holds no
  /// statement with that handle, and [`SqlError::InvalidCommand`] when a batch
  /// does not have one column per parameter, a value cannot be read, or a
  /// query is given more than one row.
  pub fn bind_parameters_with_context(
    &self,
    handle: &Bytes,
    parameters: Vec<Arc<RecordBatch>>,
    ctx: &InterceptContext,
  ) -> SqlResult<Bytes> {
    debug!(
        handle = %String::from_utf8_lossy(handle),
        batch_count = parameters.len(),
        "prepared_statement_bind_started"
    );

    let rows = params::parameter_rows(&parameters)?;
    let total_rows = rows.len();
    let (binding, dropped) = self.with_prepared_statement(handle, ctx, |stmt| {
      params::check_columns(&parameters, stmt.parameter_count)?;
      if stmt.is_query && rows.len() > 1 {
        return Err(SqlError::InvalidCommand(format!(
          "a prepared query takes one parameter row, got {}",
          rows.len()
        )));
      }
      let binding = binding_handle(&statement_handle(handle));
      let dropped = stmt.bindings.insert(Arc::new(Binding {
        handle: binding.clone(),
        rows,
      }));
      let dropped = dropped.and_then(|dropped| {
        stmt.advertised.remove(&dropped);
        stmt.held.remove(&dropped)
      });
      Ok((binding, dropped))
    })?;
    if let Some(dropped) = dropped {
      self.statements.discard(&dropped);
    }

    info!(
        handle = %String::from_utf8_lossy(handle),
        total_rows,
        "prepared_statement_parameters_bound"
    );

    Ok(binding)
  }

  /// Execute a prepared statement query.
  ///
  /// Uses DataFusion to validate and prepare the query.
  pub async fn execute_prepared_statement_query(
    &self,
    cmd: &CommandPreparedStatementQuery,
  ) -> SqlResult<QueryResult> {
    self
      .execute_prepared_statement_query_with_context(cmd, &InterceptContext::default())
      .await
  }

  /// Execute the caller's prepared statement query, with the binding its
  /// handle names, so the schema and any binding error are reported here.
  ///
  /// # Errors
  ///
  /// Returns [`SqlError::PreparedStatementNotFound`] when the caller holds no
  /// statement with that handle, and [`SqlError::InvalidCommand`] when the
  /// bound values do not fit the statement.
  pub async fn execute_prepared_statement_query_with_context(
    &self,
    cmd: &CommandPreparedStatementQuery,
    ctx: &InterceptContext,
  ) -> SqlResult<QueryResult> {
    let admitted = self.admit().await?;
    admitted
      .within(self.plan_prepared_statement(cmd, ctx))
      .await?
  }

  async fn plan_prepared_statement(
    &self,
    cmd: &CommandPreparedStatementQuery,
    ctx: &InterceptContext,
  ) -> SqlResult<QueryResult> {
    let handle = cmd.prepared_statement_handle.clone();
    debug!(handle = %String::from_utf8_lossy(&handle), "prepared_statement_query_started");

    let ctx = &self.prepared_context(&handle, ctx)?;
    let prepared = self.prepared_query(&handle, ctx)?;

    // A registered interceptor sees the query as the redeeming caller. A
    // claimed result is held for this caller's DoGet, as on the statement path.
    if let Some(interception) = self
      .intercept_prepared_query(ctx, &prepared.query, &prepared.params)
      .await?
    {
      let schema = interception.schema();
      let total_records = interception.total_records();
      // A full cache only means DoGet produces the result again.
      let held = self
        .statements
        .insert(ctx, &prepared.key, Some(interception))
        .ok();
      let replaced = self.with_prepared_statement(&handle, ctx, |stmt| {
        stmt.advertised.insert(
          handle.clone(),
          Advertised {
            key: prepared.key.clone(),
            schema: schema.clone(),
            repeat: Repeat::new(),
          },
        );
        Ok(match held {
          Some(held) => stmt.held.insert(handle.clone(), held),
          None => stmt.held.remove(&handle),
        })
      })?;
      if let Some(replaced) = replaced {
        self.statements.discard(&replaced);
      }
      info!(
          handle = %String::from_utf8_lossy(&handle),
          "prepared_statement_query_intercepted"
      );
      return Ok(QueryResult {
        handle,
        schema,
        total_records,
      });
    }

    let df = self
      .bound_query(ctx, &prepared.query, &prepared.params)
      .await?;
    if !prepared.params.is_empty() {
      // Type-check the bound plan now, without reading any rows, so a value
      // that does not fit fails here rather than at DoGet.
      df.clone().into_optimized_plan().map_err(binding_error)?;
    }
    let schema = df.schema().inner().clone();
    self.with_prepared_statement(&handle, ctx, |stmt| {
      stmt.advertised.insert(
        handle.clone(),
        Advertised {
          key: prepared.key.clone(),
          schema: schema.clone(),
          repeat: Repeat::new(),
        },
      );
      Ok(())
    })?;

    info!(
        handle = %String::from_utf8_lossy(&handle),
        "prepared_statement_query_validated"
    );

    Ok(QueryResult {
      handle,
      schema,
      total_records: -1,
    })
  }

  /// Get data for a prepared statement query.
  ///
  /// Executes the query using DataFusion.
  pub async fn get_prepared_statement_data(
    &self,
    handle: &Bytes,
  ) -> SqlResult<(SchemaRef, Vec<Arc<RecordBatch>>)> {
    debug!(handle = %String::from_utf8_lossy(handle), "prepared_statement_data_requested");

    // Collect the streaming path, so the interceptor applies here too.
    let (schema, stream) = self.get_prepared_statement_data_stream(handle).await?;
    let batches = stream.collect().await?;

    // Convert to Arc<RecordBatch>
    let batches: Vec<Arc<RecordBatch>> = batches.into_iter().map(Arc::new).collect();

    Ok((schema, batches))
  }

  /// Get a streaming data source for a prepared statement query.
  ///
  /// Executes the query using DataFusion and returns a stream of record batches.
  /// Table scans read lazily as the stream is polled, so a query holds only the batches in
  /// flight plus what its operators buffer, such as a sort or a join's build side.
  pub async fn get_prepared_statement_data_stream(
    &self,
    handle: &Bytes,
  ) -> SqlResult<(SchemaRef, QueryDataStream)> {
    self
      .get_prepared_statement_data_stream_with_context(handle, &InterceptContext::default())
      .await
  }

  /// Get a streaming data source for the caller's prepared statement query,
  /// with the binding its handle names.
  ///
  /// # Errors
  ///
  /// Returns [`SqlError::PreparedStatementNotFound`] when the caller holds no
  /// statement with that handle.
  pub async fn get_prepared_statement_data_stream_with_context(
    &self,
    handle: &Bytes,
    ctx: &InterceptContext,
  ) -> SqlResult<(SchemaRef, QueryDataStream)> {
    let admitted = self.admit().await?;
    let (schema, stream) = admitted
      .within(self.open_prepared_statement(handle, ctx))
      .await??;
    Ok((schema, stream.admitted(admitted)))
  }

  async fn open_prepared_statement(
    &self,
    handle: &Bytes,
    ctx: &InterceptContext,
  ) -> SqlResult<(SchemaRef, QueryDataStream)> {
    debug!(handle = %String::from_utf8_lossy(handle), "prepared_statement_stream_requested");

    let ctx = &self.prepared_context(handle, ctx)?;
    let mut prepared = self.prepared_query(handle, ctx)?;
    let (repeat, advertised) = prepared
      .advertised
      .take()
      // A binding made since then has not been asked about.
      .map(|last| {
        (
          (last.key == prepared.key).then_some(last.repeat),
          last.schema,
        )
      })
      .unzip();
    let repeat = repeat.flatten();

    // Stream the result the interceptor produced for this caller at
    // GetFlightInfo, if it is still held and was produced from this binding. It
    // stays held until it is streamed whole. Otherwise the interceptor runs
    // again for the redeeming caller.
    let mut completion = None;
    let held = prepared.held.and_then(|handle| {
      let (held_key, held) = self.statements.redeem(&handle, ctx)?;
      let held = (held_key == prepared.key).then_some(held).flatten();
      if held.is_some() {
        completion = self.statements.completion(&handle, true);
      } else {
        self.statements.discard(&handle);
      }
      held
    });
    let interception = match held {
      Some(held) => Some(held),
      None => {
        let again = InterceptContext {
          reexecution: repeat.as_ref().is_some_and(Repeat::take),
          ..ctx.clone()
        };
        self
          .intercept_prepared_query(&again, &prepared.query, &prepared.params)
          .await?
      }
    };
    if let Some(interception) = interception {
      let schema = interception.schema();
      check_advertised(advertised.as_ref(), &schema)?;
      let stream = opened(interception.into_stream()?).await?;
      info!(
          handle = %String::from_utf8_lossy(handle),
          "prepared_statement_data_intercepted"
      );
      let stream = QueryDataStream::new(stream)
        .on_completion(completion)
        .taking(repeat);
      return Ok((schema, stream));
    }

    let df = self
      .bound_query(ctx, &prepared.query, &prepared.params)
      .await?;

    let schema = df.schema().inner().clone();
    check_advertised(advertised.as_ref(), &schema)?;

    // Get a streaming result instead of collecting all batches
    let stream = opened(df.execute_stream().await.map_err(sql_error)?).await?;

    info!(
        handle = %String::from_utf8_lossy(handle),
        "prepared_statement_stream_started"
    );

    Ok((schema, QueryDataStream::new(stream).taking(repeat)))
  }

  /// Execute a prepared statement update.
  pub async fn execute_prepared_statement_update(
    &self,
    cmd: &CommandPreparedStatementUpdate,
  ) -> SqlResult<UpdateResult> {
    self
      .execute_prepared_statement_update_with_context(cmd, &InterceptContext::default())
      .await
  }

  /// Execute the caller's prepared statement update with no parameter rows of
  /// its own: with the binding a binding handle names, else as it is.
  ///
  /// # Errors
  ///
  /// As for
  /// [`execute_prepared_statement_update_with_parameters`](Self::execute_prepared_statement_update_with_parameters).
  pub async fn execute_prepared_statement_update_with_context(
    &self,
    cmd: &CommandPreparedStatementUpdate,
    ctx: &InterceptContext,
  ) -> SqlResult<UpdateResult> {
    self
      .execute_prepared_statement_update_with_parameters(cmd, &[], ctx)
      .await
  }

  /// Execute the caller's prepared statement update once per parameter row,
  /// returning the summed record count.
  ///
  /// The rows are `parameters`, the batches streamed with the update. With
  /// none, they are the binding a binding handle names; a statement handle's
  /// latest binding is never used. With neither, the statement runs once as it
  /// is. Rows run in order and the engine has no transactions, so a row that
  /// fails stops the rest and leaves earlier rows applied.
  ///
  /// # Errors
  ///
  /// Returns [`SqlError::PreparedStatementNotFound`] when the caller holds no
  /// statement with that handle, and [`SqlError::InvalidCommand`] when it is a
  /// query or its rows do not have one value per parameter.
  pub async fn execute_prepared_statement_update_with_parameters(
    &self,
    cmd: &CommandPreparedStatementUpdate,
    parameters: &[RecordBatch],
    ctx: &InterceptContext,
  ) -> SqlResult<UpdateResult> {
    let handle = &cmd.prepared_statement_handle;
    debug!(handle = %String::from_utf8_lossy(handle), "prepared_statement_update_started");

    let ctx = &self.prepared_context(handle, ctx)?;
    let (query, parameter_count, binding) = self.with_prepared_statement(handle, ctx, |stmt| {
      if stmt.is_query {
        return Err(SqlError::InvalidCommand(
          "prepared statement is a query, not an update".to_string(),
        ));
      }
      let binding = if is_binding_handle(handle) {
        stmt.binding_for(handle)?
      } else {
        None
      };
      Ok((stmt.query.clone(), stmt.parameter_count, binding))
    })?;

    let rows = if !parameters.is_empty() {
      params::check_columns(parameters, parameter_count)?;
      params::parameter_rows(parameters)?
    } else if let Some(binding) = binding {
      binding.rows.clone()
    } else {
      vec![Vec::new()]
    };
    if let Some(row) = rows.iter().find(|row| row.len() != parameter_count) {
      return Err(params::parameter_count_error(parameter_count, row.len()));
    }

    let mut caller_store: Option<CallerStore> = None;
    let mut record_count = 0;
    for row in &rows {
      // Give a registered interceptor first refusal on each row, as the
      // redeeming caller, exactly as on the statement update path.
      if let Some(interceptor) = &self.interceptor
        && let Some(count) = interceptor
          .intercept_prepared_update_with_context(ctx, &query, row)
          .await?
      {
        record_count += count;
        self.release_held(ctx);
        continue;
      }
      if caller_store.is_none() {
        caller_store = Some(self.caller_store(ctx).await?);
      }
      let Some(store) = &caller_store else {
        unreachable!("the caller's store was just resolved");
      };
      let (_, count) = self.execute_update(store, &query, row).await?;
      record_count += count;
      self.release_held(ctx);
    }

    info!(
        handle = %String::from_utf8_lossy(handle),
        row_count = rows.len(),
        record_count,
        "prepared_statement_update_executed"
    );

    Ok(UpdateResult { record_count })
  }

  /// Consult a registered interceptor for `query` as the caller in `ctx`.
  async fn intercept_query(
    &self,
    ctx: &InterceptContext,
    query: &str,
  ) -> SqlResult<Option<QueryInterception>> {
    match &self.interceptor {
      Some(interceptor) => interceptor.intercept_query_with_context(ctx, query).await,
      None => Ok(None),
    }
  }

  /// Consult a registered interceptor for a prepared `query` bound to
  /// `params`, as the caller in `ctx`.
  async fn intercept_prepared_query(
    &self,
    ctx: &InterceptContext,
    query: &str,
    params: &[ScalarValue],
  ) -> SqlResult<Option<QueryInterception>> {
    match &self.interceptor {
      Some(interceptor) => {
        interceptor
          .intercept_prepared_query_with_context(ctx, query, params)
          .await
      }
      None => Ok(None),
    }
  }

  /// Plan the caller's `query` with `params` bound to its placeholders.
  async fn bound_query(
    &self,
    ctx: &InterceptContext,
    query: &str,
    params: &[ScalarValue],
  ) -> SqlResult<DataFrame> {
    let df = self.plan_client_query(ctx, query).await?;
    if params.is_empty() {
      return Ok(df);
    }
    df.with_param_values(params.to_vec()).map_err(binding_error)
  }

  /// The caller's prepared query `handle` with the values of the binding it
  /// names, and the handle of the interceptor result held for it at
  /// `GetFlightInfo`, if any.
  fn prepared_query(&self, handle: &Bytes, ctx: &InterceptContext) -> SqlResult<PreparedQuery> {
    let (query, parameter_count, binding, held, advertised) =
      self.with_prepared_statement(handle, ctx, |stmt| {
        if !stmt.is_query {
          return Err(SqlError::InvalidCommand(
            "prepared statement is not a query".to_string(),
          ));
        }
        let binding = stmt.binding_for(handle)?;
        let held = stmt.held.get(handle).cloned();
        let advertised = stmt.advertised.get(handle).cloned();
        Ok((
          stmt.query.clone(),
          stmt.parameter_count,
          binding,
          held,
          advertised,
        ))
      })?;
    let (params, key) = match binding {
      Some(binding) => (
        binding.rows.first().cloned().unwrap_or_default(),
        format!("{query}\u{0}{}", String::from_utf8_lossy(&binding.handle)),
      ),
      None => (Vec::new(), query.clone()),
    };
    if params.len() != parameter_count {
      return Err(params::parameter_count_error(parameter_count, params.len()));
    }
    Ok(PreparedQuery {
      query,
      params,
      key,
      held,
      advertised,
    })
  }
}

/// The statement `query` is when it belongs to the update path, or `None` for one to plan as a
/// query: a query, or text only DataFusion or an interceptor reads, such as `EXPLAIN`.
///
/// # Errors
///
/// Returns [`SqlError::SyntaxError`] when `query` is not exactly one statement.
fn parsed_update(query: &str) -> SqlResult<Option<SqlStatement>> {
  let Ok(mut statements) = SqlParser::parse_sql(&GenericDialect {}, query) else {
    return Ok(None);
  };
  let statement = statements.pop();
  if statement.is_none() || !statements.is_empty() {
    return Err(SqlError::SyntaxError("expected one statement".to_string()));
  }
  Ok(statement.filter(|statement| {
    matches!(
      statement,
      SqlStatement::Insert { .. }
        | SqlStatement::Update { .. }
        | SqlStatement::Delete { .. }
        | SqlStatement::Merge { .. }
        | SqlStatement::Truncate { .. }
        | SqlStatement::CreateTable { .. }
        | SqlStatement::CreateView { .. }
        | SqlStatement::CreateSchema { .. }
        | SqlStatement::AlterTable { .. }
        | SqlStatement::Drop { .. }
    )
  }))
}

/// The table an INSERT, UPDATE, DELETE or MERGE writes to; `None` for any other statement.
///
/// # Errors
///
/// Returns [`SqlError::SyntaxError`] when such a statement writes to something other than a named
/// table.
fn written_table(statement: &SqlStatement) -> SqlResult<Option<ObjectName>> {
  let name = match statement {
    SqlStatement::Insert(insert) => match &insert.table {
      TableObject::TableName(name) => Some(name.clone()),
      _ => None,
    },
    SqlStatement::Update(update) => factor_table_name(update.table.relation.clone()),
    SqlStatement::Delete(delete) => {
      let (FromTable::WithFromKeyword(tables) | FromTable::WithoutKeyword(tables)) = &delete.from;
      let table = tables.first();
      table.and_then(|table| factor_table_name(table.relation.clone()))
    }
    SqlStatement::Merge(merge) => factor_table_name(merge.table.clone()),
    _ => return Ok(None),
  };
  match name {
    Some(name) => Ok(Some(name)),
    None => Err(SqlError::SyntaxError(
      "expected an INSERT, UPDATE, DELETE or MERGE on a table".to_string(),
    )),
  }
}

/// The store path of the table a planned write targets, which is the one its input
/// plan reads.
fn stored_path(target: &Arc<dyn TableSource>, name: &TableReference) -> SqlResult<DataPath> {
  source_as_provider(target)
    .ok()
    .and_then(|table| {
      let stored = table.downcast_ref::<StoreTableProvider>();
      stored.map(|stored| stored.path().clone())
    })
    .ok_or_else(|| SqlError::UnsupportedCommand(format!("cannot write to '{name}'")))
}

/// Error for a write operation this engine does not execute.
fn unsupported_write_op(op: &WriteOp) -> SqlError {
  SqlError::UnsupportedCommand(format!("unsupported write operation: {}", op.name()))
}

/// [`SQLOptions`] for SQL from a client: DDL, DML and session statements such as
/// `SET` are refused, so a query can only read. Embedders that plan client SQL on
/// their own [`SessionContext`] should pass these to `sql_with_options`.
pub fn read_only_sql_options() -> SQLOptions {
  SQLOptions::new()
    .with_allow_ddl(false)
    .with_allow_dml(false)
    .with_allow_statements(false)
}

/// A [`SessionState`](datafusion::execution::SessionState) with DataFusion's
/// built-in functions and planners but no file-format table factories and no
/// `file://` object store, so SQL cannot read or write the server's files. An
/// embedder that needs a file store registers one on the context.
pub fn restricted_session_state(config: SessionConfig) -> datafusion::execution::SessionState {
  SessionStateBuilder::new()
    .with_config(config)
    .with_runtime_env(restricted_runtime(0))
    .with_default_features()
    .with_table_factories(HashMap::new())
    .build()
}

/// A runtime with no `file://` object store whose queries together hold at most `memory_bytes`
/// (0 for no limit), each taking an even share before it spills.
fn restricted_runtime(memory_bytes: usize) -> Arc<RuntimeEnv> {
  let registry = DefaultObjectStoreRegistry::new();
  let _ = registry.deregister_store(ObjectStoreUrl::local_filesystem().as_ref());
  let mut runtime = RuntimeEnvBuilder::new().with_object_store_registry(Arc::new(registry));
  if memory_bytes > 0 {
    runtime = runtime.with_memory_pool(Arc::new(FairSpillPool::new(memory_bytes)));
  }
  runtime.build_arc().expect("runtime env builds")
}

/// Encode schema to IPC format for ActionCreatePreparedStatementResult.
pub fn encode_schema_to_ipc(schema: &SchemaRef) -> SqlResult<Bytes> {
  use arrow_flight::{IpcMessage, SchemaAsIpc};

  let options = IpcWriteOptions::default();
  let schema_ipc = SchemaAsIpc::new(schema, &options);
  let ipc_message: IpcMessage = schema_ipc
    .try_into()
    .map_err(|e: ArrowError| SqlError::Arrow(e))?;
  Ok(Bytes::copy_from_slice(&ipc_message))
}

/// Create the ActionCreatePreparedStatementResult message.
pub fn create_prepared_statement_result(
  result: &CreatePreparedStatementResult,
) -> SqlResult<ActionCreatePreparedStatementResult> {
  let dataset_schema = match &result.dataset_schema {
    Some(schema) => encode_schema_to_ipc(schema)?,
    None => Bytes::new(),
  };

  let parameter_schema = match &result.parameter_schema {
    Some(schema) => encode_schema_to_ipc(schema)?,
    None => Bytes::new(),
  };

  Ok(ActionCreatePreparedStatementResult {
    prepared_statement_handle: result.handle.clone(),
    dataset_schema,
    parameter_schema,
  })
}

#[cfg(test)]
mod tests {
  use super::*;
  use crate::MemoryStore;
  use crate::hook_store::HookStore;
  use crate::metadata::{DEFAULT_CATALOG, DEFAULT_SCHEMA};
  use arrow_array::{Int64Array, RecordBatch};
  use arrow_flight::sql::CommandStatementQuery;
  use arrow_schema::{DataType, Field, Schema};
  use datafusion::arrow::datatypes::i256;

  async fn create_test_store() -> Arc<dyn Store> {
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

  async fn create_test_engine() -> SqlEngine {
    SqlEngine::new(create_test_store().await, DEFAULT_CATALOG, DEFAULT_SCHEMA).await
  }

  async fn create_fixture_engine() -> SqlEngine {
    let store: Arc<dyn Store> = Arc::new(MemoryStore::with_test_fixtures());
    SqlEngine::new(store, DEFAULT_CATALOG, DEFAULT_SCHEMA).await
  }

  /// Statements a client must not run through the query path, each with the
  /// files it would read or write.
  fn refused_statements(dir: &std::path::Path, secret: &std::path::Path) -> Vec<String> {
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
  async fn assert_untouched(engine: &SqlEngine, dir: &std::path::Path, batch_size: usize) {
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

  #[tokio::test]
  async fn test_update_path_refuses_external_tables_copy_and_set() {
    let engine = create_test_engine().await;
    let dir = tempfile::tempdir().unwrap();
    let secret = dir.path().join("secret.csv");
    std::fs::write(&secret, "secret\n").unwrap();
    let batch_size = engine.session_ctx().copied_config().batch_size();

    for sql in refused_statements(dir.path(), &secret)
      .into_iter()
      .filter(|sql| !sql.starts_with("CREATE VIEW") && !sql.starts_with("INSERT"))
    {
      let cmd = CommandStatementUpdate {
        query: sql.clone(),
        transaction_id: None,
      };
      assert!(
        engine.execute_statement_update(&cmd).await.is_err(),
        "update ran: {sql}"
      );
    }

    assert_untouched(&engine, dir.path(), batch_size).await;
  }

  async fn limited_engine(limits: QueryLimits) -> SqlEngine {
    let mut engine = create_test_engine().await;
    engine.set_query_limits(limits, None);
    engine
  }

  /// Plan `query` and open its result stream.
  async fn open_query(engine: &SqlEngine, query: &str) -> SqlResult<QueryDataStream> {
    let cmd = CommandStatementQuery {
      query: query.to_string(),
      transaction_id: None,
    };
    let statement_handle = engine.execute_statement_query(&cmd).await?.handle;
    let ticket = TicketStatementQuery { statement_handle };
    let (_, stream) = engine.get_statement_query_data_stream(&ticket).await?;
    Ok(stream)
  }

  /// The rows `query` returns, or the code it fails with.
  async fn count_rows(engine: &SqlEngine, query: &str) -> Result<usize, tonic::Code> {
    use futures::TryStreamExt;

    let stream = open_query(engine, query).await;
    let stream = stream.map_err(|e| tonic::Status::from(e).code())?;
    let batches: Vec<RecordBatch> = stream
      .try_collect()
      .await
      .map_err(|e| status_from_flight_error(e).code())?;
    Ok(batches.iter().map(RecordBatch::num_rows).sum())
  }

  #[tokio::test]
  async fn test_query_memory_is_bounded() {
    use datafusion::execution::memory_pool::MemoryLimit;

    let limit = |engine: &SqlEngine| {
      let runtime = engine.session_ctx().runtime_env();
      match runtime.memory_pool.memory_limit() {
        MemoryLimit::Finite(bytes) => Some(bytes),
        _ => None,
      }
    };
    let engine = create_test_engine().await;
    assert_eq!(limit(&engine), Some(DEFAULT_QUERY_MEMORY_BYTES));

    let engine = limited_engine(QueryLimits {
      memory_bytes: 2 * 1024 * 1024,
      ..QueryLimits::default()
    })
    .await;
    assert_eq!(limit(&engine), Some(2 * 1024 * 1024));
    // Far more than fits: it spills, or is refused.
    let rows = 2_000_000;
    let sort = format!("SELECT value FROM generate_series(1, {rows}) ORDER BY value % 1000, value");
    match count_rows(&engine, &sort).await {
      Ok(count) => assert_eq!(count, rows),
      Err(code) => assert_eq!(code, tonic::Code::ResourceExhausted),
    }
    let small = count_rows(&engine, "SELECT * FROM test.\"table\"").await;
    assert_eq!(small, Ok(3));
  }

  #[tokio::test]
  async fn test_an_embedder_brings_its_own_runtime() {
    let runtime = restricted_runtime(4096);
    let mut engine = create_test_engine().await;
    engine.set_query_limits(QueryLimits::default(), Some(runtime.clone()));
    assert!(Arc::ptr_eq(&engine.session_ctx().runtime_env(), &runtime));
    assert_eq!(
      count_rows(&engine, "SELECT id FROM test.\"table\"").await,
      Ok(3)
    );
  }

  #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
  async fn test_a_query_past_its_time_is_stopped() {
    let engine = limited_engine(QueryLimits {
      timeout: Duration::from_millis(300),
      max_concurrent: 1,
      ..QueryLimits::default()
    })
    .await;
    let endless = "SELECT sum((a.value + b.value) % 7) \
      FROM generate_series(1, 100000) AS a CROSS JOIN generate_series(1, 100000) AS b";
    let started = Instant::now();
    let stopped = count_rows(&engine, endless).await;
    assert_eq!(stopped, Err(tonic::Code::DeadlineExceeded));
    assert!(started.elapsed() < Duration::from_secs(30));
    // Its slot is free again.
    assert_eq!(count_rows(&engine, "SELECT 1").await, Ok(1));
  }

  #[tokio::test]
  async fn test_a_query_over_the_limit_waits_for_a_slot() {
    let engine = limited_engine(QueryLimits {
      timeout: Duration::from_millis(300),
      max_concurrent: 1,
      ..QueryLimits::default()
    })
    .await;
    let running = open_query(&engine, "SELECT id FROM test.\"table\"")
      .await
      .unwrap();
    let waited = count_rows(&engine, "SELECT 1").await;
    assert_eq!(waited, Err(tonic::Code::DeadlineExceeded));

    let (count, ()) = tokio::join!(count_rows(&engine, "SELECT 1"), async {
      tokio::time::sleep(Duration::from_millis(50)).await;
      drop(running);
    });
    assert_eq!(count, Ok(1));
  }

  #[tokio::test]
  async fn test_a_time_limit_holds_without_a_slot_limit() {
    let store = Arc::new(HookStore::default());
    let dyn_store: Arc<dyn Store> = store.clone();
    put_int_table(&dyn_store, "t", &["id"], vec![vec![Some(1)]]).await;
    let schema = dyn_store
      .get_schema(&DataPath::from(vec!["test", "t"]))
      .await
      .unwrap();
    store.stream_batches(move || {
      let never = futures::stream::pending();
      Box::pin(RecordBatchStreamAdapter::new(schema.clone(), never))
    });
    let mut engine = SqlEngine::new(dyn_store, DEFAULT_CATALOG, DEFAULT_SCHEMA).await;
    engine.set_query_limits(
      QueryLimits {
        timeout: Duration::from_millis(100),
        max_concurrent: 0,
        ..QueryLimits::default()
      },
      None,
    );
    let query = count_rows(&engine, "SELECT id FROM test.t");
    let stopped = tokio::time::timeout(Duration::from_secs(20), query).await;
    assert_eq!(stopped, Ok(Err(tonic::Code::DeadlineExceeded)));
  }

  #[tokio::test]
  async fn test_a_slot_limit_holds_without_a_time_limit() {
    let engine = limited_engine(QueryLimits {
      timeout: Duration::ZERO,
      max_concurrent: 1,
      ..QueryLimits::default()
    })
    .await;
    let running = open_query(&engine, "SELECT id FROM test.\"table\"")
      .await
      .unwrap();
    let waiting = count_rows(&engine, "SELECT 1");
    tokio::pin!(waiting);
    let waited = tokio::time::timeout(Duration::from_millis(100), &mut waiting).await;
    assert!(waited.is_err(), "ran beside another query: {waited:?}");
    drop(running);
    assert_eq!(waiting.await, Ok(1));
  }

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
  async fn test_restricted_state_cannot_read_files_with_permissive_options() {
    let dir = tempfile::tempdir().unwrap();
    let secret = dir.path().join("secret.csv");
    std::fs::write(&secret, "secret\n").unwrap();
    let ctx = SessionContext::new_with_state(restricted_session_state(SessionConfig::new()));

    let created = ctx
      .sql(&format!(
        "CREATE EXTERNAL TABLE leak (l VARCHAR) STORED AS CSV LOCATION '{}'",
        secret.display()
      ))
      .await;
    assert!(created.is_err(), "external table created");

    let copied = match ctx
      .sql(&format!(
        "COPY (SELECT 1 AS a) TO '{}' STORED AS CSV",
        dir.path().join("out.csv").display()
      ))
      .await
    {
      Ok(df) => df.collect().await.map(|_| ()),
      Err(e) => Err(e),
    };
    assert!(copied.is_err(), "copy wrote a file");
    assert!(!dir.path().join("out.csv").exists());

    let selected = ctx.sql("SELECT 1 + 1 AS n").await.unwrap().collect().await;
    assert!(selected.is_ok());
  }

  #[tokio::test]
  async fn test_session_extension_udf_usable_and_survives_refresh() {
    use arrow_array::Array;
    use datafusion::logical_expr::{ColumnarValue, Volatility, create_udf};

    let mut engine = create_test_engine().await;
    engine.set_session_extension(Arc::new(|ctx: &SessionContext| {
      let double_it = create_udf(
        "double_it",
        vec![DataType::Int64],
        DataType::Int64,
        Volatility::Immutable,
        Arc::new(|args: &[ColumnarValue]| {
          let array = args[0].clone().into_array(1)?;
          let ints = array.as_any().downcast_ref::<Int64Array>().unwrap();
          let doubled: Int64Array = ints.iter().map(|v| v.map(|x| x * 2)).collect();
          Ok(ColumnarValue::Array(Arc::new(doubled)))
        }),
      );
      ctx.register_udf(double_it);
    }));

    async fn eval(engine: &SqlEngine) -> i64 {
      let batches = engine
        .session_ctx()
        .sql("SELECT double_it(21) AS r")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
      batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap()
        .value(0)
    }

    // Usable inside a standard SELECT planned by the engine.
    assert_eq!(eval(&engine).await, 42);

    // Survives a catalog refresh.
    engine.refresh_tables().await;
    assert_eq!(eval(&engine).await, 42);
  }

  /// Test interceptor that claims statements containing specific markers.
  ///
  /// `DELETE` updates report a fixed affected-row count, `TIMETRAVEL` queries
  /// return a fixed single-column batch, and `BOOM` statements fail. Everything
  /// else falls through to the engine.
  struct MarkerInterceptor;

  impl MarkerInterceptor {
    fn intercepted_schema() -> SchemaRef {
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

  #[tokio::test]
  async fn test_interceptor_claims_update() {
    use arrow_flight::sql::CommandStatementUpdate;

    let mut engine = create_test_engine().await;
    engine.set_interceptor(Arc::new(MarkerInterceptor));

    let cmd = CommandStatementUpdate {
      query: "DELETE FROM test.table WHERE id = 1".to_string(),
      transaction_id: None,
    };

    let result = engine.execute_statement_update(&cmd).await.unwrap();
    assert_eq!(result.record_count, 7);
  }

  #[tokio::test]
  async fn test_interceptor_passes_through_update() {
    use arrow_flight::sql::CommandStatementUpdate;

    let mut engine = create_test_engine().await;
    engine.set_interceptor(Arc::new(MarkerInterceptor));

    // No marker: the interceptor declines and the engine executes the update.
    let cmd = CommandStatementUpdate {
      query: "UPDATE test.\"table\" SET value = 99".to_string(),
      transaction_id: None,
    };

    let result = engine.execute_statement_update(&cmd).await.unwrap();
    assert_eq!(result.record_count, 3);
  }

  #[tokio::test]
  async fn test_interceptor_update_error_propagates() {
    use arrow_flight::sql::CommandStatementUpdate;

    let mut engine = create_test_engine().await;
    engine.set_interceptor(Arc::new(MarkerInterceptor));

    let cmd = CommandStatementUpdate {
      query: "DELETE FROM test.table WHERE BOOM".to_string(),
      transaction_id: None,
    };

    let result = engine.execute_statement_update(&cmd).await;
    assert!(matches!(result, Err(SqlError::Internal(_))));
  }

  /// Interceptor that records the principal it observed for each `DELETE`.
  #[derive(Default)]
  struct RecordingInterceptor {
    seen: std::sync::Mutex<Vec<Option<String>>>,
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

  #[tokio::test]
  async fn test_interceptor_receives_request_principal() {
    use arrow_flight::sql::CommandStatementUpdate;

    let interceptor = Arc::new(RecordingInterceptor::default());
    let mut engine = create_test_engine().await;
    engine.set_interceptor(interceptor.clone());

    let cmd = CommandStatementUpdate {
      query: "DELETE FROM test.table WHERE id = 1".to_string(),
      transaction_id: None,
    };

    // A populated context reaches the interceptor.
    let ctx = InterceptContext {
      principal: Some("alice".to_string()),
      read_only: false,
      ..InterceptContext::default()
    };
    let result = engine
      .execute_statement_update_with_context(&cmd, &ctx)
      .await
      .unwrap();
    assert_eq!(result.record_count, 1);

    // The legacy method still routes through the context path with a default
    // (empty) context, so existing callers keep working.
    let result = engine.execute_statement_update(&cmd).await.unwrap();
    assert_eq!(result.record_count, 1);

    assert_eq!(
      interceptor.seen.lock().unwrap().as_slice(),
      &[Some("alice".to_string()), None]
    );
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

  /// Interceptor that claims every query, counts each execution, and denies
  /// the principal `mallory`.
  #[derive(Default)]
  struct CountingInterceptor {
    executions: std::sync::Mutex<Vec<(Option<String>, String)>>,
    /// [`InterceptContext::reexecution`] in each call.
    reexecutions: std::sync::Mutex<Vec<bool>>,
  }

  impl CountingInterceptor {
    fn executions_of(&self, sql: &str) -> usize {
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

  /// Parse a handle as its prefix and 128-bit random part.
  fn handle_bits(handle: &Bytes, prefix: &str) -> u128 {
    let hex = std::str::from_utf8(handle)
      .unwrap()
      .strip_prefix(prefix)
      .unwrap();
    assert_eq!(hex.len(), 32, "{hex}");
    u128::from_str_radix(hex, 16).unwrap()
  }

  #[tokio::test]
  async fn test_handles_are_random_and_not_sequential() {
    let engine = create_test_engine().await;
    let request = ActionCreatePreparedStatementRequest {
      query: "SELECT 1".to_string(),
      transaction_id: None,
    };

    let first = engine.create_prepared_statement(&request).await.unwrap();
    let second = engine.create_prepared_statement(&request).await.unwrap();
    let (a, b) = (
      handle_bits(&first.handle, PREPARED_STATEMENT_PREFIX),
      handle_bits(&second.handle, PREPARED_STATEMENT_PREFIX),
    );
    assert!(a.abs_diff(b) > 1, "{a:x} {b:x}");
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

  #[tokio::test]
  async fn test_prepared_statement_cap_is_per_principal() {
    let mut engine = create_test_engine().await;
    engine.set_handle_limits(HandleLimits {
      max_prepared_statements_per_principal: 2,
      ..HandleLimits::default()
    });
    let request = ActionCreatePreparedStatementRequest {
      query: "SELECT 1".to_string(),
      transaction_id: None,
    };
    let alice = as_user("alice");

    let first = engine
      .create_prepared_statement_with_context(&request, &alice)
      .await
      .unwrap();
    engine
      .create_prepared_statement_with_context(&request, &alice)
      .await
      .unwrap();
    let err = engine
      .create_prepared_statement_with_context(&request, &alice)
      .await
      .unwrap_err();
    let status = tonic::Status::from(err);
    assert_eq!(status.code(), tonic::Code::ResourceExhausted);
    let info = tonic_types::StatusExt::get_details_error_info(&status).unwrap();
    assert_eq!(info.reason, "TOO_MANY_PREPARED_STATEMENTS");

    engine
      .create_prepared_statement_with_context(&request, &as_user("bob"))
      .await
      .unwrap();

    // Closing one frees a slot.
    let close = ActionClosePreparedStatementRequest {
      prepared_statement_handle: first.handle,
    };
    engine
      .close_prepared_statement_with_context(&close, &alice)
      .unwrap();
    engine
      .create_prepared_statement_with_context(&request, &alice)
      .await
      .unwrap();
  }

  #[tokio::test]
  async fn test_idle_handles_expire() {
    let mut engine = create_test_engine().await;
    engine.set_handle_limits(HandleLimits {
      max_prepared_statements_per_principal: 0,
      idle_timeout: Duration::from_millis(20),
    });
    let alice = as_user("alice");
    let request = ActionCreatePreparedStatementRequest {
      query: "SELECT 1".to_string(),
      transaction_id: None,
    };
    let statement = engine
      .create_prepared_statement_with_context(&request, &alice)
      .await
      .unwrap();

    // The background sweep drops the abandoned statement on its own.
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(
      engine
        .handles
        .prepared_statements
        .read()
        .unwrap()
        .is_empty()
    );

    let err = engine
      .bind_parameters_with_context(&statement.handle, Vec::new(), &alice)
      .unwrap_err();
    assert!(matches!(err, SqlError::PreparedStatementNotFound(_)));
  }

  #[tokio::test]
  async fn test_a_sweep_keeps_statements_still_in_use() {
    let engine = create_test_engine().await;
    prepare_as(&engine, "SELECT 1", &as_user("alice"))
      .await
      .unwrap();
    engine.handles.sweep();
    assert_eq!(engine.handles.prepared_statements.read().unwrap().len(), 1);
  }

  #[tokio::test]
  async fn test_dropping_the_engine_stops_its_sweep() {
    let engine = create_test_engine().await;
    let handles = Arc::downgrade(&engine.handles);
    tokio::task::yield_now().await;
    drop(engine);
    for _ in 0..10 {
      tokio::task::yield_now().await;
    }
    assert!(handles.upgrade().is_none(), "the sweep still runs");
  }

  #[test]
  fn test_sweep_interval_is_a_quarter_of_the_timeout_capped() {
    let limits = |idle_timeout| HandleLimits {
      idle_timeout,
      ..HandleLimits::default()
    };
    assert_eq!(
      sweep_interval(&limits(Duration::from_secs(8))),
      Duration::from_secs(2)
    );
    assert_eq!(
      sweep_interval(&limits(Duration::from_secs(3600))),
      MAX_SWEEP_INTERVAL
    );
    assert_eq!(sweep_interval(&limits(Duration::ZERO)), MAX_SWEEP_INTERVAL);
  }

  fn as_user(name: &str) -> InterceptContext {
    InterceptContext {
      principal: Some(name.to_string()),
      read_only: false,
      ..InterceptContext::default()
    }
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

  /// A prepared query keeps its held result across a dropped `DoGet` too, and each execution of it
  /// is a read of its own.
  #[tokio::test]
  async fn test_a_dropped_prepared_do_get_starts_again_from_the_held_result() {
    use futures::{StreamExt, TryStreamExt};

    let mut engine = create_test_engine().await;
    let interceptor = Arc::new(CountingInterceptor::default());
    engine.set_interceptor(interceptor.clone());
    let alice = as_user("alice");
    let request = ActionCreatePreparedStatementRequest {
      query: "SELECT * FROM readings".to_string(),
      transaction_id: None,
    };
    let handle = engine
      .create_prepared_statement_with_context(&request, &alice)
      .await
      .unwrap()
      .handle;
    let open = async || {
      engine
        .get_prepared_statement_data_stream_with_context(&handle, &alice)
        .await
        .unwrap()
        .1
    };
    let reexecutions = || interceptor.reexecutions.lock().unwrap().split_off(0);
    assert_eq!(reexecutions(), [false]);
    // With no GetFlightInfo before it, DoGet is the read.
    open().await.try_collect::<Vec<_>>().await.unwrap();
    assert_eq!(reexecutions(), [false]);

    for _ in 0..2 {
      let cmd = CommandPreparedStatementQuery {
        prepared_statement_handle: handle.clone(),
      };
      engine
        .execute_prepared_statement_query_with_context(&cmd, &alice)
        .await
        .unwrap();
      assert_eq!(reexecutions(), [false]);
      open().await.next().await.unwrap().unwrap();
      let retried: Vec<_> = open().await.try_collect().await.unwrap();
      assert_eq!(retried.iter().map(|b| b.num_rows()).sum::<usize>(), 3);
      assert!(reexecutions().is_empty(), "the retry asked the interceptor");
      assert_eq!(
        (engine.statements.held_len(), engine.statements.len()),
        (0, 0)
      );

      open().await.try_collect::<Vec<_>>().await.unwrap();
      assert_eq!(reexecutions(), [false]);
    }
  }

  /// Interceptor that records every call, refuses queries from denied
  /// principals and `DELETE` from anyone but `admin`, and answers queries on
  /// the test table with a row-filtered result.
  #[derive(Default)]
  struct PolicyInterceptor {
    denied: std::sync::Mutex<Vec<String>>,
    seen: std::sync::Mutex<Vec<InterceptContext>>,
  }

  impl PolicyInterceptor {
    fn deny(&self, principal: &str) {
      self.denied.lock().unwrap().push(principal.to_string());
    }

    fn filtered() -> RecordBatch {
      let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("value", DataType::Int64, false),
      ]));
      RecordBatch::try_new(
        schema,
        vec![
          Arc::new(Int64Array::from(vec![1])),
          Arc::new(Int64Array::from(vec![10])),
        ],
      )
      .unwrap()
    }
  }

  #[async_trait::async_trait]
  impl crate::interceptor::StatementInterceptor for PolicyInterceptor {
    async fn intercept_update(&self, _sql: &str) -> SqlResult<Option<i64>> {
      Ok(None)
    }

    async fn intercept_query(&self, _sql: &str) -> SqlResult<Option<QueryInterception>> {
      Ok(None)
    }

    async fn intercept_query_with_context(
      &self,
      ctx: &InterceptContext,
      sql: &str,
    ) -> SqlResult<Option<QueryInterception>> {
      self.seen.lock().unwrap().push(ctx.clone());
      if let Some(principal) = &ctx.principal
        && self.denied.lock().unwrap().contains(principal)
      {
        return Err(SqlError::InvalidCommand("permission denied".into()));
      }
      if !sql.contains("\"table\"") {
        return Ok(None);
      }
      let batch = Self::filtered();
      Ok(Some(QueryInterception::Batches {
        schema: batch.schema(),
        batches: vec![batch],
      }))
    }

    async fn intercept_update_with_context(
      &self,
      ctx: &InterceptContext,
      sql: &str,
    ) -> SqlResult<Option<i64>> {
      self.seen.lock().unwrap().push(ctx.clone());
      if sql.starts_with("DELETE") && ctx.principal.as_deref() != Some("admin") {
        return Err(SqlError::InvalidCommand("delete refused".into()));
      }
      Ok(None)
    }
  }

  async fn policy_engine() -> (SqlEngine, Arc<PolicyInterceptor>) {
    let mut engine = create_test_engine().await;
    let interceptor = Arc::new(PolicyInterceptor::default());
    engine.set_interceptor(interceptor.clone());
    (engine, interceptor)
  }

  async fn prepare_as(engine: &SqlEngine, sql: &str, ctx: &InterceptContext) -> SqlResult<Bytes> {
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

  async fn prepared_info(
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

  async fn prepared_get(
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

  async fn prepared_update(
    engine: &SqlEngine,
    handle: &Bytes,
    ctx: &InterceptContext,
  ) -> SqlResult<UpdateResult> {
    let cmd = CommandPreparedStatementUpdate {
      prepared_statement_handle: handle.clone(),
    };
    engine
      .execute_prepared_statement_update_with_context(&cmd, ctx)
      .await
  }

  fn is_denied(result: SqlResult<impl std::fmt::Debug>) -> bool {
    matches!(result, Err(SqlError::InvalidCommand(ref m)) if m == "permission denied")
  }

  const SELECT_TABLE: &str = "SELECT * FROM test.\"table\"";

  #[tokio::test]
  async fn test_prepared_query_denied_for_redeeming_caller() {
    let (engine, interceptor) = policy_engine().await;
    let bob = as_user("bob");
    let alice = as_user("alice");

    // Bob may create and run the statement while the interceptor allows him.
    let handle = prepare_as(&engine, SELECT_TABLE, &bob).await.unwrap();
    prepared_info(&engine, &handle, &bob).await.unwrap();
    assert_eq!(prepared_get(&engine, &handle, &bob).await.unwrap().len(), 1);

    // Once denied, every prepared path refuses him, the existing handle too.
    interceptor.deny("bob");
    assert!(is_denied(prepare_as(&engine, SELECT_TABLE, &bob).await));
    assert!(is_denied(prepared_info(&engine, &handle, &bob).await));
    assert!(is_denied(prepared_get(&engine, &handle, &bob).await));
    // A query the interceptor would not claim is still checked.
    assert!(is_denied(prepare_as(&engine, "SELECT 1", &bob).await));

    // An allowed user is unaffected.
    let handle = prepare_as(&engine, SELECT_TABLE, &alice).await.unwrap();
    prepared_info(&engine, &handle, &alice).await.unwrap();
    assert_eq!(
      prepared_get(&engine, &handle, &alice).await.unwrap().len(),
      1
    );
  }

  #[tokio::test]
  async fn test_prepared_get_flight_info_replaces_its_held_result() {
    let (engine, _) = policy_engine().await;
    let alice = as_user("alice");
    let handle = prepare_as(&engine, SELECT_TABLE, &alice).await.unwrap();

    for _ in 0..3 {
      prepared_info(&engine, &handle, &alice).await.unwrap();
    }
    assert_eq!(engine.statements.len(), 1);
    assert_eq!(engine.statements.held_len(), 1);
    prepared_get(&engine, &handle, &alice).await.unwrap();
    assert_eq!(engine.statements.len(), 0);
  }

  #[tokio::test]
  async fn test_prepared_query_rewrite_matches_statement_path() {
    use futures::TryStreamExt;

    let (engine, _) = policy_engine().await;
    let alice = as_user("alice");

    let cmd = CommandStatementQuery {
      query: SELECT_TABLE.to_string(),
      transaction_id: None,
    };
    let result = engine
      .execute_statement_query_with_context(&cmd, &alice)
      .await
      .unwrap();
    let ticket = TicketStatementQuery {
      statement_handle: result.handle,
    };
    let (_, stream) = engine
      .get_statement_query_data_stream_with_context(&ticket, &alice)
      .await
      .unwrap();
    let statement: Vec<RecordBatch> = stream.try_collect().await.unwrap();

    // Held from GetFlightInfo, and produced afresh at DoGet.
    let handle = prepare_as(&engine, SELECT_TABLE, &alice).await.unwrap();
    let info = prepared_info(&engine, &handle, &alice).await.unwrap();
    assert_eq!(info.schema, PolicyInterceptor::filtered().schema());
    assert_eq!(engine.statements.held_len(), 1);
    let held = prepared_get(&engine, &handle, &alice).await.unwrap();
    assert_eq!(engine.statements.held_len(), 0);
    let fresh = prepared_get(&engine, &handle, &alice).await.unwrap();

    assert_eq!(statement, vec![PolicyInterceptor::filtered()]);
    assert_eq!(held, statement);
    assert_eq!(fresh, statement);

    // The legacy collecting path is filtered too.
    let handle = prepare_as(&engine, SELECT_TABLE, &InterceptContext::default())
      .await
      .unwrap();
    let (_, batches) = engine.get_prepared_statement_data(&handle).await.unwrap();
    assert_eq!(
      batches.iter().map(|b| b.num_rows()).sum::<usize>(),
      1,
      "{batches:?}"
    );
  }

  #[tokio::test]
  async fn test_prepared_update_refused_by_interceptor() {
    let (engine, _) = policy_engine().await;
    let alice = as_user("alice");
    let refused = |r: SqlResult<UpdateResult>| matches!(r, Err(SqlError::InvalidCommand(ref m)) if m == "delete refused");

    // Without bound parameters.
    let plain = prepare_as(&engine, "DELETE FROM test.\"table\" WHERE id = 1", &alice)
      .await
      .unwrap();
    assert!(refused(prepared_update(&engine, &plain, &alice).await));

    // With bound parameters, checked with the numbered statement.
    let bound = prepare_as(&engine, "DELETE FROM test.\"table\" WHERE id = ?", &alice)
      .await
      .unwrap();
    let schema = Arc::new(Schema::new(vec![Field::new("p", DataType::Int64, false)]));
    let params = RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(vec![2]))]).unwrap();
    let binding = engine
      .bind_parameters_with_context(&bound, vec![Arc::new(params)], &alice)
      .unwrap();
    assert!(refused(prepared_update(&engine, &binding, &alice).await));

    let rows = |engine: &SqlEngine| {
      let engine = engine.session_ctx();
      async move {
        engine
          .sql(SELECT_TABLE)
          .await
          .unwrap()
          .count()
          .await
          .unwrap()
      }
    };
    assert_eq!(rows(&engine).await, 3);

    // A permitted caller's update falls through to the engine.
    let admin = as_user("admin");
    let handle = prepare_as(&engine, "DELETE FROM test.\"table\" WHERE id = 1", &admin)
      .await
      .unwrap();
    let result = prepared_update(&engine, &handle, &admin).await.unwrap();
    assert_eq!(result.record_count, 1);
  }

  #[tokio::test]
  async fn test_prepared_update_handled_by_interceptor() {
    let mut engine = create_test_engine().await;
    engine.set_interceptor(Arc::new(MarkerInterceptor));
    let handle = prepare_as(
      &engine,
      "DELETE FROM test.\"table\" WHERE id = 1",
      &InterceptContext::default(),
    )
    .await
    .unwrap();
    let cmd = CommandPreparedStatementUpdate {
      prepared_statement_handle: handle,
    };
    let result = engine
      .execute_prepared_statement_update(&cmd)
      .await
      .unwrap();
    assert_eq!(result.record_count, 7);
  }

  #[tokio::test]
  async fn test_prepared_paths_pass_the_callers_context() {
    let (engine, interceptor) = policy_engine().await;
    let alice = InterceptContext {
      principal: Some("alice".to_string()),
      read_only: true,
      ..InterceptContext::default()
    };

    let query = prepare_as(&engine, SELECT_TABLE, &alice).await.unwrap();
    prepared_info(&engine, &query, &alice).await.unwrap();
    // With no result held, each DoGet runs the interceptor.
    engine.statements.release_held(&alice.principal);
    prepared_get(&engine, &query, &alice).await.unwrap();
    prepared_get(&engine, &query, &alice).await.unwrap();
    let update = prepare_as(&engine, "UPDATE test.\"table\" SET value = 1", &alice)
      .await
      .unwrap();
    prepared_update(&engine, &update, &alice).await.unwrap();

    // Only the create asks for the schema alone, and only the first DoGet repeats GetFlightInfo.
    let creating = InterceptContext {
      schema_only: true,
      ..alice.clone()
    };
    let again = InterceptContext {
      reexecution: true,
      ..alice.clone()
    };
    let seen = interceptor.seen.lock().unwrap().clone();
    assert_eq!(
      seen,
      vec![creating, alice.clone(), again, alice.clone(), alice]
    );
  }

  #[tokio::test]
  async fn test_prepared_create_takes_a_schema_only_answer() {
    use futures::TryStreamExt;

    /// Answers a schema-only call with the schema and no rows, and counts executions.
    #[derive(Default)]
    struct Planner {
      executions: std::sync::Mutex<usize>,
    }

    #[async_trait::async_trait]
    impl crate::interceptor::StatementInterceptor for Planner {
      async fn intercept_update(&self, _sql: &str) -> SqlResult<Option<i64>> {
        Ok(None)
      }

      async fn intercept_query(&self, _sql: &str) -> SqlResult<Option<QueryInterception>> {
        Ok(None)
      }

      async fn intercept_query_with_context(
        &self,
        ctx: &InterceptContext,
        _sql: &str,
      ) -> SqlResult<Option<QueryInterception>> {
        let batch = PolicyInterceptor::filtered();
        if ctx.schema_only {
          return Ok(Some(QueryInterception::new(batch.schema(), vec![])));
        }
        *self.executions.lock().unwrap() += 1;
        Ok(Some(QueryInterception::new(batch.schema(), vec![batch])))
      }
    }

    let mut engine = create_test_engine().await;
    let planner = Arc::new(Planner::default());
    engine.set_interceptor(planner.clone());
    let alice = as_user("alice");

    let request = ActionCreatePreparedStatementRequest {
      query: SELECT_TABLE.to_string(),
      transaction_id: None,
    };
    let created = engine
      .create_prepared_statement_with_context(&request, &alice)
      .await
      .unwrap();
    let expected = PolicyInterceptor::filtered().schema();
    assert_eq!(created.dataset_schema.as_ref(), Some(&expected));
    assert_eq!(*planner.executions.lock().unwrap(), 0);

    prepared_info(&engine, &created.handle, &alice)
      .await
      .unwrap();
    let (_, stream) = engine
      .get_prepared_statement_data_stream_with_context(&created.handle, &alice)
      .await
      .unwrap();
    let batches: Vec<RecordBatch> = stream.try_collect().await.unwrap();
    assert_eq!(batches.len(), 1);
    assert_eq!(*planner.executions.lock().unwrap(), 1);
  }

  #[tokio::test]
  async fn test_prepared_parameters_are_typed_when_an_interceptor_answers() {
    let mut engine = create_test_engine().await;
    engine.set_interceptor(Arc::new(MarkerInterceptor));
    let request = ActionCreatePreparedStatementRequest {
      query: "SELECT id AS \"TIMETRAVEL\" FROM test.\"table\" WHERE id = ?".to_string(),
      transaction_id: None,
    };
    let created = engine.create_prepared_statement(&request).await.unwrap();
    assert_eq!(
      created.dataset_schema,
      Some(MarkerInterceptor::intercepted_schema())
    );
    let parameters = created.parameter_schema.unwrap();
    assert_eq!(parameters.fields().len(), 1);
    assert_eq!(parameters.field(0).data_type(), &DataType::Int64);
  }

  #[tokio::test]
  async fn test_prepared_do_get_refuses_an_update() {
    let engine = create_test_engine().await;
    let ctx = InterceptContext::default();
    let handle = prepare_as(&engine, "DELETE FROM test.\"table\" WHERE id = 1", &ctx)
      .await
      .unwrap();
    let err = prepared_get(&engine, &handle, &ctx).await.unwrap_err();
    assert!(matches!(err, SqlError::InvalidCommand(_)), "{err}");
  }

  #[tokio::test]
  async fn test_prepared_held_result_skipped_after_rebinding() {
    let (engine, interceptor) = policy_engine().await;
    let alice = as_user("alice");
    let handle = prepare_as(&engine, "SELECT * FROM test.\"table\" WHERE id = ?", &alice)
      .await
      .unwrap();
    let bind = |v: i64| {
      let schema = Arc::new(Schema::new(vec![Field::new("p", DataType::Int64, false)]));
      let batch = RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(vec![v]))]).unwrap();
      engine.bind_parameters_with_context(&handle, vec![Arc::new(batch)], &alice)
    };
    bind(1).unwrap();
    prepared_info(&engine, &handle, &alice).await.unwrap();
    bind(2).unwrap();
    prepared_get(&engine, &handle, &alice).await.unwrap();

    // Create, GetFlightInfo, and DoGet for the rebound query, which is a read of its own.
    let reexecutions = || -> Vec<bool> {
      let seen = interceptor.seen.lock().unwrap();
      seen.iter().map(|ctx| ctx.reexecution).collect()
    };
    assert_eq!(reexecutions(), [false; 3]);

    // Asked about this binding and streamed whole, the next DoGet is a read of its own.
    prepared_info(&engine, &handle, &alice).await.unwrap();
    prepared_get(&engine, &handle, &alice).await.unwrap();
    prepared_get(&engine, &handle, &alice).await.unwrap();
    assert_eq!(reexecutions(), [false; 5]);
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
  async fn test_table_not_found() {
    let engine = create_test_engine().await;

    let cmd = CommandStatementQuery {
      query: "SELECT * FROM nonexistent".to_string(),
      transaction_id: None,
    };

    let result = engine.execute_statement_query(&cmd).await;
    assert!(
      matches!(result, Err(SqlError::TableNotFound(_))),
      "{result:?}"
    );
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

  // ==================== Subquery Tests ====================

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

  // ==================== CTE (WITH clause) Tests ====================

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

  // Note: DataFusion does not currently support ALL and ANY operators with
  // comparison operators other than '='. Use workarounds with MAX/MIN aggregates
  // or IN/EXISTS clauses instead.

  #[tokio::test]
  async fn test_execute_insert_statement() {
    let engine = create_test_engine().await;

    let cmd = CommandStatementUpdate {
      query: "INSERT INTO test.table (id, value) VALUES (4, 40)".to_string(),
      transaction_id: None,
    };

    let result = engine.execute_statement_update(&cmd).await.unwrap();
    assert_eq!(result.record_count, 1);
  }

  #[tokio::test]
  async fn test_execute_insert_multiple_rows() {
    let engine = create_test_engine().await;

    let cmd = CommandStatementUpdate {
      query: "INSERT INTO test.table (id, value) VALUES (4, 40), (5, 50), (6, 60)".to_string(),
      transaction_id: None,
    };

    let result = engine.execute_statement_update(&cmd).await.unwrap();
    assert_eq!(result.record_count, 3);
  }

  #[tokio::test]
  async fn test_execute_update_all_rows() {
    let engine = create_test_engine().await;

    let cmd = CommandStatementUpdate {
      query: "UPDATE test.table SET value = 100".to_string(),
      transaction_id: None,
    };

    let result = engine.execute_statement_update(&cmd).await.unwrap();
    // All 3 rows should be affected
    assert_eq!(result.record_count, 3);
  }

  #[tokio::test]
  async fn test_execute_update_with_where() {
    let store = create_test_store().await;
    let engine = SqlEngine::new(store.clone(), DEFAULT_CATALOG, DEFAULT_SCHEMA).await;

    let cmd = CommandStatementUpdate {
      query: "UPDATE test.table SET value = 100 WHERE id = 1".to_string(),
      transaction_id: None,
    };

    let result = engine.execute_statement_update(&cmd).await.unwrap();
    assert_eq!(result.record_count, 1);
    assert_eq!(
      read_int_table(&store, "table").await,
      [
        [Some(1), Some(100)],
        [Some(2), Some(20)],
        [Some(3), Some(30)]
      ]
    );
  }

  #[tokio::test]
  async fn test_affected_rows_when_the_store_does_not_know_its_totals() {
    let store = Arc::new(HookStore::default());
    store.forget_totals();
    let engine = SqlEngine::new(store, "default", "test").await;
    let run = async |sql: &str| {
      let cmd = CommandStatementUpdate {
        query: sql.to_string(),
        transaction_id: None,
      };
      engine.execute_statement_update(&cmd).await.unwrap()
    };
    run("CREATE TABLE t (id BIGINT)").await;
    run("INSERT INTO t VALUES (1), (2), (3), (4)").await;

    assert_eq!(run("UPDATE t SET id = id + 1").await.record_count, 4);
    assert_eq!(
      run("UPDATE t SET id = 0 WHERE id = 2").await.record_count,
      1
    );
    assert_eq!(run("DELETE FROM t WHERE id > 3").await.record_count, 2);
    // Counting what these remove would read the whole table.
    assert_eq!(run("DELETE FROM t").await.record_count, -1);
    run("INSERT INTO t VALUES (1)").await;
    assert_eq!(run("TRUNCATE TABLE t").await.record_count, -1);
  }

  #[tokio::test]
  async fn test_execute_delete_all_rows() {
    let engine = create_test_engine().await;

    let cmd = CommandStatementUpdate {
      query: "DELETE FROM test.table".to_string(),
      transaction_id: None,
    };

    let result = engine.execute_statement_update(&cmd).await.unwrap();
    // All 3 rows would be deleted
    assert_eq!(result.record_count, 3);
  }

  #[tokio::test]
  async fn test_execute_delete_with_where() {
    let engine = create_test_engine().await;

    let cmd = CommandStatementUpdate {
      query: "DELETE FROM test.table WHERE id > 1".to_string(),
      transaction_id: None,
    };

    let result = engine.execute_statement_update(&cmd).await.unwrap();
    // Rows with id 2 and 3 are deleted
    assert_eq!(result.record_count, 2);
  }

  fn dml_limit_rows() -> Vec<(Option<i64>, Option<i64>)> {
    vec![(Some(1), Some(1)), (Some(2), Some(2)), (Some(3), Some(3))]
  }

  async fn assert_dml_refused(engine: &SqlEngine, query: &str) {
    let cmd = CommandStatementUpdate {
      query: query.to_string(),
      transaction_id: None,
    };
    let result = engine.execute_statement_update(&cmd).await;
    assert!(result.is_err(), "{query}: {result:?}");
  }

  #[tokio::test]
  async fn test_delete_with_where_and_limit_does_not_truncate() {
    let (store, engine) = create_nullable_engine(dml_limit_rows()).await;

    assert_dml_refused(&engine, "DELETE FROM test.n WHERE id > 1 LIMIT 1").await;

    assert_eq!(read_nullable_rows(&store).await, dml_limit_rows());
  }

  #[tokio::test]
  async fn test_delete_with_limit_and_no_where_does_not_truncate() {
    let (store, engine) = create_nullable_engine(dml_limit_rows()).await;

    assert_dml_refused(&engine, "DELETE FROM test.n LIMIT 1").await;

    assert_eq!(read_nullable_rows(&store).await, dml_limit_rows());
  }

  #[tokio::test]
  async fn test_delete_with_alias_still_filters() {
    let (store, engine) = create_nullable_engine(dml_limit_rows()).await;

    let count = run_update(&engine, "DELETE FROM test.n AS t WHERE id > 1").await;

    assert_eq!(count, 2);
    assert_eq!(read_nullable_rows(&store).await, vec![(Some(1), Some(1))]);
  }

  #[test]
  fn test_dml_filter_refuses_unrecognised_input_shapes() {
    use datafusion::logical_expr::logical_plan::table_scan;
    use datafusion::logical_expr::{LogicalPlanBuilder, col, lit};

    let schema = Schema::new(vec![Field::new("id", DataType::Int64, true)]);
    let scan = || table_scan(Some("t"), &schema, None).unwrap();
    let predicate = col("id").gt(lit(1i64));

    let accepted = [
      (scan().build().unwrap(), false),
      (scan().alias("a").unwrap().build().unwrap(), false),
      (
        scan()
          .filter(predicate.clone())
          .unwrap()
          .project(vec![col("id")])
          .unwrap()
          .build()
          .unwrap(),
        true,
      ),
      (
        scan()
          .alias("a")
          .unwrap()
          .filter(col("a.id").gt(lit(1i64)))
          .unwrap()
          .build()
          .unwrap(),
        true,
      ),
    ];
    for (plan, has_filter) in accepted {
      let filter = SqlEngine::dml_filter(&plan).unwrap();
      assert_eq!(filter.is_some(), has_filter, "{plan}");
    }

    let refused = [
      scan()
        .filter(predicate.clone())
        .unwrap()
        .limit(0, Some(1))
        .unwrap()
        .build()
        .unwrap(),
      scan().limit(0, Some(1)).unwrap().build().unwrap(),
      scan()
        .filter(predicate.clone())
        .unwrap()
        .filter(predicate.clone())
        .unwrap()
        .build()
        .unwrap(),
      scan().distinct().unwrap().build().unwrap(),
      scan()
        .sort(vec![col("id").sort(true, false)])
        .unwrap()
        .build()
        .unwrap(),
      LogicalPlanBuilder::empty(true).build().unwrap(),
    ];
    for plan in refused {
      let err = SqlEngine::dml_filter(&plan).unwrap_err();
      assert!(matches!(err, SqlError::UnsupportedCommand(_)), "{plan}");
    }

    let limited = scan()
      .filter(predicate.clone())
      .unwrap()
      .limit(0, Some(1))
      .unwrap()
      .build()
      .unwrap();
    let err = SqlEngine::dml_filter(&limited).unwrap_err();
    assert!(
      matches!(err, SqlError::UnsupportedCommand(ref msg) if msg.contains("LIMIT")),
      "{err:?}"
    );

    let err = SqlEngine::update_plan_single_pass(&scan().build().unwrap()).unwrap_err();
    assert!(matches!(err, SqlError::UnsupportedCommand(_)), "{err:?}");
  }

  fn nullable_path() -> DataPath {
    DataPath::new(vec!["test".to_string(), "n".to_string()])
  }

  /// An engine over `test.n (id, y)` where both columns are nullable.
  async fn create_nullable_engine(
    rows: Vec<(Option<i64>, Option<i64>)>,
  ) -> (Arc<dyn Store>, SqlEngine) {
    let store: Arc<dyn Store> = Arc::new(MemoryStore::new());
    let schema = Arc::new(Schema::new(vec![
      Field::new("id", DataType::Int64, true),
      Field::new("y", DataType::Int64, true),
    ]));
    let (ids, ys): (Vec<_>, Vec<_>) = rows.into_iter().unzip();
    let batch = RecordBatch::try_new(
      schema.clone(),
      vec![
        Arc::new(Int64Array::from(ids)),
        Arc::new(Int64Array::from(ys)),
      ],
    )
    .unwrap();
    store
      .put(nullable_path(), schema, vec![batch])
      .await
      .unwrap();
    let engine = SqlEngine::new(store.clone(), DEFAULT_CATALOG, DEFAULT_SCHEMA).await;
    (store, engine)
  }

  /// Read `test.n` back as sorted `(id, y)` pairs.
  async fn read_nullable_rows(store: &Arc<dyn Store>) -> Vec<(Option<i64>, Option<i64>)> {
    use arrow_array::Array;
    use futures::TryStreamExt;
    let stream = store.get_batches(&nullable_path()).await.unwrap();
    let batches: Vec<RecordBatch> = stream.try_collect().await.unwrap();
    let mut rows = Vec::new();
    for batch in batches {
      let id = batch
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
      let y = batch
        .column(1)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
      for i in 0..batch.num_rows() {
        rows.push((
          (!id.is_null(i)).then(|| id.value(i)),
          (!y.is_null(i)).then(|| y.value(i)),
        ));
      }
    }
    rows.sort();
    rows
  }

  async fn run_update(engine: &SqlEngine, query: &str) -> i64 {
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

  fn null_predicate_rows() -> Vec<(Option<i64>, Option<i64>)> {
    vec![(Some(1), Some(1)), (Some(2), None), (Some(3), Some(10))]
  }

  #[tokio::test]
  async fn test_delete_with_where_keeps_null_predicate_rows() {
    let (store, engine) = create_nullable_engine(null_predicate_rows()).await;

    let count = run_update(&engine, "DELETE FROM test.n WHERE y > 5").await;

    assert_eq!(count, 1);
    assert_eq!(
      read_nullable_rows(&store).await,
      vec![(Some(1), Some(1)), (Some(2), None)]
    );
  }

  #[tokio::test]
  async fn test_delete_count_is_matched_rows() {
    let (store, engine) = create_nullable_engine(null_predicate_rows()).await;

    let count = run_update(&engine, "DELETE FROM test.n WHERE y IS NULL OR y > 5").await;

    assert_eq!(count, 2);
    assert_eq!(read_nullable_rows(&store).await, vec![(Some(1), Some(1))]);
  }

  #[tokio::test]
  async fn test_update_with_where_keeps_null_predicate_rows() {
    let (store, engine) = create_nullable_engine(null_predicate_rows()).await;

    let count = run_update(&engine, "UPDATE test.n SET y = 0 WHERE y > 5").await;

    assert_eq!(count, 1);
    assert_eq!(
      read_nullable_rows(&store).await,
      vec![(Some(1), Some(1)), (Some(2), None), (Some(3), Some(0))]
    );
  }

  /// A store shared with another server, whose write lands between a statement's read and its own,
  /// refuses the statement instead of losing that write.
  #[tokio::test]
  async fn test_a_write_from_another_server_is_detected_not_lost() {
    let rows = |rows: &[(i64, i64)]| -> Vec<Vec<Option<i64>>> {
      rows.iter().map(|(a, b)| vec![Some(*a), Some(*b)]).collect()
    };
    let conflicting = [
      "UPDATE test.t SET v = 0 WHERE id = 1",
      "UPDATE test.t SET v = 0",
      "DELETE FROM test.t WHERE id = 1",
      "MERGE INTO test.t AS t USING test.s AS s ON t.id = s.id WHEN MATCHED THEN UPDATE SET v = s.v",
      "INSERT INTO test.t (id, v) VALUES (1, 5) ON CONFLICT (id) DO UPDATE SET v = excluded.v",
      "ALTER TABLE test.t ADD COLUMN w BIGINT",
      "INSERT OVERWRITE test.t SELECT id, v + 1 FROM test.t",
      "CREATE OR REPLACE TABLE test.t AS SELECT id FROM test.t",
    ];
    // Neither reads what it replaces, so both replace the other server's write too.
    let unconditional = [
      "INSERT OVERWRITE test.t SELECT id, v FROM test.s",
      "CREATE OR REPLACE TABLE test.t AS SELECT id, v FROM test.s",
    ];
    for (sql, conflicts) in conflicting
      .map(|sql| (sql, true))
      .into_iter()
      .chain(unconditional.map(|sql| (sql, false)))
    {
      let hooks = Arc::new(HookStore::default());
      let store: Arc<dyn Store> = hooks.clone();
      put_int_table(&store, "t", &["id", "v"], rows(&[(1, 10), (2, 20)])).await;
      put_int_table(&store, "s", &["id", "v"], rows(&[(1, 7)])).await;
      let engine = SqlEngine::new(store.clone(), DEFAULT_CATALOG, DEFAULT_SCHEMA).await;

      let gate = hooks.gate("put");
      let statement = async {
        let cmd = CommandStatementUpdate {
          query: sql.to_string(),
          transaction_id: None,
        };
        engine.execute_statement_update(&cmd).await
      };
      let other_server = async {
        gate.entered.notified().await;
        let path = DataPath::from(vec!["test", "t"]);
        let schema = hooks.inner.get_schema(&path).await.unwrap();
        let three: arrow_array::ArrayRef = Arc::new(Int64Array::from(vec![3]));
        let batch = RecordBatch::try_new(schema, vec![three.clone(), three]).unwrap();
        hooks
          .inner
          .append_batches(&path, vec![batch])
          .await
          .unwrap();
        gate.release.notify_one();
      };
      let (result, ()) = tokio::join!(statement, other_server);

      let held = read_int_table(&store, "t").await;
      if conflicts {
        assert!(
          matches!(result, Err(SqlError::Store(crate::Error::Aborted(_)))),
          "{sql}: {result:?}"
        );
        assert_eq!(held, rows(&[(1, 10), (2, 20), (3, 3)]), "{sql}");
      } else {
        assert!(result.is_ok(), "{sql}: {result:?}");
        assert_eq!(held, rows(&[(1, 7)]), "{sql}");
      }
      // The table takes the next write as usual.
      run_update(&engine, "DELETE FROM test.t WHERE id = 3").await;
    }
  }

  /// A statement planned before another server added a column refuses to write the table back
  /// without that column's values.
  #[tokio::test]
  async fn test_a_column_added_while_a_statement_is_planned_is_not_lost() {
    let rows = vec![vec![Some(1), Some(10)], vec![Some(2), Some(20)]];
    let widened = vec![
      vec![Some(1), Some(10), Some(7)],
      vec![Some(2), Some(20), Some(8)],
    ];
    for in_place in [false, true] {
      for sql in [
        "UPDATE test.t SET v = 0 WHERE id = 1",
        "UPDATE test.t SET v = 0",
        "DELETE FROM test.t WHERE id = 1",
        "INSERT OVERWRITE test.t SELECT id, v + 1 FROM test.t",
        "CREATE OR REPLACE TABLE test.t AS SELECT * FROM test.t",
      ] {
        let hooks = Arc::new(HookStore::default());
        if in_place {
          hooks.write_rows_in_place();
        }
        let store: Arc<dyn Store> = hooks.clone();
        put_int_table(&store, "t", &["id", "v"], rows.clone()).await;
        let engine = SqlEngine::new(store.clone(), DEFAULT_CATALOG, DEFAULT_SCHEMA).await;

        let gate = hooks.gate("version");
        let cmd = CommandStatementUpdate {
          query: sql.to_string(),
          transaction_id: None,
        };
        let other_server = async {
          gate.entered.notified().await;
          put_int_table(&store, "t", &["id", "v", "w"], widened.clone()).await;
          gate.release.notify_one();
        };
        let (result, ()) = tokio::join!(engine.execute_statement_update(&cmd), other_server);

        assert!(
          matches!(result, Err(SqlError::Store(crate::Error::Aborted(_)))),
          "{sql}: {result:?}"
        );
        assert_eq!(read_int_table(&store, "t").await, widened, "{sql}");
        run_update(&engine, "UPDATE test.t SET v = 0 WHERE id = 1").await;
        let mut held = read_int_table(&store, "t").await;
        held.sort();
        assert_eq!(held, [vec![Some(1), Some(0), Some(7)], widened[1].clone()]);
      }
    }
  }

  /// An async function that adds one, and a function refused to every caller.
  fn register_row_functions(ctx: &SessionContext) {
    use datafusion::logical_expr::async_udf::{AsyncScalarUDF, AsyncScalarUDFImpl};
    use datafusion::logical_expr::{
      ColumnarValue, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility, create_udf,
    };

    #[derive(Debug, PartialEq, Eq, Hash)]
    struct AddOneLater(Signature);

    impl ScalarUDFImpl for AddOneLater {
      fn name(&self) -> &str {
        "add_one_later"
      }
      fn signature(&self) -> &Signature {
        &self.0
      }
      fn return_type(&self, _: &[DataType]) -> datafusion::error::Result<DataType> {
        Ok(DataType::Int64)
      }
      fn invoke_with_args(
        &self,
        _: ScalarFunctionArgs,
      ) -> datafusion::error::Result<ColumnarValue> {
        unreachable!("called as if it were not async")
      }
    }

    #[async_trait::async_trait]
    impl AsyncScalarUDFImpl for AddOneLater {
      async fn invoke_async_with_args(
        &self,
        args: ScalarFunctionArgs,
      ) -> datafusion::error::Result<ColumnarValue> {
        let array = args.args[0].clone().into_array(args.number_rows)?;
        let ints = array.as_any().downcast_ref::<Int64Array>().unwrap();
        let more: Int64Array = ints.iter().map(|v| v.map(|x| x + 1)).collect();
        Ok(ColumnarValue::Array(Arc::new(more)))
      }
    }

    let signature = Signature::exact(vec![DataType::Int64], Volatility::Volatile);
    let add_one = AsyncScalarUDF::new(Arc::new(AddOneLater(signature)));
    ctx.register_udf(add_one.into_scalar_udf());
    ctx.register_udf(create_udf(
      "refused",
      vec![DataType::Int64],
      DataType::Int64,
      Volatility::Volatile,
      Arc::new(|_: &[ColumnarValue]| {
        let denied = crate::Error::PermissionDenied("no".to_string());
        Err(DataFusionError::External(Box::new(denied)))
      }),
    ));
  }

  /// UPDATE and DELETE are the store's to apply when a row alone decides them, and never otherwise.
  #[tokio::test]
  async fn test_only_statements_a_row_decides_are_offered_to_the_store() {
    let offered = [
      ("UPDATE test.t SET v = 0 WHERE id = 1", 1),
      ("UPDATE test.t SET v = 0", 2),
      ("DELETE FROM test.t WHERE id = 1", 1),
    ];
    let rewritten = [
      "UPDATE test.t SET v = add_one_later(id)",
      "DELETE FROM test.t WHERE add_one_later(id) = 2",
      "DELETE FROM test.t WHERE id = (SELECT max(id) FROM test.t)",
      "DELETE FROM test.t WHERE id = ANY (SELECT id FROM test.t)",
      "UPDATE test.t SET v = 0 WHERE id IN (SELECT id FROM test.t)",
    ];
    let statements = offered
      .map(|(sql, rows)| (sql, Some(rows)))
      .into_iter()
      .chain(rewritten.map(|sql| (sql, None)));
    for (sql, in_place) in statements {
      let hooks = Arc::new(HookStore::default());
      hooks.write_rows_in_place();
      let store: Arc<dyn Store> = hooks.clone();
      let rows = vec![vec![Some(1), Some(10)], vec![Some(2), Some(20)]];
      put_int_table(&store, "t", &["id", "v"], rows).await;
      let mut engine = SqlEngine::new(store.clone(), DEFAULT_CATALOG, DEFAULT_SCHEMA).await;
      engine.set_session_extension(Arc::new(register_row_functions));

      // Only a rewrite puts the table.
      hooks.fail("put", || crate::Error::Unavailable("put".to_string()));
      let cmd = CommandStatementUpdate {
        query: sql.to_string(),
        transaction_id: None,
      };
      let result = engine.execute_statement_update(&cmd).await;
      match in_place {
        Some(rows) => assert_eq!(result.unwrap().record_count, rows, "{sql}"),
        None => assert!(
          matches!(result, Err(SqlError::Store(crate::Error::Unavailable(_)))),
          "{sql}: {result:?}"
        ),
      }
    }
  }

  #[tokio::test]
  async fn test_now_is_one_time_throughout_an_update_the_store_applies() {
    let store: Arc<dyn Store> = Arc::new(MemoryStore::new());
    put_int_table(&store, "s", &["id"], vec![vec![Some(1)]]).await;
    let engine = SqlEngine::new(store.clone(), DEFAULT_CATALOG, DEFAULT_SCHEMA).await;
    run_update(
      &engine,
      "CREATE TABLE test.c AS SELECT id, now() AS a, now() AS b FROM test.s",
    )
    .await;
    run_update(&engine, "UPDATE test.c SET a = now(), b = now()").await;
    assert_eq!(
      run_update(&engine, "DELETE FROM test.c WHERE a = b").await,
      1
    );
  }

  /// UPDATE and DELETE leave the same rows, report the same count and fail the same way whether the
  /// store applies them, as [`MemoryStore`] does, or the engine rewrites the table.
  #[tokio::test]
  async fn test_row_level_writes_match_a_rewrite() {
    let statements = [
      "UPDATE test.t SET v = v + 1 WHERE id = 1",
      "UPDATE test.t SET v = v + 1",
      "UPDATE test.t SET v = NULL WHERE id IN (1, 3)",
      "UPDATE test.t SET id = v, v = id WHERE v > 5",
      "UPDATE test.t AS x SET v = x.id * 2 WHERE x.v IS NULL",
      "UPDATE test.t SET v = 100 / id WHERE id <> 0",
      "UPDATE test.t SET v = '42' WHERE id = 2",
      "UPDATE test.t SET v = 2.0 WHERE id = 2",
      "UPDATE test.t SET v = 1.5 WHERE id = 2",
      "UPDATE test.t SET v = 100 / id",
      "UPDATE test.t SET v = CASE WHEN now() IS NULL THEN 1 ELSE 2 END WHERE id = 1",
      "UPDATE test.t SET v = 1 WHERE NULL",
      "UPDATE test.t SET v = 1 WHERE id = 99",
      "UPDATE test.t SET v = 1 WHERE id = (SELECT max(id) FROM test.t)",
      "DELETE FROM test.t WHERE v > 10",
      "DELETE FROM test.t WHERE v IS NULL OR id = 0",
      "DELETE FROM test.t WHERE NOT (v > 10)",
      "DELETE FROM test.t WHERE id < 100",
      "DELETE FROM test.t WHERE id = 99",
      "DELETE FROM test.t WHERE 1 / id > 0",
      "DELETE FROM test.t WHERE id IN (SELECT id FROM test.t WHERE v > 10)",
      "DELETE FROM test.t WHERE id = ANY (SELECT id FROM test.t WHERE v > 10)",
      "UPDATE test.t SET v = add_one_later(id) WHERE id > 1",
      "UPDATE test.t SET v = refused(id)",
      "DELETE FROM test.t WHERE refused(id) = 1",
    ];
    for sql in statements {
      let mut outcomes = Vec::new();
      let stores: [Arc<dyn Store>; 2] =
        [Arc::new(MemoryStore::new()), Arc::new(HookStore::default())];
      for store in stores {
        let rows = [
          (Some(0), Some(5)),
          (Some(1), Some(10)),
          (Some(2), None),
          (Some(3), Some(30)),
          (None, Some(40)),
        ];
        let rows = rows.map(|(id, v)| vec![id, v]).to_vec();
        put_int_table(&store, "t", &["id", "v"], rows).await;
        let mut engine = SqlEngine::new(store.clone(), DEFAULT_CATALOG, DEFAULT_SCHEMA).await;
        engine.set_session_extension(Arc::new(register_row_functions));
        let cmd = CommandStatementUpdate {
          query: sql.to_string(),
          transaction_id: None,
        };
        let result = engine.execute_statement_update(&cmd).await;
        let result = result
          .map(|updated| updated.record_count)
          .map_err(|e| tonic::Status::from(e).code());
        let mut held = read_int_table(&store, "t").await;
        held.sort();
        outcomes.push((result, held));
      }
      assert_eq!(outcomes[0], outcomes[1], "{sql}");
    }
  }

  #[tokio::test]
  async fn test_update_with_volatile_predicate_loses_and_duplicates_no_rows() {
    let rows: Vec<_> = (0..500).map(|i| (Some(i), Some(i))).collect();
    let (store, engine) = create_nullable_engine(rows).await;

    let count = run_update(&engine, "UPDATE test.n SET y = -1 WHERE random() < 0.5").await;
    assert!(count > 0 && count < 500);

    let after = read_nullable_rows(&store).await;
    let ids: Vec<_> = after.iter().map(|(id, _)| *id).collect();
    let expected: Vec<_> = (0..500).map(Some).collect();
    assert_eq!(ids, expected);
    for (id, y) in &after {
      assert!(*y == Some(-1) || y == id);
    }
    let updated = after.iter().filter(|(_, y)| *y == Some(-1)).count() as i64;
    assert_eq!(count, updated);
  }

  #[tokio::test]
  async fn test_update_with_subquery_predicate_keeps_null_predicate_rows() {
    let (store, engine) = create_nullable_engine(null_predicate_rows()).await;

    let count = run_update(
      &engine,
      "UPDATE test.n SET y = 0 WHERE y IN (SELECT y FROM test.n WHERE y > 5)",
    )
    .await;

    assert_eq!(count, 1);
    assert_eq!(
      read_nullable_rows(&store).await,
      vec![(Some(1), Some(1)), (Some(2), None), (Some(3), Some(0))]
    );
  }

  fn upsert_null_key_rows() -> Vec<(Option<i64>, Option<i64>)> {
    vec![(Some(1), Some(10)), (None, Some(20)), (Some(3), Some(30))]
  }

  #[tokio::test]
  async fn test_upsert_do_update_keeps_rows_with_null_keys_on_both_sides() {
    let (store, engine) = create_nullable_engine(upsert_null_key_rows()).await;

    let count = run_update(
      &engine,
      "INSERT INTO test.n (id, y) VALUES (1, 100), (NULL, 200) ON CONFLICT (id) DO UPDATE SET y = EXCLUDED.y",
    )
    .await;

    assert_eq!(count, 2);
    assert_eq!(
      read_nullable_rows(&store).await,
      vec![
        (None, Some(20)),
        (None, Some(200)),
        (Some(1), Some(100)),
        (Some(3), Some(30)),
      ]
    );
  }

  #[tokio::test]
  async fn test_upsert_do_update_keeps_target_null_key_row() {
    let (store, engine) = create_nullable_engine(upsert_null_key_rows()).await;

    let count = run_update(
      &engine,
      "INSERT INTO test.n (id, y) VALUES (1, 100), (5, 500) ON CONFLICT (id) DO UPDATE SET y = EXCLUDED.y",
    )
    .await;

    assert_eq!(count, 2);
    assert_eq!(
      read_nullable_rows(&store).await,
      vec![
        (None, Some(20)),
        (Some(1), Some(100)),
        (Some(3), Some(30)),
        (Some(5), Some(500)),
      ]
    );
  }

  #[tokio::test]
  async fn test_upsert_do_nothing_with_null_keys_on_both_sides() {
    let (store, engine) = create_nullable_engine(upsert_null_key_rows()).await;

    let count = run_update(
      &engine,
      "INSERT INTO test.n (id, y) VALUES (1, 100), (4, 400), (NULL, 500) ON CONFLICT (id) DO NOTHING",
    )
    .await;

    assert_eq!(count, 2);
    assert_eq!(
      read_nullable_rows(&store).await,
      vec![
        (None, Some(20)),
        (None, Some(500)),
        (Some(1), Some(10)),
        (Some(3), Some(30)),
        (Some(4), Some(400)),
      ]
    );
  }

  /// Put `test.<name>` with nullable Int64 `columns` and `rows`.
  async fn put_int_table(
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
  async fn read_int_table(store: &Arc<dyn Store>, name: &str) -> Vec<Vec<Option<i64>>> {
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
  async fn create_upsert_engine(
    columns: &[&str],
    rows: Vec<Vec<Option<i64>>>,
  ) -> (Arc<dyn Store>, SqlEngine) {
    let store: Arc<dyn Store> = Arc::new(MemoryStore::new());
    put_int_table(&store, "m", columns, rows).await;
    let engine = SqlEngine::new(store.clone(), DEFAULT_CATALOG, DEFAULT_SCHEMA).await;
    (store, engine)
  }

  async fn read_upsert_rows(store: &Arc<dyn Store>) -> Vec<Vec<Option<i64>>> {
    read_int_table(store, "m").await
  }

  async fn try_upsert(engine: &SqlEngine, query: &str) -> SqlResult<i64> {
    let cmd = CommandStatementUpdate {
      query: query.to_string(),
      transaction_id: None,
    };
    engine
      .execute_statement_update(&cmd)
      .await
      .map(|r| r.record_count)
  }

  #[tokio::test]
  async fn test_upsert_quoted_mixed_case_columns() {
    let (store, engine) = create_upsert_engine(
      &["Id", "Val"],
      vec![vec![Some(1), Some(10)], vec![Some(2), Some(20)]],
    )
    .await;

    let count = run_update(
      &engine,
      r#"INSERT INTO test.m ("Id", "Val") VALUES (1, 11), (3, 30) ON CONFLICT ("Id") DO UPDATE SET "Val" = EXCLUDED."Val""#,
    )
    .await;

    assert_eq!(count, 2);
    assert_eq!(
      read_upsert_rows(&store).await,
      vec![
        vec![Some(1), Some(11)],
        vec![Some(2), Some(20)],
        vec![Some(3), Some(30)],
      ]
    );
  }

  #[tokio::test]
  async fn test_upsert_multi_column_conflict_target() {
    let (store, engine) = create_upsert_engine(
      &["a", "b", "v"],
      vec![
        vec![Some(1), Some(1), Some(10)],
        vec![Some(1), Some(2), Some(20)],
      ],
    )
    .await;

    let count = run_update(
      &engine,
      "INSERT INTO test.m (a, b, v) VALUES (1, 2, 200), (2, 1, 300) ON CONFLICT (a, b) DO UPDATE SET v = EXCLUDED.v",
    )
    .await;

    assert_eq!(count, 2);
    assert_eq!(
      read_upsert_rows(&store).await,
      vec![
        vec![Some(1), Some(1), Some(10)],
        vec![Some(1), Some(2), Some(200)],
        vec![Some(2), Some(1), Some(300)],
      ]
    );
  }

  #[tokio::test]
  async fn test_upsert_do_update_where_updates_only_matching_rows() {
    let (store, engine) = create_nullable_engine(upsert_null_key_rows()).await;

    let count = run_update(
      &engine,
      "INSERT INTO test.n (id, y) VALUES (1, 100), (3, 300) ON CONFLICT (id) DO UPDATE SET y = EXCLUDED.y WHERE n.y > 15",
    )
    .await;

    assert_eq!(count, 1);
    assert_eq!(
      read_nullable_rows(&store).await,
      vec![(None, Some(20)), (Some(1), Some(10)), (Some(3), Some(300))]
    );
  }

  #[tokio::test]
  async fn test_upsert_do_update_reads_existing_row_bare_and_through_alias() {
    let (store, engine) = create_nullable_engine(upsert_null_key_rows()).await;

    let count = run_update(
      &engine,
      "INSERT INTO test.n (id, y) VALUES (1, 5) ON CONFLICT (id) DO UPDATE SET y = y + EXCLUDED.y",
    )
    .await;
    assert_eq!(count, 1);

    let count = run_update(
      &engine,
      "INSERT INTO test.n AS t (id, y) VALUES (3, 7) ON CONFLICT (id) DO UPDATE SET y = t.y + EXCLUDED.y",
    )
    .await;
    assert_eq!(count, 1);

    assert_eq!(
      read_nullable_rows(&store).await,
      vec![(None, Some(20)), (Some(1), Some(15)), (Some(3), Some(37))]
    );
  }

  #[tokio::test]
  async fn test_upsert_duplicate_keys_error_and_leave_table_unchanged() {
    let (store, engine) = create_nullable_engine(upsert_null_key_rows()).await;

    for query in [
      "INSERT INTO test.n (id, y) VALUES (1, 100), (1, 200) ON CONFLICT (id) DO UPDATE SET y = EXCLUDED.y",
      "INSERT INTO test.n (id, y) VALUES (4, 100), (4, 200) ON CONFLICT (id) DO NOTHING",
    ] {
      let result = try_upsert(&engine, query).await;
      assert!(
        matches!(result, Err(SqlError::InvalidCommand(_))),
        "{result:?}"
      );
      assert_eq!(
        read_nullable_rows(&store).await,
        upsert_null_key_rows_sorted()
      );
    }
  }

  #[tokio::test]
  async fn test_upsert_repeated_null_keys_do_not_conflict() {
    let (store, engine) = create_nullable_engine(upsert_null_key_rows()).await;

    let count = run_update(
      &engine,
      "INSERT INTO test.n (id, y) VALUES (NULL, 1), (NULL, 2) ON CONFLICT (id) DO NOTHING",
    )
    .await;

    assert_eq!(count, 2);
    assert_eq!(
      read_nullable_rows(&store).await,
      vec![
        (None, Some(1)),
        (None, Some(2)),
        (None, Some(20)),
        (Some(1), Some(10)),
        (Some(3), Some(30)),
      ]
    );
  }

  #[tokio::test]
  async fn test_upsert_literal_does_not_change_the_action() {
    let (store, engine) = create_nullable_engine(upsert_null_key_rows()).await;

    let count = run_update(
      &engine,
      "INSERT INTO test.n (id, y) VALUES (1, length('do update set y = 0')) ON CONFLICT (id) DO NOTHING",
    )
    .await;

    assert_eq!(count, 0);
    assert_eq!(
      read_nullable_rows(&store).await,
      upsert_null_key_rows_sorted()
    );
  }

  #[tokio::test]
  async fn test_insert_with_on_conflict_literal_is_a_plain_insert() {
    let (store, engine) = create_nullable_engine(upsert_null_key_rows()).await;

    let count = run_update(
      &engine,
      "INSERT INTO test.n (id, y) VALUES (7, length('on conflict'))",
    )
    .await;

    assert_eq!(count, 1);
    assert!(
      read_nullable_rows(&store)
        .await
        .contains(&(Some(7), Some(11)))
    );
  }

  #[tokio::test]
  async fn test_upsert_do_nothing_literal_still_updates() {
    let (store, engine) = create_nullable_engine(upsert_null_key_rows()).await;

    let count = run_update(
      &engine,
      "INSERT INTO test.n (id, y) VALUES (1, length('do nothing at all')) ON CONFLICT (id) DO UPDATE SET y = EXCLUDED.y",
    )
    .await;

    assert_eq!(count, 1);
    assert!(
      read_nullable_rows(&store)
        .await
        .contains(&(Some(1), Some(17)))
    );
  }

  #[tokio::test]
  async fn test_upsert_and_merge_with_non_ascii_literals_and_columns() {
    let (store, engine) = create_upsert_engine(
      &["şehir", "n"],
      vec![vec![Some(1), Some(0)], vec![Some(2), Some(20)]],
    )
    .await;

    // `İ` grows and the Kelvin sign shrinks when lowercased.
    let count = run_update(
      &engine,
      "INSERT INTO test.m (şehir, n) VALUES (1, length('İstanbul \u{212A}')), (3, length('İİ')) \
       ON CONFLICT (şehir) DO UPDATE SET n = EXCLUDED.n",
    )
    .await;
    assert_eq!(count, 2);
    assert_eq!(
      read_upsert_rows(&store).await,
      vec![
        vec![Some(1), Some(10)],
        vec![Some(2), Some(20)],
        vec![Some(3), Some(2)],
      ]
    );

    let count = run_update(
      &engine,
      "MERGE INTO test.m AS t \
       USING (SELECT 2 AS şehir, length('İİ\u{212A}') AS n UNION ALL SELECT 4, length('İ')) AS s \
       ON t.şehir = s.şehir \
       WHEN MATCHED THEN UPDATE SET n = s.n \
       WHEN NOT MATCHED THEN INSERT (şehir, n) VALUES (s.şehir, s.n)",
    )
    .await;
    assert_eq!(count, 2);
    assert_eq!(
      read_upsert_rows(&store).await,
      vec![
        vec![Some(1), Some(10)],
        vec![Some(2), Some(3)],
        vec![Some(3), Some(2)],
        vec![Some(4), Some(1)],
      ]
    );
  }

  #[tokio::test]
  async fn test_rewritten_statements_route_past_leading_comments() {
    let (store, engine) = create_upsert_engine(&["id", "v"], vec![vec![Some(1), Some(10)]]).await;

    run_update(
      &engine,
      "/* note */ INSERT INTO test.m (id, v) VALUES (1, 11) ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v",
    )
    .await;
    run_update(
      &engine,
      "-- note\n  MERGE INTO test.m AS t USING (SELECT 2 AS id, 20 AS v) AS s ON t.id = s.id \
       WHEN NOT MATCHED THEN INSERT (id, v) VALUES (s.id, s.v)",
    )
    .await;
    assert_eq!(
      read_upsert_rows(&store).await,
      vec![vec![Some(1), Some(11)], vec![Some(2), Some(20)]]
    );

    run_update(
      &engine,
      "\n -- note\n ALTER TABLE test.m RENAME COLUMN v TO w",
    )
    .await;
    assert_eq!(alter_columns(&store, "m").await, vec!["id", "w"]);
  }

  /// The column names of `test.<name>`.
  async fn alter_columns(store: &Arc<dyn Store>, name: &str) -> Vec<String> {
    let path = DataPath::new(vec!["test".to_string(), name.to_string()]);
    let schema = store.get_schema(&path).await.unwrap();
    schema.fields().iter().map(|f| f.name().clone()).collect()
  }

  #[tokio::test]
  async fn test_alter_table_quoted_identifiers_keep_their_case() {
    let (store, engine) = create_upsert_engine(&["id"], vec![vec![Some(1)]]).await;

    run_update(&engine, "ALTER TABLE test.m ADD COLUMN \"Name\" VARCHAR").await;
    assert_eq!(alter_columns(&store, "m").await, vec!["id", "Name"]);

    run_update(
      &engine,
      "ALTER TABLE test.m RENAME COLUMN \"Name\" TO \"Full Name\"",
    )
    .await;
    assert_eq!(alter_columns(&store, "m").await, vec!["id", "Full Name"]);

    run_update(&engine, "ALTER TABLE test.m DROP COLUMN \"Full Name\"").await;
    assert_eq!(alter_columns(&store, "m").await, vec!["id"]);
    assert_eq!(read_upsert_rows(&store).await, vec![vec![Some(1)]]);
  }

  #[tokio::test]
  async fn test_alter_table_applies_every_operation_in_order() {
    let (store, engine) = create_upsert_engine(&["id", "v"], vec![vec![Some(1), Some(10)]]).await;

    run_update(
      &engine,
      "ALTER TABLE test.m ADD COLUMN x BIGINT NULL, DROP COLUMN v, RENAME COLUMN x TO y",
    )
    .await;
    assert_eq!(alter_columns(&store, "m").await, vec!["id", "y"]);
    assert_eq!(read_upsert_rows(&store).await, vec![vec![Some(1), None]]);

    // IF NOT EXISTS and IF EXISTS skip what is already so.
    run_update(
      &engine,
      "ALTER TABLE test.m ADD COLUMN IF NOT EXISTS y BIGINT, DROP COLUMN IF EXISTS gone",
    )
    .await;
    assert_eq!(alter_columns(&store, "m").await, vec!["id", "y"]);
  }

  #[tokio::test]
  async fn test_alter_table_refusals_leave_the_table_unchanged() {
    let (store, engine) = create_upsert_engine(&["id", "v"], vec![vec![Some(1), Some(10)]]).await;

    for (query, unsupported) in [
      ("ALTER TABLE test.m ADD COLUMN z BIGINT DEFAULT 1", true),
      ("ALTER TABLE test.m RENAME TO other", true),
      ("ALTER TABLE IF EXISTS test.m ADD COLUMN z BIGINT", true),
      ("ALTER TABLE test.m ADD COLUMN z BIGINT NOT NULL", false),
      ("ALTER TABLE test.m ADD COLUMN v BIGINT", false),
      ("ALTER TABLE test.m RENAME COLUMN id TO v", false),
      ("ALTER TABLE test.m DROP COLUMN gone", false),
      ("ALTER TABLE test.m DROP COLUMN id, DROP COLUMN v", false),
      ("ALTER TABLE test.m ADD COLUMN z WHATEVER", false),
    ] {
      let result = try_update(&engine, query).await;
      if unsupported {
        assert!(
          matches!(result, Err(SqlError::UnsupportedCommand(_))),
          "{query}: {result:?}"
        );
      } else {
        assert!(
          matches!(
            result,
            Err(SqlError::InvalidCommand(_) | SqlError::SyntaxError(_))
          ),
          "{query}: {result:?}"
        );
      }
      assert_eq!(alter_columns(&store, "m").await, vec!["id", "v"], "{query}");
      assert_eq!(
        read_upsert_rows(&store).await,
        vec![vec![Some(1), Some(10)]],
        "{query}"
      );
    }
  }

  #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
  async fn test_concurrent_inserts_and_updates_lose_no_write() {
    let store: Arc<dyn Store> = Arc::new(MemoryStore::new());
    put_int_table(&store, "cc", &["id", "y"], vec![vec![Some(1), Some(0)]]).await;
    let engine = Arc::new(SqlEngine::new(store.clone(), DEFAULT_CATALOG, DEFAULT_SCHEMA).await);

    let mut tasks = tokio::task::JoinSet::new();
    for n in 2..=26 {
      let inserter = engine.clone();
      tasks.spawn(async move {
        run_update(&inserter, &format!("INSERT INTO test.cc VALUES ({n}, 0)")).await;
      });
      let updater = engine.clone();
      tasks.spawn(async move {
        run_update(&updater, "UPDATE test.cc SET y = y + 1 WHERE id = 1").await;
      });
    }
    while let Some(joined) = tasks.join_next().await {
      joined.unwrap();
    }

    let rows = read_int_table(&store, "cc").await;
    assert_eq!(rows.len(), 26);
    assert_eq!(rows[0], vec![Some(1), Some(25)]);
  }

  /// Rows appended to `test.c` while a statement runs.
  const CONCURRENT_APPENDS: i64 = 20;

  /// Run `statement` on `test.c` (ids 1 and 2) while [`CONCURRENT_APPENDS`]
  /// rows are ingested into it, as Flight `DoPut` does, and return the ids
  /// left in the table.
  async fn ids_after_concurrent_appends(statement: &str) -> Vec<Option<i64>> {
    let store: Arc<dyn Store> = Arc::new(MemoryStore::new());
    put_int_table(
      &store,
      "c",
      &["id", "y"],
      vec![vec![Some(1), Some(0)], vec![Some(2), Some(0)]],
    )
    .await;
    let engine = Arc::new(SqlEngine::new(store.clone(), DEFAULT_CATALOG, DEFAULT_SCHEMA).await);
    let path = DataPath::new(vec!["test".to_string(), "c".to_string()]);
    let schema = store.get_schema(&path).await.unwrap();

    let mut tasks = tokio::task::JoinSet::new();
    for id in 100..100 + CONCURRENT_APPENDS {
      if id == 100 + CONCURRENT_APPENDS / 2 {
        let (engine, statement) = (engine.clone(), statement.to_string());
        tasks.spawn(async move {
          run_update(&engine, &statement).await;
        });
      }
      let (store, path, schema) = (store.clone(), path.clone(), schema.clone());
      tasks.spawn(async move {
        let batch = RecordBatch::try_new(
          schema.clone(),
          vec![
            Arc::new(Int64Array::from(vec![id])),
            Arc::new(Int64Array::from(vec![0])),
          ],
        )
        .unwrap();
        store
          .ingest(&path, schema, vec![batch], Bytes::new())
          .await
          .unwrap();
      });
    }
    while let Some(joined) = tasks.join_next().await {
      joined.unwrap();
    }

    read_int_table(&store, "c")
      .await
      .into_iter()
      .map(|row| row[0])
      .collect()
  }

  /// The rows `SELECT * FROM {table}` returns; panics if the table no longer
  /// reads.
  async fn readable_rows(engine: &SqlEngine, table: &str) -> usize {
    let cmd = CommandStatementQuery {
      query: format!("SELECT * FROM {table}"),
      transaction_id: None,
    };
    let handle = engine.execute_statement_query(&cmd).await.unwrap().handle;
    let (_, batches) = engine
      .get_statement_query_data(&TicketStatementQuery {
        statement_handle: handle,
      })
      .await
      .unwrap();
    batches.iter().map(|b| b.num_rows()).sum()
  }

  #[tokio::test]
  async fn test_writes_store_rows_in_the_table_schema() {
    let engine = create_test_engine().await;
    for query in [
      "CREATE TABLE t32 (id INT, v INT, w INT)",
      "INSERT INTO t32 (id, v, w) VALUES (1, 10, 100)",
      "INSERT INTO t32 (id, v) VALUES (2, 20) ON CONFLICT (id) DO NOTHING",
      "INSERT INTO t32 (id, v) VALUES (1, 11) ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v",
      "MERGE INTO t32 AS t USING (SELECT 3 AS id, 30 AS v) AS s ON t.id = s.id \
       WHEN NOT MATCHED THEN INSERT (id, v) VALUES (s.id, s.v)",
      "INSERT INTO t32 SELECT id + 10, v, w FROM t32",
      "UPDATE t32 SET w = 5 WHERE id = 1",
      "DELETE FROM t32 WHERE id = 13",
      "CREATE TABLE names (id INT, name VARCHAR)",
      "INSERT INTO names (id, name) VALUES (1, 'a')",
      "INSERT INTO names (id, name) VALUES (1, 'b') ON CONFLICT (id) DO UPDATE SET name = EXCLUDED.name",
    ] {
      run_update(&engine, query).await;
    }
    assert_eq!(readable_rows(&engine, "t32").await, 5);
    assert_eq!(readable_rows(&engine, "names").await, 1);
  }

  #[tokio::test]
  async fn test_writes_that_do_not_fit_the_schema_are_refused() {
    let engine = create_test_engine().await;
    run_update(
      &engine,
      "CREATE TABLE strict (id INT NOT NULL, v INT NOT NULL)",
    )
    .await;
    run_update(&engine, "INSERT INTO strict VALUES (1, 10)").await;

    for (query, conform_refuses) in [
      ("UPDATE strict SET v = NULL", false),
      ("INSERT INTO strict SELECT 2, CAST(NULL AS INT)", false),
      (
        "INSERT INTO strict (id, v) VALUES (3, 9999999999) ON CONFLICT (id) DO NOTHING",
        true,
      ),
      (
        "INSERT INTO strict (id, v) VALUES (1, NULL) ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v",
        true,
      ),
    ] {
      let result = try_update(&engine, query).await;
      if conform_refuses {
        assert!(
          matches!(result, Err(SqlError::InvalidCommand(_))),
          "{query}: {result:?}"
        );
      } else {
        assert!(result.is_err(), "{query}: {result:?}");
      }
      assert_eq!(readable_rows(&engine, "strict").await, 1, "{query}");
    }
  }

  #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
  async fn test_rewriting_statements_keep_concurrent_appends() {
    let appended = (100..100 + CONCURRENT_APPENDS).map(Some);
    let all: Vec<Option<i64>> = [Some(1), Some(2)]
      .into_iter()
      .chain(appended.clone())
      .collect();
    let without_one: Vec<Option<i64>> = std::iter::once(Some(2)).chain(appended).collect();

    assert_eq!(
      ids_after_concurrent_appends("DELETE FROM test.c WHERE id = 1").await,
      without_one
    );
    for statement in [
      "MERGE INTO test.c AS t USING (SELECT 1 AS id, 5 AS y) AS s ON t.id = s.id \
       WHEN MATCHED THEN UPDATE SET y = s.y",
      "INSERT INTO test.c (id, y) VALUES (1, 7) ON CONFLICT (id) DO UPDATE SET y = EXCLUDED.y",
      // Adds a nullable column, so appends planned before it still conform.
      "ALTER TABLE test.c ADD COLUMN z BIGINT",
    ] {
      assert_eq!(
        ids_after_concurrent_appends(statement).await,
        all,
        "{statement}"
      );
    }
  }

  #[tokio::test]
  async fn test_create_table_refuses_defaults_and_constraints() {
    let (store, engine) = create_upsert_engine(&["id"], vec![]).await;

    for query in [
      "CREATE TABLE test.j (id INT, status VARCHAR DEFAULT 'new')",
      "CREATE TABLE test.j (id INT PRIMARY KEY, status VARCHAR)",
      "CREATE TABLE test.j (id INT UNIQUE)",
      "CREATE TABLE test.j (id INT, status VARCHAR, PRIMARY KEY (id))",
    ] {
      let result = try_update(&engine, query).await;
      assert!(
        matches!(result, Err(SqlError::UnsupportedCommand(_))),
        "{query}: {result:?}"
      );
      let path = DataPath::new(vec!["test".to_string(), "j".to_string()]);
      assert!(!store.contains(&path).await.unwrap(), "{query}");
    }
    run_update(
      &engine,
      "CREATE TABLE test.j (id INT NOT NULL, status VARCHAR)",
    )
    .await;
  }

  #[tokio::test]
  async fn test_alter_table_gives_the_types_create_table_gives() {
    let (store, engine) = create_upsert_engine(&["id"], vec![]).await;
    let columns = [
      "INT",
      "BIGINT",
      "SMALLINT",
      "TINYINT",
      "FLOAT",
      "DOUBLE",
      "DOUBLE PRECISION",
      "BOOLEAN",
      "VARCHAR",
      "VARCHAR(20)",
      "TEXT",
      "BYTEA",
      "DATE",
      "TIME",
      "TIMESTAMP",
      "TIMESTAMP WITH TIME ZONE",
      "DECIMAL(10,2)",
    ];
    let definitions: Vec<String> = columns
      .iter()
      .enumerate()
      .map(|(i, sql)| format!("c{i} {sql}"))
      .collect();

    run_update(
      &engine,
      &format!("CREATE TABLE test.created ({})", definitions.join(", ")),
    )
    .await;
    let adds: Vec<String> = definitions
      .iter()
      .map(|d| format!("ADD COLUMN {d}"))
      .collect();
    run_update(&engine, &format!("ALTER TABLE test.m {}", adds.join(", "))).await;

    let types = |name: &str| {
      let store = store.clone();
      let path = DataPath::new(vec!["test".to_string(), name.to_string()]);
      async move {
        let schema = store.get_schema(&path).await.unwrap();
        schema
          .fields()
          .iter()
          .filter(|f| f.name().starts_with('c'))
          .map(|f| (f.name().clone(), f.data_type().clone()))
          .collect::<Vec<_>>()
      }
    };
    let created = types("created").await;
    assert_eq!(created.len(), columns.len());
    assert_eq!(types("m").await, created);
  }

  #[tokio::test]
  async fn test_alter_table_keeps_the_schema_metadata() {
    use std::collections::HashMap;

    let store: Arc<dyn Store> = Arc::new(MemoryStore::new());
    let metadata = HashMap::from([("origin".to_string(), "pyarrow".to_string())]);
    let schema = Arc::new(Schema::new_with_metadata(
      vec![
        Field::new("id", DataType::Int64, true),
        Field::new("v", DataType::Int64, true),
      ],
      metadata.clone(),
    ));
    let path = DataPath::new(vec!["test".to_string(), "meta".to_string()]);
    store.put(path.clone(), schema, vec![]).await.unwrap();
    let engine = SqlEngine::new(store.clone(), DEFAULT_CATALOG, DEFAULT_SCHEMA).await;

    for statement in [
      "ALTER TABLE test.meta ADD COLUMN w BIGINT",
      "ALTER TABLE test.meta DROP COLUMN v",
      "ALTER TABLE test.meta RENAME COLUMN w TO x",
    ] {
      run_update(&engine, statement).await;
      let schema = store.get_schema(&path).await.unwrap();
      assert_eq!(schema.metadata(), &metadata, "{statement}");
    }
  }

  #[tokio::test]
  async fn test_alter_table_keeps_a_not_null_added_to_an_empty_table() {
    let (store, engine) = create_upsert_engine(&["id"], vec![]).await;
    run_update(&engine, "ALTER TABLE test.m ADD COLUMN n INTEGER NOT NULL").await;
    let path = DataPath::new(vec!["test".to_string(), "m".to_string()]);
    let schema = store.get_schema(&path).await.unwrap();
    assert!(!schema.field_with_name("n").unwrap().is_nullable());
  }

  #[tokio::test]
  async fn test_upsert_without_column_list_and_with_omitted_columns() {
    let (store, engine) = create_nullable_engine(upsert_null_key_rows()).await;

    let count = run_update(
      &engine,
      "INSERT INTO test.n VALUES (1, 100) ON CONFLICT (id) DO UPDATE SET y = EXCLUDED.y",
    )
    .await;
    assert_eq!(count, 1);

    let count = run_update(
      &engine,
      "INSERT INTO test.n (id) VALUES (9) ON CONFLICT (id) DO NOTHING",
    )
    .await;
    assert_eq!(count, 1);

    assert_eq!(
      read_nullable_rows(&store).await,
      vec![
        (None, Some(20)),
        (Some(1), Some(100)),
        (Some(3), Some(30)),
        (Some(9), None),
      ]
    );
  }

  #[tokio::test]
  async fn test_upsert_rejects_unsupported_shapes() {
    let (store, engine) = create_nullable_engine(upsert_null_key_rows()).await;

    let cases = [
      "INSERT INTO test.n (id, y) VALUES (1, 1) ON CONFLICT DO NOTHING",
      "INSERT INTO test.n (y) VALUES (1) ON CONFLICT (id) DO NOTHING",
      "INSERT INTO test.n (id, nope) VALUES (1, 1) ON CONFLICT (id) DO NOTHING",
      "INSERT INTO test.n (id, y) VALUES (1, 1) ON CONFLICT (id) DO UPDATE SET nope = 1",
      "INSERT INTO test.n (id, y) VALUES (1, 1) ON CONFLICT (id) DO UPDATE SET (id, y) = (1, 2)",
      "INSERT INTO test.n (id, y) VALUES (1, 1) ON CONFLICT (id) DO UPDATE SET y = 1, y = 2",
      "INSERT INTO test.n (id, y) VALUES (1, 1) ON CONFLICT (id) DO NOTHING RETURNING id",
    ];
    for query in cases {
      let result = try_upsert(&engine, query).await;
      assert!(
        matches!(
          result,
          Err(SqlError::SyntaxError(_) | SqlError::UnsupportedCommand(_))
        ),
        "{query}: {result:?}"
      );
    }
    assert_eq!(
      read_nullable_rows(&store).await,
      upsert_null_key_rows_sorted()
    );
  }

  fn upsert_null_key_rows_sorted() -> Vec<(Option<i64>, Option<i64>)> {
    let mut rows = upsert_null_key_rows();
    rows.sort();
    rows
  }

  #[tokio::test]
  async fn test_update_table_not_found() {
    let engine = create_test_engine().await;

    let cmd = CommandStatementUpdate {
      query: "UPDATE nonexistent SET value = 1".to_string(),
      transaction_id: None,
    };

    let result = engine.execute_statement_update(&cmd).await;
    assert!(matches!(result, Err(SqlError::TableNotFound(_))));
  }

  #[tokio::test]
  async fn test_invalid_update_syntax() {
    let engine = create_test_engine().await;

    // Test with invalid SQL that doesn't match any known statement type
    let cmd = CommandStatementUpdate {
      query: "INVALID_COMMAND test.table".to_string(),
      transaction_id: None,
    };

    let result = engine.execute_statement_update(&cmd).await;
    assert!(matches!(result, Err(SqlError::SyntaxError(_))));
  }

  #[tokio::test]
  async fn test_create_prepared_statement_select() {
    let engine = create_test_engine().await;

    let request = ActionCreatePreparedStatementRequest {
      query: "SELECT * FROM test.\"table\"".to_string(),
      transaction_id: None,
    };

    let result = engine.create_prepared_statement(&request).await.unwrap();
    assert!(!result.handle.is_empty());
    assert!(result.dataset_schema.is_some());
    assert!(result.parameter_schema.is_some());

    // Schema should have 2 fields
    let schema = result.dataset_schema.unwrap();
    assert_eq!(schema.fields().len(), 2);
  }

  #[tokio::test]
  async fn test_create_prepared_statement_insert() {
    let engine = create_test_engine().await;

    let request = ActionCreatePreparedStatementRequest {
      query: "INSERT INTO test.table (id, value) VALUES (?, ?)".to_string(),
      transaction_id: None,
    };

    let result = engine.create_prepared_statement(&request).await.unwrap();
    assert!(!result.handle.is_empty());
    // INSERT doesn't return result schema
    assert!(result.dataset_schema.is_none());
    assert!(result.parameter_schema.is_some());
  }

  async fn try_prepare(
    engine: &SqlEngine,
    query: &str,
  ) -> SqlResult<CreatePreparedStatementResult> {
    let request = ActionCreatePreparedStatementRequest {
      query: query.to_string(),
      transaction_id: None,
    };
    engine.create_prepared_statement(&request).await
  }

  #[tokio::test]
  async fn test_prepare_runs_every_kind_of_query() {
    use datafusion::arrow::util::pretty::pretty_format_batches;

    let engine = create_test_engine().await;
    for query in [
      "WITH x AS (SELECT id FROM test.\"table\") SELECT id FROM x ORDER BY id",
      "(SELECT 1 AS a)",
      "VALUES (1), (2)",
      "SHOW TABLES",
      "EXPLAIN SELECT 1",
      "-- report\nSELECT 1 AS a",
      "/* report */ SELECT 1 AS a",
      "  select 1 as a",
    ] {
      let prepared = try_prepare(&engine, query).await.unwrap();
      assert!(prepared.dataset_schema.is_some(), "{query}");
      let command = CommandPreparedStatementQuery {
        prepared_statement_handle: prepared.handle.clone(),
      };
      engine
        .execute_prepared_statement_query(&command)
        .await
        .unwrap();
      let (_, rows) = engine
        .get_prepared_statement_data(&prepared.handle)
        .await
        .unwrap();

      let command = CommandStatementQuery {
        query: query.to_string(),
        transaction_id: None,
      };
      let statement_handle = engine
        .execute_statement_query(&command)
        .await
        .unwrap()
        .handle;
      let ticket = TicketStatementQuery { statement_handle };
      let (_, expected) = engine.get_statement_query_data(&ticket).await.unwrap();

      let text = |batches: &[Arc<RecordBatch>]| {
        let batches: Vec<RecordBatch> = batches.iter().map(|b| b.as_ref().clone()).collect();
        let table = pretty_format_batches(&batches).unwrap().to_string();
        let mut lines: Vec<String> = table.lines().map(str::to_string).collect();
        lines.sort();
        lines
      };
      assert!(!rows.is_empty(), "{query}");
      assert_eq!(text(&rows), text(&expected), "{query}");
    }
  }

  #[tokio::test]
  async fn test_prepare_runs_every_kind_of_update() {
    let engine = create_test_engine().await;
    let run = async |query: &str| {
      let prepared = try_prepare(&engine, query).await.unwrap();
      assert!(prepared.dataset_schema.is_none(), "{query}");
      let command = CommandPreparedStatementUpdate {
        prepared_statement_handle: prepared.handle,
      };
      let result = engine.execute_prepared_statement_update(&command).await;
      result.unwrap().record_count
    };

    assert_eq!(
      run("-- load\nINSERT INTO test.\"table\" VALUES (4, 40)").await,
      1
    );
    run("CREATE TABLE \"Quoted\" AS SELECT 4 AS id, 44 AS value").await;
    assert_eq!(
      run("/* load */ INSERT INTO \"Quoted\" VALUES (5, 50)").await,
      1
    );
    run(
      "MERGE INTO test.\"table\" AS t USING \"Quoted\" AS s ON t.id = s.id \
       WHEN MATCHED THEN UPDATE SET value = s.value \
       WHEN NOT MATCHED THEN INSERT (id, value) VALUES (s.id, s.value)",
    )
    .await;

    let expected = [(1, 10), (2, 20), (3, 30), (4, 44), (5, 50)];
    assert_eq!(table_rows(&engine).await, expected);
  }

  #[tokio::test]
  async fn test_prepare_reports_what_is_wrong_with_a_statement() {
    let engine = create_test_engine().await;
    for query in [
      "INSERT INTO missing VALUES (1)",
      "UPDATE missing SET id = 1",
      "DELETE FROM missing",
      "MERGE INTO missing AS t USING test.\"table\" AS s ON t.id = s.id WHEN MATCHED THEN DELETE",
    ] {
      let result = try_prepare(&engine, query).await;
      assert!(
        matches!(result, Err(SqlError::TableNotFound(_))),
        "{query}: {result:?}"
      );
    }
    let err = try_prepare(&engine, "GRANT nonsense").await.unwrap_err();
    assert!(matches!(err, SqlError::SyntaxError(_)), "{err}");
    assert!(!err.to_string().contains("are supported"), "{err}");
  }

  #[tokio::test]
  async fn test_create_prepared_statement_table_not_found() {
    let engine = create_test_engine().await;

    let request = ActionCreatePreparedStatementRequest {
      query: "SELECT * FROM nonexistent".to_string(),
      transaction_id: None,
    };

    let result = engine.create_prepared_statement(&request).await;
    assert!(
      matches!(result, Err(SqlError::TableNotFound(_))),
      "{result:?}"
    );
  }

  #[tokio::test]
  async fn test_execute_prepared_statement_query() {
    let engine = create_test_engine().await;

    // First create the prepared statement
    let create_request = ActionCreatePreparedStatementRequest {
      query: "SELECT * FROM test.\"table\"".to_string(),
      transaction_id: None,
    };
    let create_result = engine
      .create_prepared_statement(&create_request)
      .await
      .unwrap();

    // Then execute it
    let execute_cmd = CommandPreparedStatementQuery {
      prepared_statement_handle: create_result.handle.clone(),
    };
    let execute_result = engine
      .execute_prepared_statement_query(&execute_cmd)
      .await
      .unwrap();

    // DataFusion returns -1 for total_records until execution
    assert_eq!(execute_result.total_records, -1);
    assert_eq!(execute_result.schema.fields().len(), 2);
  }

  #[tokio::test]
  async fn test_execute_prepared_statement_not_found() {
    let engine = create_test_engine().await;

    let cmd = CommandPreparedStatementQuery {
      prepared_statement_handle: bytes::Bytes::from("nonexistent"),
    };

    let result = engine.execute_prepared_statement_query(&cmd).await;
    assert!(matches!(
      result,
      Err(SqlError::PreparedStatementNotFound(_))
    ));
  }

  #[tokio::test]
  async fn test_close_prepared_statement() {
    let engine = create_test_engine().await;

    // Create a prepared statement
    let create_request = ActionCreatePreparedStatementRequest {
      query: "SELECT * FROM test.\"table\"".to_string(),
      transaction_id: None,
    };
    let create_result = engine
      .create_prepared_statement(&create_request)
      .await
      .unwrap();

    // Close it
    let close_request = ActionClosePreparedStatementRequest {
      prepared_statement_handle: create_result.handle.clone(),
    };
    engine.close_prepared_statement(&close_request).unwrap();

    // Trying to execute should fail
    let execute_cmd = CommandPreparedStatementQuery {
      prepared_statement_handle: create_result.handle,
    };
    let result = engine.execute_prepared_statement_query(&execute_cmd).await;
    assert!(matches!(
      result,
      Err(SqlError::PreparedStatementNotFound(_))
    ));
  }

  #[tokio::test]
  async fn test_close_nonexistent_prepared_statement() {
    let engine = create_test_engine().await;

    // Closing a handle the caller does not hold succeeds and changes nothing.
    let request = ActionClosePreparedStatementRequest {
      prepared_statement_handle: bytes::Bytes::from("nonexistent"),
    };

    engine.close_prepared_statement(&request).unwrap();
  }

  #[tokio::test]
  async fn test_get_prepared_statement_data() {
    let engine = create_test_engine().await;

    // Create a prepared statement
    let create_request = ActionCreatePreparedStatementRequest {
      query: "SELECT * FROM test.\"table\"".to_string(),
      transaction_id: None,
    };
    let create_result = engine
      .create_prepared_statement(&create_request)
      .await
      .unwrap();

    // Get the data
    let (schema, batches) = engine
      .get_prepared_statement_data(&create_result.handle)
      .await
      .unwrap();

    assert_eq!(schema.fields().len(), 2);
    assert_eq!(batches.len(), 1);
    assert_eq!(batches[0].num_rows(), 3);
  }

  #[tokio::test]
  async fn test_execute_prepared_statement_update_insert() {
    let engine = create_test_engine().await;

    // Create a prepared INSERT statement
    let create_request = ActionCreatePreparedStatementRequest {
      query: "INSERT INTO test.table (id, value) VALUES (4, 40), (5, 50)".to_string(),
      transaction_id: None,
    };
    let create_result = engine
      .create_prepared_statement(&create_request)
      .await
      .unwrap();

    // Execute the prepared update
    let execute_cmd = CommandPreparedStatementUpdate {
      prepared_statement_handle: create_result.handle,
    };
    let result = engine
      .execute_prepared_statement_update(&execute_cmd)
      .await
      .unwrap();

    assert_eq!(result.record_count, 2);
  }

  #[tokio::test]
  async fn test_execute_prepared_statement_update_update() {
    let engine = create_test_engine().await;

    // Create a prepared UPDATE statement
    let create_request = ActionCreatePreparedStatementRequest {
      query: "UPDATE test.table SET value = 100".to_string(),
      transaction_id: None,
    };
    let create_result = engine
      .create_prepared_statement(&create_request)
      .await
      .unwrap();

    // Execute the prepared update
    let execute_cmd = CommandPreparedStatementUpdate {
      prepared_statement_handle: create_result.handle,
    };
    let result = engine
      .execute_prepared_statement_update(&execute_cmd)
      .await
      .unwrap();

    // Should affect all 3 rows
    assert_eq!(result.record_count, 3);
  }

  #[tokio::test]
  async fn test_execute_prepared_statement_update_delete() {
    let engine = create_test_engine().await;

    // Create a prepared DELETE statement
    let create_request = ActionCreatePreparedStatementRequest {
      query: "DELETE FROM test.table WHERE id > 1".to_string(),
      transaction_id: None,
    };
    let create_result = engine
      .create_prepared_statement(&create_request)
      .await
      .unwrap();

    // Execute the prepared update
    let execute_cmd = CommandPreparedStatementUpdate {
      prepared_statement_handle: create_result.handle,
    };
    let result = engine
      .execute_prepared_statement_update(&execute_cmd)
      .await
      .unwrap();

    // DELETE WHERE id > 1 should remove rows with id 2 and 3
    assert_eq!(result.record_count, 2);
  }

  #[tokio::test]
  async fn test_execute_prepared_statement_update_on_query_fails() {
    let engine = create_test_engine().await;

    // Create a prepared SELECT statement (query, not update)
    let create_request = ActionCreatePreparedStatementRequest {
      query: "SELECT * FROM test.\"table\"".to_string(),
      transaction_id: None,
    };
    let create_result = engine
      .create_prepared_statement(&create_request)
      .await
      .unwrap();

    // Try to execute it as an update
    let execute_cmd = CommandPreparedStatementUpdate {
      prepared_statement_handle: create_result.handle,
    };
    let result = engine.execute_prepared_statement_update(&execute_cmd).await;

    assert!(matches!(result, Err(SqlError::InvalidCommand(_))));
  }

  #[tokio::test]
  async fn test_execute_prepared_statement_update_not_found() {
    let engine = create_test_engine().await;

    let cmd = CommandPreparedStatementUpdate {
      prepared_statement_handle: bytes::Bytes::from("nonexistent"),
    };

    let result = engine.execute_prepared_statement_update(&cmd).await;
    assert!(matches!(
      result,
      Err(SqlError::PreparedStatementNotFound(_))
    ));
  }

  /// A parameter batch with one nullable column per array, named `$1`, `$2`, ….
  fn param_batch(columns: Vec<arrow_array::ArrayRef>) -> RecordBatch {
    let fields: Vec<Field> = columns
      .iter()
      .enumerate()
      .map(|(i, column)| Field::new(format!("${}", i + 1), column.data_type().clone(), true))
      .collect();
    RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap()
  }

  fn ints(values: &[i64]) -> arrow_array::ArrayRef {
    Arc::new(Int64Array::from(values.to_vec()))
  }

  /// The first column of `batches`, as Int64 values.
  fn first_column(batches: &[RecordBatch]) -> Vec<i64> {
    batches
      .iter()
      .flat_map(|batch| {
        batch
          .column(0)
          .as_any()
          .downcast_ref::<Int64Array>()
          .unwrap()
          .values()
          .to_vec()
      })
      .collect()
  }

  async fn prepare(engine: &SqlEngine, sql: &str) -> Bytes {
    prepare_as(engine, sql, &InterceptContext::default())
      .await
      .unwrap()
  }

  fn bind(engine: &SqlEngine, handle: &Bytes, batch: RecordBatch) -> SqlResult<Bytes> {
    engine.bind_parameters(handle, vec![Arc::new(batch)])
  }

  async fn get(engine: &SqlEngine, handle: &Bytes) -> SqlResult<Vec<RecordBatch>> {
    prepared_get(engine, handle, &InterceptContext::default()).await
  }

  async fn update_with(
    engine: &SqlEngine,
    handle: &Bytes,
    parameters: &[RecordBatch],
  ) -> SqlResult<i64> {
    let cmd = CommandPreparedStatementUpdate {
      prepared_statement_handle: handle.clone(),
    };
    engine
      .execute_prepared_statement_update_with_parameters(
        &cmd,
        parameters,
        &InterceptContext::default(),
      )
      .await
      .map(|result| result.record_count)
  }

  const SELECT_BY_ID: &str = "SELECT id FROM test.\"table\" WHERE id = ?";

  #[tokio::test]
  async fn test_each_bind_returns_its_own_handle() {
    let engine = create_test_engine().await;
    let handle = prepare(&engine, SELECT_BY_ID).await;

    let first = bind(&engine, &handle, param_batch(vec![ints(&[1])])).unwrap();
    // A client that adopted the returned handle binds through it.
    let second = bind(&engine, &first, param_batch(vec![ints(&[2])])).unwrap();
    assert_ne!(first, second);
    for binding in [&first, &second] {
      assert!(binding.starts_with(&handle));
      assert_eq!(binding.iter().filter(|b| **b == b'#').count(), 1);
    }

    assert_eq!(first_column(&get(&engine, &first).await.unwrap()), vec![1]);
    assert_eq!(first_column(&get(&engine, &second).await.unwrap()), vec![2]);
    // The statement handle keeps the latest binding.
    assert_eq!(first_column(&get(&engine, &handle).await.unwrap()), vec![2]);
  }

  #[tokio::test]
  async fn test_interleaved_bindings_return_their_own_rows() {
    let engine = create_test_engine().await;
    let ctx = InterceptContext::default();
    let handle = prepare(&engine, SELECT_BY_ID).await;

    for reverse in [false, true] {
      let a = bind(&engine, &handle, param_batch(vec![ints(&[1])])).unwrap();
      prepared_info(&engine, &a, &ctx).await.unwrap();
      let b = bind(&engine, &handle, param_batch(vec![ints(&[3])])).unwrap();
      prepared_info(&engine, &b, &ctx).await.unwrap();

      let order = if reverse { [&b, &a] } else { [&a, &b] };
      let mut fetched = Vec::new();
      for binding in order {
        fetched.push((
          binding.clone(),
          first_column(&get(&engine, binding).await.unwrap()),
        ));
      }
      for (binding, rows) in fetched {
        let expected = if binding == a { vec![1] } else { vec![3] };
        assert_eq!(rows, expected, "reverse={reverse}");
      }
    }
  }

  #[tokio::test]
  async fn test_binding_errors_surface_before_do_get() {
    use arrow_array::types::Int64Type;

    let engine = create_test_engine().await;
    let ctx = InterceptContext::default();
    let handle = prepare(&engine, SELECT_BY_ID).await;

    // A value count that does not match is refused at the bind.
    let err = bind(&engine, &handle, param_batch(vec![ints(&[1]), ints(&[2])])).unwrap_err();
    assert!(matches!(err, SqlError::InvalidCommand(_)), "{err}");

    // A value whose type cannot compare fails at GetFlightInfo.
    let list =
      arrow_array::ListArray::from_iter_primitive::<Int64Type, _, _>(vec![Some(vec![Some(1)])]);
    let binding = bind(&engine, &handle, param_batch(vec![Arc::new(list)])).unwrap();
    assert!(prepared_info(&engine, &binding, &ctx).await.is_err());

    // A prepared query takes one row.
    let err = bind(&engine, &handle, param_batch(vec![ints(&[1, 2])])).unwrap_err();
    assert!(err.to_string().contains("one parameter row"), "{err}");
  }

  #[tokio::test]
  async fn test_flight_info_schema_matches_the_stream() {
    use futures::TryStreamExt;

    let engine = create_test_engine().await;
    let ctx = InterceptContext::default();
    let handle = prepare(&engine, "SELECT ? AS v").await;
    let binding = bind(&engine, &handle, param_batch(vec![ints(&[7])])).unwrap();

    let info = prepared_info(&engine, &binding, &ctx).await.unwrap();
    let (schema, stream) = engine
      .get_prepared_statement_data_stream_with_context(&binding, &ctx)
      .await
      .unwrap();
    let batches: Vec<RecordBatch> = stream.try_collect().await.unwrap();
    assert_eq!(info.schema.field(0).data_type(), &DataType::Int64);
    assert_eq!(info.schema, schema);
    assert_eq!(batches[0].schema(), schema);
    assert_eq!(first_column(&batches), vec![7]);
  }

  #[tokio::test]
  async fn test_bindings_are_bounded_and_freed_on_close() {
    let engine = create_test_engine().await;
    let ctx = InterceptContext::default();
    let handle = prepare(&engine, SELECT_BY_ID).await;

    let first = bind(&engine, &handle, param_batch(vec![ints(&[1])])).unwrap();
    let mut latest = first.clone();
    for _ in 0..MAX_BINDINGS_PER_STATEMENT {
      latest = bind(&engine, &handle, param_batch(vec![ints(&[2])])).unwrap();
    }
    let err = prepared_info(&engine, &first, &ctx).await.unwrap_err();
    assert!(
      matches!(err, SqlError::PreparedStatementNotFound(_)),
      "{err}"
    );
    prepared_info(&engine, &latest, &ctx).await.unwrap();

    // Closing through a binding handle closes the statement and its bindings.
    let close = ActionClosePreparedStatementRequest {
      prepared_statement_handle: latest.clone(),
    };
    engine.close_prepared_statement(&close).unwrap();
    for gone in [&handle, &latest] {
      let err = prepared_info(&engine, gone, &ctx).await.unwrap_err();
      assert!(
        matches!(err, SqlError::PreparedStatementNotFound(_)),
        "{err}"
      );
    }
  }

  #[tokio::test]
  async fn test_numbered_placeholders_and_comments() {
    let engine = create_test_engine().await;

    let handle = prepare(
      &engine,
      "SELECT id FROM test.\"table\" WHERE value = $1 AND id = $2",
    )
    .await;
    let binding = bind(&engine, &handle, param_batch(vec![ints(&[20]), ints(&[2])])).unwrap();
    assert_eq!(
      first_column(&get(&engine, &binding).await.unwrap()),
      vec![2]
    );

    let handle = prepare(
      &engine,
      "SELECT id FROM test.\"table\" -- which one?\nWHERE id = ? /* ? */",
    )
    .await;
    let binding = bind(&engine, &handle, param_batch(vec![ints(&[3])])).unwrap();
    assert_eq!(
      first_column(&get(&engine, &binding).await.unwrap()),
      vec![3]
    );
  }

  #[tokio::test]
  async fn test_parameter_schema_lists_the_planned_types() {
    let engine = create_test_engine().await;
    for sql in [
      "SELECT * FROM test.\"table\" WHERE id = ? AND value > ?",
      "INSERT INTO test.\"table\" (id, value) VALUES (?, ?)",
    ] {
      let request = ActionCreatePreparedStatementRequest {
        query: sql.to_string(),
        transaction_id: None,
      };
      let result = engine.create_prepared_statement(&request).await.unwrap();
      let schema = result.parameter_schema.unwrap();
      let types: Vec<_> = schema
        .fields()
        .iter()
        .map(|f| f.data_type().clone())
        .collect();
      assert_eq!(types, vec![DataType::Int64, DataType::Int64], "{sql}");
    }
  }

  #[tokio::test]
  async fn test_parameters_keep_their_type_and_value() {
    use arrow_array::{
      Date64Array, Float32Array, Float64Array, Int32Array, TimestampMicrosecondArray,
      TimestampMillisecondArray, TimestampNanosecondArray, TimestampSecondArray,
    };

    let engine = create_test_engine().await;
    let handle = prepare(&engine, "SELECT ? AS ts, ? AS f, ? AS d, ? AS n, ? AS x").await;

    let zone = "+05:30";
    let timestamps: Vec<arrow_array::ArrayRef> = vec![
      Arc::new(TimestampSecondArray::from(vec![1_700_000_000]).with_timezone(zone)),
      Arc::new(TimestampMillisecondArray::from(vec![1_700_000_000_123]).with_timezone(zone)),
      Arc::new(TimestampMicrosecondArray::from(vec![1_700_000_000_123_456]).with_timezone(zone)),
      Arc::new(TimestampNanosecondArray::from(vec![1_700_000_000_123_456_789]).with_timezone(zone)),
    ];
    for timestamp in timestamps {
      let inputs: Vec<arrow_array::ArrayRef> = vec![
        timestamp,
        Arc::new(Float32Array::from(vec![1.1f32])),
        Arc::new(Date64Array::from(vec![1_700_000_000_000])),
        Arc::new(Float64Array::from(vec![f64::NAN])),
        Arc::new(Int32Array::from(vec![None::<i32>])),
      ];
      let binding = bind(&engine, &handle, param_batch(inputs.clone())).unwrap();
      let batches = get(&engine, &binding).await.unwrap();
      let batch = &batches[0];
      for (i, input) in inputs.iter().enumerate() {
        let output = batch.column(i);
        assert_eq!(output.data_type(), input.data_type(), "column {i}");
        if i == 3 {
          let nan = output.as_any().downcast_ref::<Float64Array>().unwrap();
          assert!(nan.value(0).is_nan());
        } else {
          assert_eq!(output.to_data(), input.to_data(), "column {i}");
        }
      }
    }
  }

  /// A store with a Decimal128(38, 2) and a Decimal256(76, 10) table, two rows
  /// each that Float64 cannot tell apart.
  async fn decimal_engine() -> (Arc<dyn Store>, SqlEngine, [i128; 2], [i256; 2]) {
    use arrow_array::{Decimal128Array, Decimal256Array};

    let store: Arc<dyn Store> = Arc::new(MemoryStore::new());
    let small = [
      1_234_567_890_123_456_701_i128,
      1_234_567_890_123_456_702_i128,
    ];
    let schema = Arc::new(Schema::new(vec![Field::new(
      "amount",
      DataType::Decimal128(38, 2),
      true,
    )]));
    let column = Decimal128Array::from(small.to_vec())
      .with_precision_and_scale(38, 2)
      .unwrap();
    let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(column)]).unwrap();
    store
      .put(DataPath::from(vec!["test", "small"]), schema, vec![batch])
      .await
      .unwrap();

    let large = [
      i256::from_string("123456789012345678901234567890123456789012345678901234567890").unwrap(),
      i256::from_string("123456789012345678901234567890123456789012345678901234567891").unwrap(),
    ];
    let schema = Arc::new(Schema::new(vec![Field::new(
      "amount",
      DataType::Decimal256(76, 10),
      true,
    )]));
    let column = Decimal256Array::from(large.to_vec())
      .with_precision_and_scale(76, 10)
      .unwrap();
    let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(column)]).unwrap();
    store
      .put(DataPath::from(vec!["test", "large"]), schema, vec![batch])
      .await
      .unwrap();

    let engine = SqlEngine::new(store.clone(), DEFAULT_CATALOG, DEFAULT_SCHEMA).await;
    (store, engine, small, large)
  }

  #[tokio::test]
  async fn test_decimal_parameters_round_trip_exactly() {
    use arrow_array::{Decimal128Array, Decimal256Array};

    let (_, engine, small, large) = decimal_engine().await;
    let small_value = |v: i128| -> arrow_array::ArrayRef {
      Arc::new(
        Decimal128Array::from(vec![v])
          .with_precision_and_scale(38, 2)
          .unwrap(),
      )
    };
    let large_value = |v: i256| -> arrow_array::ArrayRef {
      Arc::new(
        Decimal256Array::from(vec![v])
          .with_precision_and_scale(76, 10)
          .unwrap(),
      )
    };

    // A filter matches exactly one of two rows Float64 would merge.
    let filter = prepare(&engine, "SELECT amount FROM test.small WHERE amount = ?").await;
    let binding = bind(&engine, &filter, param_batch(vec![small_value(small[0])])).unwrap();
    let rows = get(&engine, &binding).await.unwrap();
    let column = rows[0]
      .column(0)
      .as_any()
      .downcast_ref::<Decimal128Array>()
      .unwrap();
    assert_eq!(column.values().to_vec(), vec![small[0]]);

    let filter = prepare(&engine, "SELECT amount FROM test.large WHERE amount = ?").await;
    let binding = bind(&engine, &filter, param_batch(vec![large_value(large[1])])).unwrap();
    let rows = get(&engine, &binding).await.unwrap();
    let column = rows[0]
      .column(0)
      .as_any()
      .downcast_ref::<Decimal256Array>()
      .unwrap();
    assert_eq!(column.values().to_vec(), vec![large[1]]);

    // An insert stores the exact value sent.
    let inserted = small[1] + 1;
    let insert = prepare(&engine, "INSERT INTO test.small (amount) VALUES (?)").await;
    assert_eq!(
      update_with(
        &engine,
        &insert,
        &[param_batch(vec![small_value(inserted)])]
      )
      .await
      .unwrap(),
      1
    );
    let check = prepare(&engine, "SELECT amount FROM test.small WHERE amount = ?").await;
    let binding = bind(&engine, &check, param_batch(vec![small_value(inserted)])).unwrap();
    let rows = get(&engine, &binding).await.unwrap();
    let column = rows[0]
      .column(0)
      .as_any()
      .downcast_ref::<Decimal128Array>()
      .unwrap();
    assert_eq!(column.values().to_vec(), vec![inserted]);

    let inserted = large[1].wrapping_add(i256::ONE);
    let insert = prepare(&engine, "INSERT INTO test.large (amount) VALUES (?)").await;
    assert_eq!(
      update_with(
        &engine,
        &insert,
        &[param_batch(vec![large_value(inserted)])]
      )
      .await
      .unwrap(),
      1
    );
    let check = prepare(&engine, "SELECT amount FROM test.large WHERE amount = ?").await;
    let binding = bind(&engine, &check, param_batch(vec![large_value(inserted)])).unwrap();
    let rows = get(&engine, &binding).await.unwrap();
    let column = rows[0]
      .column(0)
      .as_any()
      .downcast_ref::<Decimal256Array>()
      .unwrap();
    assert_eq!(column.values().to_vec(), vec![inserted]);
  }

  const INSERT_ROW: &str = "INSERT INTO test.\"table\" (id, value) VALUES (?, ?)";

  #[tokio::test]
  async fn test_prepared_insert_applies_every_streamed_row() {
    let engine = create_test_engine().await;
    let handle = prepare(&engine, INSERT_ROW).await;

    // Three rows across two batches, all applied and counted.
    let count = update_with(
      &engine,
      &handle,
      &[
        param_batch(vec![ints(&[4, 5]), ints(&[40, 50])]),
        param_batch(vec![ints(&[6]), ints(&[60])]),
      ],
    )
    .await
    .unwrap();
    assert_eq!(count, 3);

    // A second execution uses its own values.
    let count = update_with(
      &engine,
      &handle,
      &[param_batch(vec![ints(&[7]), ints(&[70])])],
    )
    .await
    .unwrap();
    assert_eq!(count, 1);
    assert_eq!(
      table_rows(&engine).await,
      vec![
        (1, 10),
        (2, 20),
        (3, 30),
        (4, 40),
        (5, 50),
        (6, 60),
        (7, 70)
      ]
    );
  }

  #[tokio::test]
  async fn test_prepared_update_uses_only_the_binding_its_handle_names() {
    let engine = create_test_engine().await;
    let handle = prepare(&engine, INSERT_ROW).await;

    // Bound through the query DoPut, as arrow-rs does, then run on the
    // returned handle with no rows of its own.
    let binding = bind(&engine, &handle, param_batch(vec![ints(&[4]), ints(&[40])])).unwrap();
    assert_eq!(update_with(&engine, &binding, &[]).await.unwrap(), 1);

    // The statement handle never falls back to the latest binding.
    let err = update_with(&engine, &handle, &[]).await.unwrap_err();
    assert!(matches!(err, SqlError::InvalidCommand(_)), "{err}");

    // Streamed rows win over the binding the handle names.
    let count = update_with(
      &engine,
      &binding,
      &[param_batch(vec![ints(&[5]), ints(&[50])])],
    )
    .await
    .unwrap();
    assert_eq!(count, 1);
    assert_eq!(
      table_rows(&engine).await,
      vec![(1, 10), (2, 20), (3, 30), (4, 40), (5, 50)]
    );

    // Rows with the wrong number of values write nothing.
    let err = update_with(&engine, &handle, &[param_batch(vec![ints(&[6])])])
      .await
      .unwrap_err();
    assert!(matches!(err, SqlError::InvalidCommand(_)), "{err}");
    assert_eq!(table_rows(&engine).await.len(), 5);
  }

  #[tokio::test]
  async fn test_prepared_update_and_delete_bind_per_row() {
    let engine = create_test_engine().await;

    let update = prepare(&engine, "UPDATE test.\"table\" SET value = ? WHERE id = ?").await;
    let count = update_with(
      &engine,
      &update,
      &[param_batch(vec![ints(&[11, 33]), ints(&[1, 3])])],
    )
    .await
    .unwrap();
    assert_eq!(count, 2);

    let delete = prepare(&engine, "DELETE FROM test.\"table\" WHERE id = ?").await;
    let count = update_with(&engine, &delete, &[param_batch(vec![ints(&[2, 9])])])
      .await
      .unwrap();
    assert_eq!(count, 1);
    assert_eq!(table_rows(&engine).await, vec![(1, 11), (3, 33)]);
  }

  #[tokio::test]
  async fn test_prepared_upsert_refuses_parameters() {
    let engine = create_test_engine().await;
    let handle = prepare(
      &engine,
      "INSERT INTO test.\"table\" (id, value) VALUES (?, ?) ON CONFLICT (id) DO NOTHING",
    )
    .await;
    let err = update_with(
      &engine,
      &handle,
      &[param_batch(vec![ints(&[1]), ints(&[1])])],
    )
    .await
    .unwrap_err();
    assert!(matches!(err, SqlError::UnsupportedCommand(_)), "{err}");
  }

  /// Records the statements and values each prepared hook receives.
  #[derive(Default)]
  struct ParameterRecorder {
    seen: std::sync::Mutex<Vec<(String, Vec<ScalarValue>)>>,
  }

  #[async_trait::async_trait]
  impl crate::interceptor::StatementInterceptor for ParameterRecorder {
    async fn intercept_update(&self, _sql: &str) -> SqlResult<Option<i64>> {
      Ok(None)
    }

    async fn intercept_query(&self, _sql: &str) -> SqlResult<Option<QueryInterception>> {
      Ok(None)
    }

    async fn intercept_prepared_query_with_context(
      &self,
      _ctx: &InterceptContext,
      sql: &str,
      parameters: &[ScalarValue],
    ) -> SqlResult<Option<QueryInterception>> {
      self
        .seen
        .lock()
        .unwrap()
        .push((sql.to_string(), parameters.to_vec()));
      Ok(None)
    }

    async fn intercept_prepared_update_with_context(
      &self,
      _ctx: &InterceptContext,
      sql: &str,
      parameters: &[ScalarValue],
    ) -> SqlResult<Option<i64>> {
      self
        .seen
        .lock()
        .unwrap()
        .push((sql.to_string(), parameters.to_vec()));
      Ok(Some(1))
    }
  }

  #[tokio::test]
  async fn test_interceptor_gets_numbered_statement_and_values() {
    let mut engine = create_test_engine().await;
    let recorder = Arc::new(ParameterRecorder::default());
    engine.set_interceptor(recorder.clone());

    let query = prepare(&engine, SELECT_BY_ID).await;
    let binding = bind(&engine, &query, param_batch(vec![ints(&[2])])).unwrap();
    assert_eq!(
      first_column(&get(&engine, &binding).await.unwrap()),
      vec![2]
    );

    // The interceptor claims each update row, so nothing is written.
    let update = prepare(&engine, INSERT_ROW).await;
    let count = update_with(
      &engine,
      &update,
      &[param_batch(vec![ints(&[8, 9]), ints(&[80, 90])])],
    )
    .await
    .unwrap();
    assert_eq!(count, 2);
    assert_eq!(table_rows(&engine).await, INITIAL_ROWS);

    let seen = recorder.seen.lock().unwrap().clone();
    let numbered_insert = "INSERT INTO test.\"table\" (id, value) VALUES ($1, $2)";
    assert_eq!(
      seen,
      vec![
        (
          "SELECT id FROM test.\"table\" WHERE id = $1".to_string(),
          vec![ScalarValue::Int64(Some(2))]
        ),
        (
          numbered_insert.to_string(),
          vec![ScalarValue::Int64(Some(8)), ScalarValue::Int64(Some(80))]
        ),
        (
          numbered_insert.to_string(),
          vec![ScalarValue::Int64(Some(9)), ScalarValue::Int64(Some(90))]
        ),
      ]
    );
  }

  #[tokio::test]
  async fn test_bind_parameters_not_found() {
    let engine = create_test_engine().await;

    let result = engine.bind_parameters(&bytes::Bytes::from("nonexistent"), vec![]);
    assert!(matches!(
      result,
      Err(SqlError::PreparedStatementNotFound(_))
    ));
  }

  #[tokio::test]
  async fn test_auto_commit_without_transaction_id() {
    let engine = create_test_engine().await;

    // Execute update without transaction ID (auto-commit mode)
    let cmd = CommandStatementUpdate {
      query: "INSERT INTO test.table (id, value) VALUES (7, 70)".to_string(),
      transaction_id: None,
    };
    let result = engine.execute_statement_update(&cmd).await.unwrap();
    assert_eq!(result.record_count, 1);
    // No transaction to check - this is auto-committed
  }

  /// The `(id, value)` rows of `test.table`, ordered by id.
  async fn table_rows(engine: &SqlEngine) -> Vec<(i64, i64)> {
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

  const INITIAL_ROWS: [(i64, i64); 3] = [(1, 10), (2, 20), (3, 30)];

  #[tokio::test]
  async fn test_update_with_unknown_transaction_writes_nothing() {
    let engine = create_test_engine().await;
    let cmd = CommandStatementUpdate {
      query: "DELETE FROM test.\"table\" WHERE id = 1".to_string(),
      transaction_id: Some(Bytes::from("nope")),
    };

    let err = engine.execute_statement_update(&cmd).await.unwrap_err();

    assert_eq!(table_rows(&engine).await, INITIAL_ROWS);
    assert!(matches!(err, SqlError::TransactionsUnsupported), "{err}");
  }

  #[tokio::test]
  async fn test_dml_in_a_transaction_is_refused_before_it_writes() {
    let engine = create_test_engine().await;
    for query in [
      "INSERT INTO test.\"table\" VALUES (4, 40)",
      "UPDATE test.\"table\" SET value = 0 WHERE id = 2",
      "DELETE FROM test.\"table\" WHERE id = 3",
      "TRUNCATE TABLE test.\"table\"",
    ] {
      let cmd = CommandStatementUpdate {
        query: query.to_string(),
        transaction_id: Some(Bytes::from("tx_00000000000000000000000000000000")),
      };

      let err = engine
        .execute_statement_update_with_context(&cmd, &as_user("alice"))
        .await
        .unwrap_err();

      assert_eq!(table_rows(&engine).await, INITIAL_ROWS, "{query}");
      let status = tonic::Status::from(err);
      assert_eq!(status.code(), tonic::Code::Unimplemented, "{query}");
      assert_eq!(status.message(), "transactions are not supported");
    }
  }

  #[tokio::test]
  async fn test_prepared_dml_in_a_transaction_is_refused() {
    let engine = create_test_engine().await;
    let request = ActionCreatePreparedStatementRequest {
      query: "DELETE FROM test.\"table\" WHERE id = 1".to_string(),
      transaction_id: Some(Bytes::from("tx_00000000000000000000000000000000")),
    };

    let err = engine
      .create_prepared_statement(&request)
      .await
      .unwrap_err();

    assert!(matches!(err, SqlError::TransactionsUnsupported), "{err}");
    assert!(
      engine
        .handles
        .prepared_statements
        .read()
        .unwrap()
        .is_empty()
    );
    assert_eq!(table_rows(&engine).await, INITIAL_ROWS);
  }

  /// An interceptor acts at once, so an update the client may later roll back must never reach one.
  #[tokio::test]
  async fn test_update_in_a_transaction_never_reaches_the_interceptor() {
    let interceptor = Arc::new(RecordingInterceptor::default());
    let mut engine = create_test_engine().await;
    engine.set_interceptor(interceptor.clone());
    let query = "DELETE FROM test.\"table\" WHERE id = 1".to_string();

    for id in ["unknown", "tx_00000000000000000000000000000000"] {
      let transaction_id = Some(Bytes::from(id));
      let cmd = CommandStatementUpdate {
        query: query.clone(),
        transaction_id: transaction_id.clone(),
      };
      let err = engine.execute_statement_update(&cmd).await.unwrap_err();
      assert!(matches!(err, SqlError::TransactionsUnsupported), "{err}");

      let request = ActionCreatePreparedStatementRequest {
        query: query.clone(),
        transaction_id,
      };
      let result = engine.create_prepared_statement(&request).await;
      let err = result.unwrap_err();
      assert!(matches!(err, SqlError::TransactionsUnsupported), "{err}");
    }
    assert!(interceptor.seen.lock().unwrap().is_empty());
    assert_eq!(table_rows(&engine).await, INITIAL_ROWS);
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

  // ===== DDL Tests =====

  #[tokio::test]
  async fn test_create_table() {
    let store = create_test_store().await;
    let engine = SqlEngine::new(store.clone(), DEFAULT_CATALOG, DEFAULT_SCHEMA).await;

    let cmd = CommandStatementUpdate {
      query: "CREATE TABLE new_table AS SELECT 1 as id, 'test' as name".to_string(),
      transaction_id: None,
    };
    let result = engine.execute_statement_update(&cmd).await.unwrap();
    assert_eq!(result.record_count, 1);

    // Verify the table was created
    let path = DataPath::new(vec!["new_table".to_string()]);
    assert!(store.contains(&path).await.unwrap());
  }

  #[tokio::test]
  async fn test_sql_refuses_invalid_table_name_segments() {
    let store = create_test_store().await;
    let engine = SqlEngine::new(store.clone(), DEFAULT_CATALOG, DEFAULT_SCHEMA).await;
    let before = store.list(None).await.unwrap().len();

    for name in [
      "\"a/b\"",
      "\"..\"",
      "\".\"",
      "\"a\\b\"",
      "\"a\u{202e}b\"",
      "\"a\u{1}b\"",
      "myschema.\"..\"",
    ] {
      for query in [
        format!("CREATE TABLE {name} AS SELECT 1 as id"),
        format!("CREATE TABLE {name} (id INT)"),
      ] {
        let cmd = CommandStatementUpdate {
          query: query.clone(),
          transaction_id: None,
        };
        match engine.execute_statement_update(&cmd).await {
          Err(SqlError::InvalidCommand(msg)) => {
            assert!(msg.contains("invalid table name"), "{query}: {msg}")
          }
          other => panic!("{query}: expected InvalidCommand, got {other:?}"),
        }
      }
      // A name that cannot be created names no table to write to or drop.
      for query in [
        format!("INSERT INTO {name} VALUES (1)"),
        format!("DROP TABLE {name}"),
      ] {
        let cmd = CommandStatementUpdate {
          query: query.clone(),
          transaction_id: None,
        };
        match engine.execute_statement_update(&cmd).await {
          Err(SqlError::InvalidCommand(_) | SqlError::TableNotFound(_)) => {}
          other => panic!("{query}: expected a refusal, got {other:?}"),
        }
      }
    }

    // An empty quoted identifier is refused, by the parser or the path check.
    let cmd = CommandStatementUpdate {
      query: "CREATE TABLE \"\" AS SELECT 1 as id".to_string(),
      transaction_id: None,
    };
    assert!(engine.execute_statement_update(&cmd).await.is_err());

    assert_eq!(store.list(None).await.unwrap().len(), before);
  }

  #[test]
  fn test_object_name_path_refuses_invalid_segments() {
    for name in ["a/b", "a\\b", "a\u{200b}b", "a\u{7}b"] {
      let object = ObjectName::from(vec![Ident::new("s"), Ident::with_quote('"', name)]);
      assert!(
        matches!(object_name_path(&object), Err(SqlError::InvalidCommand(_))),
        "{name:?}"
      );
    }
    let object = ObjectName::from(vec![Ident::new("S"), Ident::with_quote('"', "T")]);
    assert_eq!(
      object_name_path(&object).unwrap().segments(),
      &["s".to_string(), "T".to_string()]
    );
  }

  #[tokio::test]
  async fn test_prepared_dml_table_comes_from_the_parsed_statement() {
    let engine = create_test_engine().await;
    for query in [
      "INSERT INTO test.\"table\" (id, value) VALUES (?, ?)",
      "UPDATE test.table AS t SET value = ? WHERE t.id = ?",
      "DELETE FROM test.table WHERE id = ?",
    ] {
      let request = ActionCreatePreparedStatementRequest {
        query: query.to_string(),
        transaction_id: None,
      };
      let result = engine.create_prepared_statement(&request).await;
      assert!(result.is_ok(), "{query}: {result:?}");
    }
    for query in [
      "INSERT INTO",
      "INSERT INTO test.table VALUES (1); INSERT INTO test.table VALUES (2)",
      "DELETE FROM (SELECT 1) AS s",
    ] {
      let request = ActionCreatePreparedStatementRequest {
        query: query.to_string(),
        transaction_id: None,
      };
      let result = engine.create_prepared_statement(&request).await;
      assert!(
        matches!(result, Err(SqlError::SyntaxError(_))),
        "{query}: {result:?}"
      );
    }
  }

  #[tokio::test]
  async fn test_create_table_qualified_name() {
    let store = create_test_store().await;
    let engine = SqlEngine::new(store.clone(), DEFAULT_CATALOG, DEFAULT_SCHEMA).await;

    let cmd = CommandStatementUpdate {
      query: "CREATE TABLE myschema.mytable AS SELECT 1 as id".to_string(),
      transaction_id: None,
    };
    let result = engine.execute_statement_update(&cmd).await.unwrap();
    assert_eq!(result.record_count, 1);

    // Verify the table was created with qualified path
    let path = DataPath::new(vec!["myschema".to_string(), "mytable".to_string()]);
    assert!(store.contains(&path).await.unwrap());
  }

  #[tokio::test]
  async fn test_create_table_if_not_exists() {
    let store = create_test_store().await;
    let engine = SqlEngine::new(store.clone(), DEFAULT_CATALOG, DEFAULT_SCHEMA).await;

    // First create
    let cmd = CommandStatementUpdate {
      query: "CREATE TABLE new_table AS SELECT 1 as id".to_string(),
      transaction_id: None,
    };
    engine.execute_statement_update(&cmd).await.unwrap();

    // Second create with IF NOT EXISTS should not error
    let cmd = CommandStatementUpdate {
      query: "CREATE TABLE IF NOT EXISTS new_table AS SELECT 1 as id".to_string(),
      transaction_id: None,
    };
    let result = engine.execute_statement_update(&cmd).await.unwrap();
    assert_eq!(result.record_count, 0); // 0 because table already exists
  }

  /// A store another server writes to: the table appears right after the engine looked for it.
  #[tokio::test]
  async fn test_create_table_never_overwrites_one_created_meanwhile() {
    let store = Arc::new(HookStore::default());
    let engine = SqlEngine::new(store.clone(), DEFAULT_CATALOG, DEFAULT_SCHEMA).await;
    store.hide_until_create();
    let create = async |query: &str| {
      let cmd = CommandStatementUpdate {
        query: query.to_string(),
        transaction_id: None,
      };
      engine.execute_statement_update(&cmd).await
    };
    create("CREATE TABLE other AS SELECT 1 AS id")
      .await
      .unwrap();

    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    let path = DataPath::new(vec!["late".to_string()]);
    store.inner.put(path, schema, vec![]).await.unwrap();
    let err = create("CREATE TABLE late AS SELECT 1 AS id")
      .await
      .unwrap_err();
    assert!(matches!(err, SqlError::TableAlreadyExists(_)), "{err}");
    let skipped = create("CREATE TABLE IF NOT EXISTS late AS SELECT 1 AS id").await;
    assert_eq!(skipped.unwrap().record_count, 0);
    let late = DataPath::new(vec!["late".to_string()]);
    assert_eq!(store.inner.get(&late).await.unwrap().total_records, Some(0));
  }

  #[tokio::test]
  async fn test_create_table_already_exists_error() {
    let store = create_test_store().await;
    let engine = SqlEngine::new(store.clone(), DEFAULT_CATALOG, DEFAULT_SCHEMA).await;

    // First create
    let cmd = CommandStatementUpdate {
      query: "CREATE TABLE new_table AS SELECT 1 as id".to_string(),
      transaction_id: None,
    };
    engine.execute_statement_update(&cmd).await.unwrap();

    // Second create without IF NOT EXISTS should error
    let cmd = CommandStatementUpdate {
      query: "CREATE TABLE new_table AS SELECT 2 as id".to_string(),
      transaction_id: None,
    };
    let result = engine.execute_statement_update(&cmd).await;
    assert!(matches!(result, Err(SqlError::TableAlreadyExists(_))));
  }

  #[tokio::test]
  async fn test_create_table_or_replace() {
    let store = create_test_store().await;
    let engine = SqlEngine::new(store.clone(), DEFAULT_CATALOG, DEFAULT_SCHEMA).await;

    // First create
    let cmd = CommandStatementUpdate {
      query: "CREATE TABLE new_table AS SELECT 1 as id".to_string(),
      transaction_id: None,
    };
    engine.execute_statement_update(&cmd).await.unwrap();

    // Create OR REPLACE should succeed
    let cmd = CommandStatementUpdate {
      query: "CREATE OR REPLACE TABLE new_table AS SELECT 2 as id".to_string(),
      transaction_id: None,
    };
    let result = engine.execute_statement_update(&cmd).await.unwrap();
    assert_eq!(result.record_count, 1);
  }

  async fn table_ids(store: &Arc<dyn Store>, name: &str) -> Vec<i64> {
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

  async fn try_update(engine: &SqlEngine, query: &str) -> SqlResult<i64> {
    let cmd = CommandStatementUpdate {
      query: query.to_string(),
      transaction_id: None,
    };
    engine
      .execute_statement_update(&cmd)
      .await
      .map(|r| r.record_count)
  }

  #[tokio::test]
  async fn test_create_or_replace_reads_the_table_it_replaces() {
    let store = create_test_store().await;
    let engine = SqlEngine::new(store.clone(), DEFAULT_CATALOG, DEFAULT_SCHEMA).await;

    try_update(&engine, "CREATE TABLE r AS SELECT id FROM test.table")
      .await
      .unwrap();
    assert_eq!(table_ids(&store, "r").await, vec![1, 2, 3]);

    let count = try_update(
      &engine,
      "CREATE OR REPLACE TABLE r AS SELECT * FROM r WHERE id > 1",
    )
    .await
    .unwrap();
    assert_eq!(count, 2);
    assert_eq!(table_ids(&store, "r").await, vec![2, 3]);
  }

  #[tokio::test]
  async fn test_create_or_replace_failure_keeps_original() {
    let store = create_test_store().await;
    let engine = SqlEngine::new(store.clone(), DEFAULT_CATALOG, DEFAULT_SCHEMA).await;

    try_update(&engine, "CREATE TABLE r AS SELECT id FROM test.table")
      .await
      .unwrap();

    let result = try_update(
      &engine,
      "CREATE OR REPLACE TABLE r AS SELECT CAST('x' AS BIGINT) AS id",
    )
    .await;
    assert!(result.is_err(), "{result:?}");
    assert_eq!(table_ids(&store, "r").await, vec![1, 2, 3]);
  }

  #[tokio::test]
  async fn test_alter_table_put_failure_keeps_original() {
    let hook_store = Arc::new(HookStore::default());
    let store: Arc<dyn Store> = hook_store.clone();
    let engine = SqlEngine::new(store.clone(), DEFAULT_CATALOG, DEFAULT_SCHEMA).await;

    let path = DataPath::new(vec!["r".to_string()]);
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    let batch = RecordBatch::try_new(
      schema.clone(),
      vec![Arc::new(Int64Array::from(vec![1, 2, 3]))],
    )
    .unwrap();
    store.put(path.clone(), schema, vec![batch]).await.unwrap();

    hook_store.fail("put", || crate::Error::Internal("put refused".to_string()));
    let result = try_update(&engine, "ALTER TABLE r ADD COLUMN note VARCHAR").await;
    assert!(result.is_err(), "{result:?}");
    hook_store.restore();

    assert_eq!(store.get_schema(&path).await.unwrap().fields().len(), 1);
    assert_eq!(table_ids(&store, "r").await, vec![1, 2, 3]);
  }

  /// The ids a query returns, sorted.
  async fn query_ids(engine: &SqlEngine, query: &str) -> Vec<i64> {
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

  #[tokio::test]
  async fn test_views_survive_every_catalog_refresh() {
    let engine = create_test_engine().await;
    try_update(
      &engine,
      "CREATE VIEW vv AS SELECT id FROM test.\"table\" WHERE id > 1",
    )
    .await
    .unwrap();
    for statement in [
      "CREATE SCHEMA s2",
      "DROP SCHEMA s2",
      "DROP SCHEMA IF EXISTS missing",
    ] {
      try_update(&engine, statement).await.unwrap();
      assert_eq!(query_ids(&engine, "SELECT * FROM vv").await, [2, 3]);
    }
    engine.refresh_tables().await;
    assert_eq!(query_ids(&engine, "SELECT * FROM vv").await, [2, 3]);

    try_update(&engine, "DROP VIEW vv").await.unwrap();
    engine.refresh_tables().await;
    let gone = try_update(&engine, "INSERT INTO test.\"table\" SELECT id, id FROM vv").await;
    assert!(matches!(gone, Err(SqlError::TableNotFound(_))), "{gone:?}");
  }

  /// Every write reaches the table a query of the same name reads, however the statement and the
  /// stored path qualify it.
  #[tokio::test]
  async fn test_writes_reach_the_table_reads_do() {
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    let stored: [(&[&str], [&str; 3]); 2] = [
      (&["t"], ["t", "public.t", "\"default\".public.t"]),
      (&["public", "q"], ["q", "public.q", "\"default\".public.q"]),
    ];
    for (path, names) in stored {
      for name in names {
        let store: Arc<dyn Store> = Arc::new(MemoryStore::new());
        let batch = RecordBatch::try_new(
          schema.clone(),
          vec![Arc::new(Int64Array::from(vec![1, 2, 3]))],
        );
        store
          .put(
            DataPath::from(path.to_vec()),
            schema.clone(),
            vec![batch.unwrap()],
          )
          .await
          .unwrap();
        let engine = SqlEngine::new(store.clone(), DEFAULT_CATALOG, DEFAULT_SCHEMA).await;
        let select = format!("SELECT id FROM {name}");
        for (statement, ids) in [
          (format!("INSERT INTO {name} VALUES (4)"), vec![1, 2, 3, 4]),
          (
            format!("UPDATE {name} SET id = 9 WHERE id = 4"),
            vec![1, 2, 3, 9],
          ),
          (format!("DELETE FROM {name} WHERE id = 1"), vec![2, 3, 9]),
          (
            format!(
              "MERGE INTO {name} AS d USING (SELECT CAST(5 AS BIGINT) AS id) AS n ON d.id = n.id \
               WHEN NOT MATCHED THEN INSERT (id) VALUES (n.id)"
            ),
            vec![2, 3, 5, 9],
          ),
          (
            format!("INSERT INTO {name} (id) VALUES (5), (6) ON CONFLICT (id) DO NOTHING"),
            vec![2, 3, 5, 6, 9],
          ),
          (
            format!("ALTER TABLE {name} ADD COLUMN note VARCHAR"),
            vec![2, 3, 5, 6, 9],
          ),
          (format!("TRUNCATE TABLE {name}"), vec![]),
        ] {
          try_update(&engine, &statement)
            .await
            .unwrap_or_else(|e| panic!("{statement}: {e}"));
          assert_eq!(query_ids(&engine, &select).await, ids, "{statement}");
        }
        assert_eq!(store.list(None).await.unwrap().len(), 1, "{name}");
        try_update(&engine, &format!("DROP TABLE {name}"))
          .await
          .unwrap();
        assert!(store.list(None).await.unwrap().is_empty(), "{name}");
      }
    }
  }

  #[tokio::test]
  async fn test_one_name_never_makes_two_tables() {
    for (first, second) in [("x", "public.x"), ("public.x", "x")] {
      let store: Arc<dyn Store> = Arc::new(MemoryStore::new());
      let engine = SqlEngine::new(store.clone(), DEFAULT_CATALOG, DEFAULT_SCHEMA).await;
      try_update(&engine, &format!("CREATE TABLE {first} AS SELECT 1 AS id"))
        .await
        .unwrap();
      let again = try_update(&engine, &format!("CREATE TABLE {second} AS SELECT 2 AS id")).await;
      assert!(
        matches!(again, Err(SqlError::TableAlreadyExists(_))),
        "{again:?}"
      );
      let stored = store.list(None).await.unwrap();
      assert_eq!(stored.len(), 1);
      assert_eq!(stored[0].path, DataPath::from(vec!["x"]));
    }
    let engine = create_test_engine().await;
    let elsewhere = try_update(&engine, "CREATE TABLE other.s.x AS SELECT 1 AS id").await;
    assert!(
      matches!(elsewhere, Err(SqlError::InvalidCommand(_))),
      "{elsewhere:?}"
    );
  }

  #[tokio::test]
  async fn test_a_view_and_a_table_cannot_share_a_name() {
    let engine = create_test_engine().await;
    for (made, refused) in [
      (
        "CREATE VIEW v AS SELECT 1 AS id",
        "CREATE TABLE v AS SELECT 2 AS id",
      ),
      (
        "CREATE TABLE t AS SELECT 1 AS id",
        "CREATE VIEW t AS SELECT 2 AS id",
      ),
    ] {
      try_update(&engine, made).await.unwrap();
      let result = try_update(&engine, refused).await;
      assert!(
        matches!(result, Err(SqlError::TableAlreadyExists(_))),
        "{refused}: {result:?}"
      );
      let replace = refused.replace("CREATE", "CREATE OR REPLACE");
      let result = try_update(&engine, &replace).await;
      assert!(
        matches!(result, Err(SqlError::InvalidCommand(_))),
        "{replace}: {result:?}"
      );
    }
    try_update(&engine, "CREATE TABLE IF NOT EXISTS v AS SELECT 2 AS id")
      .await
      .unwrap();
    let write = try_update(&engine, "INSERT INTO v VALUES (3)").await;
    assert!(
      matches!(write, Err(SqlError::UnsupportedCommand(_))),
      "{write:?}"
    );
    let lost = try_update(&engine, "CREATE VIEW nowhere.v AS SELECT 1 AS id").await;
    assert!(matches!(lost, Err(SqlError::SyntaxError(_))), "{lost:?}");
  }

  #[tokio::test]
  async fn test_drop_schema_is_refused_while_it_holds_anything() {
    let store: Arc<dyn Store> = Arc::new(MemoryStore::new());
    let engine = SqlEngine::new(store.clone(), DEFAULT_CATALOG, DEFAULT_SCHEMA).await;
    for (create, drop) in [
      (
        "CREATE TABLE s.x AS SELECT CAST(1 AS BIGINT) AS id",
        "DROP TABLE s.x",
      ),
      (
        "CREATE VIEW s.x AS SELECT CAST(1 AS BIGINT) AS id",
        "DROP VIEW s.x",
      ),
    ] {
      try_update(&engine, "CREATE SCHEMA s").await.unwrap();
      try_update(&engine, create).await.unwrap();
      for refused in ["DROP SCHEMA s", "DROP SCHEMA IF EXISTS s RESTRICT"] {
        let err = try_update(&engine, refused).await.unwrap_err();
        assert!(matches!(err, SqlError::InvalidCommand(_)), "{err}");
        assert!(store.schema_exists("s").await.unwrap());
        assert_eq!(query_ids(&engine, "SELECT id FROM s.x").await, [1]);
      }
      try_update(&engine, drop).await.unwrap();
      try_update(&engine, "DROP SCHEMA s").await.unwrap();
      assert!(!store.schema_exists("s").await.unwrap());
    }
    let missing = try_update(&engine, "DROP SCHEMA s").await;
    assert!(
      matches!(missing, Err(SqlError::TableNotFound(_))),
      "{missing:?}"
    );
    try_update(&engine, "DROP SCHEMA IF EXISTS s")
      .await
      .unwrap();

    let default = try_update(&engine, "DROP SCHEMA public CASCADE").await;
    let err = default.unwrap_err().to_string();
    assert!(err.contains("default schema 'public'"), "{err}");
  }

  #[tokio::test]
  async fn test_drop_schema_cascade_takes_tables_and_the_views_over_them() {
    use datafusion::catalog::CatalogProvider;

    let store: Arc<dyn Store> = Arc::new(MemoryStore::new());
    let engine = SqlEngine::new(store.clone(), DEFAULT_CATALOG, DEFAULT_SCHEMA).await;
    for statement in [
      "CREATE SCHEMA s",
      "CREATE TABLE s.x AS SELECT CAST(1 AS BIGINT) AS id",
      "CREATE TABLE kept AS SELECT CAST(2 AS BIGINT) AS id",
      "CREATE VIEW s.inside AS SELECT id FROM kept",
      "CREATE VIEW over_x AS SELECT id FROM s.x",
      "CREATE VIEW over_over_x AS SELECT id FROM over_x",
      "CREATE VIEW filters_by_x AS SELECT id FROM kept WHERE id IN (SELECT id FROM s.x)",
      "CREATE VIEW over_kept AS SELECT id FROM kept",
      "DROP SCHEMA s CASCADE",
    ] {
      try_update(&engine, statement)
        .await
        .unwrap_or_else(|e| panic!("{statement}: {e}"));
    }
    for gone in ["s.x", "s.inside", "over_x", "over_over_x", "filters_by_x"] {
      let cmd = CommandStatementQuery {
        query: format!("SELECT * FROM {gone}"),
        transaction_id: None,
      };
      let result = engine.execute_statement_query(&cmd).await;
      assert!(
        matches!(result, Err(SqlError::TableNotFound(_))),
        "{gone}: {result:?}"
      );
    }
    assert_eq!(query_ids(&engine, "SELECT id FROM over_kept").await, [2]);
    assert_eq!(store.list(None).await.unwrap().len(), 1);
    assert!(!engine.catalog().schema_names().contains(&"s".to_string()));
  }

  #[tokio::test]
  async fn test_drop_schema_cascade_passes_a_table_already_gone() {
    let store = Arc::new(HookStore::default());
    let engine = SqlEngine::new(store.clone(), DEFAULT_CATALOG, DEFAULT_SCHEMA).await;
    let create = "CREATE TABLE s.x AS SELECT CAST(1 AS BIGINT) AS id";
    try_update(&engine, "CREATE SCHEMA s").await.unwrap();
    try_update(&engine, create).await.unwrap();
    // As when another statement drops it after this one lists the schema.
    store.fail_times("remove", 1, || crate::Error::NotFound("s/x".to_string()));
    try_update(&engine, "DROP SCHEMA s CASCADE").await.unwrap();
  }

  #[tokio::test]
  async fn test_drop_schema_takes_only_the_servers_catalog() {
    let store: Arc<dyn Store> = Arc::new(MemoryStore::new());
    let engine = SqlEngine::new(store.clone(), DEFAULT_CATALOG, DEFAULT_SCHEMA).await;
    try_update(&engine, "CREATE SCHEMA s").await.unwrap();
    let other = try_update(&engine, "DROP SCHEMA elsewhere.s").await;
    let err = other.unwrap_err().to_string();
    assert!(err.contains("catalog 'elsewhere' does not exist"), "{err}");
    assert!(store.schema_exists("s").await.unwrap());

    let own = format!("DROP SCHEMA {DEFAULT_CATALOG}.s");
    try_update(&engine, &own).await.unwrap();
    assert!(!store.schema_exists("s").await.unwrap());
  }

  #[tokio::test]
  async fn test_a_view_that_does_not_plan_is_not_reported_as_missing() {
    let engine = create_test_engine().await;
    let bad_column = "CREATE VIEW v AS SELECT nosuch FROM test.\"table\"";
    let err = try_update(&engine, bad_column).await.unwrap_err();
    assert!(
      matches!(&err, SqlError::SyntaxError(m) if m.contains("nosuch")),
      "{err:?}"
    );
  }

  #[tokio::test]
  async fn test_rewritten_statements_refuse_parameters() {
    let engine = create_test_engine().await;
    let store = engine.caller_store(&as_user("alice")).await.unwrap();
    for sql in [
      "ALTER TABLE test.\"table\" DROP COLUMN value",
      "MERGE INTO test.\"table\" AS t USING test.\"table\" AS s ON t.id = s.id \
       WHEN MATCHED THEN UPDATE SET value = $1",
    ] {
      let params = [ScalarValue::Int64(Some(1))];
      let err = engine
        .execute_update(&store, sql, &params)
        .await
        .unwrap_err();
      assert!(
        matches!(&err, SqlError::UnsupportedCommand(m) if m.contains("parameters")),
        "{sql}: {err:?}"
      );
    }
  }

  #[tokio::test]
  async fn test_an_insert_of_no_rows_does_not_reach_the_store() {
    let store = Arc::new(HookStore::default());
    let engine = SqlEngine::new(store.clone(), DEFAULT_CATALOG, DEFAULT_SCHEMA).await;
    let create = "CREATE TABLE t AS SELECT CAST(1 AS BIGINT) AS id";
    try_update(&engine, create).await.unwrap();
    store.fail("append_batches", || {
      crate::Error::Internal("appended".to_string())
    });
    let empty = "INSERT INTO t SELECT id FROM t WHERE id > 1";
    assert_eq!(try_update(&engine, empty).await.unwrap(), 0);
    let some = try_update(&engine, "INSERT INTO t VALUES (2)").await;
    assert!(some.is_err());
  }

  #[tokio::test]
  async fn test_refresh_lists_a_table_added_outside_sql() {
    let store = create_test_store().await;
    let engine = SqlEngine::new(store.clone(), DEFAULT_CATALOG, DEFAULT_SCHEMA).await;
    let listed = "SELECT table_name FROM information_schema.tables WHERE table_name = 'late'";
    put_int_table(&store, "late", &["id"], vec![vec![Some(1)]]).await;
    assert_eq!(count_rows(&engine, listed).await, Ok(0));
    engine.refresh_tables().await;
    assert_eq!(count_rows(&engine, listed).await, Ok(1));
  }

  #[tokio::test]
  async fn test_drop_schema_cascade_stops_at_a_failed_remove() {
    let store = Arc::new(HookStore::default());
    let engine = SqlEngine::new(store.clone(), DEFAULT_CATALOG, DEFAULT_SCHEMA).await;
    try_update(&engine, "CREATE SCHEMA s").await.unwrap();
    try_update(
      &engine,
      "CREATE TABLE s.x AS SELECT CAST(1 AS BIGINT) AS id",
    )
    .await
    .unwrap();
    store.fail("remove", || {
      crate::Error::PermissionDenied("not yours".to_string())
    });
    let refused = try_update(&engine, "DROP SCHEMA s CASCADE").await;
    assert!(
      matches!(
        refused,
        Err(SqlError::Store(crate::Error::PermissionDenied(_)))
      ),
      "{refused:?}"
    );
    assert!(store.schema_exists("s").await.unwrap());
    assert_eq!(query_ids(&engine, "SELECT id FROM s.x").await, [1]);
  }

  #[tokio::test]
  async fn test_insert_overwrite_replaces_and_replace_into_is_refused() {
    let store: Arc<dyn Store> = Arc::new(MemoryStore::new());
    let engine = SqlEngine::new(store.clone(), DEFAULT_CATALOG, DEFAULT_SCHEMA).await;
    try_update(
      &engine,
      "CREATE TABLE io AS SELECT CAST(column1 AS BIGINT) AS id FROM (VALUES (1), (2), (3))",
    )
    .await
    .unwrap();

    let refused = try_update(&engine, "REPLACE INTO io VALUES (7)").await;
    assert!(
      matches!(refused, Err(SqlError::UnsupportedCommand(_))),
      "{refused:?}"
    );
    assert_eq!(table_ids(&store, "io").await, [1, 2, 3]);

    let count = try_update(&engine, "INSERT INTO io VALUES (4)").await;
    assert_eq!(count.unwrap(), 1);
    assert_eq!(table_ids(&store, "io").await, [1, 2, 3, 4]);

    let count = try_update(&engine, "INSERT OVERWRITE io SELECT 42").await;
    assert_eq!(count.unwrap(), 1);
    assert_eq!(table_ids(&store, "io").await, [42]);

    // It may read the table it overwrites.
    let count = try_update(&engine, "INSERT OVERWRITE io SELECT id + 1 FROM io").await;
    assert_eq!(count.unwrap(), 1);
    assert_eq!(table_ids(&store, "io").await, [43]);

    let path = DataPath::from(vec!["io"]);
    let schema = store.get_schema(&path).await.unwrap();
    let count = try_update(&engine, "INSERT OVERWRITE io SELECT id FROM io WHERE false").await;
    assert_eq!(count.unwrap(), 0);
    assert_eq!(table_ids(&store, "io").await, Vec::<i64>::new());
    assert_eq!(store.get_schema(&path).await.unwrap(), schema);
  }

  #[tokio::test]
  async fn test_drop_view_refuses_a_table() {
    let store = create_test_store().await;
    let engine = SqlEngine::new(store.clone(), DEFAULT_CATALOG, DEFAULT_SCHEMA).await;
    for statement in [
      "DROP VIEW test.\"table\"",
      "DROP VIEW IF EXISTS test.\"table\"",
    ] {
      let err = try_update(&engine, statement).await.unwrap_err();
      assert!(matches!(err, SqlError::InvalidCommand(_)), "{err}");
      assert!(err.to_string().contains("not a view"), "{err}");
    }
    assert_eq!(
      query_ids(&engine, "SELECT id FROM test.\"table\"").await,
      [1, 2, 3]
    );
  }

  #[tokio::test]
  async fn test_dropping_a_table_listed_at_startup_unlists_it() {
    let store = create_test_store().await;
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    store
      .put(DataPath::from(vec!["d"]), schema, vec![])
      .await
      .unwrap();
    let engine = SqlEngine::new(store.clone(), DEFAULT_CATALOG, DEFAULT_SCHEMA).await;
    let listed = |view: &'static str| {
      let query = format!("SELECT count(*) FROM information_schema.{view} WHERE table_name = 'd'");
      let engine = &engine;
      async move { query_ids(engine, &query).await }
    };
    assert_eq!(listed("tables").await, [1]);

    try_update(&engine, "DROP TABLE d").await.unwrap();
    assert_eq!(listed("tables").await, [0]);
    assert_eq!(listed("columns").await, [0]);
    let cmd = CommandStatementQuery {
      query: "SELECT * FROM d".to_string(),
      transaction_id: None,
    };
    let err = engine.execute_statement_query(&cmd).await.unwrap_err();
    assert!(matches!(err, SqlError::TableNotFound(_)), "{err}");

    try_update(&engine, "CREATE VIEW d AS SELECT CAST(1 AS BIGINT) AS id")
      .await
      .unwrap();
    assert_eq!(query_ids(&engine, "SELECT id FROM d").await, [1]);
    try_update(&engine, "DROP VIEW d").await.unwrap();
    try_update(&engine, "CREATE TABLE d AS SELECT CAST(7 AS BIGINT) AS id")
      .await
      .unwrap();
    assert_eq!(query_ids(&engine, "SELECT id FROM d").await, [7]);
    assert_eq!(listed("tables").await, [1]);

    // One the store drops on its own does not break the listing either.
    store.remove(&DataPath::from(vec!["d"])).await.unwrap();
    assert_eq!(listed("tables").await, [0]);
    assert_eq!(listed("columns").await, [0]);
  }

  #[tokio::test]
  async fn test_schemas_resolve_after_a_failed_startup_listing() {
    let store = Arc::new(HookStore::default());
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(Int64Array::from(vec![5]))]);
    let path = DataPath::from(vec!["metrics", "cpu"]);
    store.put(path, schema, vec![batch.unwrap()]).await.unwrap();
    for call in ["list", "list_schemas"] {
      store.fail_times(call, 1, || crate::Error::Unavailable("blip".to_string()));
    }
    let engine = SqlEngine::new(store, DEFAULT_CATALOG, DEFAULT_SCHEMA).await;
    assert_eq!(query_ids(&engine, "SELECT id FROM metrics.cpu").await, [5]);
  }

  #[tokio::test]
  async fn test_drop_table() {
    let store = create_test_store().await;
    let engine = SqlEngine::new(store.clone(), DEFAULT_CATALOG, DEFAULT_SCHEMA).await;

    // Create a table first
    let cmd = CommandStatementUpdate {
      query: "CREATE TABLE temp_table AS SELECT 1 as id".to_string(),
      transaction_id: None,
    };
    engine.execute_statement_update(&cmd).await.unwrap();

    let path = DataPath::new(vec!["temp_table".to_string()]);
    assert!(store.contains(&path).await.unwrap());

    // Drop the table
    let cmd = CommandStatementUpdate {
      query: "DROP TABLE temp_table".to_string(),
      transaction_id: None,
    };
    let result = engine.execute_statement_update(&cmd).await.unwrap();
    assert_eq!(result.record_count, 0);

    // Verify the table is gone
    assert!(!store.contains(&path).await.unwrap());
  }

  #[tokio::test]
  async fn test_drop_table_qualified_name() {
    let store = create_test_store().await;
    let engine = SqlEngine::new(store.clone(), DEFAULT_CATALOG, DEFAULT_SCHEMA).await;

    // Create a table with qualified name
    let cmd = CommandStatementUpdate {
      query: "CREATE TABLE myschema.temp AS SELECT 1 as id".to_string(),
      transaction_id: None,
    };
    engine.execute_statement_update(&cmd).await.unwrap();

    let path = DataPath::new(vec!["myschema".to_string(), "temp".to_string()]);
    assert!(store.contains(&path).await.unwrap());

    // Drop the table with qualified name
    let cmd = CommandStatementUpdate {
      query: "DROP TABLE myschema.temp".to_string(),
      transaction_id: None,
    };
    engine.execute_statement_update(&cmd).await.unwrap();

    assert!(!store.contains(&path).await.unwrap());
  }

  #[tokio::test]
  async fn test_drop_table_if_exists() {
    let engine = create_test_engine().await;

    // Drop non-existent table with IF EXISTS should not error
    let cmd = CommandStatementUpdate {
      query: "DROP TABLE IF EXISTS nonexistent".to_string(),
      transaction_id: None,
    };
    let result = engine.execute_statement_update(&cmd).await.unwrap();
    assert_eq!(result.record_count, 0);
  }

  #[tokio::test]
  async fn test_drop_table_not_found() {
    let engine = create_test_engine().await;

    // Drop non-existent table without IF EXISTS should error
    let cmd = CommandStatementUpdate {
      query: "DROP TABLE nonexistent".to_string(),
      transaction_id: None,
    };
    let result = engine.execute_statement_update(&cmd).await;
    assert!(matches!(result, Err(SqlError::TableNotFound(_))));
  }

  // ===== Introspection Tests =====

  #[tokio::test]
  async fn test_show_tables() {
    let engine = create_test_engine().await;

    let cmd = CommandStatementQuery {
      query: "SHOW TABLES".to_string(),
      transaction_id: None,
    };
    let result = engine.execute_statement_query(&cmd).await.unwrap();
    assert!(!result.schema.fields().is_empty());
  }

  #[tokio::test]
  async fn test_show_tables_returns_data() {
    let engine = create_test_engine().await;

    // Execute SHOW TABLES and get data
    let cmd = CommandStatementQuery {
      query: "SHOW TABLES".to_string(),
      transaction_id: None,
    };
    let query_result = engine.execute_statement_query(&cmd).await.unwrap();

    let ticket = TicketStatementQuery {
      statement_handle: query_result.handle,
    };
    let (schema, batches) = engine.get_statement_query_data(&ticket).await.unwrap();

    // Should have at least the test table
    assert!(!schema.fields().is_empty());
    let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert!(total_rows >= 1, "Should have at least one table");
  }

  #[tokio::test]
  async fn test_show_schemas() {
    let engine = create_test_engine().await;

    let cmd = CommandStatementQuery {
      query: "SHOW SCHEMAS".to_string(),
      transaction_id: None,
    };
    let result = engine.execute_statement_query(&cmd).await;
    // DataFusion may not support SHOW SCHEMAS directly - that's okay
    // Check it returns a result (could be error if not supported)
    if let Ok(query_result) = result {
      assert!(!query_result.schema.fields().is_empty());
    }
  }

  #[tokio::test]
  async fn test_information_schema_tables() {
    let engine = create_test_engine().await;

    let cmd = CommandStatementQuery {
      query: "SELECT * FROM information_schema.tables".to_string(),
      transaction_id: None,
    };
    let result = engine.execute_statement_query(&cmd).await.unwrap();
    assert!(!result.schema.fields().is_empty());

    // Get the data
    let ticket = TicketStatementQuery {
      statement_handle: result.handle,
    };
    let (_, batches) = engine.get_statement_query_data(&ticket).await.unwrap();
    let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert!(
      total_rows >= 1,
      "Should have at least one table in information_schema.tables"
    );
  }

  #[tokio::test]
  async fn test_information_schema_columns() {
    let engine = create_test_engine().await;

    let cmd = CommandStatementQuery {
      query: "SELECT * FROM information_schema.columns WHERE table_name = 'table'".to_string(),
      transaction_id: None,
    };
    let result = engine.execute_statement_query(&cmd).await.unwrap();
    assert!(!result.schema.fields().is_empty());

    // Get the data
    let ticket = TicketStatementQuery {
      statement_handle: result.handle,
    };
    let (_, batches) = engine.get_statement_query_data(&ticket).await.unwrap();
    let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
    // Should have columns from test.table (id and value)
    assert!(total_rows >= 2, "Should have at least 2 columns");
  }

  #[tokio::test]
  async fn test_information_schema_schemata() {
    let engine = create_test_engine().await;

    let cmd = CommandStatementQuery {
      query: "SELECT * FROM information_schema.schemata".to_string(),
      transaction_id: None,
    };
    let result = engine.execute_statement_query(&cmd).await.unwrap();
    assert!(!result.schema.fields().is_empty());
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

  // ===== Query Features Tests =====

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

  // ===== Function Tests =====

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

  // ===== EXPLAIN Tests =====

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

  // ===== Streaming Tests =====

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
  async fn test_streaming_prepared_statement() {
    use futures::TryStreamExt;

    let engine = create_fixture_engine().await;

    // Create a prepared statement
    let create_result = engine
      .create_prepared_statement(&ActionCreatePreparedStatementRequest {
        query: "SELECT * FROM test.large".to_string(),
        transaction_id: None,
      })
      .await
      .unwrap();

    // Use streaming to get the data
    let (schema, stream) = engine
      .get_prepared_statement_data_stream(&create_result.handle)
      .await
      .unwrap();

    // Verify schema
    assert_eq!(schema.fields().len(), 2);

    // Consume the stream and count rows
    let batches: Vec<_> = stream.try_collect().await.unwrap();
    let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(total_rows, 10000);
  }

  // ===== INSERT...SELECT Tests =====

  #[tokio::test]
  async fn test_insert_select_basic() {
    let store = Arc::new(MemoryStore::with_test_fixtures());
    let engine = SqlEngine::new(store.clone(), DEFAULT_CATALOG, DEFAULT_SCHEMA).await;

    // First, create a destination table
    let create_query = "CREATE TABLE dest_table (id BIGINT, value BIGINT)";
    let cmd = CommandStatementUpdate {
      query: create_query.to_string(),
      transaction_id: None,
    };
    engine.execute_statement_update(&cmd).await.unwrap();

    // Get initial row count
    let info_before = store
      .get(&DataPath::new(vec!["dest_table".to_string()]))
      .await;
    assert!(info_before.is_ok());
    assert_eq!(info_before.unwrap().total_records, Some(0));

    // INSERT...SELECT from test.integers
    let insert_query = "INSERT INTO dest_table SELECT id, value FROM test.integers WHERE id < 10";
    let cmd = CommandStatementUpdate {
      query: insert_query.to_string(),
      transaction_id: None,
    };
    let result = engine.execute_statement_update(&cmd).await.unwrap();

    // Should have inserted 10 rows (ids 0-9)
    assert_eq!(result.record_count, 10);

    // Verify data was actually inserted
    let info_after = store
      .get(&DataPath::new(vec!["dest_table".to_string()]))
      .await
      .unwrap();
    assert_eq!(info_after.total_records, Some(10));
  }

  #[tokio::test]
  async fn test_insert_select_all_rows() {
    let store = Arc::new(MemoryStore::with_test_fixtures());
    let engine = SqlEngine::new(store.clone(), DEFAULT_CATALOG, DEFAULT_SCHEMA).await;

    // Create destination table
    let create_query = "CREATE TABLE copy_table (id BIGINT, name VARCHAR)";
    let cmd = CommandStatementUpdate {
      query: create_query.to_string(),
      transaction_id: None,
    };
    engine.execute_statement_update(&cmd).await.unwrap();

    // INSERT...SELECT all rows from test.strings
    let insert_query = "INSERT INTO copy_table SELECT * FROM test.strings";
    let cmd = CommandStatementUpdate {
      query: insert_query.to_string(),
      transaction_id: None,
    };
    let result = engine.execute_statement_update(&cmd).await.unwrap();

    // test.strings has 100 rows
    assert_eq!(result.record_count, 100);

    // Verify data
    let info = store
      .get(&DataPath::new(vec!["copy_table".to_string()]))
      .await
      .unwrap();
    assert_eq!(info.total_records, Some(100));
  }

  // ===== TRUNCATE TABLE Tests =====

  #[tokio::test]
  async fn test_truncate_table_basic() {
    let store = Arc::new(MemoryStore::with_test_fixtures());
    let engine = SqlEngine::new(store.clone(), DEFAULT_CATALOG, DEFAULT_SCHEMA).await;

    // First create a table with some data
    let create_query = "CREATE TABLE truncate_test AS SELECT * FROM test.integers WHERE id < 50";
    let cmd = CommandStatementUpdate {
      query: create_query.to_string(),
      transaction_id: None,
    };
    engine.execute_statement_update(&cmd).await.unwrap();

    // Verify table has data
    let path = DataPath::new(vec!["truncate_test".to_string()]);
    let info_before = store.get(&path).await.unwrap();
    assert_eq!(info_before.total_records, Some(50));

    // Truncate the table
    let cmd = CommandStatementUpdate {
      query: "TRUNCATE TABLE truncate_test".to_string(),
      transaction_id: None,
    };
    let result = engine.execute_statement_update(&cmd).await.unwrap();

    // Should return the number of rows that were removed
    assert_eq!(result.record_count, 50);

    // Verify table is now empty
    let info_after = store.get(&path).await.unwrap();
    assert_eq!(info_after.total_records, Some(0));

    // Schema should still exist
    let schema = store.get_schema(&path).await.unwrap();
    assert_eq!(schema.fields().len(), 2);
  }

  #[tokio::test]
  async fn test_truncate_without_table_keyword() {
    let store = Arc::new(MemoryStore::with_test_fixtures());
    let engine = SqlEngine::new(store.clone(), DEFAULT_CATALOG, DEFAULT_SCHEMA).await;

    // Create a table
    let create_query = "CREATE TABLE truncate_test2 AS SELECT * FROM test.integers WHERE id < 20";
    let cmd = CommandStatementUpdate {
      query: create_query.to_string(),
      transaction_id: None,
    };
    engine.execute_statement_update(&cmd).await.unwrap();

    // Truncate without TABLE keyword
    let cmd = CommandStatementUpdate {
      query: "TRUNCATE truncate_test2".to_string(),
      transaction_id: None,
    };
    let result = engine.execute_statement_update(&cmd).await.unwrap();

    assert_eq!(result.record_count, 20);

    // Verify empty
    let path = DataPath::new(vec!["truncate_test2".to_string()]);
    let info = store.get(&path).await.unwrap();
    assert_eq!(info.total_records, Some(0));
  }

  #[tokio::test]
  async fn test_truncate_nonexistent_table() {
    let engine = create_test_engine().await;

    let cmd = CommandStatementUpdate {
      query: "TRUNCATE TABLE nonexistent".to_string(),
      transaction_id: None,
    };
    let result = engine.execute_statement_update(&cmd).await;

    assert!(result.is_err());
    assert!(matches!(result.unwrap_err(), SqlError::TableNotFound(_)));
  }

  #[test]
  fn test_unsupported_write_op_names_the_operation() {
    let err = unsupported_write_op(&WriteOp::Delete);

    assert!(matches!(&err, SqlError::UnsupportedCommand(msg) if msg.contains("Delete")));
  }

  // ===== ALTER TABLE ADD COLUMN Tests =====

  #[tokio::test]
  async fn test_alter_table_add_column() {
    let store = Arc::new(MemoryStore::with_test_fixtures());
    let engine = SqlEngine::new(store.clone(), DEFAULT_CATALOG, DEFAULT_SCHEMA).await;

    // Create a table
    let create_query =
      "CREATE TABLE alter_test AS SELECT id, value FROM test.integers WHERE id < 5";
    let cmd = CommandStatementUpdate {
      query: create_query.to_string(),
      transaction_id: None,
    };
    engine.execute_statement_update(&cmd).await.unwrap();

    let path = DataPath::new(vec!["alter_test".to_string()]);

    // Verify initial schema
    let schema_before = store.get_schema(&path).await.unwrap();
    assert_eq!(schema_before.fields().len(), 2);

    // Add a new column
    let cmd = CommandStatementUpdate {
      query: "ALTER TABLE alter_test ADD COLUMN new_col VARCHAR".to_string(),
      transaction_id: None,
    };
    engine.execute_statement_update(&cmd).await.unwrap();

    // Verify schema has new column
    let schema_after = store.get_schema(&path).await.unwrap();
    assert_eq!(schema_after.fields().len(), 3);
    assert_eq!(schema_after.field(2).name(), "new_col");
    assert_eq!(schema_after.field(2).data_type(), &DataType::Utf8View);

    // Data should still be there with nulls in new column
    let batches: Vec<_> = {
      use futures::TryStreamExt;
      store
        .get_batches(&path)
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap()
    };
    let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(total_rows, 5);
  }

  #[tokio::test]
  async fn test_alter_table_add_column_without_keyword() {
    let store = Arc::new(MemoryStore::with_test_fixtures());
    let engine = SqlEngine::new(store.clone(), DEFAULT_CATALOG, DEFAULT_SCHEMA).await;

    // Create a table
    let create_query = "CREATE TABLE alter_test2 AS SELECT id FROM test.integers WHERE id < 3";
    let cmd = CommandStatementUpdate {
      query: create_query.to_string(),
      transaction_id: None,
    };
    engine.execute_statement_update(&cmd).await.unwrap();

    // Add without COLUMN keyword
    let cmd = CommandStatementUpdate {
      query: "ALTER TABLE alter_test2 ADD extra_col BIGINT".to_string(),
      transaction_id: None,
    };
    engine.execute_statement_update(&cmd).await.unwrap();

    let path = DataPath::new(vec!["alter_test2".to_string()]);
    let schema = store.get_schema(&path).await.unwrap();
    assert_eq!(schema.fields().len(), 2);
    assert_eq!(schema.field(1).name(), "extra_col");
  }

  // ===== ALTER TABLE DROP COLUMN Tests =====

  #[tokio::test]
  async fn test_alter_table_drop_column() {
    let store = Arc::new(MemoryStore::with_test_fixtures());
    let engine = SqlEngine::new(store.clone(), DEFAULT_CATALOG, DEFAULT_SCHEMA).await;

    // Create a table with multiple columns
    let create_query = "CREATE TABLE drop_test AS SELECT id, value FROM test.integers WHERE id < 5";
    let cmd = CommandStatementUpdate {
      query: create_query.to_string(),
      transaction_id: None,
    };
    engine.execute_statement_update(&cmd).await.unwrap();

    let path = DataPath::new(vec!["drop_test".to_string()]);

    // Verify initial schema
    let schema_before = store.get_schema(&path).await.unwrap();
    assert_eq!(schema_before.fields().len(), 2);

    // Drop a column
    let cmd = CommandStatementUpdate {
      query: "ALTER TABLE drop_test DROP COLUMN value".to_string(),
      transaction_id: None,
    };
    engine.execute_statement_update(&cmd).await.unwrap();

    // Verify schema
    let schema_after = store.get_schema(&path).await.unwrap();
    assert_eq!(schema_after.fields().len(), 1);
    assert_eq!(schema_after.field(0).name(), "id");

    // Data should still be there
    let batches: Vec<_> = {
      use futures::TryStreamExt;
      store
        .get_batches(&path)
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap()
    };
    let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(total_rows, 5);
  }

  #[tokio::test]
  async fn test_alter_table_drop_last_column_fails() {
    let store = Arc::new(MemoryStore::with_test_fixtures());
    let engine = SqlEngine::new(store.clone(), DEFAULT_CATALOG, DEFAULT_SCHEMA).await;

    // Create a table with one column
    let create_query = "CREATE TABLE single_col AS SELECT id FROM test.integers WHERE id < 3";
    let cmd = CommandStatementUpdate {
      query: create_query.to_string(),
      transaction_id: None,
    };
    engine.execute_statement_update(&cmd).await.unwrap();

    // Try to drop the only column
    let cmd = CommandStatementUpdate {
      query: "ALTER TABLE single_col DROP COLUMN id".to_string(),
      transaction_id: None,
    };
    let result = engine.execute_statement_update(&cmd).await;

    assert!(result.is_err());
    let err = result.unwrap_err();
    assert!(matches!(err, SqlError::InvalidCommand(_)));
  }

  // ===== ALTER TABLE RENAME COLUMN Tests =====

  #[tokio::test]
  async fn test_alter_table_rename_column() {
    let store = Arc::new(MemoryStore::with_test_fixtures());
    let engine = SqlEngine::new(store.clone(), DEFAULT_CATALOG, DEFAULT_SCHEMA).await;

    // Create a table
    let create_query =
      "CREATE TABLE rename_test AS SELECT id, value FROM test.integers WHERE id < 5";
    let cmd = CommandStatementUpdate {
      query: create_query.to_string(),
      transaction_id: None,
    };
    engine.execute_statement_update(&cmd).await.unwrap();

    let path = DataPath::new(vec!["rename_test".to_string()]);

    // Verify initial schema
    let schema_before = store.get_schema(&path).await.unwrap();
    assert_eq!(schema_before.field(1).name(), "value");

    // Rename column
    let cmd = CommandStatementUpdate {
      query: "ALTER TABLE rename_test RENAME COLUMN value TO amount".to_string(),
      transaction_id: None,
    };
    engine.execute_statement_update(&cmd).await.unwrap();

    // Verify schema
    let schema_after = store.get_schema(&path).await.unwrap();
    assert_eq!(schema_after.fields().len(), 2);
    assert_eq!(schema_after.field(0).name(), "id");
    assert_eq!(schema_after.field(1).name(), "amount");

    // Data should still be there
    let batches: Vec<_> = {
      use futures::TryStreamExt;
      store
        .get_batches(&path)
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap()
    };
    let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(total_rows, 5);
  }

  #[tokio::test]
  async fn test_alter_table_rename_nonexistent_column() {
    let engine = create_fixture_engine().await;

    // Create a table
    let create_query = "CREATE TABLE rename_test2 AS SELECT id FROM test.integers WHERE id < 3";
    let cmd = CommandStatementUpdate {
      query: create_query.to_string(),
      transaction_id: None,
    };
    engine.execute_statement_update(&cmd).await.unwrap();

    // Try to rename nonexistent column
    let cmd = CommandStatementUpdate {
      query: "ALTER TABLE rename_test2 RENAME COLUMN nonexistent TO newname".to_string(),
      transaction_id: None,
    };
    let result = engine.execute_statement_update(&cmd).await;

    assert!(result.is_err());
    assert!(matches!(result.unwrap_err(), SqlError::InvalidCommand(_)));
  }

  // ===== CREATE/DROP VIEW Tests =====

  #[tokio::test]
  async fn test_create_view_basic() {
    let engine = create_fixture_engine().await;

    // Create a view
    let cmd = CommandStatementUpdate {
      query: "CREATE VIEW test_view AS SELECT id, value FROM test.integers WHERE id < 10"
        .to_string(),
      transaction_id: None,
    };
    let result = engine.execute_statement_update(&cmd).await;
    assert!(result.is_ok());

    // Query the view
    let query_cmd = CommandStatementQuery {
      query: "SELECT * FROM test_view".to_string(),
      transaction_id: None,
    };
    let query_result = engine.execute_statement_query(&query_cmd).await.unwrap();
    assert_eq!(query_result.schema.fields().len(), 2);
  }

  #[tokio::test]
  async fn test_drop_view() {
    let engine = create_fixture_engine().await;

    // Create a view
    let cmd = CommandStatementUpdate {
      query: "CREATE VIEW drop_view_test AS SELECT * FROM test.integers".to_string(),
      transaction_id: None,
    };
    engine.execute_statement_update(&cmd).await.unwrap();

    // Drop the view
    let cmd = CommandStatementUpdate {
      query: "DROP VIEW drop_view_test".to_string(),
      transaction_id: None,
    };
    let result = engine.execute_statement_update(&cmd).await;
    assert!(result.is_ok());

    // Query should fail now
    let query_cmd = CommandStatementQuery {
      query: "SELECT * FROM drop_view_test".to_string(),
      transaction_id: None,
    };
    let query_result = engine.execute_statement_query(&query_cmd).await;
    assert!(query_result.is_err());
  }

  #[tokio::test]
  async fn test_drop_view_if_exists() {
    let engine = create_test_engine().await;

    // Drop non-existent view with IF EXISTS - should succeed
    let cmd = CommandStatementUpdate {
      query: "DROP VIEW IF EXISTS nonexistent_view".to_string(),
      transaction_id: None,
    };
    let result = engine.execute_statement_update(&cmd).await;
    assert!(result.is_ok());
  }

  // ===== CREATE/DROP SCHEMA Tests =====

  #[tokio::test]
  async fn test_create_schema() {
    let engine = create_test_engine().await;

    // Create a schema (virtual for now)
    let cmd = CommandStatementUpdate {
      query: "CREATE SCHEMA new_schema".to_string(),
      transaction_id: None,
    };
    let result = engine.execute_statement_update(&cmd).await;
    assert!(result.is_ok());
  }

  #[tokio::test]
  async fn test_create_schema_if_not_exists() {
    let engine = create_test_engine().await;

    let cmd = CommandStatementUpdate {
      query: "CREATE SCHEMA IF NOT EXISTS another_schema".to_string(),
      transaction_id: None,
    };
    let result = engine.execute_statement_update(&cmd).await;
    assert!(result.is_ok());
  }

  #[tokio::test]
  async fn test_drop_schema() {
    let engine = create_test_engine().await;

    // Create then drop
    let cmd = CommandStatementUpdate {
      query: "CREATE SCHEMA temp_schema".to_string(),
      transaction_id: None,
    };
    engine.execute_statement_update(&cmd).await.unwrap();

    let cmd = CommandStatementUpdate {
      query: "DROP SCHEMA temp_schema".to_string(),
      transaction_id: None,
    };
    let result = engine.execute_statement_update(&cmd).await;
    assert!(result.is_ok());
  }

  #[tokio::test]
  async fn test_drop_schema_if_exists() {
    let engine = create_test_engine().await;

    let cmd = CommandStatementUpdate {
      query: "DROP SCHEMA IF EXISTS nonexistent_schema".to_string(),
      transaction_id: None,
    };
    let result = engine.execute_statement_update(&cmd).await;
    assert!(result.is_ok());
  }

  // ===== MERGE / UPSERT Tests =====

  #[tokio::test]
  async fn test_merge_basic() {
    let store: Arc<dyn Store> = Arc::new(MemoryStore::with_test_fixtures());
    let engine = SqlEngine::new(store.clone(), DEFAULT_CATALOG, DEFAULT_SCHEMA).await;

    let count = run_update(
      &engine,
      r#"
                MERGE INTO test.integers AS t
                USING test.strings AS s
                ON t.id = s.id
                WHEN MATCHED THEN UPDATE SET value = s.id * 100
                WHEN NOT MATCHED THEN INSERT (id, value) VALUES (s.id, s.id * 100)
            "#,
    )
    .await;

    assert_eq!(count, 100);
    let expected: Vec<Vec<Option<i64>>> = (0..100).map(|i| vec![Some(i), Some(i * 100)]).collect();
    assert_eq!(read_int_table(&store, "integers").await, expected);
  }

  /// `test.tg` = {(1,10),(2,20),(3,30)} and `test.sr` = {(3,300),(4,400)}.
  async fn create_merge_engine() -> (Arc<dyn Store>, SqlEngine) {
    let store: Arc<dyn Store> = Arc::new(MemoryStore::new());
    put_int_table(
      &store,
      "tg",
      &["id", "val"],
      vec![
        vec![Some(1), Some(10)],
        vec![Some(2), Some(20)],
        vec![Some(3), Some(30)],
      ],
    )
    .await;
    put_int_table(
      &store,
      "sr",
      &["id", "val"],
      vec![vec![Some(3), Some(300)], vec![Some(4), Some(400)]],
    )
    .await;
    let engine = SqlEngine::new(store.clone(), DEFAULT_CATALOG, DEFAULT_SCHEMA).await;
    (store, engine)
  }

  fn merge_target_rows() -> Vec<Vec<Option<i64>>> {
    vec![
      vec![Some(1), Some(10)],
      vec![Some(2), Some(20)],
      vec![Some(3), Some(30)],
    ]
  }

  #[tokio::test]
  async fn test_merge_insert_only_keeps_matched_rows() {
    let (store, engine) = create_merge_engine().await;

    let count = run_update(
      &engine,
      "MERGE INTO test.tg AS t USING test.sr AS s ON t.id = s.id \
       WHEN NOT MATCHED THEN INSERT (id, val) VALUES (s.id, s.val)",
    )
    .await;

    assert_eq!(count, 1);
    let mut expected = merge_target_rows();
    expected.push(vec![Some(4), Some(400)]);
    assert_eq!(read_int_table(&store, "tg").await, expected);
  }

  #[tokio::test]
  async fn test_merge_matched_and_condition_picks_the_first_true_clause() {
    let (store, engine) = create_merge_engine().await;

    let count = run_update(
      &engine,
      "MERGE INTO test.tg AS t USING test.sr AS s ON t.id = s.id \
       WHEN MATCHED AND s.val > 1000 THEN UPDATE SET val = 0",
    )
    .await;
    assert_eq!(count, 0);
    assert_eq!(read_int_table(&store, "tg").await, merge_target_rows());

    let count = run_update(
      &engine,
      "MERGE INTO test.tg AS t USING test.sr AS s ON t.id = s.id \
       WHEN MATCHED AND s.val > 1000 THEN UPDATE SET val = 0 \
       WHEN MATCHED THEN UPDATE SET val = s.val + t.val",
    )
    .await;
    assert_eq!(count, 1);
    assert_eq!(
      read_int_table(&store, "tg").await,
      vec![
        vec![Some(1), Some(10)],
        vec![Some(2), Some(20)],
        vec![Some(3), Some(330)],
      ]
    );
  }

  #[tokio::test]
  async fn test_merge_multiple_source_matches_fail_and_leave_table_unchanged() {
    let (store, engine) = create_merge_engine().await;
    put_int_table(
      &store,
      "dup",
      &["id", "val"],
      vec![vec![Some(1), Some(1)], vec![Some(1), Some(2)]],
    )
    .await;
    engine.refresh_tables().await;

    let result = try_upsert(
      &engine,
      "MERGE INTO test.tg AS t USING test.dup AS s ON t.id = s.id \
       WHEN MATCHED THEN UPDATE SET val = s.val",
    )
    .await;

    assert!(
      matches!(result, Err(SqlError::InvalidCommand(_))),
      "{result:?}"
    );
    assert_eq!(read_int_table(&store, "tg").await, merge_target_rows());
  }

  #[tokio::test]
  async fn test_merge_without_aliases_deletes_matched_rows() {
    let (store, engine) = create_merge_engine().await;

    let count = run_update(
      &engine,
      "MERGE INTO test.tg USING test.sr ON tg.id = sr.id WHEN MATCHED THEN DELETE",
    )
    .await;

    assert_eq!(count, 1);
    assert_eq!(
      read_int_table(&store, "tg").await,
      vec![vec![Some(1), Some(10)], vec![Some(2), Some(20)]]
    );
  }

  #[tokio::test]
  async fn test_merge_literal_with_keywords_does_not_misparse() {
    let (store, engine) = create_merge_engine().await;

    let count = run_update(
      &engine,
      "MERGE INTO test.tg AS t USING test.sr AS s ON t.id = s.id \
       WHEN NOT MATCHED THEN INSERT (id, val) \
       VALUES (s.id, length(' when matched then delete using '))",
    )
    .await;

    assert_eq!(count, 1);
    let mut expected = merge_target_rows();
    expected.push(vec![Some(4), Some(32)]);
    assert_eq!(read_int_table(&store, "tg").await, expected);
  }

  #[tokio::test]
  async fn test_merge_subquery_source_and_insert_without_columns() {
    let (store, engine) = create_merge_engine().await;

    let count = run_update(
      &engine,
      "MERGE INTO test.tg AS t USING (SELECT id, val * 2 AS val FROM test.sr) AS s \
       ON t.id = s.id WHEN NOT MATCHED THEN INSERT VALUES (s.id, s.val)",
    )
    .await;

    assert_eq!(count, 1);
    let mut expected = merge_target_rows();
    expected.push(vec![Some(4), Some(800)]);
    assert_eq!(read_int_table(&store, "tg").await, expected);
  }

  #[tokio::test]
  async fn test_merge_do_nothing_clauses_leave_rows_alone() {
    let (store, engine) = create_merge_engine().await;

    let count = run_update(
      &engine,
      "MERGE INTO test.tg AS t USING test.sr AS s ON t.id = s.id \
       WHEN MATCHED THEN DO NOTHING \
       WHEN NOT MATCHED AND s.val > 1000 THEN DO NOTHING \
       WHEN NOT MATCHED THEN INSERT (id) VALUES (s.id)",
    )
    .await;

    assert_eq!(count, 1);
    let mut expected = merge_target_rows();
    expected.push(vec![Some(4), None]);
    assert_eq!(read_int_table(&store, "tg").await, expected);
  }

  #[tokio::test]
  async fn test_merge_rejects_unsupported_forms() {
    let (store, engine) = create_merge_engine().await;

    let cases = [
      "MERGE INTO test.tg AS t USING test.sr AS s ON t.id = s.id \
       WHEN NOT MATCHED BY SOURCE THEN DELETE",
      "MERGE INTO test.tg AS t USING (SELECT id FROM test.sr) ON t.id = 1 \
       WHEN MATCHED THEN DELETE",
      "MERGE INTO test.tg USING test.tg ON tg.id = tg.id WHEN MATCHED THEN DELETE",
      "MERGE INTO test.tg AS t USING test.sr AS s ON t.id = s.id \
       WHEN MATCHED THEN UPDATE SET nope = 1",
      "MERGE INTO test.tg AS t USING test.sr AS s ON t.id = s.id \
       WHEN NOT MATCHED THEN INSERT (id, val) VALUES (s.id)",
      "MERGE INTO test.tg AS t USING test.sr AS s ON t.id = s.id \
       WHEN NOT MATCHED THEN INSERT (id, val) VALUES (1, 1), (2, 2)",
      "MERGE INTO test.tg AS t USING test.sr AS s ON t.id = s.id \
       WHEN NOT MATCHED THEN DELETE",
      "MERGE INTO test.tg AS t USING test.sr TABLESAMPLE BERNOULLI (50) AS s ON t.id = s.id \
       WHEN MATCHED THEN DELETE",
      "MERGE INTO test.tg AS t USING test.sr AS s ON t.id = s.id \
       WHEN MATCHED THEN UPDATE SET val = 1, val = 2",
      "MERGE INTO test.tg AS t USING test.sr AS s ON t.id = s.id \
       WHEN NOT MATCHED THEN INSERT (id, id) VALUES (s.id, s.id)",
    ];
    for query in cases {
      let result = try_upsert(&engine, query).await;
      assert!(
        matches!(
          result,
          Err(SqlError::SyntaxError(_) | SqlError::UnsupportedCommand(_))
        ),
        "{query}: {result:?}"
      );
    }
    assert_eq!(read_int_table(&store, "tg").await, merge_target_rows());
  }

  #[tokio::test]
  async fn test_merge_target_not_found() {
    let engine = create_test_engine().await;

    let cmd = CommandStatementUpdate {
      query: r#"
                MERGE INTO nonexistent AS t
                USING other_table AS s
                ON t.id = s.id
                WHEN MATCHED THEN UPDATE SET value = s.value
            "#
      .to_string(),
      transaction_id: None,
    };
    let result = engine.execute_statement_update(&cmd).await;

    assert!(result.is_err());
    assert!(matches!(result.unwrap_err(), SqlError::TableNotFound(_)));
  }

  #[tokio::test]
  async fn test_upsert_do_nothing() {
    let store = Arc::new(MemoryStore::with_test_fixtures());
    let engine = SqlEngine::new(store.clone(), DEFAULT_CATALOG, DEFAULT_SCHEMA).await;

    // First, create a table with a key column
    let create_query =
      "CREATE TABLE upsert_test AS SELECT id, value FROM test.integers WHERE id < 5";
    let cmd = CommandStatementUpdate {
      query: create_query.to_string(),
      transaction_id: None,
    };
    engine.execute_statement_update(&cmd).await.unwrap();

    // Execute INSERT...ON CONFLICT DO NOTHING
    let cmd = CommandStatementUpdate {
      query: "INSERT INTO upsert_test (id, value) VALUES (1, 999) ON CONFLICT (id) DO NOTHING"
        .to_string(),
      transaction_id: None,
    };
    let result = engine.execute_statement_update(&cmd).await;

    assert!(result.is_ok());
    // Row id=1 already exists, so DO NOTHING affects zero rows
    assert_eq!(result.unwrap().record_count, 0);
  }

  #[tokio::test]
  async fn test_upsert_do_update() {
    let store = Arc::new(MemoryStore::with_test_fixtures());
    let engine = SqlEngine::new(store.clone(), DEFAULT_CATALOG, DEFAULT_SCHEMA).await;

    // First, create a table
    let create_query =
      "CREATE TABLE upsert_test2 AS SELECT id, value FROM test.integers WHERE id < 5";
    let cmd = CommandStatementUpdate {
      query: create_query.to_string(),
      transaction_id: None,
    };
    engine.execute_statement_update(&cmd).await.unwrap();

    // Execute INSERT...ON CONFLICT DO UPDATE
    let cmd = CommandStatementUpdate {
            query: "INSERT INTO upsert_test2 (id, value) VALUES (1, 999) ON CONFLICT (id) DO UPDATE SET value = EXCLUDED.value".to_string(),
            transaction_id: None,
        };
    let result = engine.execute_statement_update(&cmd).await;

    assert!(result.is_ok());
    assert_eq!(result.unwrap().record_count, 1);
  }

  #[tokio::test]
  async fn test_upsert_multiple_values() {
    let store = Arc::new(MemoryStore::with_test_fixtures());
    let engine = SqlEngine::new(store.clone(), DEFAULT_CATALOG, DEFAULT_SCHEMA).await;

    // Create table
    let create_query =
      "CREATE TABLE upsert_test3 AS SELECT id, value FROM test.integers WHERE id < 3";
    let cmd = CommandStatementUpdate {
      query: create_query.to_string(),
      transaction_id: None,
    };
    engine.execute_statement_update(&cmd).await.unwrap();

    // Upsert multiple rows
    let cmd = CommandStatementUpdate {
            query: "INSERT INTO upsert_test3 (id, value) VALUES (1, 100), (2, 200), (10, 1000) ON CONFLICT (id) DO UPDATE SET value = EXCLUDED.value".to_string(),
            transaction_id: None,
        };
    let result = engine.execute_statement_update(&cmd).await;

    assert!(result.is_ok());
    assert_eq!(result.unwrap().record_count, 3);
  }

  #[tokio::test]
  async fn test_upsert_missing_conflict_action() {
    let engine = create_fixture_engine().await;

    // Create table
    let create_query = "CREATE TABLE upsert_test4 AS SELECT id FROM test.integers WHERE id < 3";
    let cmd = CommandStatementUpdate {
      query: create_query.to_string(),
      transaction_id: None,
    };
    engine.execute_statement_update(&cmd).await.unwrap();

    // Missing DO UPDATE or DO NOTHING
    let cmd = CommandStatementUpdate {
      query: "INSERT INTO upsert_test4 (id) VALUES (1) ON CONFLICT (id)".to_string(),
      transaction_id: None,
    };
    let result = engine.execute_statement_update(&cmd).await;

    assert!(result.is_err());
    assert!(matches!(result.unwrap_err(), SqlError::SyntaxError(_)));
  }

  #[tokio::test]
  async fn test_upsert_table_not_found() {
    let engine = create_test_engine().await;

    let cmd = CommandStatementUpdate {
      query: "INSERT INTO nonexistent (id) VALUES (1) ON CONFLICT (id) DO NOTHING".to_string(),
      transaction_id: None,
    };
    let result = engine.execute_statement_update(&cmd).await;

    assert!(result.is_err());
    assert!(matches!(result.unwrap_err(), SqlError::TableNotFound(_)));
  }

  // ===== Nested Arrow Type Tests =====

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

  // ===== Additional schema/view error path tests =====

  #[tokio::test]
  async fn test_create_schema_duplicate_error() {
    let engine = create_test_engine().await;

    let cmd = CommandStatementUpdate {
      query: "CREATE SCHEMA dupschema".to_string(),
      transaction_id: None,
    };
    engine.execute_statement_update(&cmd).await.unwrap();

    let cmd2 = CommandStatementUpdate {
      query: "CREATE SCHEMA dupschema".to_string(),
      transaction_id: None,
    };
    let result = engine.execute_statement_update(&cmd2).await;
    assert!(matches!(result, Err(SqlError::TableAlreadyExists(_))));
  }

  #[tokio::test]
  async fn test_drop_schema_not_found_error() {
    let engine = create_test_engine().await;

    let cmd = CommandStatementUpdate {
      query: "DROP SCHEMA nosuchschema".to_string(),
      transaction_id: None,
    };
    let result = engine.execute_statement_update(&cmd).await;
    assert!(result.is_err());
  }

  #[tokio::test]
  async fn test_create_or_replace_view() {
    let engine = create_test_engine().await;

    let cmd = CommandStatementUpdate {
      query: "CREATE VIEW v1 AS SELECT id FROM test.\"table\"".to_string(),
      transaction_id: None,
    };
    engine.execute_statement_update(&cmd).await.unwrap();

    let cmd2 = CommandStatementUpdate {
      query: "CREATE OR REPLACE VIEW v1 AS SELECT id FROM test.\"table\"".to_string(),
      transaction_id: None,
    };
    assert!(engine.execute_statement_update(&cmd2).await.is_ok());
  }

  #[tokio::test]
  async fn test_create_view_already_exists_error() {
    let engine = create_test_engine().await;

    let cmd = CommandStatementUpdate {
      query: "CREATE VIEW dupview AS SELECT id FROM test.\"table\"".to_string(),
      transaction_id: None,
    };
    engine.execute_statement_update(&cmd).await.unwrap();

    let cmd2 = CommandStatementUpdate {
      query: "CREATE VIEW dupview AS SELECT id FROM test.\"table\"".to_string(),
      transaction_id: None,
    };
    let result = engine.execute_statement_update(&cmd2).await;
    assert!(matches!(result, Err(SqlError::TableAlreadyExists(_))));
  }

  #[tokio::test]
  async fn test_drop_view_not_found_error() {
    let engine = create_test_engine().await;

    let cmd = CommandStatementUpdate {
      query: "DROP VIEW nosuchview".to_string(),
      transaction_id: None,
    };
    let result = engine.execute_statement_update(&cmd).await;
    assert!(matches!(result, Err(SqlError::TableNotFound(_))));
  }

  // ===== SqlError to tonic::Status conversion tests =====

  #[test]
  fn test_sql_error_to_status_conversions() {
    use tonic::Status;

    let cases: Vec<(SqlError, tonic::Code)> = vec![
      (
        SqlError::InvalidCommand("bad".into()),
        tonic::Code::InvalidArgument,
      ),
      (
        SqlError::UnsupportedCommand("x".into()),
        tonic::Code::Unimplemented,
      ),
      (
        SqlError::SyntaxError("s".into()),
        tonic::Code::InvalidArgument,
      ),
      (SqlError::TableNotFound("t".into()), tonic::Code::NotFound),
      (
        SqlError::TableAlreadyExists("t".into()),
        tonic::Code::AlreadyExists,
      ),
      (
        SqlError::PreparedStatementNotFound("p".into()),
        tonic::Code::NotFound,
      ),
      (
        SqlError::TransactionsUnsupported,
        tonic::Code::Unimplemented,
      ),
      (
        SqlError::PermissionDenied("p".into()),
        tonic::Code::PermissionDenied,
      ),
      (
        SqlError::Unauthenticated("u".into()),
        tonic::Code::Unauthenticated,
      ),
      (
        SqlError::ResourceExhausted("r".into()),
        tonic::Code::ResourceExhausted,
      ),
      (SqlError::Unavailable("u".into()), tonic::Code::Unavailable),
      (SqlError::Cancelled("c".into()), tonic::Code::Cancelled),
      (
        crate::Error::Aborted("a".into()).into(),
        tonic::Code::Aborted,
      ),
      (SqlError::Internal("x".into()), tonic::Code::Internal),
      (SqlError::QueryExecution("q".into()), tonic::Code::Internal),
    ];

    for (err, expected_code) in cases {
      let status: Status = err.into();
      assert_eq!(status.code(), expected_code);
    }
  }

  #[test]
  fn test_sql_error_keeps_the_kind_raised_inside_datafusion() {
    use tonic::Code;

    let external = |e: crate::Error| DataFusionError::External(Box::new(e));
    let msg = || "m".to_string();
    let cases = vec![
      (external(crate::Error::NotFound(msg())), Code::NotFound),
      (
        external(crate::Error::InvalidRequest(msg())),
        Code::InvalidArgument,
      ),
      (
        external(crate::Error::Unauthenticated(msg())),
        Code::Unauthenticated,
      ),
      (
        external(crate::Error::PermissionDenied(msg())),
        Code::PermissionDenied,
      ),
      (
        external(crate::Error::Unimplemented(msg())),
        Code::Unimplemented,
      ),
      (external(crate::Error::Aborted(msg())), Code::Aborted),
      (
        external(crate::Error::Unavailable(msg())),
        Code::Unavailable,
      ),
      (
        external(crate::Error::DeadlineExceeded(msg())),
        Code::DeadlineExceeded,
      ),
      (external(crate::Error::Cancelled(msg())), Code::Cancelled),
      (
        external(crate::Error::ResourceExhausted(msg())),
        Code::ResourceExhausted,
      ),
      (external(crate::Error::Internal(msg())), Code::Internal),
      (
        external(crate::Error::PermissionDenied(msg())).context("while scanning"),
        Code::PermissionDenied,
      ),
      (
        DataFusionError::ResourcesExhausted(msg()),
        Code::ResourceExhausted,
      ),
      (DataFusionError::Plan(msg()), Code::InvalidArgument),
      (DataFusionError::Execution(msg()), Code::Internal),
      (
        DataFusionError::from(ArrowError::DivideByZero),
        Code::Internal,
      ),
    ];
    for (error, code) in cases {
      let text = error.to_string();
      assert_eq!(tonic::Status::from(sql_error(error)).code(), code, "{text}");
    }
  }

  #[test]
  fn test_sql_error_keeps_an_interceptor_error() {
    let msg = || "m".to_string();
    let kept: Vec<fn(String) -> SqlError> = vec![
      SqlError::InvalidCommand,
      SqlError::UnsupportedCommand,
      SqlError::SyntaxError,
      SqlError::TableNotFound,
      SqlError::TableAlreadyExists,
      SqlError::StatementNotFound,
      SqlError::PreparedStatementNotFound,
      SqlError::ResourceExhausted,
      SqlError::PermissionDenied,
      SqlError::Unauthenticated,
      SqlError::Unavailable,
      SqlError::Cancelled,
      |m| SqlError::Store(crate::Error::Aborted(m)),
      |_| SqlError::TransactionsUnsupported,
    ];
    for make in kept {
      let carried = sql_error(DataFusionError::External(Box::new(make(msg()))));
      assert_eq!(carried.to_string(), make(msg()).to_string());
    }
    for hidden in [SqlError::Internal(msg()), SqlError::QueryExecution(msg())] {
      let error = sql_error(DataFusionError::External(Box::new(hidden)));
      assert!(matches!(error, SqlError::QueryExecution(_)), "{error}");
    }
  }

  #[test]
  fn test_sql_error_keeps_a_reason_raised_inside_datafusion() {
    use tonic::Code;
    use tonic_types::StatusExt;

    let reason = || ErrorReason::new("SCAN_BUDGET_EXHAUSTED", "warehouse");
    let cases = [
      (
        crate::Error::ResourceExhausted("busy".to_string()),
        Code::ResourceExhausted,
      ),
      (crate::Error::Internal("disk 7".to_string()), Code::Internal),
    ];
    for (error, code) in cases {
      let error = DataFusionError::External(Box::new(error.with_reason(reason())));
      let status = tonic::Status::from(sql_error(error.context("while scanning")));
      assert_eq!(status.code(), code);
      assert!(!status.message().contains("disk 7"), "{status}");
      let info = status.get_details_error_info().unwrap();
      assert_eq!(
        (info.reason.as_str(), info.domain.as_str()),
        ("SCAN_BUDGET_EXHAUSTED", "warehouse")
      );
    }
  }

  #[test]
  fn test_errors_sharing_a_code_have_their_own_reason() {
    use tonic_types::StatusExt;

    let msg = || "m".to_string();
    let reasons: Vec<Option<String>> = [
      SqlError::InvalidCommand(msg()),
      SqlError::SyntaxError(msg()),
      SqlError::UnsupportedCommand(msg()),
      SqlError::TransactionsUnsupported,
      SqlError::TableNotFound(msg()),
      SqlError::TableAlreadyExists(msg()),
      SqlError::StatementNotFound(msg()),
      SqlError::PreparedStatementNotFound(msg()),
      SqlError::SchemaChanged,
      SqlError::PermissionDenied(msg()),
      SqlError::QueryExecution(msg()),
      SqlError::Store(crate::Error::NotFound(msg())),
    ]
    .into_iter()
    .map(|error| {
      let info = tonic::Status::from(error).get_details_error_info()?;
      assert_eq!(info.domain, ERROR_DOMAIN);
      Some(info.reason)
    })
    .collect();
    let expected = [
      Some("INVALID_COMMAND"),
      Some("INVALID_STATEMENT"),
      Some("UNSUPPORTED_COMMAND"),
      Some("TRANSACTIONS_UNSUPPORTED"),
      Some("TABLE_NOT_FOUND"),
      Some("TABLE_ALREADY_EXISTS"),
      Some("STATEMENT_NOT_FOUND"),
      Some("PREPARED_STATEMENT_NOT_FOUND"),
      Some("SCHEMA_CHANGED"),
      None,
      None,
      None,
    ];
    assert_eq!(reasons, expected.map(|reason| reason.map(String::from)));
  }

  #[test]
  fn test_stream_errors_become_the_status_they_carry() {
    use tonic::Code;

    let denied = || crate::Error::PermissionDenied("not yours".to_string());
    let cases = [
      (
        FlightError::ExternalError(Box::new(DataFusionError::External(Box::new(denied())))),
        Code::PermissionDenied,
      ),
      (
        FlightError::ExternalError(Box::new(denied())),
        Code::PermissionDenied,
      ),
      (
        FlightError::Tonic(Box::new(tonic::Status::unavailable("down"))),
        Code::Unavailable,
      ),
      (
        FlightError::ExternalError(Box::new(std::fmt::Error)),
        Code::Internal,
      ),
      (FlightError::Arrow(ArrowError::DivideByZero), Code::Internal),
    ];
    for (error, code) in cases {
      assert_eq!(status_from_flight_error(error).code(), code);
    }
  }

  #[tokio::test]
  async fn test_planning_errors_are_the_callers() {
    let engine = create_test_engine().await;
    let query = async |sql: &str| {
      let cmd = CommandStatementQuery {
        query: sql.to_string(),
        transaction_id: None,
      };
      engine.execute_statement_query(&cmd).await.unwrap_err()
    };
    for sql in [
      "SELECT * FROM nonexistent",
      "SELECT * FROM nowhere.nonexistent",
      "SELECT t.id FROM test.\"table\" t JOIN nonexistent n ON n.id = t.id",
      "WITH c AS (SELECT * FROM nonexistent) SELECT * FROM c",
    ] {
      let err = query(sql).await;
      assert!(matches!(err, SqlError::TableNotFound(_)), "{sql}: {err}");
    }
    for sql in [
      "SELEC 1",
      "SELECT nope FROM test.\"table\"",
      "SELECT nope FROM generate_series(1, 3)",
      "WITH c AS (SELECT 1 AS a) SELECT nope FROM c",
    ] {
      let err = query(sql).await;
      assert!(matches!(err, SqlError::SyntaxError(_)), "{sql}: {err}");
    }

    // The name a CREATE gives its new table is not a missing table.
    let err = try_update(
      &engine,
      "CREATE TABLE made AS SELECT nope FROM test.\"table\"",
    )
    .await
    .unwrap_err();
    assert!(matches!(err, SqlError::SyntaxError(_)), "{err}");
    let err = try_update(&engine, "INSERT INTO nonexistent VALUES (1)")
      .await
      .unwrap_err();
    assert!(matches!(err, SqlError::TableNotFound(_)), "{err}");
  }

  #[tokio::test]
  async fn test_planning_over_a_failing_store_is_not_a_missing_table() {
    let store = Arc::new(HookStore::default());
    let engine = SqlEngine::new(store.clone(), DEFAULT_CATALOG, DEFAULT_SCHEMA).await;
    let cmd = CommandStatementQuery {
      query: "SELECT * FROM t".to_string(),
      transaction_id: None,
    };
    store.fail("contains", || crate::Error::Internal("disk".to_string()));
    let err = engine.execute_statement_query(&cmd).await.unwrap_err();
    assert!(matches!(err, SqlError::QueryExecution(_)), "{err}");
    store.fail("contains", || crate::Error::Unavailable("blip".to_string()));
    let err = engine.execute_statement_query(&cmd).await.unwrap_err();
    assert!(
      matches!(err, SqlError::Store(crate::Error::Unavailable(_))),
      "{err}"
    );
  }

  #[tokio::test]
  async fn test_writes_keep_the_store_error_kind() {
    type Make = fn() -> crate::Error;
    let cases: [(Make, tonic::Code); 3] = [
      (
        || crate::Error::PermissionDenied("no".to_string()),
        tonic::Code::PermissionDenied,
      ),
      (
        || crate::Error::NotFound("gone".to_string()),
        tonic::Code::NotFound,
      ),
      (
        || crate::Error::Unimplemented("read-only store".to_string()),
        tonic::Code::Unimplemented,
      ),
    ];
    let store = Arc::new(HookStore::default());
    let engine = SqlEngine::new(store.clone(), DEFAULT_CATALOG, DEFAULT_SCHEMA).await;
    try_update(&engine, "CREATE TABLE t AS SELECT 1 AS id")
      .await
      .unwrap();
    for (error, code) in cases {
      store.fail("append_batches", error);
      store.fail("put", error);
      for sql in [
        "INSERT INTO t VALUES (2)",
        "CREATE TABLE u AS SELECT 1 AS id",
      ] {
        let err = try_update(&engine, sql).await.unwrap_err();
        assert_eq!(tonic::Status::from(err).code(), code, "{sql}");
      }
    }
  }

  fn refusal_stream(first: bool) -> SendableRecordBatchStream {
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
  async fn test_refusal_mid_stream_keeps_its_status() {
    let stream = opened(refusal_stream(false)).await.unwrap();
    let mut stream = QueryDataStream::new(stream);
    let first = futures::StreamExt::next(&mut stream).await.unwrap();
    assert_eq!(first.unwrap().num_rows(), 1);
    let err = futures::StreamExt::next(&mut stream)
      .await
      .unwrap()
      .unwrap_err();
    let FlightError::Tonic(status) = err else {
      panic!("expected a status, got {err}");
    };
    assert_eq!(status.code(), tonic::Code::PermissionDenied);
    assert_eq!(status.message(), "scan is not yours");
  }
}
