//! The engine: its catalog, sessions, limits and interceptor, and how a name finds a table.

use std::collections::HashMap;
use std::sync::{Arc, RwLock};
use std::time::Duration;

use arrow_flight::sql::{Any, Command};
use arrow_ipc::writer::IpcWriteOptions;
use arrow_schema::{ArrowError, SchemaRef};
use bytes::Bytes;
use datafusion::catalog::{CatalogProvider, MemoryCatalogProviderList};
use datafusion::common::TableReference;
use datafusion::dataframe::DataFrame;
use datafusion::execution::SessionStateBuilder;
use datafusion::execution::memory_pool::FairSpillPool;
use datafusion::execution::object_store::{
  DefaultObjectStoreRegistry, ObjectStoreRegistry, ObjectStoreUrl,
};
use datafusion::execution::runtime_env::{RuntimeEnv, RuntimeEnvBuilder};
use datafusion::prelude::{SQLOptions, SessionConfig, SessionContext};
use datafusion::sql::sqlparser::ast::{Ident, ObjectName};
use prost::Message;
use tracing::debug;

use crate::DataPath;
use crate::Store;
use crate::catalog::StoreCatalog;
use crate::extension::SharedSessionExtension;
use crate::interceptor::{InterceptContext, QueryInterception, SharedInterceptor};
use crate::sql::error::{SqlError, SqlResult, planning_error};
use crate::sql::prepared::{HandleLimits, Handles, sweep_idle_handles};
use crate::sql::statement::Admitted;
use crate::statement_cache::{InterceptionLimits, StatementCache, StatementCacheLimits};
use crate::store::store_for_caller;
use crate::ticket_key::TicketKey;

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
pub(super) fn normalize_ident(ident: &Ident) -> String {
  if ident.quote_style.is_some() {
    ident.value.clone()
  } else {
    ident.value.to_lowercase()
  }
}

/// The column an object name names: its last part, normalized.
pub(super) fn object_name_column(name: &ObjectName) -> SqlResult<String> {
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

/// A double-quoted SQL identifier.
pub(super) fn quote_sql_ident(name: &str) -> String {
  format!("\"{}\"", name.replace('"', "\"\""))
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

/// Refuse a statement that names a transaction before it runs: the engine has no
/// transactions, so its writes would apply at once whatever the client later
/// commits or rolls back.
pub(super) fn refuse_transaction(transaction_id: Option<&Bytes>) -> SqlResult<()> {
  match transaction_id {
    Some(_) => Err(SqlError::TransactionsUnsupported),
    None => Ok(()),
  }
}

/// The store a statement reads and writes through, and the schema its unqualified names are in.
pub(super) struct CallerStore {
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
  pub(super) catalog_name: String,
  pub(super) default_schema: String,
  pub(super) catalog: Arc<StoreCatalog>,
  pub(super) ctx: SessionContext,
  pub(super) handles: Arc<Handles>,
  sweeper: Option<tokio::task::JoinHandle<()>>,
  pub(super) interceptor: Option<SharedInterceptor>,
  pub(super) statements: StatementCache,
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
  pub(super) async fn admit(&self) -> SqlResult<Admitted> {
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
  pub(super) async fn caller_store(&self, ctx: &InterceptContext) -> SqlResult<CallerStore> {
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
  pub(super) async fn statement_context(&self, store: &CallerStore) -> SqlResult<SessionContext> {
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
  pub(super) async fn plan_client_query(
    &self,
    ctx: &InterceptContext,
    query: &str,
  ) -> SqlResult<DataFrame> {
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

  /// `name` with the catalog and schema `store`'s caller leaves out of it.
  pub(super) fn full_name(&self, store: &CallerStore, name: &TableReference) -> TableReference {
    let name = name.clone();
    name
      .resolve(&self.catalog_name, &store.default_schema)
      .into()
  }

  /// Whether `name` is a view registered on the engine's context.
  pub(super) fn is_view(&self, store: &CallerStore, name: &TableReference) -> bool {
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
  pub(super) async fn table_path(
    &self,
    store: &CallerStore,
    name: &TableReference,
  ) -> SqlResult<DataPath> {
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
  pub(super) async fn named_table_path(
    &self,
    store: &CallerStore,
    name: &ObjectName,
  ) -> SqlResult<DataPath> {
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
  pub(super) fn qualified_table_sql(&self, path: &DataPath) -> SqlResult<String> {
    let (_, schema, table) =
      StoreCatalog::path_to_catalog_schema_table(path, &self.catalog_name, &self.default_schema)
        .ok_or_else(|| SqlError::TableNotFound(path.to_string()))?;
    if schema == self.default_schema {
      Ok(format!("\"{}\".\"{}\"", self.default_schema, table))
    } else {
      Ok(format!("\"{}\".\"{}\"", schema, table))
    }
  }

  /// Consult a registered interceptor for `query` as the caller in `ctx`.
  pub(super) async fn intercept_query(
    &self,
    ctx: &InterceptContext,
    query: &str,
  ) -> SqlResult<Option<QueryInterception>> {
    match &self.interceptor {
      Some(interceptor) => interceptor.intercept_query_with_context(ctx, query).await,
      None => Ok(None),
    }
  }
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

#[cfg(test)]
mod tests {
  use super::*;
  use crate::sql::testing::*;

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
}
