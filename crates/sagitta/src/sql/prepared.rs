//! Prepared statements: their handles, bindings and limits.

use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};

use arrow_array::RecordBatch;
use arrow_flight::sql::{
  ActionClosePreparedStatementRequest, ActionCreatePreparedStatementRequest,
  ActionCreatePreparedStatementResult, CommandPreparedStatementQuery,
  CommandPreparedStatementUpdate,
};
use arrow_schema::SchemaRef;
use bytes::Bytes;
use datafusion::common::ScalarValue;
use datafusion::dataframe::DataFrame;
use datafusion::error::DataFusionError;
use datafusion::sql::sqlparser::ast::{
  FromTable, ObjectName, Statement as SqlStatement, TableFactor as SqlTableFactor, TableObject,
};
use datafusion::sql::sqlparser::dialect::GenericDialect;
use datafusion::sql::sqlparser::parser::Parser as SqlParser;
use tracing::{debug, info, warn};

use crate::error::limit_error;
use crate::interceptor::{InterceptContext, QueryInterception};
use crate::sql::dml::UpdateResult;
use crate::sql::engine::{CallerStore, SqlEngine, encode_schema_to_ipc, refuse_transaction};
use crate::sql::error::{SqlError, SqlResult, sql_error, table_error};
use crate::sql::params;
use crate::sql::statement::{QueryDataStream, QueryResult, check_advertised, opened};
use crate::statement_cache::Repeat;
use crate::statement_log::{statement_fingerprint, statement_kind};

/// The name of a plain table reference, or `None` for any other relation.
fn factor_table_name(factor: SqlTableFactor) -> Option<ObjectName> {
  match factor {
    SqlTableFactor::Table { name, .. } => Some(name),
    _ => None,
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
pub(super) struct PreparedStatement {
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
  /// The memory `rows` takes.
  bytes: usize,
}

/// The bindings a prepared statement holds, oldest first.
#[derive(Debug, Clone, Default)]
struct Bindings {
  latest: Option<Arc<Binding>>,
  by_handle: HashMap<Bytes, Arc<Binding>>,
  order: VecDeque<Bytes>,
  /// The memory every binding held takes.
  bytes: usize,
}

impl Bindings {
  /// Keep `binding` as the latest, dropping the oldest past
  /// [`MAX_BINDINGS_PER_STATEMENT`], or past `room` bytes for this statement's bindings in all.
  /// Returns the handles of those dropped.
  fn insert(&mut self, binding: Arc<Binding>, room: usize) -> Vec<Bytes> {
    let mut dropped = Vec::new();
    while self.order.len() >= MAX_BINDINGS_PER_STATEMENT
      || self.bytes.saturating_add(binding.bytes) > room
    {
      let Some(handle) = self.order.pop_front() else {
        break;
      };
      if let Some(binding) = self.by_handle.remove(&handle) {
        self.bytes = self.bytes.saturating_sub(binding.bytes);
      }
      dropped.push(handle);
    }
    self.bytes = self.bytes.saturating_add(binding.bytes);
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
pub(super) fn statement_handle(handle: &Bytes) -> Bytes {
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
pub(super) fn binding_error(e: DataFusionError) -> SqlError {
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
pub(super) struct Handles {
  pub(super) limits: RwLock<HandleLimits>,
  pub(super) limits_changed: tokio::sync::Notify,
  pub(super) prepared_statements: RwLock<HashMap<Bytes, PreparedStatement>>,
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
pub(super) async fn sweep_idle_handles(handles: Arc<Handles>) {
  loop {
    let interval = sweep_interval(&handles.limits());
    tokio::select! {
      () = tokio::time::sleep(interval) => handles.sweep(),
      () = handles.limits_changed.notified() => {}
    }
  }
}

/// Mint an unguessable handle: `prefix` and 128 bits from a CSPRNG, in hex.
fn generate_handle(prefix: &str) -> Bytes {
  Bytes::from(format!("{prefix}{:032x}", rand::random::<u128>()))
}

impl SqlEngine {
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
    let mut statements = self.handles.prepared_statements.write().unwrap();
    f(self.live_statement(&mut statements, handle, ctx)?)
  }

  /// [`Self::with_prepared_statement`], also giving `f` the memory that the bindings of the
  /// caller's other statements take.
  fn with_bindings_beside<T>(
    &self,
    handle: &Bytes,
    ctx: &InterceptContext,
    f: impl FnOnce(&mut PreparedStatement, usize) -> SqlResult<T>,
  ) -> SqlResult<T> {
    let mut statements = self.handles.prepared_statements.write().unwrap();
    let statement = statement_handle(handle);
    let others = statements
      .iter()
      .filter(|(other, s)| **other != statement && s.owner == ctx.principal)
      .fold(0, |total: usize, (_, s)| {
        total.saturating_add(s.bindings.bytes)
      });
    f(self.live_statement(&mut statements, handle, ctx)?, others)
  }

  /// The statement [`Self::with_prepared_statement`] runs on, marked used.
  fn live_statement<'s>(
    &self,
    statements: &'s mut HashMap<Bytes, PreparedStatement>,
    handle: &Bytes,
    ctx: &InterceptContext,
  ) -> SqlResult<&'s mut PreparedStatement> {
    let now = Instant::now();
    let stmt = statements
      .get_mut(&statement_handle(handle))
      .filter(|s| s.owner == ctx.principal && !self.handles.limits().is_idle(s.last_used, now))
      .ok_or_else(|| {
        SqlError::PreparedStatementNotFound(String::from_utf8_lossy(handle).to_string())
      })?;
    stmt.last_used = now;
    Ok(stmt)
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
  /// does not have one column per parameter, a value cannot be read, a query
  /// is given more than one row, or the rows take over 64 MiB. Returns
  /// a [`SqlError::Store`] error with the reason `PARAMETERS_TOO_LARGE` when
  /// they would take the bindings the caller's other statements hold over that.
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

    let total_rows = parameters.iter().fold(0, |rows: usize, batch| {
      rows.saturating_add(batch.num_rows())
    });
    // Checked before the rows are read out, which costs far more than the batches that hold them.
    self.with_prepared_statement(handle, ctx, |stmt| {
      params::check_columns(&parameters, stmt.parameter_count)?;
      if stmt.is_query && total_rows > 1 {
        return Err(SqlError::InvalidCommand(format!(
          "a prepared query takes one parameter row, got {total_rows}"
        )));
      }
      Ok(())
    })?;
    let bytes = params::parameter_bytes(&parameters)?;
    let rows = params::parameter_rows(&parameters)?;
    let statement = statement_handle(handle);
    let (binding, dropped) = self.with_bindings_beside(handle, ctx, |stmt, others| {
      let room = params::MAX_PARAMETER_BYTES.saturating_sub(others);
      if bytes > room {
        let message = "the parameters bound to your prepared statements take too much memory: close \
                       the statements you no longer use";
        return Err(limit_error("PARAMETERS_TOO_LARGE", message).into());
      }
      let binding = binding_handle(&statement);
      let dropped = stmt.bindings.insert(
        Arc::new(Binding {
          handle: binding.clone(),
          rows,
          bytes,
        }),
        room,
      );
      let dropped: Vec<Bytes> = dropped
        .into_iter()
        .filter_map(|dropped| {
          stmt.advertised.remove(&dropped);
          stmt.held.remove(&dropped)
        })
        .collect();
      Ok((binding, dropped))
    })?;
    for dropped in dropped {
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
      params::parameter_bytes(parameters)?;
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
  use crate::sql::testing::*;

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

  /// One caller's bindings share a limit: a statement's oldest go first, and past that a bind is
  /// refused until the caller closes a statement.
  #[tokio::test]
  async fn test_a_callers_bindings_share_a_memory_limit() {
    let store = Arc::new(crate::MemoryStore::with_test_fixtures());
    let engine = SqlEngine::new(store, "default", "public").await;
    let caller = |name: &str| InterceptContext {
      principal: Some(name.to_string()),
      ..InterceptContext::default()
    };
    let prepare = async |ctx: &InterceptContext| {
      let request = ActionCreatePreparedStatementRequest {
        query: "DELETE FROM test.integers WHERE id = ?".to_string(),
        transaction_id: None,
      };
      let created = engine.create_prepared_statement_with_context(&request, ctx);
      created.await.unwrap().handle
    };
    // 300,000 rows take about 29 MB: two such bindings fit.
    let rows = |rows: i64| {
      let ids: arrow_array::ArrayRef = Arc::new(Int64Array::from_iter_values(0..rows));
      vec![Arc::new(param_batch(vec![ids]))]
    };
    let bind = |handle: &Bytes, ctx: &InterceptContext| {
      engine.bind_parameters_with_context(handle, rows(300_000), ctx)
    };

    let ann = caller("ann");
    let first = prepare(&ann).await;
    let oldest = bind(&first, &ann).unwrap();
    let newer = bind(&first, &ann).unwrap();
    let newest = bind(&first, &ann).unwrap();
    let held = |handle: &Bytes| {
      engine
        .with_prepared_statement(handle, &ann, |stmt| stmt.binding_for(handle))
        .is_ok()
    };
    assert_eq!(
      [held(&oldest), held(&newer), held(&newest)],
      [false, true, true]
    );

    let second = prepare(&ann).await;
    let err = bind(&second, &ann).unwrap_err();
    let status = tonic::Status::from(err);
    assert_eq!(status.code(), tonic::Code::ResourceExhausted, "{status}");
    assert!(
      String::from_utf8_lossy(status.details()).contains("PARAMETERS_TOO_LARGE"),
      "{status:?}"
    );
    let bob = caller("bob");
    let theirs = prepare(&bob).await;
    bind(&theirs, &bob).expect("another caller's bindings are apart");

    let close = arrow_flight::sql::ActionClosePreparedStatementRequest {
      prepared_statement_handle: first,
    };
    engine
      .close_prepared_statement_with_context(&close, &ann)
      .unwrap();
    bind(&second, &ann).expect("room again");
  }
}
