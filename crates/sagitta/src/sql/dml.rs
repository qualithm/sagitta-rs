//! INSERT, UPDATE, DELETE and TRUNCATE, and the dispatch of every statement that writes.

use std::sync::Arc;
use std::time::Instant;

use arrow_array::{RecordBatch, RecordBatchOptions};
use arrow_flight::sql::CommandStatementUpdate;
use arrow_schema::{Field, Schema, SchemaRef};
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::common::{Column, DFSchema, ScalarValue, TableReference};
use datafusion::datasource::source_as_provider;
use datafusion::execution::SessionState;
use datafusion::logical_expr::dml::InsertOp;
use datafusion::logical_expr::{DmlStatement, Expr, LogicalPlan, TableSource, WriteOp};
use datafusion::optimizer::simplify_expressions::{ExprSimplifier, SimplifyContext};
use datafusion::prelude::SessionContext;
use datafusion::sql::sqlparser::ast::{OnInsert, Statement as SqlStatement};
use datafusion::sql::sqlparser::dialect::PostgreSqlDialect;
use datafusion::sql::sqlparser::parser::Parser as SqlParser;
use tracing::{debug, info};

use crate::DataPath;
use crate::Store;
use crate::interceptor::InterceptContext;
use crate::provider::StoreTableProvider;
use crate::sql::engine::{CallerStore, SqlEngine, refuse_transaction};
use crate::sql::error::{SqlError, SqlResult, planning_error, sql_error, table_error};
use crate::sql::prepared::binding_error;
use crate::statement_log::{statement_fingerprint, statement_kind};
use crate::store::{Dataset, DatasetVersion, ScanRequest, lock_table};

/// Column an UPDATE projects to record whether a row matched its predicate.
const UPDATE_MATCH_COLUMN: &str = "__sagitta_update_match";

/// `batch`, whose columns are `schema`'s in order, conformed to `schema` by
/// [`crate::store::conform_batch`]; a value that does not fit is the
/// statement's fault.
pub(super) fn conform_batch(batch: &RecordBatch, schema: &SchemaRef) -> SqlResult<RecordBatch> {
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
pub(super) async fn version_to_rewrite(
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
pub(super) async fn write_back(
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
pub(super) fn scanned_schemas(plan: &LogicalPlan, path: &DataPath) -> SqlResult<Vec<SchemaRef>> {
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

/// Result of executing a SQL update (INSERT, UPDATE, DELETE).
#[derive(Debug)]
pub struct UpdateResult {
  /// Number of records affected, or `-1` when the store does not know how many a `DELETE` or
  /// `TRUNCATE` of the whole table removed.
  pub record_count: i64,
}

impl SqlEngine {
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
  pub(super) async fn execute_update(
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

#[cfg(test)]
mod tests {
  use super::*;
  use crate::sql::testing::*;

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
}
