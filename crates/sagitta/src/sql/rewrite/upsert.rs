//! INSERT ... ON CONFLICT, run as queries over the table and the new rows.

use std::collections::HashMap;
use std::ops::ControlFlow;
use std::sync::Arc;

use arrow_array::RecordBatch;
use datafusion::sql::sqlparser::ast::{
  AssignmentTarget, ConflictTarget, Expr as SqlExpr, Ident, Insert as UpsertInsert,
  OnConflictAction, OnInsert, TableObject, visit_expressions_mut,
};
use tracing::info;

use crate::DataPath;
use crate::Store;
use crate::sql::{
  SqlEngine, SqlError, SqlResult, conform_batch, normalize_ident, object_name_column,
  object_name_path, quote_sql_ident, read_only_sql_options, store_error, table_error,
};
use crate::store::lock_table;

/// Point an ON CONFLICT DO UPDATE expression at the upsert's relations:
/// `EXCLUDED.c` reads the statement row (`_nv`), and a bare or
/// table-qualified column reads the existing row (`_existing`).
fn rewrite_upsert_expr(expr: &mut SqlExpr, qualifiers: &[String]) {
  let _ = visit_expressions_mut(expr, |e| {
    match e {
      SqlExpr::Identifier(ident) => {
        let column = normalize_ident(ident);
        *e = SqlExpr::CompoundIdentifier(vec![
          Ident::new("_existing"),
          Ident::with_quote('"', column),
        ]);
      }
      SqlExpr::CompoundIdentifier(parts) if parts.len() == 2 => {
        let qualifier = normalize_ident(&parts[0]);
        let column = normalize_ident(&parts[1]);
        let relation = if qualifier == "excluded" {
          Some("_nv")
        } else if qualifiers.contains(&qualifier) {
          Some("_existing")
        } else {
          None
        };
        if let Some(relation) = relation {
          *parts = vec![Ident::new(relation), Ident::with_quote('"', column)];
        }
      }
      _ => {}
    }
    ControlFlow::<()>::Continue(())
  });
}

impl SqlEngine {
  /// Execute an INSERT...ON CONFLICT statement (PostgreSQL-style UPSERT).
  ///
  /// For DO NOTHING: inserts only non-conflicting rows.
  /// For DO UPDATE: updates conflicting rows that pass the optional WHERE and
  /// inserts non-conflicting ones. Every other existing row is kept.
  /// A NULL in any conflict column never conflicts, on either side, and
  /// conflict keys repeated within the statement are rejected.
  pub(in crate::sql) async fn execute_upsert(
    &self,
    store: &Arc<dyn Store>,
    insert: UpsertInsert,
  ) -> SqlResult<(DataPath, i64)> {
    let Some(OnInsert::OnConflict(on_conflict)) = insert.on else {
      return Err(SqlError::SyntaxError(
        "missing ON CONFLICT clause".to_string(),
      ));
    };

    if insert.returning.is_some() {
      return Err(SqlError::UnsupportedCommand(
        "RETURNING on INSERT ... ON CONFLICT".to_string(),
      ));
    }
    let TableObject::TableName(table_name) = &insert.table else {
      return Err(SqlError::UnsupportedCommand(
        "ON CONFLICT into a table function or query".to_string(),
      ));
    };
    let path = object_name_path(table_name)?;
    let _write = lock_table(&path).await;
    let table_qualifier = path.segments().last().cloned().unwrap_or_default();

    let target_schema = store
      .get_schema(&path)
      .await
      .map_err(|e| table_error(e, path.to_string()))?;
    let target_qualified = self.qualified_table_sql(&path)?;
    let target_columns: Vec<String> = target_schema
      .fields()
      .iter()
      .map(|f| f.name().clone())
      .collect();
    let require_column = |name: &str| -> SqlResult<()> {
      if target_columns.iter().any(|c| c == name) {
        Ok(())
      } else {
        Err(SqlError::SyntaxError(format!(
          "column {name} does not exist in {path}"
        )))
      }
    };

    // Insert column list; an empty list means every target column in order.
    let columns: Vec<String> = if insert.columns.is_empty() {
      target_columns.clone()
    } else {
      insert
        .columns
        .iter()
        .map(object_name_column)
        .collect::<SqlResult<Vec<_>>>()?
    };
    for column in &columns {
      require_column(column)?;
    }

    let conflict_columns: Vec<String> = match &on_conflict.conflict_target {
      Some(ConflictTarget::Columns(idents)) if !idents.is_empty() => {
        idents.iter().map(normalize_ident).collect()
      }
      _ => {
        return Err(SqlError::UnsupportedCommand(
          "ON CONFLICT requires a conflict column list".to_string(),
        ));
      }
    };
    for column in &conflict_columns {
      require_column(column)?;
      if !columns.contains(column) {
        return Err(SqlError::SyntaxError(format!(
          "conflict column {column} is not in the insert column list"
        )));
      }
    }

    let source = insert
      .source
      .as_ref()
      .ok_or_else(|| SqlError::SyntaxError("missing VALUES clause".to_string()))?;
    let col_list = columns
      .iter()
      .map(|c| quote_sql_ident(c))
      .collect::<Vec<_>>()
      .join(", ");
    let values_subquery = format!("(SELECT * FROM ({source}) AS _src({col_list}))");

    // Plain equality on every key column, so a NULL never matches.
    let key_match = |left: &str, right: &str| -> String {
      conflict_columns
        .iter()
        .map(|c| {
          let c = quote_sql_ident(c);
          format!("{left}.{c} = {right}.{c}")
        })
        .collect::<Vec<_>>()
        .join(" AND ")
    };

    let ctx = self.statement_context(store).await?;
    let run = |sql: String| {
      let ctx = ctx.clone();
      async move {
        let df = ctx
          .sql_with_options(&sql, read_only_sql_options())
          .await
          .map_err(|e| SqlError::QueryExecution(e.to_string()))?;
        df.collect()
          .await
          .map_err(|e| SqlError::QueryExecution(e.to_string()))
      }
    };
    let row_count =
      |batches: &[RecordBatch]| -> i64 { batches.iter().map(|b| b.num_rows() as i64).sum() };

    // A key repeated within the statement would conflict with itself.
    let keys = conflict_columns
      .iter()
      .map(|c| format!("_nv.{}", quote_sql_ident(c)))
      .collect::<Vec<_>>();
    let keys_not_null = keys
      .iter()
      .map(|k| format!("{k} IS NOT NULL"))
      .collect::<Vec<_>>()
      .join(" AND ");
    let duplicate_query = format!(
      "SELECT 1 FROM {values_subquery} _nv WHERE {keys_not_null} \
       GROUP BY {} HAVING COUNT(*) > 1 LIMIT 1",
      keys.join(", ")
    );
    if row_count(&run(duplicate_query).await?) > 0 {
      return Err(SqlError::InvalidCommand(
        "on conflict cannot affect a row twice: a conflict key repeats in the statement"
          .to_string(),
      ));
    }

    let quoted_target: Vec<String> = target_columns.iter().map(|c| quote_sql_ident(c)).collect();
    let insert_cols: Vec<String> = target_columns
      .iter()
      .map(|tc| {
        let quoted = quote_sql_ident(tc);
        if columns.contains(tc) {
          format!("_nv.{quoted}")
        } else {
          format!("NULL AS {quoted}")
        }
      })
      .collect();
    let new_rows_query = format!(
      "SELECT {} FROM {values_subquery} _nv \
       WHERE NOT EXISTS (SELECT 1 FROM {target_qualified} _t WHERE {})",
      insert_cols.join(", "),
      key_match("_t", "_nv")
    );

    let mut all_batches: Vec<RecordBatch> = Vec::new();
    let mut affected_count: i64 = 0;

    match on_conflict.action {
      OnConflictAction::DoNothing => {
        let existing_query = format!(
          "SELECT {} FROM {target_qualified}",
          quoted_target.join(", ")
        );
        all_batches.extend(run(existing_query).await?);
      }
      OnConflictAction::DoUpdate(do_update) => {
        let qualifiers: Vec<String> = std::iter::once(table_qualifier)
          .chain(
            insert
              .table_alias
              .as_ref()
              .map(|a| normalize_ident(&a.alias)),
          )
          .collect();

        let mut assignments: HashMap<String, String> = HashMap::new();
        for assignment in do_update.assignments {
          let column = match &assignment.target {
            AssignmentTarget::ColumnName(name) => object_name_column(name)?,
            AssignmentTarget::Tuple(_) => {
              return Err(SqlError::UnsupportedCommand(
                "tuple assignment in DO UPDATE".to_string(),
              ));
            }
          };
          require_column(&column)?;
          let mut value = assignment.value;
          rewrite_upsert_expr(&mut value, &qualifiers);
          if assignments.insert(column, value.to_string()).is_some() {
            return Err(SqlError::SyntaxError(
              "a column is assigned more than once in DO UPDATE".to_string(),
            ));
          }
        }
        let condition = do_update.selection.map(|mut selection| {
          rewrite_upsert_expr(&mut selection, &qualifiers);
          selection.to_string()
        });

        // Existing rows no statement row conflicts with stay as they are.
        let existing_query = format!(
          "SELECT {} FROM {target_qualified} _t \
           WHERE NOT EXISTS (SELECT 1 FROM {values_subquery} _nv WHERE {})",
          quoted_target.join(", "),
          key_match("_t", "_nv")
        );
        all_batches.extend(run(existing_query).await?);

        // Conflicting rows take the SET values when the WHERE holds.
        let update_cols: Vec<String> = target_columns
          .iter()
          .map(|c| {
            let quoted = quote_sql_ident(c);
            match (assignments.get(c), &condition) {
              (Some(expr), Some(cond)) => {
                format!("CASE WHEN ({cond}) THEN ({expr}) ELSE _existing.{quoted} END AS {quoted}")
              }
              (Some(expr), None) => format!("({expr}) AS {quoted}"),
              (None, _) => format!("_existing.{quoted} AS {quoted}"),
            }
          })
          .collect();
        let join = format!(
          "FROM {target_qualified} _existing INNER JOIN {values_subquery} _nv ON {}",
          key_match("_existing", "_nv")
        );
        let updated_batches = run(format!("SELECT {} {join}", update_cols.join(", "))).await?;
        affected_count += match &condition {
          Some(cond) => row_count(&run(format!("SELECT 1 {join} WHERE ({cond})")).await?),
          None => row_count(&updated_batches),
        };
        all_batches.extend(updated_batches);
      }
    }

    let new_batches = run(new_rows_query).await?;
    affected_count += row_count(&new_batches);
    all_batches.extend(new_batches);

    // Write back to target, in the target's column types.
    let all_batches = all_batches
      .iter()
      .map(|batch| conform_batch(batch, &target_schema))
      .collect::<SqlResult<Vec<_>>>()?;
    store
      .put(path.clone(), target_schema, all_batches)
      .await
      .map_err(store_error)?;

    info!(
        path = %path,
        record_count = affected_count,
        "upsert_executed"
    );

    Ok((path, affected_count))
  }
}
