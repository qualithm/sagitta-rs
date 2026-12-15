//! MERGE, run as queries over its target and source.

use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::RecordBatch;
use datafusion::sql::sqlparser::ast::{
  AssignmentTarget, Merge as SqlMerge, MergeAction, MergeClauseKind, MergeInsertKind,
  MergeUpdateKind, TableFactor as SqlTableFactor,
};
use tracing::info;

use crate::DataPath;
use crate::Store;
use crate::sql::{
  SqlEngine, SqlError, SqlResult, conform_batch, normalize_ident, object_name_column,
  object_name_path, quote_sql_ident, read_only_sql_options, store_error, table_error,
};
use crate::store::lock_table;

/// What a MERGE WHEN clause does to the row it picks.
enum MergeEffect {
  /// Set these columns to these SQL expressions (UPDATE or INSERT).
  Write(HashMap<String, String>),
  /// Remove the target row.
  Delete,
  /// Leave the row as it is (DO NOTHING).
  Skip,
}

/// One MERGE WHEN clause: its optional AND condition and its effect.
struct MergeStep {
  condition: Option<String>,
  effect: MergeEffect,
}

/// The store path a MERGE table names, and the name its columns are
/// qualified with: the alias, or else the table's own name.
fn merge_table(factor: &SqlTableFactor, role: &str) -> SqlResult<(DataPath, String)> {
  let SqlTableFactor::Table {
    name,
    alias,
    args: None,
    with_hints,
    version: None,
    with_ordinality: false,
    partitions,
    json_path: None,
    sample: None,
    index_hints,
  } = factor
  else {
    return Err(SqlError::UnsupportedCommand(format!(
      "MERGE {role} must be a plain table"
    )));
  };
  if !with_hints.is_empty() || !partitions.is_empty() || !index_hints.is_empty() {
    return Err(SqlError::UnsupportedCommand(format!(
      "MERGE {role} must be a plain table"
    )));
  }
  if alias.as_ref().is_some_and(|a| !a.columns.is_empty()) {
    return Err(SqlError::UnsupportedCommand(format!(
      "column aliases on the MERGE {role}"
    )));
  }
  let path = object_name_path(name)?;
  let reference = match alias {
    Some(alias) => normalize_ident(&alias.name),
    None => path.segments().last().cloned().unwrap_or_default(),
  };
  Ok((path, reference))
}

/// A SQL expression giving the 1-based index of the first step whose
/// condition holds, or 0 when none does.
fn merge_pick(steps: &[MergeStep]) -> String {
  if steps.is_empty() {
    return "0".to_string();
  }
  let arms = steps
    .iter()
    .enumerate()
    .map(|(i, step)| {
      let condition = step.condition.as_deref().unwrap_or("TRUE");
      format!("WHEN ({condition}) THEN {}", i + 1)
    })
    .collect::<Vec<_>>()
    .join(" ");
  format!("CASE {arms} ELSE 0 END")
}

/// A SQL expression for `column`: the value the picked step writes, or
/// `fallback` when the picked step writes none.
fn merge_column(steps: &[MergeStep], pick: &str, column: &str, fallback: &str) -> String {
  let arms = steps
    .iter()
    .enumerate()
    .filter_map(|(i, step)| match &step.effect {
      MergeEffect::Write(values) => values
        .get(column)
        .map(|value| format!("WHEN {} THEN ({value})", i + 1)),
      _ => None,
    })
    .collect::<Vec<_>>();
  if arms.is_empty() {
    fallback.to_string()
  } else {
    format!("CASE ({pick}) {} ELSE {fallback} END", arms.join(" "))
  }
}

/// The comma-separated 1-based indexes of the steps whose effect matches.
fn merge_effect_ids(steps: &[MergeStep], wanted: impl Fn(&MergeEffect) -> bool) -> String {
  steps
    .iter()
    .enumerate()
    .filter(|(_, step)| wanted(&step.effect))
    .map(|(i, _)| (i + 1).to_string())
    .collect::<Vec<_>>()
    .join(", ")
}

impl SqlEngine {
  /// Execute a MERGE statement (SQL:2003 MERGE syntax).
  ///
  /// Each target row with a source match takes the first `WHEN MATCHED`
  /// clause whose condition holds, and each unmatched source row the first
  /// `WHEN NOT MATCHED` clause. Rows no clause picks stay as they were. A
  /// target row with more than one source match fails the statement.
  pub(in crate::sql) async fn execute_merge(
    &self,
    store: &Arc<dyn Store>,
    merge: SqlMerge,
  ) -> SqlResult<(DataPath, i64)> {
    if merge.output.is_some() {
      return Err(SqlError::UnsupportedCommand(
        "MERGE with an OUTPUT clause".to_string(),
      ));
    }

    let (target_path, target_ref) = merge_table(&merge.table, "target")?;
    let _write = lock_table(&target_path).await;
    let target_schema = store
      .get_schema(&target_path)
      .await
      .map_err(|e| table_error(e, target_path.to_string()))?;
    let target_sql = self.qualified_table_sql(&target_path)?;

    let (source_sql, source_ref) = match &merge.source {
      SqlTableFactor::Derived {
        lateral: false,
        subquery,
        alias: Some(alias),
        sample: None,
      } if alias.columns.is_empty() => (format!("({subquery})"), normalize_ident(&alias.name)),
      factor @ SqlTableFactor::Table { .. } => {
        let (source_path, source_ref) = merge_table(factor, "source")?;
        store
          .get_schema(&source_path)
          .await
          .map_err(|e| table_error(e, source_path.to_string()))?;
        (self.qualified_table_sql(&source_path)?, source_ref)
      }
      _ => {
        return Err(SqlError::UnsupportedCommand(
          "MERGE source must be a table or an aliased subquery".to_string(),
        ));
      }
    };
    if source_ref == target_ref {
      return Err(SqlError::SyntaxError(
        "MERGE target and source need distinct names; add an alias".to_string(),
      ));
    }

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
          "column {name} does not exist in {target_path}"
        )))
      }
    };

    // Sort the WHEN clauses into matched and not-matched lists, in order.
    let mut matched: Vec<MergeStep> = Vec::new();
    let mut not_matched: Vec<MergeStep> = Vec::new();
    for clause in merge.clauses {
      let condition = clause.predicate.as_ref().map(ToString::to_string);
      match (clause.clause_kind, clause.action) {
        (MergeClauseKind::Matched, MergeAction::Update(update)) => {
          if update.update_predicate.is_some() || update.delete_predicate.is_some() {
            return Err(SqlError::UnsupportedCommand(
              "WHERE on a MERGE UPDATE action".to_string(),
            ));
          }
          let MergeUpdateKind::Set(assignments) = update.kind else {
            return Err(SqlError::UnsupportedCommand(
              "MERGE UPDATE SET *".to_string(),
            ));
          };
          let mut values = HashMap::new();
          for assignment in assignments {
            let column = match &assignment.target {
              AssignmentTarget::ColumnName(name) => object_name_column(name)?,
              AssignmentTarget::Tuple(_) => {
                return Err(SqlError::UnsupportedCommand(
                  "tuple assignment in MERGE UPDATE".to_string(),
                ));
              }
            };
            require_column(&column)?;
            if values
              .insert(column, assignment.value.to_string())
              .is_some()
            {
              return Err(SqlError::SyntaxError(
                "a column is assigned more than once in MERGE UPDATE".to_string(),
              ));
            }
          }
          matched.push(MergeStep {
            condition,
            effect: MergeEffect::Write(values),
          });
        }
        (MergeClauseKind::Matched, MergeAction::Delete { .. }) => matched.push(MergeStep {
          condition,
          effect: MergeEffect::Delete,
        }),
        (
          kind @ (MergeClauseKind::Matched
          | MergeClauseKind::NotMatched
          | MergeClauseKind::NotMatchedByTarget),
          MergeAction::DoNothing { .. },
        ) => {
          let step = MergeStep {
            condition,
            effect: MergeEffect::Skip,
          };
          if matches!(kind, MergeClauseKind::Matched) {
            matched.push(step);
          } else {
            not_matched.push(step);
          }
        }
        (
          MergeClauseKind::NotMatched | MergeClauseKind::NotMatchedByTarget,
          MergeAction::Insert(insert),
        ) => {
          if insert.insert_predicate.is_some() {
            return Err(SqlError::UnsupportedCommand(
              "WHERE on a MERGE INSERT action".to_string(),
            ));
          }
          let MergeInsertKind::Values(values) = insert.kind else {
            return Err(SqlError::UnsupportedCommand(
              "MERGE INSERT without a VALUES list".to_string(),
            ));
          };
          let [row] = values.rows.as_slice() else {
            return Err(SqlError::SyntaxError(
              "MERGE INSERT takes exactly one VALUES row".to_string(),
            ));
          };
          let columns: Vec<String> = if insert.columns.is_empty() {
            target_columns.clone()
          } else {
            insert
              .columns
              .iter()
              .map(object_name_column)
              .collect::<SqlResult<Vec<_>>>()?
          };
          if columns.len() != row.content.len() {
            return Err(SqlError::SyntaxError(
              "MERGE INSERT column count does not match value count".to_string(),
            ));
          }
          let mut row_values = HashMap::new();
          for (column, value) in columns.into_iter().zip(&row.content) {
            require_column(&column)?;
            if row_values.insert(column, value.to_string()).is_some() {
              return Err(SqlError::SyntaxError(
                "a column is listed more than once in MERGE INSERT".to_string(),
              ));
            }
          }
          not_matched.push(MergeStep {
            condition,
            effect: MergeEffect::Write(row_values),
          });
        }
        (MergeClauseKind::NotMatchedBySource, _) => {
          return Err(SqlError::UnsupportedCommand(
            "WHEN NOT MATCHED BY SOURCE".to_string(),
          ));
        }
        (kind, action) => {
          return Err(SqlError::SyntaxError(format!(
            "WHEN {kind} cannot take the action {action}"
          )));
        }
      }
    }

    let t = quote_sql_ident(&target_ref);
    let s = quote_sql_ident(&source_ref);
    let on = merge.on.to_string();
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

    // A target row may match at most one source row.
    let cardinality_query = format!(
      "SELECT 1 FROM (SELECT *, row_number() OVER () AS \"__sagitta_rid\" FROM {target_sql}) {t} \
       INNER JOIN {source_sql} {s} ON {on} \
       GROUP BY {t}.\"__sagitta_rid\" HAVING COUNT(*) > 1 LIMIT 1"
    );
    if row_count(&run(cardinality_query).await?) > 0 {
      return Err(SqlError::InvalidCommand(
        "MERGE matched a target row to more than one source row".to_string(),
      ));
    }

    let mut all_batches: Vec<RecordBatch> = Vec::new();
    let mut affected_count: i64 = 0;

    // Target rows with no source match stay as they are.
    let unmatched_query = format!(
      "SELECT {} FROM {target_sql} {t} \
       WHERE NOT EXISTS (SELECT 1 FROM {source_sql} {s} WHERE {on})",
      target_columns
        .iter()
        .map(|c| format!("{t}.{}", quote_sql_ident(c)))
        .collect::<Vec<_>>()
        .join(", ")
    );
    all_batches.extend(run(unmatched_query).await?);

    // Matched target rows: the first clause whose condition holds decides.
    let matched_join = format!("FROM {target_sql} {t} INNER JOIN {source_sql} {s} ON {on}");
    let pick = merge_pick(&matched);
    let columns = target_columns
      .iter()
      .map(|c| {
        let keep = format!("{t}.{}", quote_sql_ident(c));
        format!(
          "{} AS {}",
          merge_column(&matched, &pick, c, &keep),
          quote_sql_ident(c)
        )
      })
      .collect::<Vec<_>>()
      .join(", ");
    let deleted = merge_effect_ids(&matched, |e| matches!(e, MergeEffect::Delete));
    let kept_filter = if deleted.is_empty() {
      String::new()
    } else {
      format!("WHERE ({pick}) NOT IN ({deleted})")
    };
    all_batches.extend(run(format!("SELECT {columns} {matched_join} {kept_filter}")).await?);
    let changed = merge_effect_ids(&matched, |e| !matches!(e, MergeEffect::Skip));
    if !changed.is_empty() {
      affected_count += row_count(
        &run(format!(
          "SELECT 1 {matched_join} WHERE ({pick}) IN ({changed})"
        ))
        .await?,
      );
    }

    // Source rows with no target match: the first clause decides the insert.
    let inserted = merge_effect_ids(&not_matched, |e| matches!(e, MergeEffect::Write(_)));
    if !inserted.is_empty() {
      let pick = merge_pick(&not_matched);
      let columns = target_columns
        .iter()
        .map(|c| {
          format!(
            "{} AS {}",
            merge_column(&not_matched, &pick, c, "NULL"),
            quote_sql_ident(c)
          )
        })
        .collect::<Vec<_>>()
        .join(", ");
      let inserted_batches = run(format!(
        "SELECT {columns} FROM {source_sql} {s} \
         WHERE NOT EXISTS (SELECT 1 FROM {target_sql} {t} WHERE {on}) \
         AND ({pick}) IN ({inserted})"
      ))
      .await?;
      affected_count += row_count(&inserted_batches);
      all_batches.extend(inserted_batches);
    }

    // Write back to target, in the target's column types.
    let all_batches = all_batches
      .iter()
      .map(|batch| conform_batch(batch, &target_schema))
      .collect::<SqlResult<Vec<_>>>()?;
    store
      .put(target_path.clone(), target_schema, all_batches)
      .await
      .map_err(store_error)?;

    info!(
        target = %target_path,
        record_count = affected_count,
        "merge_executed"
    );

    Ok((target_path, affected_count))
  }
}
