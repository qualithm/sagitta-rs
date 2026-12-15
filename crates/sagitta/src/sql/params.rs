//! Prepared-statement parameters: placeholder numbering and typed values.

use std::borrow::Borrow;
use std::fmt::Write;
use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use datafusion::common::ScalarValue;
use datafusion::logical_expr::LogicalPlan;
use datafusion::sql::sqlparser::dialect::GenericDialect;
use datafusion::sql::sqlparser::tokenizer::{Location, Token, Tokenizer};

use crate::sql::{SqlError, SqlResult};

/// A statement whose placeholders are all DataFusion's numbered `$N` form.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct NumberedStatement {
  /// The statement, each `?` replaced by `$1`, `$2`, … in order.
  pub(crate) sql: String,
  /// How many parameters the statement takes: its `?` count, or its highest `$N`.
  pub(crate) parameter_count: usize,
}

/// Number the `?` placeholders of `query` as `$1`, `$2`, … in order, leaving every other byte
/// alone. The SQL tokenizer finds them, so a `?` inside a string, quoted identifier or comment is
/// not a placeholder.
///
/// # Errors
///
/// Returns [`SqlError::SyntaxError`] when `query` does not tokenize, and
/// [`SqlError::InvalidCommand`] when it mixes `?` with `$N`, or uses a named or `?N` placeholder.
pub(crate) fn number_placeholders(query: &str) -> SqlResult<NumberedStatement> {
  let tokens = Tokenizer::new(&GenericDialect {}, query)
    .tokenize_with_location()
    .map_err(|e| SqlError::SyntaxError(e.to_string()))?;

  let mut questions = Vec::new();
  let mut highest_numbered = 0usize;
  for token in &tokens {
    let Token::Placeholder(placeholder) = &token.token else {
      continue;
    };
    if placeholder == "?" {
      questions.push(byte_offset(query, token.span.start)?);
    } else if let Some(n) = placeholder
      .strip_prefix('$')
      .and_then(|n| n.parse::<usize>().ok())
      .filter(|n| *n > 0)
    {
      highest_numbered = highest_numbered.max(n);
    } else {
      return Err(SqlError::InvalidCommand(format!(
        "unsupported placeholder {placeholder}: use ? or $1, $2, …"
      )));
    }
  }

  if questions.is_empty() {
    return Ok(NumberedStatement {
      sql: query.to_string(),
      parameter_count: highest_numbered,
    });
  }
  if highest_numbered > 0 {
    return Err(SqlError::InvalidCommand(
      "a statement cannot mix ? and $N placeholders".to_string(),
    ));
  }

  let mut sql = String::with_capacity(query.len() + questions.len() * 2);
  let mut copied = 0;
  for (index, offset) in questions.iter().enumerate() {
    sql.push_str(&query[copied..*offset]);
    let _ = write!(sql, "${}", index + 1);
    copied = offset + 1;
  }
  sql.push_str(&query[copied..]);
  Ok(NumberedStatement {
    sql,
    parameter_count: questions.len(),
  })
}

/// The byte offset in `query` of the `?` the tokenizer placed at `location` (1-based line and
/// character column, lines split on `\n`).
fn byte_offset(query: &str, location: Location) -> SqlResult<usize> {
  let misplaced = || SqlError::Internal("placeholder location is outside the statement".into());
  let line = usize::try_from(location.line).map_err(|_| misplaced())?;
  let column = usize::try_from(location.column).map_err(|_| misplaced())?;
  let line_start = if line <= 1 {
    0
  } else {
    query
      .match_indices('\n')
      .nth(line - 2)
      .map(|(i, _)| i + 1)
      .ok_or_else(misplaced)?
  };
  let offset = query[line_start..]
    .char_indices()
    .nth(column.checked_sub(1).ok_or_else(misplaced)?)
    .map(|(i, _)| line_start + i)
    .ok_or_else(misplaced)?;
  if query.as_bytes()[offset] != b'?' {
    return Err(misplaced());
  }
  Ok(offset)
}

/// Check every parameter batch has one column per parameter.
///
/// # Errors
///
/// Returns [`SqlError::InvalidCommand`] for a batch with any other column count.
pub(crate) fn check_columns(
  batches: &[impl Borrow<RecordBatch>],
  expected: usize,
) -> SqlResult<()> {
  for batch in batches {
    let batch: &RecordBatch = batch.borrow();
    let got = batch.num_columns();
    if got != expected {
      return Err(parameter_count_error(expected, got));
    }
  }
  Ok(())
}

/// Each row of `batches` as one typed value per column, in order.
///
/// # Errors
///
/// Returns [`SqlError::InvalidCommand`] when a value cannot be read as a scalar.
pub(crate) fn parameter_rows(
  batches: &[impl Borrow<RecordBatch>],
) -> SqlResult<Vec<Vec<ScalarValue>>> {
  let mut rows = Vec::new();
  for batch in batches {
    let batch: &RecordBatch = batch.borrow();
    for row in 0..batch.num_rows() {
      let values = batch
        .columns()
        .iter()
        .enumerate()
        .map(|(column, array)| {
          ScalarValue::try_from_array(array, row).map_err(|e| {
            SqlError::InvalidCommand(format!("cannot read parameter {}: {e}", column + 1))
          })
        })
        .collect::<SqlResult<Vec<_>>>()?;
      rows.push(values);
    }
  }
  Ok(rows)
}

/// The error for a binding with `got` values where the statement takes `expected`.
pub(crate) fn parameter_count_error(expected: usize, got: usize) -> SqlError {
  SqlError::InvalidCommand(format!(
    "statement takes {expected} parameters, {got} bound"
  ))
}

/// The parameter schema of a statement taking `count` parameters: one nullable field per
/// placeholder, `$1` first, typed as `plan` infers it, or `Null` where it cannot.
pub(crate) fn parameter_schema(plan: Option<&LogicalPlan>, count: usize) -> SchemaRef {
  let types = plan
    .and_then(|plan| plan.get_parameter_types().ok())
    .unwrap_or_default();
  let fields: Vec<Field> = (1..=count)
    .map(|index| {
      let id = format!("${index}");
      let data_type = types.get(&id).cloned().flatten().unwrap_or(DataType::Null);
      Field::new(id, data_type, true)
    })
    .collect();
  Arc::new(Schema::new(fields))
}

#[cfg(test)]
mod tests {
  use super::*;
  use arrow_array::{Decimal128Array, Int64Array};

  fn numbered(query: &str) -> NumberedStatement {
    number_placeholders(query).unwrap()
  }

  #[test]
  fn test_question_marks_are_numbered_in_order() {
    let statement = numbered("SELECT * FROM t WHERE a = ? AND b > ?");
    assert_eq!(statement.sql, "SELECT * FROM t WHERE a = $1 AND b > $2");
    assert_eq!(statement.parameter_count, 2);
  }

  #[test]
  fn test_question_marks_in_strings_identifiers_and_comments_stay() {
    let query = "SELECT '?', \"a?\" -- why?\nFROM t /* ? */ WHERE a = ? AND b = 'it''s?'";
    let statement = numbered(query);
    assert_eq!(
      statement.sql,
      "SELECT '?', \"a?\" -- why?\nFROM t /* ? */ WHERE a = $1 AND b = 'it''s?'"
    );
    assert_eq!(statement.parameter_count, 1);
  }

  #[test]
  fn test_placeholders_after_multibyte_text_and_on_later_lines() {
    let statement = numbered("SELECT 'é€' AS x,\n  ? AS y\n WHERE ? = 'ü'");
    assert_eq!(
      statement.sql,
      "SELECT 'é€' AS x,\n  $1 AS y\n WHERE $2 = 'ü'"
    );
  }

  #[test]
  fn test_numbered_placeholders_are_kept() {
    let statement = numbered("SELECT $2, $1");
    assert_eq!(statement.sql, "SELECT $2, $1");
    assert_eq!(statement.parameter_count, 2);
    assert_eq!(numbered("SELECT 1").parameter_count, 0);
  }

  #[test]
  fn test_mixed_named_and_indexed_placeholders_are_refused() {
    for query in ["SELECT ?, $1", "SELECT ?1", "SELECT $0"] {
      let err = number_placeholders(query).unwrap_err();
      assert!(matches!(err, SqlError::InvalidCommand(_)), "{query}: {err}");
    }
    let err = number_placeholders("SELECT 'unterminated").unwrap_err();
    assert!(matches!(err, SqlError::SyntaxError(_)), "{err}");
  }

  #[test]
  fn test_rows_keep_their_types() {
    let schema = Arc::new(Schema::new(vec![
      Field::new("a", DataType::Int64, true),
      Field::new("b", DataType::Decimal128(38, 2), true),
    ]));
    let batch = RecordBatch::try_new(
      schema,
      vec![
        Arc::new(Int64Array::from(vec![Some(1), None])),
        Arc::new(
          Decimal128Array::from(vec![Some(1234567890123456701), Some(5)])
            .with_precision_and_scale(38, 2)
            .unwrap(),
        ),
      ],
    )
    .unwrap();
    let rows = parameter_rows(std::slice::from_ref(&batch)).unwrap();
    assert_eq!(
      rows,
      vec![
        vec![
          ScalarValue::Int64(Some(1)),
          ScalarValue::Decimal128(Some(1234567890123456701), 38, 2)
        ],
        vec![
          ScalarValue::Int64(None),
          ScalarValue::Decimal128(Some(5), 38, 2)
        ],
      ]
    );
    check_columns(std::slice::from_ref(&batch), 2).unwrap();
    let err = check_columns(&[batch], 1).unwrap_err();
    assert_eq!(
      err.to_string(),
      "invalid command: statement takes 1 parameters, 2 bound"
    );
  }

  #[test]
  fn test_parameter_schema_falls_back_to_null() {
    let schema = parameter_schema(None, 2);
    assert_eq!(schema.fields().len(), 2);
    assert_eq!(schema.field(0).name(), "$1");
    assert_eq!(schema.field(1).data_type(), &DataType::Null);
  }
}
