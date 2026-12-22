//! Prepared-statement parameters: placeholder numbering and typed values.

use std::borrow::Borrow;
use std::fmt::Write;
use std::sync::Arc;

use arrow_array::{Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use datafusion::arrow::array::{ArrayData, make_array};
use datafusion::arrow::buffer::{BooleanBuffer, Buffer, NullBuffer};
use datafusion::arrow::error::ArrowError;
use datafusion::common::ScalarValue;
use datafusion::logical_expr::LogicalPlan;
use datafusion::sql::sqlparser::dialect::GenericDialect;
use datafusion::sql::sqlparser::tokenizer::{Location, Token, Tokenizer};

use crate::expanded::{Measured, expanded_bytes};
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

/// The most memory the values of one parameterised call may take, and of all the bindings one
/// principal holds, in bytes.
pub(crate) const MAX_PARAMETER_BYTES: usize = 64 * 1024 * 1024;

/// What reading a row out of a nested column costs for each field below it: a struct, list or map
/// value is an array of its own.
const NESTED_FIELD_BYTES: usize = 256;

/// The memory the rows of `batches` take as typed values.
///
/// # Errors
///
/// Returns [`SqlError::InvalidCommand`] when that is over [`MAX_PARAMETER_BYTES`].
pub(crate) fn parameter_bytes(batches: &[impl Borrow<RecordBatch>]) -> SqlResult<usize> {
  let over = || {
    SqlError::InvalidCommand(format!(
      "the parameter rows take over {MAX_PARAMETER_BYTES} bytes: send them in several calls"
    ))
  };
  let mut total: usize = 0;
  let mut measured = Measured::default();
  for batch in batches {
    let batch: &RecordBatch = batch.borrow();
    let values = expanded_bytes(batch, MAX_PARAMETER_BYTES as u64, &mut measured)
      .and_then(|bytes| usize::try_from(bytes).ok())
      .ok_or_else(over)?;
    let copied = batch
      .columns()
      .iter()
      .filter(|column| column.data_type().is_nested())
      .map(|column| copied_bytes(&column.to_data()))
      .fold(0, usize::saturating_add);
    let row = batch
      .columns()
      .iter()
      .map(|column| {
        size_of::<ScalarValue>()
          .saturating_add(nested_fields(column.data_type()).saturating_mul(NESTED_FIELD_BYTES))
      })
      .fold(size_of::<Vec<ScalarValue>>(), usize::saturating_add);
    total = total
      .saturating_add(values)
      .saturating_add(copied)
      .saturating_add(batch.num_rows().saturating_mul(row));
    if total > MAX_PARAMETER_BYTES {
      return Err(over());
    }
  }
  Ok(total)
}

/// What a buffer of its own takes beside its contents.
const BUFFER_BYTES: usize = 96;

/// The memory [`owned`] takes for `data`. A view column may hold any number of buffers, so each
/// counts for itself too.
fn copied_bytes(data: &ArrayData) -> usize {
  let nulls = data.nulls().map(NullBuffer::buffer);
  let buffers = data.buffers().iter().chain(nulls);
  let children = data.child_data().iter().map(copied_bytes);
  buffers
    .map(|buffer| {
      let contents = buffer.len().checked_next_multiple_of(64);
      contents.unwrap_or(usize::MAX).saturating_add(BUFFER_BYTES)
    })
    .chain(children)
    .fold(0, usize::saturating_add)
}

/// `data` in buffers of its own.
///
/// A nested value shares the buffers it is read from, and those of a message keep all the memory it
/// was received in.
fn owned(data: &ArrayData) -> Result<ArrayData, ArrowError> {
  let copy = |buffer: &Buffer| Buffer::from_slice_ref(buffer.as_slice());
  let nulls = data.nulls().map(|nulls| {
    NullBuffer::new(BooleanBuffer::new(
      copy(nulls.buffer()),
      nulls.offset(),
      nulls.len(),
    ))
  });
  let children = data.child_data().iter().map(owned);
  data
    .clone()
    .into_builder()
    .buffers(data.buffers().iter().map(copy).collect())
    .nulls(nulls)
    .child_data(children.collect::<Result<_, _>>()?)
    .build()
}

/// How many fields `data_type` holds, at every depth.
fn nested_fields(data_type: &DataType) -> usize {
  let below = |field: &Field| nested_fields(field.data_type()).saturating_add(1);
  match data_type {
    DataType::List(field)
    | DataType::LargeList(field)
    | DataType::ListView(field)
    | DataType::LargeListView(field)
    | DataType::FixedSizeList(field, _)
    | DataType::Map(field, _) => below(field),
    DataType::RunEndEncoded(ends, values) => below(ends).saturating_add(below(values)),
    DataType::Dictionary(_, values) => nested_fields(values).saturating_add(1),
    DataType::Struct(fields) => fields.iter().map(|f| below(f)).sum(),
    DataType::Union(fields, _) => fields.iter().map(|(_, f)| below(f)).sum(),
    _ => 0,
  }
}

/// Each row of `batches` as one typed value per column, in order. Check [`parameter_bytes`] first.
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
    let unreadable = |column: usize, e: &dyn std::fmt::Display| {
      SqlError::InvalidCommand(format!("cannot read parameter {}: {e}", column + 1))
    };
    let mut columns = batch.columns().to_vec();
    for (column, array) in columns.iter_mut().enumerate() {
      if array.data_type().is_nested() {
        *array = make_array(owned(&array.to_data()).map_err(|e| unreadable(column, &e))?);
      }
    }
    for row in 0..batch.num_rows() {
      let mut values = Vec::with_capacity(columns.len());
      for (column, array) in columns.iter().enumerate() {
        values.push(ScalarValue::try_from_array(array, row).map_err(|e| unreadable(column, &e))?);
      }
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

  #[test]
  fn test_parameter_bytes_count_what_each_value_holds() {
    use crate::sql::testing::param_batch;
    use arrow_array::{ArrayRef, BooleanArray, StringArray, StructArray};

    let ids: ArrayRef = Arc::new(Int64Array::from(vec![1; 1_000]));
    let plain = param_batch(vec![ids]);
    let bytes = parameter_bytes(std::slice::from_ref(&plain)).unwrap();
    assert!((88_000..=120_000).contains(&bytes), "{bytes}");

    let long = "x".repeat(1_000_000);
    let texts: ArrayRef = Arc::new(StringArray::from(vec![long.as_str(); 50]));
    let texts = param_batch(vec![texts]);
    assert!(parameter_bytes(std::slice::from_ref(&texts)).unwrap() > 50_000_000);
    parameter_bytes(&[texts.clone(), texts]).expect_err("two such batches");

    // Each row of a struct is an array of its own, however few bits its fields take.
    let flag: ArrayRef = Arc::new(BooleanArray::from(vec![true; 1_000]));
    let fields: Vec<_> = (0..500)
      .map(|i| Arc::new(Field::new(format!("f{i}"), DataType::Boolean, true)))
      .collect();
    let wide: ArrayRef = Arc::new(StructArray::new(fields.into(), vec![flag; 500], None));
    parameter_bytes(&[param_batch(vec![wide])]).expect_err("a wide struct");
  }

  /// A nested value is read into buffers of its own, so it does not keep the message it came in, and
  /// the copies count.
  #[test]
  fn test_nested_values_do_not_keep_their_message() {
    use crate::sql::testing::param_batch;
    use arrow_array::{ArrayRef, DictionaryArray, StringArray, StructArray, types::Int8Type};
    use datafusion::arrow::buffer::ScalarBuffer;

    let message = Buffer::from(vec![7_i64; 1_000_000]);
    let from = |rows: usize| {
      let ids = ScalarBuffer::new(message.clone(), 0, rows);
      let ids: ArrayRef = Arc::new(Int64Array::new(ids, Some(vec![true; rows].into())));
      let keys = arrow_array::Int8Array::from(vec![0; rows]);
      let names = Arc::new(StringArray::from(vec!["ann"]));
      let names: ArrayRef = Arc::new(DictionaryArray::<Int8Type>::new(keys, names));
      let fields = [("id", &ids), ("name", &names)];
      let fields = fields.map(|(name, column)| Field::new(name, column.data_type().clone(), true));
      let column: ArrayRef = Arc::new(StructArray::new(
        fields.to_vec().into(),
        vec![ids, names],
        None,
      ));
      param_batch(vec![column])
    };

    let batch = from(3);
    let expected = ScalarValue::try_from_array(batch.column(0), 2).unwrap();
    assert!(message.strong_count() > 1);
    let rows = parameter_rows(std::slice::from_ref(&batch)).unwrap();
    assert_eq!(rows[2][0], expected);
    drop((batch, expected));
    assert_eq!(message.strong_count(), 1, "the values keep the message");
    drop(rows);

    let one = parameter_bytes(&[from(1)]).unwrap();
    assert!(one < 4_096, "{one}");
  }

  /// Each buffer of a nested view column counts, however short.
  #[test]
  fn test_parameter_bytes_count_each_buffer() {
    use crate::sql::testing::param_batch;
    use arrow_array::{ArrayRef, StringViewArray, StructArray};

    let views = |buffers: usize| {
      let text = Buffer::from(b"x".as_slice());
      let texts = StringViewArray::new(
        vec![0_u128].into(),
        std::iter::repeat_n(text, buffers).collect::<Vec<_>>(),
        None,
      );
      let field = Arc::new(Field::new("s", DataType::Utf8View, true));
      let column: ArrayRef = Arc::new(StructArray::new(
        vec![field].into(),
        vec![Arc::new(texts)],
        None,
      ));
      param_batch(vec![column])
    };
    parameter_bytes(&[views(10)]).unwrap();
    parameter_bytes(&[views(500_000)]).expect_err("half a million buffers");
  }
}
