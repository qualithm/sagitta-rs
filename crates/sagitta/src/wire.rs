//! The one Arrow form results take on the wire, in the schemas a call advertises and in the
//! batches `DoGet` streams.

use std::sync::Arc;

use arrow_array::{Array, ArrayRef, RecordBatch, RecordBatchOptions};
use arrow_schema::{DataType, Field, FieldRef, Schema, SchemaRef};
use datafusion::arrow::compute::{CastOptions, cast_with_options};

/// `schema` as clients receive it: each dictionary as its plain value type, which is how the
/// Flight encoder sends it, and with `canonical_types` each view type as the type it views, which
/// clients without view support (apache-arrow JS among them) can decode. Nested types included.
pub(crate) fn wire_schema(schema: &SchemaRef, canonical_types: bool) -> SchemaRef {
  let fields: Vec<FieldRef> = schema
    .fields()
    .iter()
    .map(|field| wire_field(field, canonical_types))
    .collect();
  if fields.iter().eq(schema.fields().iter()) {
    return schema.clone();
  }
  Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone()))
}

fn wire_field(field: &FieldRef, canonical_types: bool) -> FieldRef {
  let wire = wire_type(field.data_type(), canonical_types);
  if wire == *field.data_type() {
    return field.clone();
  }
  Arc::new(
    Field::new(field.name(), wire, field.is_nullable()).with_metadata(field.metadata().clone()),
  )
}

fn wire_type(data_type: &DataType, canonical_types: bool) -> DataType {
  let field = |f: &FieldRef| wire_field(f, canonical_types);
  match data_type {
    DataType::Dictionary(_, values) => wire_type(values, canonical_types),
    DataType::Utf8View if canonical_types => DataType::Utf8,
    DataType::BinaryView if canonical_types => DataType::Binary,
    DataType::ListView(item) if canonical_types => DataType::List(field(item)),
    DataType::LargeListView(item) if canonical_types => DataType::LargeList(field(item)),
    DataType::ListView(item) => DataType::ListView(field(item)),
    DataType::LargeListView(item) => DataType::LargeListView(field(item)),
    DataType::List(item) => DataType::List(field(item)),
    DataType::LargeList(item) => DataType::LargeList(field(item)),
    DataType::FixedSizeList(item, size) => DataType::FixedSizeList(field(item), *size),
    DataType::Struct(fields) => DataType::Struct(fields.iter().map(field).collect()),
    DataType::Map(entries, sorted) => DataType::Map(field(entries), *sorted),
    other => other.clone(),
  }
}

/// Whether two types hold the same values once both are in their plain form, whatever their
/// nested names, nullability and metadata.
fn same_values(a: &DataType, b: &DataType) -> bool {
  wire_type(a, true).equals_datatype(&wire_type(b, true))
}

/// Whether a stream of `actual` is what a client told to expect `advertised` can read: the same
/// columns, in order, holding the same values.
pub(crate) fn matches_advertised(advertised: &Schema, actual: &Schema) -> bool {
  advertised.fields().len() == actual.fields().len()
    && advertised
      .fields()
      .iter()
      .zip(actual.fields())
      .all(|(a, b)| a.name() == b.name() && same_values(a.data_type(), b.data_type()))
}

/// `batch` as `wire`'s columns. Columns in another order are matched by name, and only a
/// dictionary or view of the declared values is converted: the encoder would relabel columns by
/// position and turn values that do not cast into nulls, without an error.
///
/// # Errors
///
/// Describes the first column that is missing, ambiguous, of another type, or null where the
/// schema says it is not.
pub(crate) fn conform_to_wire(
  batch: &RecordBatch,
  wire: &SchemaRef,
) -> Result<RecordBatch, String> {
  let source = batch.schema();
  if source.fields().len() != wire.fields().len() {
    return Err(format!(
      "batch has {} columns, its schema {}",
      source.fields().len(),
      wire.fields().len()
    ));
  }
  let in_order = source
    .fields()
    .iter()
    .zip(wire.fields())
    .all(|(a, b)| a.name() == b.name());
  let columns = wire
    .fields()
    .iter()
    .enumerate()
    .map(|(position, field)| {
      let index = if in_order {
        position
      } else {
        named_once(&source, field.name())?
      };
      wire_column(batch.column(index), field)
    })
    .collect::<Result<Vec<_>, _>>()?;
  let options = RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));
  RecordBatch::try_new_with_options(wire.clone(), columns, &options).map_err(|e| e.to_string())
}

/// The index of the only column of `schema` called `name`.
fn named_once(schema: &Schema, name: &str) -> Result<usize, String> {
  let mut found = schema
    .fields()
    .iter()
    .enumerate()
    .filter(|(_, field)| field.name() == name)
    .map(|(index, _)| index);
  match (found.next(), found.next()) {
    (Some(index), None) => Ok(index),
    (None, _) => Err(format!("batch lacks column {name}")),
    (Some(_), Some(_)) => Err(format!("batch has more than one column {name}")),
  }
}

fn wire_column(column: &ArrayRef, field: &Field) -> Result<ArrayRef, String> {
  let (from, to) = (column.data_type(), field.data_type());
  if from == to {
    return Ok(column.clone());
  }
  if !same_values(from, to) {
    return Err(format!(
      "column {} is {from}, its schema says {to}",
      field.name()
    ));
  }
  let options = CastOptions {
    safe: false,
    ..CastOptions::default()
  };
  cast_with_options(column, to, &options).map_err(|e| format!("column {}: {e}", field.name()))
}

#[cfg(test)]
mod tests {
  use super::*;
  use arrow_array::types::Int32Type;
  use arrow_array::{DictionaryArray, Int64Array, StringArray, StringViewArray};

  fn schema(fields: Vec<Field>) -> SchemaRef {
    Arc::new(Schema::new(fields))
  }

  fn list(name: &str, item: DataType) -> Field {
    let item = Arc::new(Field::new("item", item, true));
    Field::new(name, DataType::List(item), true)
  }

  fn dictionary() -> DataType {
    DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8))
  }

  #[test]
  fn wire_schema_plains_dictionaries_and_views_at_any_depth() {
    let nested = |leaf: &DataType| {
      let fields = vec![Field::new("a", leaf.clone(), true)];
      Field::new("s", DataType::Struct(fields.into()), true)
    };
    let metadata = std::collections::HashMap::from([("k".to_string(), "v".to_string())]);
    let stored = schema(vec![
      Field::new("d", dictionary(), false).with_metadata(metadata.clone()),
      list("l", dictionary()),
      nested(&DataType::Utf8View),
      Field::new("b", DataType::BinaryView, true),
      Field::new("n", DataType::Int64, true),
    ]);
    let wire = wire_schema(&stored, true);
    let expected = schema(vec![
      Field::new("d", DataType::Utf8, false).with_metadata(metadata),
      list("l", DataType::Utf8),
      nested(&DataType::Utf8),
      Field::new("b", DataType::Binary, true),
      Field::new("n", DataType::Int64, true),
    ]);
    assert_eq!(wire, expected);

    let raw = wire_schema(&stored, false);
    assert_eq!(*raw.field(0).data_type(), DataType::Utf8);
    assert_eq!(*raw.field(3).data_type(), DataType::BinaryView);
    assert!(Arc::ptr_eq(&wire, &wire_schema(&wire, true)));
  }

  #[test]
  fn conform_matches_reordered_columns_by_name() {
    let batch = RecordBatch::try_new(
      schema(vec![
        Field::new("name", DataType::Utf8, true),
        Field::new("id", DataType::Int64, true),
      ]),
      vec![
        Arc::new(StringArray::from(vec!["b"])),
        Arc::new(Int64Array::from(vec![123_456])),
      ],
    )
    .unwrap();
    let wire = schema(vec![
      Field::new("id", DataType::Int64, true),
      Field::new("name", DataType::Utf8, true),
    ]);
    let conformed = conform_to_wire(&batch, &wire).unwrap();
    assert_eq!(conformed.schema(), wire);
    assert_eq!(conformed.column(0), batch.column(1));
    assert_eq!(conformed.column(1), batch.column(0));
  }

  #[test]
  fn conform_converts_dictionaries_and_views_of_the_declared_type() {
    let dictionary: DictionaryArray<Int32Type> = vec!["x", "y", "x"].into_iter().collect();
    let batch = RecordBatch::try_new(
      schema(vec![
        Field::new("d", dictionary.data_type().clone(), true),
        Field::new("v", DataType::Utf8View, true),
      ]),
      vec![
        Arc::new(dictionary),
        Arc::new(StringViewArray::from(vec!["x", "y", "x"])),
      ],
    )
    .unwrap();
    let wire = wire_schema(&batch.schema(), true);
    let conformed = conform_to_wire(&batch, &wire).unwrap();
    let plain: ArrayRef = Arc::new(StringArray::from(vec!["x", "y", "x"]));
    assert_eq!(conformed.columns(), [plain.clone(), plain]);
  }

  #[test]
  fn conform_refuses_what_it_would_have_to_guess() {
    let batch = |fields: Vec<Field>| {
      let columns = fields
        .iter()
        .map(|_| Arc::new(Int64Array::from(vec![Some(1), None])) as ArrayRef);
      let columns = columns.collect();
      RecordBatch::try_new(schema(fields), columns).unwrap()
    };
    let int = |name: &str| Field::new(name, DataType::Int64, true);
    let cases = [
      (
        batch(vec![int("a")]),
        vec![int("a"), int("b")],
        "has 1 columns",
      ),
      (
        batch(vec![int("a"), int("c")]),
        vec![int("a"), int("b")],
        "lacks column b",
      ),
      (
        batch(vec![int("b"), int("b")]),
        vec![int("a"), int("b")],
        "lacks column a",
      ),
      (
        batch(vec![int("a"), int("a")]),
        vec![int("a"), int("b")],
        "more than one column a",
      ),
      (
        batch(vec![int("a")]),
        vec![Field::new("a", DataType::Utf8, true)],
        "column a is Int64",
      ),
      (
        batch(vec![int("a")]),
        vec![Field::new("a", DataType::Int64, false)],
        "null",
      ),
    ];
    for (batch, wire, reason) in cases {
      let err = conform_to_wire(&batch, &schema(wire)).unwrap_err();
      assert!(err.contains(reason), "{reason}: {err}");
    }
  }

  #[test]
  fn advertised_schemas_match_on_names_and_values() {
    let told = schema(vec![Field::new("a", DataType::Utf8, true)]);
    for (field, matches) in [
      (Field::new("a", DataType::Utf8View, false), true),
      (Field::new("a", dictionary(), true), true),
      (Field::new("b", DataType::Utf8, true), false),
      (Field::new("a", DataType::Int64, true), false),
    ] {
      let actual = schema(vec![field.clone()]);
      assert_eq!(matches_advertised(&told, &actual), matches, "{field}");
    }
    assert!(!matches_advertised(&told, &schema(vec![])));
  }
}
