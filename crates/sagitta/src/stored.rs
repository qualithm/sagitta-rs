//! What storing a decoded batch adds to it: the columns it lacks, and casts to wider types.

use arrow_array::cast::AsArray;
use arrow_array::types::{Int16Type, Int32Type, Int64Type};
use arrow_array::{Array, RecordBatch};
use arrow_schema::{DataType, Fields, Schema};

use crate::expanded::{ROW_BYTES, VALUE_BYTES, array_bytes, null_bytes, to_u64};

/// About how many bytes `batch` gains when [`conform_batch`](crate::store::conform_batch) puts it in
/// `table`'s columns. This is `u64::MAX` when a cast could write more than `cap`, or what it writes
/// isn't worked out.
pub(crate) fn stored_gain(batch: &RecordBatch, table: &Schema, cap: u64) -> u64 {
  let schema = batch.schema();
  let rows = to_u64(batch.num_rows());
  table.fields().iter().fold(0, |total: u64, field| {
    let gained = match schema.index_of(field.name()) {
      Ok(index) => cast_gain(batch.column(index), field.data_type(), cap),
      Err(_) if field.is_nullable() => rows.saturating_mul(null_bytes(field.data_type())),
      Err(_) => 0,
    };
    total.saturating_add(gained)
  })
}

/// What casting `array` to `to` writes beside what its rows already count for.
///
/// A cast writes every value `array` holds, whether or not a row uses it.
fn cast_gain(array: &dyn Array, to: &DataType, cap: u64) -> u64 {
  let from = array.data_type();
  let each = |width: u64| to_u64(array.len()).saturating_mul(width);
  let gain = |values: &dyn Array, to: &DataType| cast_gain(values, to, cap);
  if from == to {
    return 0;
  }
  // `conform_batch` refuses a union put in any other type, but only once it is cast.
  if let DataType::Union(_, _) = from {
    return u64::MAX;
  }
  if from == &DataType::Null {
    return each(null_bytes(to));
  }
  // Packed again once cast.
  if let DataType::Dictionary(_, values) = to {
    return gain(array, values);
  }
  if let DataType::RunEndEncoded(_, values) = to {
    return gain(array, values.data_type());
  }
  // Rows of these can share a value, so it is written once for the cast and again for each use.
  let shared = match from {
    DataType::Dictionary(_, _) => Some((array.as_any_dictionary().values(), to)),
    DataType::RunEndEncoded(ends, _) => Some((
      match ends.data_type() {
        DataType::Int16 => array.as_run::<Int16Type>().values(),
        DataType::Int32 => array.as_run::<Int32Type>().values(),
        _ => array.as_run::<Int64Type>().values(),
      },
      to,
    )),
    DataType::ListView(_) => item(to).map(|item| (array.as_list_view::<i32>().values(), item)),
    DataType::LargeListView(_) => item(to).map(|item| (array.as_list_view::<i64>().values(), item)),
    _ => None,
  };
  if let Some((values, to_value)) = shared {
    let from_value = item(from).unwrap_or(values.data_type());
    let uses = if from_value.is_nested() || to_value.is_nested() || item(from).is_some() {
      let shared = match cast_width(from_value, to_value) {
        0 => 0,
        // Each value counts for VALUE_BYTES or more wherever it is used.
        width => array_bytes(array, cap).map_or(u64::MAX, |bytes| {
          bytes.div_ceil(VALUE_BYTES).saturating_mul(width)
        }),
      };
      shared.saturating_add(each(padding(from, to)))
    } else {
      each(cast_width(from_value, to_value))
    };
    return gain(values, to_value).saturating_add(uses);
  }
  if let (DataType::Struct(from), DataType::Struct(to)) = (from, to) {
    let columns = array.as_struct().columns();
    return struct_pairs(from, to).map_or(u64::MAX, |pairs| {
      pairs.iter().fold(0, |total: u64, (from, to)| {
        total.saturating_add(gain(&columns[*from], to))
      })
    });
  }
  let Some(to_item) = item(to) else {
    return match from {
      // A list of one becomes its value.
      DataType::FixedSizeList(_, 1) => gain(array.as_fixed_size_list().values(), to),
      // Text for a list names all it holds, and a null one writes none.
      DataType::List(_) | DataType::LargeList(_) if array.null_count() == array.len() => {
        each(null_bytes(to))
      }
      DataType::ListView(_) | DataType::LargeListView(_) if array.is_empty() => 0,
      _ if from.is_nested() || to.is_nested() => u64::MAX,
      _ => each(flat_width(from, to)),
    };
  };
  let values = match from {
    DataType::List(_) => gain(array.as_list::<i32>().values(), to_item),
    DataType::LargeList(_) => gain(array.as_list::<i64>().values(), to_item),
    DataType::FixedSizeList(_, _) => gain(array.as_fixed_size_list().values(), to_item),
    DataType::Map(_, _) => gain(array.as_map().entries(), to_item),
    // Any other value becomes a list of one.
    _ => gain(array, to_item),
  };
  values.saturating_add(each(padding(from, to)))
}

/// The most that casting `from` to `to` writes for one value at any depth, or 0 when each takes
/// about what it is counted for.
fn cast_width(from: &DataType, to: &DataType) -> u64 {
  match (from, to) {
    (from, to) if from == to => 0,
    (DataType::Null, to) => wide(to),
    (DataType::Dictionary(_, values), to) => cast_width(values, to),
    (DataType::RunEndEncoded(_, values), to) => cast_width(values.data_type(), to),
    (from, DataType::Dictionary(_, values)) => cast_width(from, values),
    (from, DataType::RunEndEncoded(_, values)) => cast_width(from, values.data_type()),
    (DataType::Struct(from), DataType::Struct(to)) => {
      struct_pairs(from, to).map_or(u64::MAX, |pairs| {
        let widths = pairs
          .iter()
          .map(|(index, to)| cast_width(from[*index].data_type(), to));
        widths.max().unwrap_or(0)
      })
    }
    (from, to) => match (item(from), item(to)) {
      (from_item, Some(to_item)) => {
        cast_width(from_item.unwrap_or(from), to_item).max(padding(from, to))
      }
      _ if from.is_nested() || to.is_nested() => u64::MAX,
      _ => flat_width(from, to),
    },
  }
}

/// What a row of a list takes put in a list of a fixed size, or 0 when `to` isn't one or `from` is one
/// of the same size.
fn padding(from: &DataType, to: &DataType) -> u64 {
  match (from, to) {
    (DataType::FixedSizeList(_, held), DataType::FixedSizeList(_, size)) if held == size => 0,
    (_, DataType::FixedSizeList(_, _)) => null_cast_bytes(from, to),
    _ => 0,
  }
}

/// The most that casting one null of `from` to `to` writes at a time.
///
/// Where `to` is a list of a fixed size, a null list is filled with that many nulls of the type it was
/// sent to hold, and then those are cast.
fn null_cast_bytes(from: &DataType, to: &DataType) -> u64 {
  let written = match (from, to) {
    (from, to) if from == to => 0,
    (DataType::Dictionary(_, values), to) => null_cast_bytes(values, to),
    (DataType::RunEndEncoded(_, values), to) => null_cast_bytes(values.data_type(), to),
    (from, DataType::Dictionary(_, values)) => null_cast_bytes(from, values),
    (from, DataType::RunEndEncoded(_, values)) => null_cast_bytes(from, values.data_type()),
    (DataType::Struct(from), DataType::Struct(to)) => {
      struct_pairs(from, to).map_or(u64::MAX, |pairs| {
        pairs.iter().fold(0, |total: u64, (index, to)| {
          total.saturating_add(null_cast_bytes(from[*index].data_type(), to))
        })
      })
    }
    (from, DataType::FixedSizeList(to_item, size)) => {
      let from_item = item(from).unwrap_or(from);
      null_bytes(from_item)
        .max(null_cast_bytes(from_item, to_item.data_type()))
        .saturating_mul(u64::try_from(*size).unwrap_or(0))
    }
    // A null list of a fixed size holds that many nulls, and they are all cast.
    (DataType::FixedSizeList(from_item, size), to) => {
      let from_item = from_item.data_type();
      null_bytes(from_item)
        .max(null_cast_bytes(from_item, item(to).unwrap_or(to)))
        .saturating_mul(u64::try_from(*size).unwrap_or(0))
    }
    // Any other value becomes a list of one.
    (from, to) => match (item(from), item(to)) {
      (None, Some(to_item)) => null_cast_bytes(from, to_item),
      _ => 0,
    },
  };
  written.max(null_bytes(to))
}

/// What a value of a type that holds no others takes cast to another such type, or 0 when that is
/// about what it is counted for.
fn flat_width(from: &DataType, to: &DataType) -> u64 {
  let text = matches!(
    to,
    DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
  );
  match from {
    // Every digit, and a zero for each place the scale moves.
    DataType::Decimal32(digits, scale)
    | DataType::Decimal64(digits, scale)
    | DataType::Decimal128(digits, scale)
    | DataType::Decimal256(digits, scale)
      if text =>
    {
      u64::from(*digits) + u64::from(scale.unsigned_abs()) + ROW_BYTES
    }
    // A time with nanoseconds and an offset, or every part of an interval.
    from if text && from.is_temporal() => 6 * ROW_BYTES,
    _ => wide(to),
  }
}

/// What a value of `to` takes when its type fixes that at more than any value counts for, else 0.
fn wide(to: &DataType) -> u64 {
  Some(null_bytes(to))
    .filter(|bytes| *bytes > ROW_BYTES)
    .unwrap_or(0)
}

/// The type of what a list or map holds.
fn item(list: &DataType) -> Option<&DataType> {
  match list {
    DataType::List(item)
    | DataType::LargeList(item)
    | DataType::ListView(item)
    | DataType::LargeListView(item)
    | DataType::FixedSizeList(item, _)
    | DataType::Map(item, _) => Some(item.data_type()),
    _ => None,
  }
}

/// The column a cast fills each field of `to` from, with its new type: by name when `from` has them
/// all, else by position. `None` when the structs have different numbers of fields.
fn struct_pairs<'a>(from: &Fields, to: &'a Fields) -> Option<Vec<(usize, &'a DataType)>> {
  if from.len() != to.len() {
    return None;
  }
  let in_order = from
    .iter()
    .zip(to)
    .all(|(from, to)| from.name() == to.name());
  let named: Option<Vec<_>> = to
    .iter()
    .map(|field| Some((from.find(field.name())?.0, field.data_type())))
    .collect();
  let placed = || to.iter().map(|field| field.data_type()).enumerate();
  match named {
    Some(named) if !in_order => Some(named),
    _ => Some(placed().collect()),
  }
}

#[cfg(test)]
mod tests {
  use std::sync::Arc;

  use arrow_array::types::Int8Type;
  use arrow_array::{
    ArrayRef, BinaryArray, Decimal32Array, DictionaryArray, FixedSizeListArray, Float32Array,
    Int8Array, Int64Array, ListArray, ListViewArray, NullArray, RecordBatchOptions, RunArray,
    StringArray, StructArray, TimestampNanosecondArray, UnionArray, new_null_array,
  };
  use arrow_schema::{Field, UnionFields};
  use datafusion::arrow::buffer::OffsetBuffer;

  use super::*;

  const CAP: u64 = 1 << 24;

  fn field(name: &str, data_type: &DataType) -> Arc<Field> {
    Arc::new(Field::new(name, data_type.clone(), true))
  }

  fn list(item: &DataType) -> DataType {
    DataType::List(field("item", item))
  }

  /// A struct of 4 numbers: 32 bytes, null or not.
  fn wide_struct() -> DataType {
    let fields = (0..4).map(|i| Field::new(format!("n{i}"), DataType::Int64, true));
    DataType::Struct(fields.collect())
  }

  fn nulls(len: usize) -> ArrayRef {
    Arc::new(NullArray::new(len))
  }

  /// One list of all of `values`.
  fn one_list(values: ArrayRef) -> ArrayRef {
    let item = field("item", values.data_type());
    let offsets = OffsetBuffer::from_lengths([values.len()]);
    Arc::new(ListArray::new(item, offsets, values, None))
  }

  fn gain(array: &ArrayRef, to: &DataType) -> u64 {
    cast_gain(array, to, CAP)
  }

  #[test]
  fn columns_a_batch_lacks_are_counted() {
    let wide = DataType::FixedSizeBinary(1_000);
    let table = Schema::new(vec![
      field("id", &DataType::Int64),
      field("note", &DataType::Utf8),
      field("key", &wide),
      Arc::new(Field::new("required", DataType::Int64, false)),
    ]);
    let rows = 10;
    let gained = |types: &[(&str, DataType)]| {
      let fields: Vec<_> = types.iter().map(|(name, t)| field(name, t)).collect();
      let columns = types.iter().map(|(_, t)| new_null_array(t, rows)).collect();
      let options = RecordBatchOptions::new().with_row_count(Some(rows));
      let schema = Arc::new(Schema::new(fields));
      let batch = RecordBatch::try_new_with_options(schema, columns, &options);
      stored_gain(&batch.unwrap(), &table, CAP)
    };
    assert_eq!(gained(&[]), 10 * (8 + 16 + 1_000));
    let key = |t| {
      let (id, note) = (("id", DataType::Int8), ("note", DataType::Utf8View));
      gained(&[id, note, ("key", t)])
    };
    assert_eq!(key(wide), 0);
    assert_eq!(key(DataType::Null), 10 * 1_000);
  }

  #[test]
  fn every_value_of_a_list_is_counted() {
    let len = 1_000;
    let written = len as u64 * 32;
    let wide = wide_struct();
    let sent = one_list(nulls(len));
    assert_eq!(gain(&sent, &list(&wide)), written);
    assert_eq!(
      gain(&one_list(sent.clone()), &list(&list(&wide))),
      written,
      "two deep"
    );
    let inside: ArrayRef = Arc::new(StructArray::new(
      vec![field("l", sent.data_type())].into(),
      vec![sent],
      None,
    ));
    let to = DataType::Struct(vec![field("l", &list(&wide))].into());
    assert_eq!(gain(&inside, &to), written, "in a struct");
  }

  /// A cast writes the values no row uses too.
  #[test]
  fn unused_values_are_counted() {
    let len = 1_000;
    let written = len as u64 * 32;
    let wide = wide_struct();
    let keys = Int8Array::from(vec![0]);
    let dictionary: ArrayRef = Arc::new(DictionaryArray::<Int8Type>::new(keys, nulls(len)));
    assert!(gain(&dictionary, &wide) >= written);

    let no_rows = dictionary.slice(0, 0);
    assert!(gain(&no_rows, &wide) >= written, "with no rows");

    let view: ArrayRef = Arc::new(ListViewArray::new(
      field("item", &DataType::Null),
      vec![0, len as i32 - 1].into(),
      vec![1, 1].into(),
      nulls(len),
      None,
    ));
    let to = DataType::ListView(field("item", &wide));
    assert!(gain(&view, &to) >= written);
  }

  /// A union with no rows still casts the dictionary of one it holds.
  #[test]
  fn a_union_is_refused_in_another_type() {
    let keys = Int8Array::from(Vec::<i8>::new());
    let values: ArrayRef = Arc::new(DictionaryArray::<Int8Type>::new(keys, nulls(1_000)));
    let fields = UnionFields::try_new([0], [Field::new("d", values.data_type().clone(), true)]);
    let ids = Vec::<i8>::new().into();
    let union = UnionArray::try_new(fields.unwrap(), ids, None, vec![values]).unwrap();
    let union: ArrayRef = Arc::new(union);
    assert_eq!(gain(&union, union.data_type()), 0);
    assert_eq!(gain(&union, &DataType::FixedSizeBinary(1_000)), u64::MAX);
  }

  /// Rows that share a value each write it out.
  #[test]
  fn each_use_of_a_shared_value_is_counted() {
    let (rows, len) = (100, 100);
    let written = (rows * len) as u64 * 32;
    let to = list(&wide_struct());
    let values = one_list(nulls(len));
    let keys = Int8Array::from(vec![0; rows]);
    let dictionary: ArrayRef = Arc::new(DictionaryArray::<Int8Type>::new(keys, values.clone()));
    assert!(gain(&dictionary, &to) >= written);
    let ends = Int64Array::from(vec![rows as i64]);
    let runs: ArrayRef = Arc::new(RunArray::<Int64Type>::try_new(&ends, values.as_ref()).unwrap());
    assert!(gain(&runs, &to) >= written);
    let views: ArrayRef = Arc::new(ListViewArray::new(
      field("item", &DataType::Null),
      vec![0; rows].into(),
      vec![len as i32; rows].into(),
      nulls(len),
      None,
    ));
    assert!(gain(&views, &to) >= written);
  }

  #[test]
  fn text_of_a_nested_value_or_a_scaled_number_is_counted() {
    let text = DataType::Utf8;
    let named = DataType::Struct(vec![field(&"n".repeat(1_000), &DataType::Null)].into());
    let structs = one_list(new_null_array(&named, 10));
    assert_eq!(gain(&structs, &text), u64::MAX);
    assert_eq!(gain(&new_null_array(structs.data_type(), 10), &text), 160);

    let numbers = Decimal32Array::from(vec![1; 10]).with_precision_and_scale(1, -128);
    let numbers: ArrayRef = Arc::new(numbers.unwrap());
    let printed = datafusion::arrow::compute::cast(&numbers, &text).unwrap();
    let printed = printed.as_string::<i32>().value(0).len() as u64;
    assert!(printed > 100, "{printed}");
    assert!(gain(&numbers, &text) >= 10 * printed);
  }

  /// The casts clients rely on cost about what they write.
  #[test]
  fn ordinary_casts_are_not_refused() {
    let (rows, width) = (10_000_usize, 768);
    let vectors: ArrayRef = Arc::new(ListArray::new(
      field("item", &DataType::Float32),
      OffsetBuffer::from_repeated_length(width, rows),
      Arc::new(Float32Array::from(vec![0.5; rows * width])),
      None,
    ));
    let to = DataType::FixedSizeList(field("item", &DataType::Float32), width as i32);
    assert_eq!(gain(&vectors, &to), rows as u64 * (width as u64 * 8 + 16));
    // Alike but for a name.
    let renamed: ArrayRef = Arc::new(FixedSizeListArray::new(
      field("element", &DataType::Float32),
      width as i32,
      Arc::new(Float32Array::from(vec![0.5; rows * width])),
      None,
    ));
    assert_eq!(gain(&renamed, &to), 0);

    let keys: ArrayRef = Arc::new(BinaryArray::from(vec![[7_u8; 1_000].as_slice(); 100]));
    assert_eq!(gain(&keys, &DataType::FixedSizeBinary(1_000)), 100_000);
    // Lists a client could not infer the type of.
    assert_eq!(gain(&nulls(100), &list(&wide_struct())), 1_600);

    let words: ArrayRef = Arc::new(StringArray::from(vec!["a", "b"]));
    let keys = Int8Array::from(vec![1; 100]);
    let words: ArrayRef = Arc::new(DictionaryArray::<Int8Type>::new(keys, words));
    assert_eq!(gain(&words, &DataType::Utf8), 0);
    let ints: ArrayRef = Arc::new(Int8Array::from(vec![1; 100]));
    for to in [DataType::Int64, DataType::Float64, DataType::Utf8] {
      assert_eq!(gain(&ints, &to), 0, "{to}");
    }
  }

  /// A null list is filled with nulls of the type it was sent with before they are cast.
  #[test]
  fn a_null_list_is_counted_as_it_is_filled() {
    let to = DataType::FixedSizeList(field("item", &DataType::Float32), 768);
    let sent = list(&DataType::FixedSizeBinary(1_000));
    assert_eq!(gain(&new_null_array(&sent, 1), &to), 768_000);
    let view = DataType::ListView(field("item", &DataType::FixedSizeBinary(1_000)));
    assert!(gain(&new_null_array(&view, 1), &to) >= 768_000);

    // Filling a list with null lists fills each of those in turn, in a struct or not.
    let pair = |item: &DataType| DataType::FixedSizeList(field("item", item), 2);
    assert_eq!(
      gain(&new_null_array(&list(&sent), 1), &pair(&to)),
      2 * 768_000
    );
    let holding = |t: &DataType| DataType::Struct(vec![field("l", t)].into());
    let sent = new_null_array(&list(&holding(&sent)), 1);
    assert_eq!(gain(&sent, &pair(&holding(&to))), 2 * 768_000);
    let sent = list(&DataType::FixedSizeList(
      field("item", &DataType::Null),
      1_000,
    ));
    let written = 2 * 1_000 * 32;
    let one = |t: &DataType| DataType::FixedSizeList(field("item", t), 1);
    let narrow = holding(&list(&DataType::FixedSizeBinary(1_000)));
    for (from, item) in [
      (one(&narrow), holding(&to)),
      (narrow.clone(), list(&holding(&to))),
    ] {
      let filled = gain(&new_null_array(&list(&from), 1), &pair(&item));
      assert!(filled >= 2 * 768_000, "{from} to {item}: {filled}");
    }
    assert_eq!(
      gain(&new_null_array(&sent, 1), &pair(&list(&wide_struct()))),
      written
    );
  }

  #[test]
  fn ordinary_shared_values_are_not_refused() {
    let (rows, width) = (1_000_usize, 768);
    let floats = Float32Array::from(vec![0.5; rows * width]);
    let views: ArrayRef = Arc::new(ListViewArray::new(
      field("item", &DataType::Float32),
      (0..rows).map(|row| (row * width) as i32).collect(),
      vec![width as i32; rows].into(),
      Arc::new(floats),
      None,
    ));
    let to = DataType::FixedSizeList(field("item", &DataType::Float32), width as i32);
    assert_eq!(gain(&views, &to), rows as u64 * (width as u64 * 8 + 16));

    let keys: ArrayRef = Arc::new(BinaryArray::from(vec![[7_u8; 1_000].as_slice()]));
    let used = Int8Array::from(vec![0; rows]);
    let keys: ArrayRef = Arc::new(DictionaryArray::<Int8Type>::new(used, keys));
    let written = (rows as u64 + 1) * 1_000;
    assert_eq!(gain(&keys, &DataType::FixedSizeBinary(1_000)), written);
  }

  #[test]
  fn times_as_text_are_counted() {
    let zone: Option<Arc<str>> = Some("+12:45".into());
    let times = TimestampNanosecondArray::from(vec![1_766_400_000_123_456_789; 10]);
    let times: ArrayRef = Arc::new(times.with_timezone_opt(zone));
    let printed = datafusion::arrow::compute::cast(&times, &DataType::Utf8).unwrap();
    let printed = printed.as_string::<i32>().value(0).len() as u64;
    assert!(printed > 30, "{printed}");
    assert!(gain(&times, &DataType::Utf8) >= 10 * printed);
  }
}
