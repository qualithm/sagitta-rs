//! The size of a decoded batch once every row holds its own value.

use std::cell::OnceCell;
use std::collections::{HashMap, HashSet};

use arrow_array::cast::AsArray;
use arrow_array::types::{Int16Type, Int32Type, Int64Type, RunEndIndexType};
use arrow_array::{
  Array, ArrowPrimitiveType, OffsetSizeTrait, PrimitiveArray, RecordBatch, downcast_integer,
};
use arrow_schema::{DataType, UnionMode};
use datafusion::arrow::datatypes::ArrowNativeType;

/// The least any value counts for: the width of the numbers narrow columns are most often cast to.
pub(crate) const VALUE_BYTES: u64 = 8;

/// What a string, list or other variable-size row counts for beside its contents, and a row its
/// column stores nothing for: the width of a string view.
pub(crate) const ROW_BYTES: u64 = 16;

/// About how many bytes the rows of `batch` take when each holds its own value, or `None` when that
/// is over `cap`.
///
/// Decoding keeps a column's compact form, such as a dictionary, a run or a row count alone. A cast
/// or a copy writes its rows out, at up to a few times this size when it also widens them.
///
/// This allocates only for lists and run ends, at most a few dozen bytes for each value or run their
/// buffers hold.
///
/// `measured` is shared by a stream's batches, which can share dictionaries. It must not outlive
/// them.
pub(crate) fn expanded_bytes(
  batch: &RecordBatch,
  cap: u64,
  measured: &mut Measured,
) -> Option<u64> {
  measured.again = 0;
  if batch.num_columns() == 0 {
    let rows = to_u64(batch.num_rows()).saturating_mul(ROW_BYTES);
    return Some(rows).filter(|bytes| *bytes <= cap);
  }
  let mut total: u64 = 0;
  for column in batch.columns() {
    let bytes = Sizes::of(column, cap, measured)?.total(column.len(), cap)?;
    total = total
      .saturating_add(bytes)
      .saturating_add(std::mem::take(&mut measured.again));
    if total > cap {
      return None;
    }
  }
  Some(total)
}

/// The dictionaries of views already found to fit, so a stream that uses one in many batches has it
/// measured once.
#[derive(Default)]
pub(crate) struct Measured {
  /// Where each one's views start and how many there are. The address stays its own while a batch
  /// holds it.
  dictionaries: HashSet<(usize, usize)>,
  /// What dictionaries of nested values took to measure. Working out what a row of one takes visits
  /// all of it, so it counts for each batch.
  again: u64,
}

/// A dictionary array, sized by the values its rows use.
macro_rules! dictionary_sizes {
  ($key:ty, $array:ident, $values:ident, $null:ident, $len:ident) => {{
    let keys: &PrimitiveArray<$key> = $array.as_dictionary::<$key>().keys();
    Sizes::rows($len, move |row| {
      if keys.is_null(row) {
        $null
      } else {
        $values.get(ArrowNativeType::as_usize(
          keys.value(row) as <$key as ArrowPrimitiveType>::Native
        ))
      }
    })
  }};
}
pub(crate) fn to_u64(n: usize) -> u64 {
  u64::try_from(n).unwrap_or(u64::MAX)
}

/// The [`expanded_bytes`] of one array, or `None` when that is over `cap`.
pub(crate) fn array_bytes(array: &dyn Array, cap: u64) -> Option<u64> {
  Sizes::of(array, cap, &mut Measured::default())?.total(array.len(), cap)
}

/// What a null of `data_type` takes written out: the fixed-size parts of a type are there whether or
/// not a value is.
pub(crate) fn null_bytes(data_type: &DataType) -> u64 {
  match data_type {
    DataType::FixedSizeBinary(width) => u64::try_from(*width).unwrap_or(0).max(ROW_BYTES),
    DataType::FixedSizeList(field, size) => null_bytes(field.data_type())
      .saturating_mul(u64::try_from(*size).unwrap_or(0))
      .saturating_add(ROW_BYTES),
    DataType::Struct(fields) => fields
      .iter()
      .fold(0, |total: u64, field| {
        total.saturating_add(null_bytes(field.data_type()))
      })
      .max(ROW_BYTES),
    DataType::Union(fields, _) => fields.iter().fold(VALUE_BYTES, |total, (_, field)| {
      total.saturating_add(null_bytes(field.data_type()))
    }),
    DataType::Dictionary(_, values) => null_bytes(values),
    DataType::RunEndEncoded(_, values) => null_bytes(values.data_type()),
    other => other
      .primitive_width()
      .map_or(ROW_BYTES, |width| to_u64(width).max(VALUE_BYTES)),
  }
}

/// The expanded sizes of an array's elements, worked out as they are asked for.
///
/// Only an array whose own buffers bound its length is [`Self::Rows`]: the others answer for any
/// number of rows without visiting each.
enum Sizes<'a> {
  /// Every element has this size.
  Each(u64),
  /// Strings or binaries, by the bytes before each element.
  Offsets(Box<dyn Fn(usize) -> u64 + 'a>),
  /// Elements sized one by one.
  Rows(Rows<'a>),
  Runs(Runs),
  /// The elements of every child at the same index.
  Struct(Vec<Sizes<'a>>),
  /// Fixed-size lists of this many of a child's elements.
  Lists(usize, Box<Sizes<'a>>),
}

impl<'a> Sizes<'a> {
  /// The sizes of `array`'s elements, or `None` when values it holds are over `cap`.
  fn of(array: &'a dyn Array, cap: u64, measured: &mut Measured) -> Option<Self> {
    let len = array.len();
    Some(match array.data_type() {
      DataType::Null => Self::Each(ROW_BYTES),
      DataType::Utf8 => Self::offsets(array.as_string::<i32>().value_offsets()),
      DataType::LargeUtf8 => Self::offsets(array.as_string::<i64>().value_offsets()),
      DataType::Binary => Self::offsets(array.as_binary::<i32>().value_offsets()),
      DataType::LargeBinary => Self::offsets(array.as_binary::<i64>().value_offsets()),
      DataType::Utf8View => Self::views(array.as_string_view().views()),
      DataType::BinaryView => Self::views(array.as_binary_view().views()),
      DataType::FixedSizeBinary(width) => {
        Self::Each(u64::try_from(*width).unwrap_or(0).max(ROW_BYTES))
      }
      DataType::Dictionary(keys, value_type) => {
        let values = array.as_any_dictionary().values();
        let count = values.len();
        let views = match value_type.as_ref() {
          DataType::Utf8View => Some(values.as_string_view().views().as_ptr()),
          DataType::BinaryView => Some(values.as_binary_view().views().as_ptr()),
          _ => None,
        }
        .map(|start| (start as usize, count));
        let null = null_bytes(value_type);
        let values = Self::of(values, cap, measured)?;
        // A cast writes out the whole dictionary, used or not.
        match (&values, views) {
          (Self::Each(_) | Self::Offsets(_), _) => {
            values.total(count, cap)?;
          }
          (_, Some(views)) => {
            if !measured.dictionaries.contains(&views) {
              values.total(count, cap)?;
              measured.dictionaries.insert(views);
            }
          }
          _ => measured.again = measured.again.saturating_add(values.total(count, cap)?),
        }
        if let Self::Each(size) = values {
          return Some(Self::Each(size));
        }
        downcast_integer! {
          keys.as_ref() => (dictionary_sizes, array, values, null, len),
          _ => Self::Each(ROW_BYTES)
        }
      }
      DataType::RunEndEncoded(ends, _) => match ends.data_type() {
        DataType::Int16 => Self::runs::<Int16Type>(array, cap, measured)?,
        DataType::Int32 => Self::runs::<Int32Type>(array, cap, measured)?,
        _ => Self::runs::<Int64Type>(array, cap, measured)?,
      },
      DataType::List(_) => {
        let list = array.as_list::<i32>();
        Self::list(list.value_offsets(), list.values(), cap, measured)?
      }
      DataType::LargeList(_) => {
        let list = array.as_list::<i64>();
        Self::list(list.value_offsets(), list.values(), cap, measured)?
      }
      DataType::Map(_, _) => {
        let map = array.as_map();
        Self::list(map.value_offsets(), map.entries(), cap, measured)?
      }
      DataType::ListView(_) => {
        let list = array.as_list_view::<i32>();
        Self::list_view(
          list.value_offsets(),
          list.value_sizes(),
          list.values(),
          cap,
          measured,
        )?
      }
      DataType::LargeListView(_) => {
        let list = array.as_list_view::<i64>();
        Self::list_view(
          list.value_offsets(),
          list.value_sizes(),
          list.values(),
          cap,
          measured,
        )?
      }
      DataType::FixedSizeList(_, size) => {
        let size = usize::try_from(*size).unwrap_or(0);
        let values = Self::fitting(array.as_fixed_size_list().values(), &mut { cap }, measured)?;
        Self::Lists(size, Box::new(values))
      }
      DataType::Struct(_) => {
        let columns = array.as_struct().columns();
        if columns.is_empty() {
          return Some(Self::Each(ROW_BYTES));
        }
        let mut room = cap;
        let columns = columns
          .iter()
          .map(|column| Self::fitting(column, &mut room, measured));
        Self::Struct(columns.collect::<Option<_>>()?)
      }
      DataType::Union(fields, mode) => {
        let union = array.as_union();
        let mut room = cap;
        let children = fields
          .iter()
          .map(|(id, _)| Some((id, Self::fitting(union.child(id), &mut room, measured)?)))
          .collect::<Option<Vec<_>>>()?;
        match mode {
          // A copy keeps every child's value, not only the one the row uses.
          UnionMode::Sparse => Self::rows(len, move |row| {
            children.iter().fold(VALUE_BYTES, |total, (_, sizes)| {
              total.saturating_add(sizes.get(row))
            })
          }),
          UnionMode::Dense => {
            let children: HashMap<i8, Sizes<'a>> = children.into_iter().collect();
            Self::rows(len, move |row| {
              children
                .get(&union.type_id(row))
                .map_or(0, |sizes| sizes.get(union.value_offset(row)))
                .saturating_add(VALUE_BYTES)
            })
          }
        }
      }
      primitive => Self::Each(
        primitive
          .primitive_width()
          .map_or(VALUE_BYTES, to_u64)
          .max(VALUE_BYTES),
      ),
    })
  }

  /// The sizes of a nested array's child, or `None` when all its elements take over `room`, which
  /// they are taken from.
  ///
  /// A parent asks for ranges of its child, and working one out visits every element before it. This
  /// stops at the limit first.
  fn fitting(child: &'a dyn Array, room: &mut u64, measured: &mut Measured) -> Option<Self> {
    let sizes = Self::of(child, *room, measured)?;
    *room -= sizes.total(child.len(), *room)?;
    Some(sizes)
  }

  fn rows(len: usize, size: impl Fn(usize) -> u64 + 'a) -> Self {
    Self::Rows(Rows {
      len,
      size: Box::new(size),
      before: OnceCell::new(),
    })
  }

  /// Strings or binaries, whose bytes `offsets` splits.
  fn offsets<O: OffsetSizeTrait>(offsets: &'a [O]) -> Self {
    Self::Offsets(Box::new(move |row| {
      let end = offsets.get(row).or(offsets.last());
      let bytes = to_u64(end.map_or(0, |end| end.as_usize()));
      bytes.saturating_add(to_u64(row).saturating_mul(ROW_BYTES))
    }))
  }

  /// A view's low 32 bits are its value's length.
  fn views(views: &'a [u128]) -> Self {
    Self::rows(views.len(), move |row| {
      u64::from(views[row] as u32).saturating_add(ROW_BYTES)
    })
  }

  /// A run-end encoded array, by what the rows up to the end of each run take.
  fn runs<R: RunEndIndexType>(
    array: &'a dyn Array,
    cap: u64,
    measured: &mut Measured,
  ) -> Option<Self> {
    let runs = array.as_run::<R>();
    let values = Self::fitting(runs.values(), &mut { cap }, measured)?;
    if let Self::Each(size) = values {
      return Some(Self::Each(size));
    }
    let offset = runs.run_ends().offset();
    let mut ends = Vec::with_capacity(runs.run_ends().values().len());
    let (mut row, mut bytes) = (0, 0_u64);
    for (run, end) in runs.run_ends().values().iter().enumerate() {
      let end = end.as_usize().saturating_sub(offset).min(array.len());
      let size = values.get(run);
      bytes = bytes.saturating_add(size.saturating_mul(to_u64(end.saturating_sub(row))));
      row = end;
      ends.push(Run { end, bytes, size });
    }
    Some(Self::Runs(Runs(ends)))
  }

  /// A list array, whose values `offsets` splits.
  fn list<O: OffsetSizeTrait>(
    offsets: &'a [O],
    values: &'a dyn Array,
    cap: u64,
    measured: &mut Measured,
  ) -> Option<Self> {
    let values = Self::fitting(values, &mut { cap }, measured)?;
    Some(Self::rows(offsets.len().saturating_sub(1), move |row| {
      let (start, end) = (offsets[row].as_usize(), offsets[row + 1].as_usize());
      values.range(start, end).saturating_add(ROW_BYTES)
    }))
  }

  /// A list-view array, whose rows may share values.
  fn list_view<O: OffsetSizeTrait>(
    offsets: &'a [O],
    sizes: &'a [O],
    values: &'a dyn Array,
    cap: u64,
    measured: &mut Measured,
  ) -> Option<Self> {
    let values = Self::fitting(values, &mut { cap }, measured)?;
    Some(Self::rows(offsets.len(), move |row| {
      let start = offsets[row].as_usize();
      let end = start.saturating_add(sizes[row].as_usize());
      values.range(start, end).saturating_add(ROW_BYTES)
    }))
  }

  /// The size of one element.
  fn get(&self, row: usize) -> u64 {
    match self {
      Self::Each(size) => *size,
      Self::Rows(rows) => rows.get(row),
      Self::Struct(columns) => columns
        .iter()
        .fold(0, |total, column| total.saturating_add(column.get(row))),
      _ => self.range(row, row.saturating_add(1)),
    }
  }

  /// The size of the elements from `start` up to `end`.
  fn range(&self, start: usize, end: usize) -> u64 {
    // Empty lists of a wide struct would otherwise visit every field to add nothing.
    if start >= end {
      return 0;
    }
    let count = to_u64(end - start);
    match self {
      Self::Each(size) => size.saturating_mul(count),
      Self::Offsets(before) => before(end).saturating_sub(before(start)),
      Self::Rows(rows) => rows.range(start, end),
      Self::Runs(runs) => runs.before(end).saturating_sub(runs.before(start)),
      Self::Struct(columns) => columns.iter().fold(0, |total, column| {
        total.saturating_add(column.range(start, end))
      }),
      Self::Lists(size, values) => values
        .range(start.saturating_mul(*size), end.saturating_mul(*size))
        .saturating_add(count.saturating_mul(ROW_BYTES)),
    }
  }

  /// The size of all `len` elements, or `None` once that passes `cap`.
  fn total(&self, len: usize, cap: u64) -> Option<u64> {
    let Self::Rows(rows) = self else {
      return Some(self.range(0, len)).filter(|bytes| *bytes <= cap);
    };
    let mut total: u64 = 0;
    for row in 0..rows.len {
      total = total.saturating_add(rows.get(row));
      if total > cap {
        return None;
      }
    }
    Some(total)
  }
}

/// Elements sized one by one, and what those before each take once a range is asked for.
struct Rows<'a> {
  len: usize,
  size: Box<dyn Fn(usize) -> u64 + 'a>,
  before: OnceCell<Vec<u64>>,
}

impl Rows<'_> {
  fn get(&self, row: usize) -> u64 {
    if row < self.len { (self.size)(row) } else { 0 }
  }

  fn range(&self, start: usize, end: usize) -> u64 {
    let sums = self.before.get_or_init(|| {
      let mut sums = Vec::with_capacity(self.len + 1);
      let mut sum: u64 = 0;
      sums.push(0);
      for row in 0..self.len {
        sum = sum.saturating_add((self.size)(row));
        sums.push(sum);
      }
      sums
    });
    sums[end.min(self.len)].saturating_sub(sums[start.min(self.len)])
  }
}

/// One run of equal rows.
struct Run {
  /// The row after its last.
  end: usize,
  /// What every row before `end` takes.
  bytes: u64,
  /// What each of its rows takes.
  size: u64,
}

struct Runs(Vec<Run>);

impl Runs {
  /// What the rows before `row` take.
  fn before(&self, row: usize) -> u64 {
    let run = self.0.partition_point(|run| run.end < row);
    self.0.get(run).or(self.0.last()).map_or(0, |run| {
      let after = to_u64(run.end.saturating_sub(row));
      run.bytes.saturating_sub(run.size.saturating_mul(after))
    })
  }
}

#[cfg(test)]
mod tests {
  use std::sync::Arc;

  use arrow_array::builder::{ListBuilder, StringDictionaryBuilder, StringViewBuilder};
  use arrow_array::types::Int8Type;
  use arrow_array::{
    ArrayRef, BooleanArray, DictionaryArray, FixedSizeListArray, Float64Array, Int8Array,
    Int32Array, Int64Array, ListViewArray, MapArray, NullArray, RecordBatchOptions, RunArray,
    StringArray, StructArray, UnionArray,
  };
  use arrow_schema::{Field, Fields, Schema, UnionFields};

  use super::*;

  const CAP: u64 = 256 * 1024 * 1024;

  fn batch(columns: Vec<ArrayRef>) -> RecordBatch {
    let fields: Vec<Field> = columns
      .iter()
      .enumerate()
      .map(|(i, column)| Field::new(format!("c{i}"), column.data_type().clone(), true))
      .collect();
    RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap()
  }

  fn expanded(column: ArrayRef) -> Option<u64> {
    measure(&batch(vec![column]), CAP)
  }

  fn measure(batch: &RecordBatch, cap: u64) -> Option<u64> {
    expanded_bytes(batch, cap, &mut Measured::default())
  }

  fn long(bytes: usize) -> String {
    "x".repeat(bytes)
  }

  fn nulls(len: usize) -> ArrayRef {
    Arc::new(NullArray::new(len))
  }

  /// `rows` rows that all use one value of `bytes` bytes, in a `Dictionary` column.
  fn repeated(rows: usize, bytes: usize) -> ArrayRef {
    let values: ArrayRef = Arc::new(StringArray::from(vec![long(bytes)]));
    Arc::new(DictionaryArray::<Int8Type>::new(
      Int8Array::from(vec![0; rows]),
      values,
    ))
  }

  #[test]
  fn stored_values_count_their_own_size() {
    assert_eq!(
      expanded(Arc::new(Int64Array::from(vec![1; 100]))),
      Some(800)
    );
    assert_eq!(
      expanded(Arc::new(BooleanArray::from(vec![true; 100]))),
      Some(800)
    );
    let strings = StringArray::from(vec!["abc"; 100]);
    assert_eq!(expanded(Arc::new(strings)), Some(100 * (3 + 16)));
  }

  /// A batch the size of a large message, of ordinary columns and an all-null one.
  #[test]
  fn a_large_ordinary_batch_fits() {
    let rows = 1_000_000;
    let mut names = StringDictionaryBuilder::<arrow_array::types::Int32Type>::new();
    for row in 0..rows {
      names.append_value(format!("sensor-{:04}", row % 5_000));
    }
    let size = measure(
      &batch(vec![
        Arc::new(Int64Array::from_iter_values(0..rows)),
        Arc::new(Float64Array::from_iter_values(
          (0..rows).map(|row| row as f64),
        )),
        Arc::new(names.finish()),
        nulls(rows as usize),
      ]),
      CAP,
    );
    assert_eq!(size, Some(1_000_000 * (8 + 8 + (11 + 16) + 16)));
  }

  #[test]
  fn columns_add_up() {
    let half = nulls(9 * 1024 * 1024);

    assert!(measure(&batch(vec![half.clone()]), CAP).is_some());
    assert!(measure(&batch(vec![half.clone(), half]), CAP).is_none());
  }

  #[test]
  fn rows_that_store_nothing_are_counted() {
    for rows in [1 << 25, 1 << 50, usize::MAX >> 1] {
      assert_eq!(expanded(nulls(rows)), None, "{rows} null rows");
      let options = RecordBatchOptions::new().with_row_count(Some(rows));
      let bare =
        RecordBatch::try_new_with_options(Arc::new(Schema::empty()), vec![], &options).unwrap();
      assert_eq!(measure(&bare, CAP), None, "{rows} rows of no columns");
      let bare = StructArray::new_empty_fields(rows, None);
      assert_eq!(
        expanded(Arc::new(bare)),
        None,
        "{rows} rows of an empty struct"
      );
    }
    assert_eq!(expanded(nulls(1_000)), Some(16_000));
  }

  #[test]
  fn nested_null_columns_are_counted() {
    let rows = 1 << 40;
    let field = Arc::new(Field::new("n", DataType::Null, true));
    let inside = StructArray::new(Fields::from(vec![field.clone()]), vec![nulls(rows)], None);
    assert_eq!(expanded(Arc::new(inside)), None, "in a struct");
    let list = FixedSizeListArray::new(field, 1 << 30, nulls(1 << 30), None);
    assert_eq!(expanded(Arc::new(list)), None, "in a fixed-size list");
    let values: ArrayRef = nulls(rows);
    let dictionary = DictionaryArray::<Int8Type>::new(Int8Array::from(vec![0]), values);
    assert_eq!(
      expanded(Arc::new(dictionary)),
      None,
      "as a dictionary's values"
    );
  }

  #[test]
  fn a_dictionary_counts_each_use_of_a_value() {
    assert_eq!(expanded(repeated(10, 1_000)), Some(10 * 1_016));
    assert_eq!(expanded(repeated(1_000, 1 << 20)), None);
    // An unused long value costs one copy, not one per row.
    let values: ArrayRef = Arc::new(StringArray::from(vec![long(1 << 20), "a".to_string()]));
    let keys = Int8Array::from(vec![Some(1); 1_000]);
    let unused = DictionaryArray::<Int8Type>::new(keys, values.clone());
    assert_eq!(expanded(Arc::new(unused)), Some(1_000 * 17));
    // Nor does a null row cost the value its key happens to hold.
    let null = DictionaryArray::<Int8Type>::new(Int8Array::from(vec![None; 1_000]), values);
    assert_eq!(expanded(Arc::new(null)), Some(1_000 * 16));
    let empty: ArrayRef = Arc::new(StringArray::from(Vec::<&str>::new()));
    let none = DictionaryArray::<Int8Type>::new(Int8Array::from(vec![None; 4]), empty);
    assert_eq!(expanded(Arc::new(none)), Some(64));
  }

  #[test]
  fn views_count_each_use_of_a_value() {
    let shared = |rows: usize, bytes: usize| {
      let mut builder = StringViewBuilder::new();
      let block = builder.append_block(long(bytes).into_bytes().into());
      for _ in 0..rows {
        builder.try_append_view(block, 0, bytes as u32).unwrap();
      }
      Arc::new(builder.finish()) as ArrayRef
    };
    assert_eq!(expanded(shared(10, 1_000)), Some(10 * 1_016));
    assert_eq!(expanded(shared(1_000, 1 << 20)), None);

    // Up to the cap itself, sharing long values is fine.
    let rows = 255;
    let at_most = Some(rows as u64 * ((1 << 20) + 16));
    assert_eq!(expanded(shared(rows, 1 << 20)), at_most, "views");
    assert_eq!(expanded(repeated(rows, 1 << 20)), at_most, "a dictionary");
  }

  #[test]
  fn runs_count_every_row() {
    let run = |ends: Vec<i64>, values: Vec<String>| {
      let values = StringArray::from(values);
      Arc::new(RunArray::<Int64Type>::try_new(&Int64Array::from(ends), &values).unwrap())
        as ArrayRef
    };
    let two = run(vec![3, 10], vec![long(100), long(5)]);
    assert_eq!(expanded(two.clone()), Some(3 * 116 + 7 * 21));
    assert_eq!(expanded(two.slice(2, 4)), Some(116 + 3 * 21));
    assert_eq!(expanded(run(vec![1 << 50], vec![long(1)])), None);
    assert_eq!(expanded(run(vec![1_000], vec![long(1 << 20)])), None);
    let ints = Int32Array::from(vec![7]);
    let fixed = RunArray::<Int64Type>::try_new(&Int64Array::from(vec![1 << 50]), &ints).unwrap();
    assert_eq!(expanded(Arc::new(fixed)), None);
  }

  #[test]
  fn lists_count_the_values_each_row_reaches() {
    let mut builder = ListBuilder::new(arrow_array::builder::Int64Builder::new());
    builder.append_value([Some(1), Some(2)]);
    builder.append_value([Some(3)]);
    let list = builder.finish();
    assert_eq!(expanded(Arc::new(list.clone())), Some(2 * 16 + 3 * 8));
    assert_eq!(expanded(Arc::new(list.slice(1, 1))), Some(16 + 8));

    let shared = |rows: usize, values: usize| {
      Arc::new(ListViewArray::new(
        Arc::new(Field::new("item", DataType::Int64, true)),
        vec![0; rows].into(),
        vec![values as i32; rows].into(),
        Arc::new(Int64Array::from(vec![1; values])),
        None,
      )) as ArrayRef
    };
    assert_eq!(expanded(shared(10, 100)), Some(10 * (16 + 800)));
    assert_eq!(expanded(shared(10_000, 10_000)), None);

    // A list of one repeated value costs that value once per element.
    let field = Arc::new(Field::new("item", repeated(1, 1).data_type().clone(), true));
    let list = FixedSizeListArray::new(field, 2, repeated(1_000, 1 << 20), None);
    assert_eq!(expanded(Arc::new(list)), None);
  }

  #[test]
  fn maps_and_unions_count_their_values() {
    let map = MapArray::new_from_strings(
      ["a", "b", "c"].into_iter(),
      &Int64Array::from(vec![1, 2, 3]),
      &[0, 1, 3],
    )
    .unwrap();
    assert_eq!(expanded(Arc::new(map)), Some(2 * 16 + 3 * (17 + 8)));

    let fields = UnionFields::from_fields([Field::new("s", DataType::Utf8, false)]);
    let shared = UnionArray::try_new(
      fields.clone(),
      vec![0_i8; 1_000].into(),
      Some(vec![0_i32; 1_000].into()),
      vec![Arc::new(StringArray::from(vec![long(1 << 20)]))],
    )
    .unwrap();
    assert_eq!(
      expanded(Arc::new(shared)),
      None,
      "a dense union reusing one value"
    );
    let sparse = UnionArray::try_new(
      fields,
      vec![0_i8; 2].into(),
      None,
      vec![Arc::new(StringArray::from(vec!["ab", "c"]))],
    )
    .unwrap();
    assert_eq!(expanded(Arc::new(sparse)), Some(2 * (8 + 16) + 3));
  }

  #[test]
  fn a_sparse_union_counts_every_child() {
    let rows = 200;
    let child = || repeated(rows, 1 << 20);
    let fields = |n: usize| {
      let field = |i| Field::new(format!("f{i}"), child().data_type().clone(), true);
      UnionFields::try_new((0..n as i8).collect::<Vec<_>>(), (0..n).map(field)).unwrap()
    };
    let union = |n: usize| {
      let children = (0..n).map(|_| child()).collect();
      UnionArray::try_new(fields(n), vec![0_i8; rows].into(), None, children).unwrap()
    };
    assert!(expanded(Arc::new(union(1))).is_some());
    assert_eq!(expanded(Arc::new(union(2))), None);
  }

  /// Narrow values count at the width they are cast to, not the bits they are sent in.
  #[test]
  fn narrow_values_count_at_eight_bytes() {
    assert_eq!(expanded(Arc::new(Int8Array::from(vec![1; 100]))), Some(800));
    let bits = 33 * 1024 * 1024;
    assert_eq!(
      expanded(Arc::new(BooleanArray::from(vec![false; bits]))),
      None
    );
  }

  /// With no limit set, sizes are still worked out without visiting rows nothing stores.
  #[test]
  fn an_unlimited_cap_neither_allocates_nor_hangs() {
    let rows = 1 << 50;
    let ends = Int64Array::from(vec![rows as i64]);
    let run = RunArray::<Int64Type>::try_new(&ends, &StringArray::from(vec!["abc"])).unwrap();
    let run_field = Arc::new(Field::new("r", run.data_type().clone(), true));
    let columns: Vec<(&str, ArrayRef)> = vec![
      ("null", nulls(rows)),
      ("run", Arc::new(run.clone())),
      (
        "struct",
        Arc::new(StructArray::new(
          vec![run_field.clone()].into(),
          vec![Arc::new(run.clone())],
          None,
        )),
      ),
    ];
    for (name, column) in columns {
      let size = measure(&batch(vec![column]), u64::MAX);
      assert!(
        size.is_some_and(|size| size >= rows as u64 * 16),
        "{name}: {size:?}"
      );
    }
    let columns: Vec<_> = [nulls(rows), Arc::new(run)].into();
    for column in &columns {
      let sizes = Sizes::of(column, u64::MAX, &mut Measured::default()).unwrap();
      let lists = Sizes::Lists(1, Box::new(sizes));
      assert!(
        lists
          .total(rows, u64::MAX)
          .is_some_and(|size| size >= rows as u64 * 32)
      );
      assert_eq!(lists.total(rows, CAP), None);
    }
  }

  /// Batches decoded from a stream that share a dictionary have it measured once, and each row still
  /// counts.
  #[tokio::test]
  async fn a_shared_dictionary_is_measured_once() {
    use arrow_array::StringViewArray;
    use arrow_flight::decode::FlightRecordBatchStream;
    use arrow_flight::encode::{DictionaryHandling, FlightDataEncoderBuilder};
    use futures::{TryStreamExt, stream};

    let values: ArrayRef = Arc::new(StringViewArray::from(vec![long(1_000)]));
    let column = DictionaryArray::<Int8Type>::new(Int8Array::from(vec![0; 10]), values);
    let mut messages: Vec<_> = FlightDataEncoderBuilder::new()
      .with_dictionary_handling(DictionaryHandling::Resend)
      .build(stream::iter([Ok(batch(vec![Arc::new(column)]))]))
      .try_collect()
      .await
      .unwrap();
    // The schema, the dictionary, then its rows three times.
    assert_eq!(messages.len(), 3);
    messages.extend([messages[2].clone(), messages[2].clone()]);
    let batches: Vec<RecordBatch> =
      FlightRecordBatchStream::new_from_flight_data(stream::iter(messages.into_iter().map(Ok)))
        .try_collect()
        .await
        .unwrap();
    assert_eq!(batches.len(), 3);
    let mut measured = Measured::default();
    for batch in &batches {
      assert_eq!(expanded_bytes(batch, CAP, &mut measured), Some(10_160));
    }
    assert_eq!(measured.dictionaries.len(), 1);

    // One of nested values costs its own size each time.
    let field = Arc::new(Field::new("s", DataType::Utf8, true));
    let texts: ArrayRef = Arc::new(StringArray::from(vec![long(84); 1_000]));
    let values: ArrayRef = Arc::new(StructArray::new(vec![field].into(), vec![texts], None));
    let nested = DictionaryArray::<Int8Type>::new(Int8Array::from(vec![0]), values);
    let batch = self::batch(vec![Arc::new(nested)]);
    for _ in 0..3 {
      assert_eq!(
        expanded_bytes(&batch, CAP, &mut measured),
        Some(100 + 100_000)
      );
    }
  }

  /// A dictionary over the cap is refused whether or not a row uses it, since a cast writes it out.
  #[test]
  fn an_unused_dictionary_must_fit() {
    let mut builder = StringViewBuilder::new();
    let block = builder.append_block(long(1 << 20).into_bytes().into());
    for _ in 0..1_000 {
      builder.try_append_view(block, 0, 1 << 20).unwrap();
    }
    let values: ArrayRef = Arc::new(builder.finish());
    let unused = DictionaryArray::<Int8Type>::new(Int8Array::from(vec![None; 2]), values);
    assert_eq!(expanded(Arc::new(unused)), None);
  }

  /// A null still takes the fixed-size parts of its type once written out.
  #[test]
  fn a_null_counts_its_types_fixed_size() {
    let null = |values: ArrayRef| {
      let keys = Int8Array::from(vec![None]);
      expanded(Arc::new(DictionaryArray::<Int8Type>::new(keys, values)))
    };
    let item = |data_type| Arc::new(Field::new("item", data_type, true));
    let list = |size, values: ArrayRef| {
      let field = item(values.data_type().clone());
      Arc::new(FixedSizeListArray::new(field, size, values, None)) as ArrayRef
    };
    let ints = |len: usize| Arc::new(Int64Array::from(vec![1; len])) as ArrayRef;

    assert_eq!(null(list(100, ints(0))), Some(16 + 800));
    assert_eq!(null(list(i32::MAX, ints(0))), None);
    assert_eq!(null(list(1 << 20, list(1 << 20, ints(0)))), None);
    let fields: Fields = vec![item(DataType::Int64); 50].into();
    let columns = vec![ints(0); 50];
    let wide: ArrayRef = Arc::new(StructArray::new(fields, columns, None));
    assert_eq!(null(wide.clone()), Some(50 * 8));
    assert_eq!(null(list(1 << 20, wide)), None);
  }

  /// Empty lists of a wide struct cost no visit to each field.
  #[test]
  fn empty_lists_of_a_wide_struct_are_quick() {
    let (rows, width) = (1_000_000, 10_000);
    let field = Arc::new(Field::new("n", DataType::Int64, true));
    let fields: Fields = std::iter::repeat_n(field, width).collect();
    let columns = vec![Arc::new(Int64Array::from(vec![1])) as ArrayRef; width];
    let wide = StructArray::new(fields, columns, None);
    let list = arrow_array::ListArray::new(
      Arc::new(Field::new("item", wide.data_type().clone(), true)),
      datafusion::arrow::buffer::OffsetBuffer::new_zeroed(rows),
      Arc::new(wide),
      None,
    );
    let start = std::time::Instant::now();
    assert_eq!(expanded(Arc::new(list)), Some(rows as u64 * 16));
    // Visiting every field takes minutes in a debug build.
    assert!(start.elapsed().as_secs() < 20, "{:?}", start.elapsed());
  }

  /// A dense union's row costs the child it uses, whichever of many that is.
  #[test]
  fn a_dense_union_counts_the_child_each_row_uses() {
    let field = |i: i8| Field::new(format!("f{i}"), DataType::Utf8, false);
    let ids = [3_i8, 7, 100];
    let fields = UnionFields::try_new(ids, ids.map(field)).unwrap();
    let texts = |bytes| Arc::new(StringArray::from(vec![long(bytes)])) as ArrayRef;
    let union = UnionArray::try_new(
      fields,
      vec![100_i8, 3, 7].into(),
      Some(vec![0_i32; 3].into()),
      vec![texts(1), texts(20), texts(300)],
    )
    .unwrap();
    assert_eq!(expanded(Arc::new(union)), Some(3 * (8 + 16) + 321));
  }

  /// Rows that each use a wide struct are refused at the limit, not once every row is sized,
  /// whatever the column is nested in.
  #[test]
  fn nested_uses_of_a_wide_struct_stop_at_the_limit() {
    let (rows, width) = (1_000_000, 10_000);
    let int = Arc::new(Field::new("n", DataType::Int64, true));
    let fields: Fields = std::iter::repeat_n(int, width).collect();
    let one: ArrayRef = Arc::new(Int64Array::from(vec![1]));
    let wide: ArrayRef = Arc::new(StructArray::new(fields, vec![one; width], None));
    let keys = Int8Array::from(vec![0; rows]);
    let shared: ArrayRef = Arc::new(DictionaryArray::<Int8Type>::new(keys, wide));
    let field = Arc::new(Field::new("s", shared.data_type().clone(), true));

    let inside = StructArray::new(vec![field.clone()].into(), vec![shared.clone()], None);
    let list = FixedSizeListArray::new(field.clone(), 1, shared.clone(), None);
    let ends = Int64Array::from_iter_values(1..=rows as i64);
    let runs = RunArray::<Int64Type>::try_new(&ends, shared.as_ref()).unwrap();
    let fields = UnionFields::try_new([0], [field.as_ref().clone()]).unwrap();
    let union = UnionArray::try_new(fields, vec![0_i8; rows].into(), None, vec![shared]).unwrap();
    let columns: [(&str, ArrayRef); 4] = [
      ("a struct", Arc::new(inside)),
      ("a fixed-size list", Arc::new(list)),
      ("runs", Arc::new(runs)),
      ("a union", Arc::new(union)),
    ];
    for (name, column) in columns {
      let start = std::time::Instant::now();
      assert_eq!(expanded(column), None, "{name}");
      // Sizing every row takes minutes in a debug build.
      assert!(
        start.elapsed().as_secs() < 20,
        "{name}: {:?}",
        start.elapsed()
      );
    }
  }
}
