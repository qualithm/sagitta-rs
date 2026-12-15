//! ALTER TABLE, applied to the table's rows and written back in one store call.

use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch, new_null_array};
use arrow_schema::{DataType, Field, Schema, SchemaRef, TimeUnit};
use datafusion::sql::sqlparser::ast::{
  AlterTable, AlterTableOperation, ColumnDef, ColumnOption, DataType as SqlDataType, TimezoneInfo,
};
use futures::TryStreamExt;
use tracing::info;

use crate::DataPath;
use crate::Store;
use crate::sql::{
  SqlEngine, SqlError, SqlResult, normalize_ident, object_name_path, store_error, table_error,
};
use crate::store::lock_table;

/// Where a column of the altered table takes its values from.
enum Source {
  /// The column at this index of the current table.
  Column(usize),
  /// NULLs: a column the statement adds.
  Null,
}

/// The altered table's fields, each with where its values come from.
type Layout = Vec<(Field, Source)>;

/// The Arrow type a column definition's SQL type names.
fn arrow_type(data_type: &SqlDataType) -> SqlResult<DataType> {
  let arrow = match data_type {
    SqlDataType::Int(_) | SqlDataType::Integer(_) | SqlDataType::Int4(_) | SqlDataType::Int32 => {
      DataType::Int32
    }
    SqlDataType::BigInt(_) | SqlDataType::Int8(_) | SqlDataType::Int64 => DataType::Int64,
    SqlDataType::SmallInt(_) | SqlDataType::Int2(_) | SqlDataType::Int16 => DataType::Int16,
    SqlDataType::TinyInt(_) => DataType::Int8,
    SqlDataType::Float(_) | SqlDataType::Float4 | SqlDataType::Float32 | SqlDataType::Real => {
      DataType::Float32
    }
    SqlDataType::Double(_)
    | SqlDataType::DoublePrecision
    | SqlDataType::Float8
    | SqlDataType::Float64 => DataType::Float64,
    SqlDataType::Boolean | SqlDataType::Bool => DataType::Boolean,
    SqlDataType::Varchar(_)
    | SqlDataType::CharVarying(_)
    | SqlDataType::CharacterVarying(_)
    | SqlDataType::Char(_)
    | SqlDataType::Character(_)
    | SqlDataType::Text
    | SqlDataType::String(_) => DataType::Utf8,
    SqlDataType::Binary(_) | SqlDataType::Bytea | SqlDataType::Blob(_) => DataType::Binary,
    SqlDataType::Date | SqlDataType::Date32 => DataType::Date32,
    SqlDataType::Timestamp(_, TimezoneInfo::None | TimezoneInfo::WithoutTimeZone) => {
      DataType::Timestamp(TimeUnit::Microsecond, None)
    }
    SqlDataType::Custom(name, modifiers)
      if modifiers.is_empty() && name.to_string().eq_ignore_ascii_case("utf8") =>
    {
      DataType::Utf8
    }
    _ => {
      return Err(SqlError::SyntaxError(format!(
        "unsupported column type: {data_type}"
      )));
    }
  };
  Ok(arrow)
}

/// The index of the layout field named `name`.
fn position(layout: &[(Field, Source)], name: &str) -> Option<usize> {
  layout.iter().position(|(field, _)| field.name() == name)
}

/// Add `column` to `layout`, filled with NULLs.
fn add_column(
  layout: &mut Layout,
  column: &ColumnDef,
  if_not_exists: bool,
  has_rows: bool,
) -> SqlResult<()> {
  let name = normalize_ident(&column.name);
  let data_type = arrow_type(&column.data_type)?;
  let mut nullable = true;
  for option in &column.options {
    match option.option {
      ColumnOption::Null => nullable = true,
      ColumnOption::NotNull => nullable = false,
      ref other => {
        return Err(SqlError::UnsupportedCommand(format!(
          "column option {other} in ALTER TABLE ADD COLUMN"
        )));
      }
    }
  }
  if position(layout, &name).is_some() {
    if if_not_exists {
      return Ok(());
    }
    return Err(SqlError::InvalidCommand(format!(
      "column '{name}' already exists"
    )));
  }
  if !nullable && has_rows {
    return Err(SqlError::InvalidCommand(format!(
      "cannot add NOT NULL column '{name}' to a table with rows"
    )));
  }
  let field = Field::new(name, data_type, nullable);
  layout.push((field, Source::Null));
  Ok(())
}

/// Apply one ALTER TABLE operation to `layout`.
fn apply(layout: &mut Layout, operation: AlterTableOperation, has_rows: bool) -> SqlResult<()> {
  match operation {
    AlterTableOperation::AddColumn {
      if_not_exists,
      column_def,
      column_position: None,
      ..
    } => add_column(layout, &column_def, if_not_exists, has_rows),
    AlterTableOperation::DropColumn {
      column_names,
      if_exists,
      ..
    } => {
      for ident in &column_names {
        let name = normalize_ident(ident);
        match position(layout, &name) {
          Some(index) => {
            layout.remove(index);
          }
          None if if_exists => {}
          None => {
            return Err(SqlError::InvalidCommand(format!(
              "column '{name}' not found"
            )));
          }
        }
      }
      if layout.is_empty() {
        return Err(SqlError::InvalidCommand(
          "cannot drop the last column".to_string(),
        ));
      }
      Ok(())
    }
    AlterTableOperation::RenameColumn {
      old_column_name,
      new_column_name,
    } => {
      let old = normalize_ident(&old_column_name);
      let new = normalize_ident(&new_column_name);
      let index = position(layout, &old)
        .ok_or_else(|| SqlError::InvalidCommand(format!("column '{old}' not found")))?;
      if position(layout, &new).is_some() {
        return Err(SqlError::InvalidCommand(format!(
          "column '{new}' already exists"
        )));
      }
      let field = layout[index].0.clone().with_name(new);
      layout[index].0 = field;
      Ok(())
    }
    _ => Err(SqlError::UnsupportedCommand(
      "ALTER TABLE supports only ADD, DROP and RENAME COLUMN".to_string(),
    )),
  }
}

/// `batches` rebuilt in `layout`'s columns.
fn rebuild(
  schema: &SchemaRef,
  layout: &[(Field, Source)],
  batches: &[RecordBatch],
) -> SqlResult<Vec<RecordBatch>> {
  batches
    .iter()
    .map(|batch| {
      let columns: Vec<ArrayRef> = layout
        .iter()
        .map(|(field, source)| match source {
          Source::Column(index) => batch.column(*index).clone(),
          Source::Null => new_null_array(field.data_type(), batch.num_rows()),
        })
        .collect();
      Ok(RecordBatch::try_new(schema.clone(), columns)?)
    })
    .collect()
}

impl SqlEngine {
  /// Execute an ALTER TABLE statement: ADD, DROP and RENAME COLUMN, applied
  /// in order.
  ///
  /// The altered table is written with one `put`, which overwrites, so a
  /// failed write leaves the table as it was.
  pub(in crate::sql) async fn execute_alter_table(
    &self,
    store: &Arc<dyn Store>,
    alter: AlterTable,
  ) -> SqlResult<(DataPath, i64)> {
    if alter.if_exists
      || alter.location.is_some()
      || alter.on_cluster.is_some()
      || alter.table_type.is_some()
    {
      return Err(SqlError::UnsupportedCommand(
        "ALTER TABLE takes no IF EXISTS, ON CLUSTER, SET LOCATION or table type".to_string(),
      ));
    }
    let path = object_name_path(&alter.name)?;
    let _write = lock_table(&path).await;

    let current_schema = store
      .get_schema(&path)
      .await
      .map_err(|e| table_error(e, path.to_string()))?;
    let current_batches: Vec<RecordBatch> = store
      .get_batches(&path)
      .await
      .map_err(store_error)?
      .try_collect()
      .await
      .map_err(|e| SqlError::Internal(e.to_string()))?;
    let has_rows = current_batches.iter().any(|b| b.num_rows() > 0);

    let mut layout: Layout = current_schema
      .fields()
      .iter()
      .enumerate()
      .map(|(index, field)| (field.as_ref().clone(), Source::Column(index)))
      .collect();
    for operation in alter.operations {
      apply(&mut layout, operation, has_rows)?;
    }

    let new_schema = Arc::new(Schema::new_with_metadata(
      layout
        .iter()
        .map(|(field, _)| field.clone())
        .collect::<Vec<_>>(),
      current_schema.metadata().clone(),
    ));
    let new_batches = rebuild(&new_schema, &layout, &current_batches)?;

    store
      .put(path.clone(), new_schema, new_batches)
      .await
      .map_err(store_error)?;

    self.register_table_in_catalog(&path).await;

    info!(path = %path, "alter_table_executed");

    Ok((path, 0))
  }
}
