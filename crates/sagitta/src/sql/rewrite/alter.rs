//! ALTER TABLE, applied to the table's rows and written back in one store call.

use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch, new_null_array};
use arrow_schema::{DataType, Field, Schema, SchemaRef, TimeUnit};
use datafusion::sql::sqlparser::ast::{
  AlterTable, AlterTableOperation, ColumnDef, ColumnOption, DataType as SqlDataType,
};
use futures::TryStreamExt;
use tracing::info;

use crate::DataPath;
use crate::Store;
use crate::sql::{
  SqlEngine, SqlError, SqlResult, normalize_ident, object_name_path, store_error, table_error,
};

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
  let name = data_type.to_string().to_uppercase();
  let arrow = match name.as_str() {
    "INT" | "INTEGER" | "INT32" => DataType::Int32,
    "BIGINT" | "INT64" => DataType::Int64,
    "SMALLINT" | "INT16" => DataType::Int16,
    "TINYINT" | "INT8" => DataType::Int8,
    "FLOAT" | "FLOAT32" | "REAL" => DataType::Float32,
    "DOUBLE" | "FLOAT64" => DataType::Float64,
    "BOOLEAN" | "BOOL" => DataType::Boolean,
    "VARCHAR" | "TEXT" | "STRING" | "UTF8" => DataType::Utf8,
    "BINARY" | "BYTEA" | "BLOB" => DataType::Binary,
    "DATE" | "DATE32" => DataType::Date32,
    "TIMESTAMP" => DataType::Timestamp(TimeUnit::Microsecond, None),
    _ if name.starts_with("VARCHAR") || name.starts_with("CHAR") => DataType::Utf8,
    _ => {
      return Err(SqlError::SyntaxError(format!(
        "unknown data type: {data_type}"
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
  if position(layout, &name).is_some() {
    if if_not_exists {
      return Ok(());
    }
    return Err(SqlError::InvalidCommand(format!(
      "column '{name}' already exists"
    )));
  }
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
  if !nullable && has_rows {
    return Err(SqlError::InvalidCommand(format!(
      "cannot add NOT NULL column '{name}' to a table with rows"
    )));
  }
  let field = Field::new(name, arrow_type(&column.data_type)?, nullable);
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
