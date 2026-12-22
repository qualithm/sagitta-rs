//! Flight SQL metadata command handling.
//!
//! Implements metadata retrieval commands per the Arrow Flight SQL specification.

use std::sync::{Arc, LazyLock};

use crate::Store;
use arrow_array::{ArrayRef, Int32Array, RecordBatch, StringArray, UInt8Array};
use arrow_flight::sql::metadata::{
  SqlInfoData, SqlInfoDataBuilder, XdbcTypeInfo, XdbcTypeInfoData, XdbcTypeInfoDataBuilder,
};
use arrow_flight::sql::{
  Command, CommandGetDbSchemas, CommandGetTables, Nullable, Searchable, SqlInfo, SqlNullOrdering,
  SqlSupportedCaseSensitivity, XdbcDataType,
};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use datafusion::sql::sqlparser::keywords::ALL_KEYWORDS;
use tracing::{debug, info};

use crate::catalog::StoreCatalog;
use crate::sql::{SqlError, SqlResult};

/// Default catalog name for Sagitta.
pub const DEFAULT_CATALOG: &str = "default";

/// Default schema name for Sagitta.
pub const DEFAULT_SCHEMA: &str = "public";

/// Types of metadata queries.
#[derive(Debug, Clone)]
pub enum MetadataQuery {
  /// Get list of catalogs.
  GetCatalogs,
  /// Get list of database schemas.
  GetDbSchemas {
    /// Filter by catalog (None = all catalogs).
    catalog: Option<String>,
    /// Filter pattern for schema names (SQL LIKE syntax).
    schema_filter_pattern: Option<String>,
  },
  /// Get list of tables.
  GetTables {
    /// Filter by catalog (None = all catalogs).
    catalog: Option<String>,
    /// Filter pattern for schema names.
    db_schema_filter_pattern: Option<String>,
    /// Filter pattern for table names.
    table_name_filter_pattern: Option<String>,
    /// Filter by table types (empty = all types).
    table_types: Vec<String>,
    /// Include table schema in results.
    include_schema: bool,
  },
  /// Get list of table types.
  GetTableTypes,
  /// Get primary keys for a table.
  GetPrimaryKeys {
    /// Catalog name.
    catalog: Option<String>,
    /// Schema name.
    db_schema: Option<String>,
    /// Table name.
    table: String,
  },
  /// Get exported keys (foreign keys referencing a table).
  GetExportedKeys {
    /// Catalog name.
    catalog: Option<String>,
    /// Schema name.
    db_schema: Option<String>,
    /// Table name.
    table: String,
  },
  /// Get imported keys (foreign keys from a table).
  GetImportedKeys {
    /// Catalog name.
    catalog: Option<String>,
    /// Schema name.
    db_schema: Option<String>,
    /// Table name.
    table: String,
  },
  /// Get cross-reference between two tables.
  GetCrossReference {
    /// Primary key catalog name.
    pk_catalog: Option<String>,
    /// Primary key schema name.
    pk_db_schema: Option<String>,
    /// Primary key table name.
    pk_table: String,
    /// Foreign key catalog name.
    fk_catalog: Option<String>,
    /// Foreign key schema name.
    fk_db_schema: Option<String>,
    /// Foreign key table name.
    fk_table: String,
  },
  /// Get SQL info metadata.
  GetSqlInfo {
    /// List of info codes to return (empty = all).
    info: Vec<u32>,
  },
  /// Get XDBC type info.
  GetXdbcTypeInfo {
    /// Filter by data type (None = all types).
    data_type: Option<i32>,
  },
}

impl MetadataQuery {
  /// The metadata query a Flight SQL `command` asks for, or `None` when it is
  /// not a metadata command.
  pub fn from_command(command: &Command) -> Option<Self> {
    Some(match command {
      Command::CommandGetCatalogs(_) => MetadataQuery::GetCatalogs,
      Command::CommandGetDbSchemas(cmd) => MetadataQuery::GetDbSchemas {
        catalog: cmd.catalog.clone(),
        schema_filter_pattern: cmd.db_schema_filter_pattern.clone(),
      },
      Command::CommandGetTables(cmd) => MetadataQuery::GetTables {
        catalog: cmd.catalog.clone(),
        db_schema_filter_pattern: cmd.db_schema_filter_pattern.clone(),
        table_name_filter_pattern: cmd.table_name_filter_pattern.clone(),
        table_types: cmd.table_types.clone(),
        include_schema: cmd.include_schema,
      },
      Command::CommandGetTableTypes(_) => MetadataQuery::GetTableTypes,
      Command::CommandGetPrimaryKeys(cmd) => MetadataQuery::GetPrimaryKeys {
        catalog: cmd.catalog.clone(),
        db_schema: cmd.db_schema.clone(),
        table: cmd.table.clone(),
      },
      Command::CommandGetExportedKeys(cmd) => MetadataQuery::GetExportedKeys {
        catalog: cmd.catalog.clone(),
        db_schema: cmd.db_schema.clone(),
        table: cmd.table.clone(),
      },
      Command::CommandGetImportedKeys(cmd) => MetadataQuery::GetImportedKeys {
        catalog: cmd.catalog.clone(),
        db_schema: cmd.db_schema.clone(),
        table: cmd.table.clone(),
      },
      Command::CommandGetCrossReference(cmd) => MetadataQuery::GetCrossReference {
        pk_catalog: cmd.pk_catalog.clone(),
        pk_db_schema: cmd.pk_db_schema.clone(),
        pk_table: cmd.pk_table.clone(),
        fk_catalog: cmd.fk_catalog.clone(),
        fk_db_schema: cmd.fk_db_schema.clone(),
        fk_table: cmd.fk_table.clone(),
      },
      Command::CommandGetSqlInfo(cmd) => MetadataQuery::GetSqlInfo {
        info: cmd.info.clone(),
      },
      Command::CommandGetXdbcTypeInfo(cmd) => MetadataQuery::GetXdbcTypeInfo {
        data_type: cmd.data_type,
      },
      _ => return None,
    })
  }
}

/// The arrow-flight version sagitta is built against, which GetSqlInfo advertises. A test checks
/// it against `Cargo.lock`.
const ARROW_VERSION: &str = "60.2.0";

/// Static SQL info data for the server.
static SQL_INFO_DATA: LazyLock<SqlInfoData> = LazyLock::new(|| edited_sql_info(|_| {}));

/// What GetSqlInfo reports once `edit` has replaced any of the defaults.
pub(crate) fn edited_sql_info(edit: impl FnOnce(&mut SqlInfoDataBuilder)) -> SqlInfoData {
  let mut info = default_sql_info();
  edit(&mut info);
  info.build().expect("valid sql info data")
}

/// What GetSqlInfo reports unless an embedder says otherwise.
fn default_sql_info() -> SqlInfoDataBuilder {
  let mut builder = SqlInfoDataBuilder::new();

  // Server identification
  builder.append(SqlInfo::FlightSqlServerName, "Sagitta");
  builder.append(SqlInfo::FlightSqlServerVersion, env!("CARGO_PKG_VERSION"));
  builder.append(SqlInfo::FlightSqlServerArrowVersion, ARROW_VERSION);

  // Server capabilities
  builder.append(SqlInfo::FlightSqlServerReadOnly, false);
  builder.append(SqlInfo::FlightSqlServerSql, true);
  // Every statement commits on its own; transactions and savepoints are refused.
  builder.append(SqlInfo::FlightSqlServerTransaction, 0i32);
  builder.append(SqlInfo::FlightSqlServerCancel, false);

  // SQL features
  builder.append(SqlInfo::SqlIdentifierQuoteChar, "\"");
  builder.append(SqlInfo::SqlTransactionsSupported, false);
  // DataFusion folds unquoted names to lowercase. A quoted name keeps its case and matches only
  // that spelling, which no case-sensitivity value describes.
  builder.append(
    SqlInfo::SqlIdentifierCase,
    SqlSupportedCaseSensitivity::SqlCaseSensitivityLowercase as i32,
  );
  builder.append(
    SqlInfo::SqlQuotedIdentifierCase,
    SqlSupportedCaseSensitivity::SqlCaseSensitivityUnknown as i32,
  );
  // CREATE and DROP SCHEMA and TABLE are supported; catalogs are fixed.
  builder.append(SqlInfo::SqlDdlCatalog, false);
  builder.append(SqlInfo::SqlDdlSchema, true);
  builder.append(SqlInfo::SqlDdlTable, true);
  // An ascending sort puts nulls last, as the largest values.
  builder.append(
    SqlInfo::SqlNullOrdering,
    SqlNullOrdering::SqlNullsSortedHigh as i32,
  );
  builder.append(SqlInfo::SqlKeywords, ALL_KEYWORDS);
  builder.append(SqlInfo::SqlSupportsColumnAliasing, true);
  // Zero: names have no length limit.
  builder.append(SqlInfo::SqlMaxColumnNameLength, 0i64);
  builder.append(SqlInfo::SqlMaxTableNameLength, 0i64);

  builder
}

/// A type info row every SQL type shares the shape of: nullable, searchable and not a money type.
fn xdbc_type(type_name: &str, data_type: XdbcDataType) -> XdbcTypeInfo {
  XdbcTypeInfo {
    type_name: type_name.into(),
    sql_data_type: data_type,
    data_type,
    nullable: Nullable::NullabilityNullable,
    searchable: Searchable::Full,
    ..Default::default()
  }
}

/// A binary number of `bits`.
fn xdbc_number(
  type_name: &str,
  data_type: XdbcDataType,
  bits: i32,
  unsigned: bool,
) -> XdbcTypeInfo {
  XdbcTypeInfo {
    column_size: Some(bits),
    unsigned_attribute: Some(unsigned),
    auto_increment: Some(false),
    num_prec_radix: Some(2),
    ..xdbc_type(type_name, data_type)
  }
}

/// A type whose literals sit between `prefix` and a closing quote.
fn xdbc_quoted(type_name: &str, data_type: XdbcDataType, prefix: &str) -> XdbcTypeInfo {
  XdbcTypeInfo {
    literal_prefix: Some(prefix.into()),
    literal_suffix: Some("'".into()),
    ..xdbc_type(type_name, data_type)
  }
}

/// Static XDBC type info data for the server. Each `type_name` is one `CREATE TABLE` takes, and
/// makes a column of the row's `data_type`.
static XDBC_TYPE_INFO_DATA: LazyLock<XdbcTypeInfoData> = LazyLock::new(|| {
  let mut builder = XdbcTypeInfoDataBuilder::new();
  for (name, data_type, bits) in [
    ("TINYINT", XdbcDataType::XdbcTinyint, 8),
    ("SMALLINT", XdbcDataType::XdbcSmallint, 16),
    ("INTEGER", XdbcDataType::XdbcInteger, 32),
    ("BIGINT", XdbcDataType::XdbcBigint, 64),
  ] {
    let unsigned = format!("{name} UNSIGNED");
    builder.append(xdbc_number(name, data_type, bits, false));
    builder.append(xdbc_number(&unsigned, data_type, bits, true));
  }
  builder.append(xdbc_number("REAL", XdbcDataType::XdbcReal, 32, false));
  builder.append(xdbc_number("DOUBLE", XdbcDataType::XdbcDouble, 64, false));
  builder.append(XdbcTypeInfo {
    column_size: Some(76),
    create_params: Some(vec!["precision".into(), "scale".into()]),
    unsigned_attribute: Some(false),
    auto_increment: Some(false),
    minimum_scale: Some(0),
    maximum_scale: Some(76),
    num_prec_radix: Some(10),
    ..xdbc_type("DECIMAL", XdbcDataType::XdbcDecimal)
  });
  builder.append(XdbcTypeInfo {
    column_size: Some(1),
    ..xdbc_type("BOOLEAN", XdbcDataType::XdbcBit)
  });
  builder.append(XdbcTypeInfo {
    case_sensitive: true,
    ..xdbc_quoted("VARCHAR", XdbcDataType::XdbcVarchar, "'")
  });
  builder.append(xdbc_quoted("BYTEA", XdbcDataType::XdbcVarbinary, "X'"));
  for (name, data_type) in [
    ("DATE", XdbcDataType::XdbcDate),
    ("TIME", XdbcDataType::XdbcTime),
    ("TIMESTAMP", XdbcDataType::XdbcTimestamp),
    ("INTERVAL", XdbcDataType::XdbcInterval),
  ] {
    builder.append(xdbc_quoted(name, data_type, "'"));
  }
  builder.build().expect("valid xdbc type info data")
});

/// The table type of a stored dataset.
const TABLE_TYPE: &str = "TABLE";

/// The table type of a view.
const VIEW_TYPE: &str = "VIEW";

/// Handles Flight SQL metadata commands (catalogs, schemas, tables, SQL info).
pub struct MetadataEngine {
  store: Arc<dyn Store>,
  /// The SQL catalog whose views this engine lists, if any.
  views: Option<Arc<StoreCatalog>>,
  catalog_name: String,
  default_schema: String,
  /// What GetSqlInfo and GetXdbcTypeInfo report instead of the defaults.
  sql_info: Option<Arc<SqlInfoData>>,
  xdbc_type_info: Option<Arc<XdbcTypeInfoData>>,
}

impl MetadataEngine {
  /// Create a new metadata engine.
  pub fn new(store: Arc<dyn Store>, catalog_name: &str, default_schema: &str) -> Self {
    Self {
      store,
      views: None,
      catalog_name: catalog_name.to_string(),
      default_schema: default_schema.to_string(),
      sql_info: None,
      xdbc_type_info: None,
    }
  }

  /// Report these from GetSqlInfo and GetXdbcTypeInfo; `None` keeps the defaults.
  #[must_use]
  pub(crate) fn with_info(
    mut self,
    sql_info: Option<SqlInfoData>,
    xdbc_type_info: Option<XdbcTypeInfoData>,
  ) -> Self {
    self.sql_info = sql_info.map(Arc::new);
    self.xdbc_type_info = xdbc_type_info.map(Arc::new);
    self
  }

  /// List the views registered in `catalog` beside the store's tables.
  #[must_use]
  pub(crate) fn with_views(mut self, catalog: Arc<StoreCatalog>) -> Self {
    self.views = Some(catalog);
    self
  }

  /// This engine reading through `store`, such as the store a caller's
  /// [`Store::for_caller`] returns. A view reads through the engine's own store,
  /// so it is listed only for a caller who uses that one.
  pub fn with_store(&self, store: Arc<dyn Store>) -> Self {
    Self {
      views: self
        .views
        .clone()
        .filter(|_| std::ptr::addr_eq(Arc::as_ptr(&store), Arc::as_ptr(&self.store))),
      store,
      catalog_name: self.catalog_name.clone(),
      default_schema: self.default_schema.clone(),
      sql_info: self.sql_info.clone(),
      xdbc_type_info: self.xdbc_type_info.clone(),
    }
  }

  /// Get the schema for CommandGetCatalogs result.
  pub fn catalogs_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![Field::new(
      "catalog_name",
      DataType::Utf8,
      false,
    )]))
  }

  /// Get the schema for CommandGetDbSchemas result.
  pub fn db_schemas_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
      Field::new("catalog_name", DataType::Utf8, true),
      Field::new("db_schema_name", DataType::Utf8, false),
    ]))
  }

  /// Get the schema for CommandGetTables result.
  pub fn tables_schema(include_schema: bool) -> SchemaRef {
    let mut fields = vec![
      Field::new("catalog_name", DataType::Utf8, true),
      Field::new("db_schema_name", DataType::Utf8, true),
      Field::new("table_name", DataType::Utf8, false),
      Field::new("table_type", DataType::Utf8, false),
    ];
    if include_schema {
      fields.push(Field::new("table_schema", DataType::Binary, false));
    }
    Arc::new(Schema::new(fields))
  }

  /// Get the schema for CommandGetTableTypes result.
  pub fn table_types_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![Field::new(
      "table_type",
      DataType::Utf8,
      false,
    )]))
  }

  /// Get the schema for CommandGetPrimaryKeys result.
  pub fn primary_keys_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
      Field::new("catalog_name", DataType::Utf8, true),
      Field::new("db_schema_name", DataType::Utf8, true),
      Field::new("table_name", DataType::Utf8, false),
      Field::new("column_name", DataType::Utf8, false),
      Field::new("key_name", DataType::Utf8, true),
      Field::new("key_sequence", DataType::Int32, false),
    ]))
  }

  /// Get the schema for CommandGetExportedKeys / CommandGetImportedKeys result.
  pub fn foreign_keys_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
      Field::new("pk_catalog_name", DataType::Utf8, true),
      Field::new("pk_db_schema_name", DataType::Utf8, true),
      Field::new("pk_table_name", DataType::Utf8, false),
      Field::new("pk_column_name", DataType::Utf8, false),
      Field::new("fk_catalog_name", DataType::Utf8, true),
      Field::new("fk_db_schema_name", DataType::Utf8, true),
      Field::new("fk_table_name", DataType::Utf8, false),
      Field::new("fk_column_name", DataType::Utf8, false),
      Field::new("key_sequence", DataType::Int32, false),
      Field::new("fk_key_name", DataType::Utf8, true),
      Field::new("pk_key_name", DataType::Utf8, true),
      Field::new("update_rule", DataType::UInt8, false),
      Field::new("delete_rule", DataType::UInt8, false),
    ]))
  }

  /// Execute CommandGetCatalogs and return the result data.
  pub fn get_catalogs(&self) -> SqlResult<(SchemaRef, Vec<Arc<RecordBatch>>)> {
    debug!("executing get_catalogs");

    let schema = Self::catalogs_schema();

    // Return a single catalog
    let catalog_names: ArrayRef = Arc::new(StringArray::from(vec![self.catalog_name.as_str()]));

    let batch = RecordBatch::try_new(schema.clone(), vec![catalog_names])
      .map_err(|e| SqlError::Internal(format!("failed to create catalog batch: {e}")))?;

    info!(catalog_count = 1, "returning catalogs");

    Ok((schema, vec![Arc::new(batch)]))
  }

  /// Execute CommandGetDbSchemas and return the result data.
  pub async fn get_db_schemas(
    &self,
    catalog: &Option<String>,
    schema_filter_pattern: &Option<String>,
  ) -> SqlResult<(SchemaRef, Vec<Arc<RecordBatch>>)> {
    debug!(catalog = ?catalog, "executing get_db_schemas");

    let mut builder = CommandGetDbSchemas {
      catalog: catalog.clone(),
      db_schema_filter_pattern: schema_filter_pattern.clone(),
    }
    .into_builder();

    // An unknown catalog has no schemas, so the store is not read.
    if catalog.as_ref().is_none_or(|c| c == &self.catalog_name) {
      // The default schema, plus schemas derived from table paths and explicitly created ones.
      let mut schema_set = std::collections::HashSet::new();
      schema_set.insert(self.default_schema.clone());
      let datasets = self.store.list(None).await?;
      let tables = StoreCatalog::sql_tables(datasets, &self.catalog_name, &self.default_schema);
      schema_set.extend(tables.into_keys().map(|(schema, _)| schema));
      schema_set.extend(self.store.list_schemas().await?);
      for schema_name in &schema_set {
        builder.append(&self.catalog_name, schema_name);
      }
    }

    let schema = builder.schema();
    let batch = builder
      .build()
      .map_err(|e| SqlError::Internal(format!("failed to create schemas batch: {e}")))?;

    info!(schema_count = batch.num_rows(), "returning db schemas");

    Ok((schema, vec![Arc::new(batch)]))
  }

  /// Execute CommandGetTables and return the result data.
  #[allow(clippy::too_many_arguments)]
  pub async fn get_tables(
    &self,
    catalog: &Option<String>,
    db_schema_filter_pattern: &Option<String>,
    table_name_filter_pattern: &Option<String>,
    table_types: &[String],
    include_schema: bool,
  ) -> SqlResult<(SchemaRef, Vec<Arc<RecordBatch>>)> {
    debug!(
        catalog = ?catalog,
        include_schema = include_schema,
        "executing get_tables"
    );

    let mut builder = CommandGetTables {
      catalog: catalog.clone(),
      db_schema_filter_pattern: db_schema_filter_pattern.clone(),
      table_name_filter_pattern: table_name_filter_pattern.clone(),
      table_types: table_types.to_vec(),
      include_schema,
    }
    .into_builder();

    // Every dataset is a TABLE, and the rest are views. An unknown catalog, or a type filter
    // without TABLE, matches no dataset, so the store is not read.
    let catalog_matches = catalog.as_ref().is_none_or(|c| c == &self.catalog_name);
    let wanted = |table_type: &str| {
      catalog_matches && (table_types.is_empty() || table_types.iter().any(|t| t == table_type))
    };
    let encode_error = |e| SqlError::Internal(format!("failed to encode schema: {e}"));
    if wanted(TABLE_TYPE) {
      let datasets = self.store.list(None).await?;
      for ((schema, table), dataset) in
        StoreCatalog::sql_tables(datasets, &self.catalog_name, &self.default_schema)
      {
        builder
          .append(
            &self.catalog_name,
            schema,
            table,
            TABLE_TYPE,
            &dataset.schema,
          )
          .map_err(encode_error)?;
      }
    }
    if let Some(catalog) = &self.views
      && wanted(VIEW_TYPE)
    {
      for (schema, view, columns) in catalog.views() {
        builder
          .append(&self.catalog_name, schema, view, VIEW_TYPE, &columns)
          .map_err(encode_error)?;
      }
    }

    let result_schema = builder.schema();
    let batch = builder
      .build()
      .map_err(|e| SqlError::Internal(format!("failed to create tables batch: {e}")))?;

    info!(table_count = batch.num_rows(), "returning tables");

    Ok((result_schema, vec![Arc::new(batch)]))
  }

  /// Execute CommandGetTableTypes and return the result data.
  pub fn get_table_types(&self) -> SqlResult<(SchemaRef, Vec<Arc<RecordBatch>>)> {
    debug!("executing get_table_types");

    let schema = Self::table_types_schema();

    let table_types: ArrayRef = Arc::new(StringArray::from(vec![TABLE_TYPE, VIEW_TYPE]));

    let batch = RecordBatch::try_new(schema.clone(), vec![table_types])
      .map_err(|e| SqlError::Internal(format!("failed to create table_types batch: {e}")))?;

    info!(type_count = batch.num_rows(), "returning table types");

    Ok((schema, vec![Arc::new(batch)]))
  }

  /// Execute CommandGetPrimaryKeys and return the result data.
  ///
  /// Returns empty results as we don't track primary keys.
  pub fn get_primary_keys(
    &self,
    _catalog: &Option<String>,
    _schema: &Option<String>,
    _table: &str,
  ) -> SqlResult<(SchemaRef, Vec<Arc<RecordBatch>>)> {
    debug!("executing get_primary_keys");

    let schema = Self::primary_keys_schema();

    // Return empty result - we don't track primary keys
    let columns: Vec<ArrayRef> = vec![
      Arc::new(StringArray::from(Vec::<Option<&str>>::new())), // catalog_name
      Arc::new(StringArray::from(Vec::<Option<&str>>::new())), // db_schema_name
      Arc::new(StringArray::from(Vec::<&str>::new())),         // table_name
      Arc::new(StringArray::from(Vec::<&str>::new())),         // column_name
      Arc::new(StringArray::from(Vec::<Option<&str>>::new())), // key_name
      Arc::new(Int32Array::from(Vec::<i32>::new())),           // key_sequence
    ];

    let batch = RecordBatch::try_new(schema.clone(), columns)
      .map_err(|e| SqlError::Internal(format!("failed to create primary_keys batch: {e}")))?;

    info!("returning empty primary keys");

    Ok((schema, vec![Arc::new(batch)]))
  }

  /// Execute CommandGetExportedKeys and return the result data.
  ///
  /// Returns empty results as we don't track foreign keys.
  pub fn get_exported_keys(
    &self,
    _catalog: &Option<String>,
    _schema: &Option<String>,
    _table: &str,
  ) -> SqlResult<(SchemaRef, Vec<Arc<RecordBatch>>)> {
    debug!("executing get_exported_keys");

    let schema = Self::foreign_keys_schema();
    let batch = self.empty_foreign_keys_batch(&schema)?;

    info!("returning empty exported keys");

    Ok((schema, vec![Arc::new(batch)]))
  }

  /// Execute CommandGetImportedKeys and return the result data.
  ///
  /// Returns empty results as we don't track foreign keys.
  pub fn get_imported_keys(
    &self,
    _catalog: &Option<String>,
    _schema: &Option<String>,
    _table: &str,
  ) -> SqlResult<(SchemaRef, Vec<Arc<RecordBatch>>)> {
    debug!("executing get_imported_keys");

    let schema = Self::foreign_keys_schema();
    let batch = self.empty_foreign_keys_batch(&schema)?;

    info!("returning empty imported keys");

    Ok((schema, vec![Arc::new(batch)]))
  }

  /// Execute CommandGetCrossReference and return the result data.
  ///
  /// Returns empty results as we don't track foreign keys.
  #[allow(clippy::too_many_arguments)]
  pub fn get_cross_reference(
    &self,
    _pk_catalog: &Option<String>,
    _pk_db_schema: &Option<String>,
    _pk_table: &str,
    _fk_catalog: &Option<String>,
    _fk_db_schema: &Option<String>,
    _fk_table: &str,
  ) -> SqlResult<(SchemaRef, Vec<Arc<RecordBatch>>)> {
    debug!("executing get_cross_reference");

    let schema = Self::foreign_keys_schema();
    let batch = self.empty_foreign_keys_batch(&schema)?;

    info!("returning empty cross reference");

    Ok((schema, vec![Arc::new(batch)]))
  }

  /// Create an empty foreign keys batch.
  fn empty_foreign_keys_batch(&self, schema: &SchemaRef) -> SqlResult<RecordBatch> {
    let columns: Vec<ArrayRef> = vec![
      Arc::new(StringArray::from(Vec::<Option<&str>>::new())), // pk_catalog_name
      Arc::new(StringArray::from(Vec::<Option<&str>>::new())), // pk_db_schema_name
      Arc::new(StringArray::from(Vec::<&str>::new())),         // pk_table_name
      Arc::new(StringArray::from(Vec::<&str>::new())),         // pk_column_name
      Arc::new(StringArray::from(Vec::<Option<&str>>::new())), // fk_catalog_name
      Arc::new(StringArray::from(Vec::<Option<&str>>::new())), // fk_db_schema_name
      Arc::new(StringArray::from(Vec::<&str>::new())),         // fk_table_name
      Arc::new(StringArray::from(Vec::<&str>::new())),         // fk_column_name
      Arc::new(Int32Array::from(Vec::<i32>::new())),           // key_sequence
      Arc::new(StringArray::from(Vec::<Option<&str>>::new())), // fk_key_name
      Arc::new(StringArray::from(Vec::<Option<&str>>::new())), // pk_key_name
      Arc::new(UInt8Array::from(Vec::<u8>::new())),            // update_rule
      Arc::new(UInt8Array::from(Vec::<u8>::new())),            // delete_rule
    ];

    RecordBatch::try_new(schema.clone(), columns)
      .map_err(|e| SqlError::Internal(format!("failed to create foreign_keys batch: {e}")))
  }

  /// Execute CommandGetSqlInfo and return the result data.
  pub fn get_sql_info(&self, info: &[u32]) -> SqlResult<(SchemaRef, Vec<Arc<RecordBatch>>)> {
    debug!(info_codes = ?info, "executing get_sql_info");

    let data = self.sql_info.as_deref().unwrap_or(&SQL_INFO_DATA);
    let batch = data
      .record_batch(info.iter().copied())
      .map_err(|e| SqlError::Internal(format!("failed to get sql info: {e}")))?;

    let schema = batch.schema();

    info!(row_count = batch.num_rows(), "returning sql info");

    Ok((schema, vec![Arc::new(batch)]))
  }

  /// Execute CommandGetXdbcTypeInfo and return the result data.
  pub fn get_xdbc_type_info(
    &self,
    data_type: Option<i32>,
  ) -> SqlResult<(SchemaRef, Vec<Arc<RecordBatch>>)> {
    debug!(data_type = ?data_type, "executing get_xdbc_type_info");

    let data = self
      .xdbc_type_info
      .as_deref()
      .unwrap_or(&XDBC_TYPE_INFO_DATA);
    let batch = data
      .record_batch(data_type)
      .map_err(|e| SqlError::Internal(format!("failed to get xdbc type info: {e}")))?;

    let schema = batch.schema();

    info!(row_count = batch.num_rows(), "returning xdbc type info");

    Ok((schema, vec![Arc::new(batch)]))
  }

  /// Whether `query` reads the store: only these need the caller's store.
  pub fn reads_store(query: &MetadataQuery) -> bool {
    matches!(
      query,
      MetadataQuery::GetDbSchemas { .. } | MetadataQuery::GetTables { .. }
    )
  }

  /// Get schema and data for a metadata query.
  pub async fn execute_metadata_query(
    &self,
    query: &MetadataQuery,
  ) -> SqlResult<(SchemaRef, Vec<Arc<RecordBatch>>)> {
    match query {
      MetadataQuery::GetCatalogs => self.get_catalogs(),
      MetadataQuery::GetDbSchemas {
        catalog,
        schema_filter_pattern,
      } => self.get_db_schemas(catalog, schema_filter_pattern).await,
      MetadataQuery::GetTables {
        catalog,
        db_schema_filter_pattern,
        table_name_filter_pattern,
        table_types,
        include_schema,
      } => {
        self
          .get_tables(
            catalog,
            db_schema_filter_pattern,
            table_name_filter_pattern,
            table_types,
            *include_schema,
          )
          .await
      }
      MetadataQuery::GetTableTypes => self.get_table_types(),
      MetadataQuery::GetPrimaryKeys {
        catalog,
        db_schema,
        table,
      } => self.get_primary_keys(catalog, db_schema, table),
      MetadataQuery::GetExportedKeys {
        catalog,
        db_schema,
        table,
      } => self.get_exported_keys(catalog, db_schema, table),
      MetadataQuery::GetImportedKeys {
        catalog,
        db_schema,
        table,
      } => self.get_imported_keys(catalog, db_schema, table),
      MetadataQuery::GetCrossReference {
        pk_catalog,
        pk_db_schema,
        pk_table,
        fk_catalog,
        fk_db_schema,
        fk_table,
      } => self.get_cross_reference(
        pk_catalog,
        pk_db_schema,
        pk_table,
        fk_catalog,
        fk_db_schema,
        fk_table,
      ),
      MetadataQuery::GetSqlInfo { info } => self.get_sql_info(info),
      MetadataQuery::GetXdbcTypeInfo { data_type } => self.get_xdbc_type_info(*data_type),
    }
  }
}

#[cfg(test)]
mod tests {
  use super::*;
  use crate::MemoryStore;
  use arrow_array::{Array, BinaryArray};

  fn create_test_store() -> Arc<dyn Store> {
    Arc::new(MemoryStore::new())
  }

  fn create_test_engine() -> MetadataEngine {
    MetadataEngine::new(create_test_store(), DEFAULT_CATALOG, DEFAULT_SCHEMA)
  }

  #[test]
  fn test_catalogs_schema() {
    let schema = MetadataEngine::catalogs_schema();
    assert_eq!(schema.fields().len(), 1);
    assert_eq!(schema.field(0).name(), "catalog_name");
    assert_eq!(schema.field(0).data_type(), &DataType::Utf8);
    assert!(!schema.field(0).is_nullable());
  }

  #[test]
  fn test_from_command_keeps_every_argument() {
    use arrow_flight::sql::{
      CommandGetCatalogs, CommandGetCrossReference, CommandGetDbSchemas, CommandGetExportedKeys,
      CommandGetImportedKeys, CommandGetPrimaryKeys, CommandGetSqlInfo, CommandGetTableTypes,
      CommandGetTables, CommandGetXdbcTypeInfo, CommandStatementQuery,
    };

    let some = |s: &str| Some(s.to_string());
    let cases = [
      Command::CommandGetCatalogs(CommandGetCatalogs {}),
      Command::CommandGetDbSchemas(CommandGetDbSchemas {
        catalog: some("c"),
        db_schema_filter_pattern: some("s%"),
      }),
      Command::CommandGetTables(CommandGetTables {
        catalog: some("c"),
        db_schema_filter_pattern: some("s%"),
        table_name_filter_pattern: some("t%"),
        table_types: vec!["TABLE".to_string()],
        include_schema: true,
      }),
      Command::CommandGetTableTypes(CommandGetTableTypes {}),
      Command::CommandGetPrimaryKeys(CommandGetPrimaryKeys {
        catalog: some("c"),
        db_schema: some("s"),
        table: "t".to_string(),
      }),
      Command::CommandGetExportedKeys(CommandGetExportedKeys {
        catalog: some("c"),
        db_schema: some("s"),
        table: "t".to_string(),
      }),
      Command::CommandGetImportedKeys(CommandGetImportedKeys {
        catalog: some("c"),
        db_schema: some("s"),
        table: "t".to_string(),
      }),
      Command::CommandGetCrossReference(CommandGetCrossReference {
        pk_catalog: some("pc"),
        pk_db_schema: some("ps"),
        pk_table: "pk".to_string(),
        fk_catalog: some("fc"),
        fk_db_schema: some("fs"),
        fk_table: "fk".to_string(),
      }),
      Command::CommandGetSqlInfo(CommandGetSqlInfo { info: vec![1, 2] }),
      Command::CommandGetXdbcTypeInfo(CommandGetXdbcTypeInfo { data_type: Some(4) }),
    ];
    let expected = [
      "GetCatalogs",
      r#"GetDbSchemas { catalog: Some("c"), schema_filter_pattern: Some("s%") }"#,
      r#"GetTables { catalog: Some("c"), db_schema_filter_pattern: Some("s%"), table_name_filter_pattern: Some("t%"), table_types: ["TABLE"], include_schema: true }"#,
      "GetTableTypes",
      r#"GetPrimaryKeys { catalog: Some("c"), db_schema: Some("s"), table: "t" }"#,
      r#"GetExportedKeys { catalog: Some("c"), db_schema: Some("s"), table: "t" }"#,
      r#"GetImportedKeys { catalog: Some("c"), db_schema: Some("s"), table: "t" }"#,
      r#"GetCrossReference { pk_catalog: Some("pc"), pk_db_schema: Some("ps"), pk_table: "pk", fk_catalog: Some("fc"), fk_db_schema: Some("fs"), fk_table: "fk" }"#,
      "GetSqlInfo { info: [1, 2] }",
      "GetXdbcTypeInfo { data_type: Some(4) }",
    ];
    for (command, expected) in cases.iter().zip(expected) {
      let query = MetadataQuery::from_command(command).unwrap();
      assert_eq!(format!("{query:?}"), expected);
    }

    let statement = Command::CommandStatementQuery(CommandStatementQuery {
      query: "SELECT 1".to_string(),
      transaction_id: None,
    });
    assert!(MetadataQuery::from_command(&statement).is_none());
  }

  #[test]
  fn test_get_catalogs() {
    let engine = create_test_engine();

    let (schema, batches) = engine.get_catalogs().unwrap();

    assert_eq!(schema.fields().len(), 1);
    assert_eq!(batches.len(), 1);
    assert_eq!(batches[0].num_rows(), 1);

    // Check the catalog name
    let catalog_col = batches[0]
      .column(0)
      .as_any()
      .downcast_ref::<StringArray>()
      .unwrap();
    assert_eq!(catalog_col.value(0), DEFAULT_CATALOG);
  }

  #[test]
  fn test_db_schemas_schema() {
    let schema = MetadataEngine::db_schemas_schema();
    assert_eq!(schema.fields().len(), 2);
    assert_eq!(schema.field(0).name(), "catalog_name");
    assert_eq!(schema.field(0).data_type(), &DataType::Utf8);
    assert!(schema.field(0).is_nullable());
    assert_eq!(schema.field(1).name(), "db_schema_name");
    assert_eq!(schema.field(1).data_type(), &DataType::Utf8);
    assert!(!schema.field(1).is_nullable());
  }

  #[tokio::test]
  async fn test_get_db_schemas() {
    let engine = create_test_engine();

    let (schema, batches) = engine.get_db_schemas(&None, &None).await.unwrap();

    assert_eq!(schema.fields().len(), 2);
    assert_eq!(batches.len(), 1);
    assert_eq!(batches[0].num_rows(), 1);

    // Check the catalog and schema names
    let catalog_col = batches[0]
      .column(0)
      .as_any()
      .downcast_ref::<StringArray>()
      .unwrap();
    assert_eq!(catalog_col.value(0), DEFAULT_CATALOG);

    let schema_col = batches[0]
      .column(1)
      .as_any()
      .downcast_ref::<StringArray>()
      .unwrap();
    assert_eq!(schema_col.value(0), DEFAULT_SCHEMA);
  }

  #[tokio::test]
  async fn test_get_db_schemas_with_matching_catalog() {
    let engine = create_test_engine();

    let (_, batches) = engine
      .get_db_schemas(&Some(DEFAULT_CATALOG.to_string()), &None)
      .await
      .unwrap();

    assert_eq!(batches[0].num_rows(), 1);
  }

  #[tokio::test]
  async fn test_get_db_schemas_with_non_matching_catalog() {
    let engine = create_test_engine();

    let (_, batches) = engine
      .get_db_schemas(&Some("other_catalog".to_string()), &None)
      .await
      .unwrap();

    assert_eq!(batches[0].num_rows(), 0);
  }

  #[test]
  fn test_tables_schema_without_schema() {
    let schema = MetadataEngine::tables_schema(false);
    assert_eq!(schema.fields().len(), 4);
    assert_eq!(schema.field(0).name(), "catalog_name");
    assert_eq!(schema.field(1).name(), "db_schema_name");
    assert_eq!(schema.field(2).name(), "table_name");
    assert_eq!(schema.field(3).name(), "table_type");
  }

  #[test]
  fn test_tables_schema_with_schema() {
    let schema = MetadataEngine::tables_schema(true);
    assert_eq!(schema.fields().len(), 5);
    assert_eq!(schema.field(4).name(), "table_schema");
    assert_eq!(schema.field(4).data_type(), &DataType::Binary);
  }

  async fn create_test_store_with_tables() -> Arc<dyn Store> {
    use crate::DataPath;
    use arrow_array::Int64Array;

    let store = Arc::new(MemoryStore::new());

    // Add a test table
    let table_schema = Arc::new(Schema::new(vec![
      Field::new("id", DataType::Int64, false),
      Field::new("name", DataType::Utf8, true),
    ]));

    let batch = RecordBatch::try_new(
      table_schema.clone(),
      vec![
        Arc::new(Int64Array::from(vec![1, 2, 3])),
        Arc::new(StringArray::from(vec!["a", "b", "c"])),
      ],
    )
    .unwrap();

    store
      .put(
        DataPath::new(vec!["test".to_string(), "users".to_string()]),
        table_schema,
        vec![batch],
      )
      .await
      .unwrap();

    store
  }

  #[tokio::test]
  async fn test_get_tables_empty_store() {
    let engine = create_test_engine();

    let (schema, batches) = engine
      .get_tables(&None, &None, &None, &[], false)
      .await
      .unwrap();

    assert_eq!(schema.fields().len(), 4);
    assert_eq!(batches.len(), 1);
    assert_eq!(batches[0].num_rows(), 0);
  }

  #[tokio::test]
  async fn test_get_tables_with_data() {
    let store = create_test_store_with_tables().await;
    let engine = MetadataEngine::new(store, DEFAULT_CATALOG, DEFAULT_SCHEMA);

    let (schema, batches) = engine
      .get_tables(&None, &None, &None, &[], false)
      .await
      .unwrap();

    assert_eq!(schema.fields().len(), 4);
    assert_eq!(batches[0].num_rows(), 1);

    // DataPath ["test", "users"] → schema="test", table="users"
    let schema_name_col = batches[0]
      .column(1)
      .as_any()
      .downcast_ref::<StringArray>()
      .unwrap();
    assert_eq!(schema_name_col.value(0), "test");

    let table_name_col = batches[0]
      .column(2)
      .as_any()
      .downcast_ref::<StringArray>()
      .unwrap();
    assert_eq!(table_name_col.value(0), "users");
  }

  #[tokio::test]
  async fn test_get_tables_with_schema() {
    let store = create_test_store_with_tables().await;
    let engine = MetadataEngine::new(store, DEFAULT_CATALOG, DEFAULT_SCHEMA);

    let (schema, batches) = engine
      .get_tables(&None, &None, &None, &[], true)
      .await
      .unwrap();

    assert_eq!(schema.fields().len(), 5);
    assert_eq!(batches[0].num_rows(), 1);

    // Verify table_schema column contains data
    let schema_col = batches[0]
      .column(4)
      .as_any()
      .downcast_ref::<BinaryArray>()
      .unwrap();
    assert!(!schema_col.value(0).is_empty());
  }

  #[tokio::test]
  async fn test_get_tables_wrong_catalog() {
    let store = create_test_store_with_tables().await;
    let engine = MetadataEngine::new(store, DEFAULT_CATALOG, DEFAULT_SCHEMA);

    let (_, batches) = engine
      .get_tables(&Some("wrong_catalog".to_string()), &None, &None, &[], false)
      .await
      .unwrap();

    assert_eq!(batches[0].num_rows(), 0);
  }

  #[tokio::test]
  async fn test_get_tables_wrong_table_type() {
    let store = create_test_store_with_tables().await;
    let engine = MetadataEngine::new(store, DEFAULT_CATALOG, DEFAULT_SCHEMA);

    let (_, batches) = engine
      .get_tables(&None, &None, &None, &["LOCAL TEMPORARY".to_string()], false)
      .await
      .unwrap();

    assert_eq!(batches[0].num_rows(), 0);
  }

  #[tokio::test]
  async fn test_get_tables_correct_table_type() {
    let store = create_test_store_with_tables().await;
    let engine = MetadataEngine::new(store, DEFAULT_CATALOG, DEFAULT_SCHEMA);

    let (_, batches) = engine
      .get_tables(&None, &None, &None, &["TABLE".to_string()], false)
      .await
      .unwrap();

    assert_eq!(batches[0].num_rows(), 1);
  }

  /// A store that lists its datasets in reverse path order.
  struct ReverseListStore {
    inner: MemoryStore,
  }

  #[async_trait::async_trait]
  impl Store for ReverseListStore {
    async fn list(&self, schema_filter: Option<&str>) -> crate::Result<Vec<crate::Dataset>> {
      let mut datasets = self.inner.list(schema_filter).await?;
      datasets.sort_by_key(|d| std::cmp::Reverse(d.path.to_string()));
      Ok(datasets)
    }
    async fn get(&self, path: &crate::DataPath) -> crate::Result<crate::Dataset> {
      self.inner.get(path).await
    }
    async fn get_schema(&self, path: &crate::DataPath) -> crate::Result<SchemaRef> {
      self.inner.get_schema(path).await
    }
    async fn get_batches(
      &self,
      path: &crate::DataPath,
    ) -> crate::Result<datafusion::execution::SendableRecordBatchStream> {
      self.inner.get_batches(path).await
    }
    async fn put(
      &self,
      path: crate::DataPath,
      schema: SchemaRef,
      batches: Vec<RecordBatch>,
    ) -> crate::Result<()> {
      self.inner.put(path, schema, batches).await
    }
    async fn append_batches(
      &self,
      path: &crate::DataPath,
      batches: Vec<RecordBatch>,
    ) -> crate::Result<()> {
      self.inner.append_batches(path, batches).await
    }
    async fn truncate(&self, path: &crate::DataPath) -> crate::Result<()> {
      self.inner.truncate(path).await
    }
    async fn update_schema(&self, path: &crate::DataPath, schema: SchemaRef) -> crate::Result<()> {
      self.inner.update_schema(path, schema).await
    }
    async fn contains(&self, path: &crate::DataPath) -> crate::Result<bool> {
      self.inner.contains(path).await
    }
    async fn remove(&self, path: &crate::DataPath) -> crate::Result<()> {
      self.inner.remove(path).await
    }
    async fn copy(&self, src: &crate::DataPath, dst: crate::DataPath) -> crate::Result<()> {
      self.inner.copy(src, dst).await
    }
    async fn rename(&self, src: &crate::DataPath, dst: crate::DataPath) -> crate::Result<()> {
      self.inner.rename(src, dst).await
    }
    async fn create_schema(&self, name: &str) -> crate::Result<()> {
      self.inner.create_schema(name).await
    }
    async fn drop_schema(&self, name: &str) -> crate::Result<bool> {
      self.inner.drop_schema(name).await
    }
    async fn list_schemas(&self) -> crate::Result<Vec<String>> {
      self.inner.list_schemas().await
    }
    async fn schema_exists(&self, name: &str) -> crate::Result<bool> {
      self.inner.schema_exists(name).await
    }
  }

  /// An engine over tables in the `sales` and `test` schemas, listed out of order, plus an empty
  /// `staging` schema.
  async fn create_engine_with_two_schemas() -> MetadataEngine {
    let inner = MemoryStore::new();
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    for (db_schema, table) in [
      ("test", "users"),
      ("test", "user1"),
      ("test", "orders"),
      ("sales", "users"),
      ("sales", "accounts"),
    ] {
      inner
        .put(
          crate::DataPath::new(vec![db_schema.to_string(), table.to_string()]),
          schema.clone(),
          vec![],
        )
        .await
        .unwrap();
    }
    inner.create_schema("staging").await.unwrap();
    let store: Arc<dyn Store> = Arc::new(ReverseListStore { inner });
    MetadataEngine::new(store, DEFAULT_CATALOG, DEFAULT_SCHEMA)
  }

  /// The rows of string column `column`, in result order.
  fn column_values(batches: &[Arc<RecordBatch>], column: usize) -> Vec<String> {
    batches
      .iter()
      .flat_map(|batch| {
        let values = batch
          .column(column)
          .as_any()
          .downcast_ref::<StringArray>()
          .unwrap();
        values
          .iter()
          .map(|v| v.unwrap().to_string())
          .collect::<Vec<_>>()
      })
      .collect()
  }

  /// `schema.table` for each GetTables row, in result order.
  async fn qualified_tables(
    engine: &MetadataEngine,
    schema_pattern: Option<&str>,
    table_pattern: Option<&str>,
  ) -> Vec<String> {
    let (_, batches) = engine
      .get_tables(
        &None,
        &schema_pattern.map(str::to_string),
        &table_pattern.map(str::to_string),
        &[],
        false,
      )
      .await
      .unwrap();
    column_values(&batches, 1)
      .into_iter()
      .zip(column_values(&batches, 2))
      .map(|(schema, table)| format!("{schema}.{table}"))
      .collect()
  }

  #[tokio::test]
  async fn test_get_tables_table_name_patterns() {
    let engine = create_engine_with_two_schemas().await;
    let cases: [(&str, &[&str]); 5] = [
      (
        "%",
        &[
          "sales.accounts",
          "sales.users",
          "test.orders",
          "test.user1",
          "test.users",
        ],
      ),
      ("user_", &["test.user1", "test.users", "sales.users"]),
      ("users", &["sales.users", "test.users"]),
      ("u%", &["sales.users", "test.user1", "test.users"]),
      ("zzz%", &[]),
    ];
    for (pattern, expected) in cases {
      let mut expected: Vec<String> = expected.iter().map(|s| s.to_string()).collect();
      expected.sort();
      assert_eq!(
        qualified_tables(&engine, None, Some(pattern)).await,
        expected,
        "{pattern}"
      );
    }
  }

  #[tokio::test]
  async fn test_get_tables_schema_patterns() {
    let engine = create_engine_with_two_schemas().await;
    let cases: [(&str, &[&str]); 5] = [
      (
        "%",
        &[
          "sales.accounts",
          "sales.users",
          "test.orders",
          "test.user1",
          "test.users",
        ],
      ),
      ("sale_", &["sales.accounts", "sales.users"]),
      ("test", &["test.orders", "test.user1", "test.users"]),
      ("t%", &["test.orders", "test.user1", "test.users"]),
      ("nomatch", &[]),
    ];
    for (pattern, expected) in cases {
      assert_eq!(
        qualified_tables(&engine, Some(pattern), None).await,
        expected,
        "{pattern}"
      );
    }
    assert_eq!(
      qualified_tables(&engine, Some("nomatch"), Some("zzz%")).await,
      Vec::<String>::new()
    );
    assert_eq!(
      qualified_tables(&engine, Some("test"), Some("user_")).await,
      ["test.user1", "test.users"]
    );
  }

  #[tokio::test]
  async fn test_get_tables_rows_are_sorted() {
    let engine = create_engine_with_two_schemas().await;
    let listed: Vec<String> = engine
      .store
      .list(None)
      .await
      .unwrap()
      .iter()
      .map(|d| d.path.to_string())
      .collect();
    let mut sorted = listed.clone();
    sorted.sort();
    assert_ne!(listed, sorted, "the store must list out of order");

    let (_, batches) = engine
      .get_tables(&None, &None, &None, &[], false)
      .await
      .unwrap();
    let columns: Vec<Vec<String>> = (0..4).map(|c| column_values(&batches, c)).collect();
    let rows: Vec<[&String; 4]> = (0..columns[0].len())
      .map(|r| {
        [
          &columns[0][r],
          &columns[1][r],
          &columns[2][r],
          &columns[3][r],
        ]
      })
      .collect();
    let mut expected = rows.clone();
    expected.sort();
    assert_eq!(rows, expected);
    assert_eq!(rows.len(), 5);
  }

  #[tokio::test]
  async fn test_get_tables_include_schema_per_matching_row() {
    let engine = create_engine_with_two_schemas().await;
    let (schema, batches) = engine
      .get_tables(&None, &None, &Some("user%".to_string()), &[], true)
      .await
      .unwrap();
    assert_eq!(schema.fields().len(), 5);
    let schemas = batches[0]
      .column(4)
      .as_any()
      .downcast_ref::<BinaryArray>()
      .unwrap();
    assert_eq!(schemas.len(), 3);
    for row in 0..schemas.len() {
      let decoded = arrow_ipc::convert::try_schema_from_ipc_buffer(schemas.value(row)).unwrap();
      assert_eq!(decoded.field(0).name(), "id");
    }
  }

  #[tokio::test]
  async fn test_get_db_schemas_patterns() {
    let engine = create_engine_with_two_schemas().await;
    let cases: [(&str, &[&str]); 6] = [
      ("%", &["public", "sales", "staging", "test"]),
      ("s%", &["sales", "staging"]),
      ("sale_", &["sales"]),
      ("test", &["test"]),
      ("nomatch", &[]),
      ("_", &[]),
    ];
    for (pattern, expected) in cases {
      let (_, batches) = engine
        .get_db_schemas(&None, &Some(pattern.to_string()))
        .await
        .unwrap();
      assert_eq!(column_values(&batches, 1), expected, "{pattern}");
    }
  }

  fn strings(batch: &RecordBatch, column: usize) -> Vec<String> {
    let column = batch.column(column).as_any().downcast_ref::<StringArray>();
    let values = column.unwrap().iter().flatten();
    values.map(str::to_string).collect()
  }

  /// Every listing shows the same tables, and a query reaches each of them.
  #[tokio::test]
  async fn test_metadata_lists_exactly_what_sql_reaches() {
    use arrow_array::Int64Array;

    let store: Arc<dyn Store> = Arc::new(MemoryStore::new());
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    // Each path and its row count; the last of each table's paths is what SQL reads.
    let paths: [(&[&str], i64); 6] = [
      (&["q"], 1),
      (&["public", "q"], 2),
      (&["public", "t"], 3),
      (&["default", "s", "c", "d"], 4),
      (&["default", "s", "c_d"], 5),
      (&["other", "u", "t"], 6),
    ];
    for (path, rows) in paths {
      let batch = RecordBatch::try_new(
        schema.clone(),
        vec![Arc::new(Int64Array::from_iter_values(0..rows))],
      );
      let path = crate::DataPath::from(path.to_vec());
      store
        .put(path, schema.clone(), vec![batch.unwrap()])
        .await
        .unwrap();
    }
    let sql = crate::sql::SqlEngine::new(store.clone(), DEFAULT_CATALOG, DEFAULT_SCHEMA).await;
    let metadata = MetadataEngine::new(store, DEFAULT_CATALOG, DEFAULT_SCHEMA);

    let expected = [("public", "q", 2), ("public", "t", 3), ("s", "c_d", 5)];
    for catalog in [None, Some(DEFAULT_CATALOG.to_string())] {
      let (_, batches) = metadata
        .get_tables(&catalog, &None, &None, &[], false)
        .await
        .unwrap();
      let listed = &batches[0];
      assert_eq!(strings(listed, 0), [DEFAULT_CATALOG; 3]);
      let (schemas, tables) = (strings(listed, 1), strings(listed, 2));
      let names: Vec<_> = schemas.iter().zip(&tables).collect();
      assert_eq!(names.len(), expected.len(), "{names:?}");
      for ((schema, table), (want_schema, want_table, rows)) in names.into_iter().zip(expected) {
        assert_eq!((schema.as_str(), table.as_str()), (want_schema, want_table));
        let query = format!("SELECT count(*) FROM {DEFAULT_CATALOG}.{schema}.{table}");
        let query = query.replacen(DEFAULT_CATALOG, &format!("\"{DEFAULT_CATALOG}\""), 1);
        let batches = sql.session_ctx().sql(&query).await.unwrap();
        let batches = batches.collect().await.unwrap();
        let count = batches[0].column(0).as_any().downcast_ref::<Int64Array>();
        assert_eq!(count.unwrap().value(0), rows, "{query}");
      }
    }
    let (_, schemas) = metadata.get_db_schemas(&None, &None).await.unwrap();
    assert_eq!(strings(&schemas[0], 1), ["public", "s"]);

    let query = "SELECT table_schema || '.' || table_name AS name FROM information_schema.tables \
                 WHERE table_schema <> 'information_schema' ORDER BY name";
    let listed = sql.session_ctx().sql(query).await.unwrap();
    let listed = listed.collect().await.unwrap();
    let names = datafusion::arrow::util::pretty::pretty_format_batches(&listed).unwrap();
    let names = names.to_string();
    let names: Vec<_> = names.lines().skip(3).filter(|l| l.contains('.')).collect();
    assert_eq!(names.len(), 3, "{names:?}");
  }

  #[tokio::test]
  async fn test_get_tables_lists_views() {
    let store: Arc<dyn Store> = create_test_store_with_tables().await;
    let sql = crate::sql::SqlEngine::new(store.clone(), DEFAULT_CATALOG, DEFAULT_SCHEMA).await;
    let cmd = arrow_flight::sql::CommandStatementUpdate {
      query: "CREATE VIEW daily AS SELECT 1 AS n".to_string(),
      transaction_id: None,
    };
    sql.execute_statement_update(&cmd).await.unwrap();
    let metadata = MetadataEngine::new(store, DEFAULT_CATALOG, DEFAULT_SCHEMA);
    let metadata = metadata.with_views(sql.catalog());

    let list = async |types: &[&str]| {
      let types: Vec<String> = types.iter().map(ToString::to_string).collect();
      let (_, batches) = metadata
        .get_tables(&None, &None, &None, &types, true)
        .await
        .unwrap();
      batches[0].as_ref().clone()
    };
    let views = list(&["VIEW"]).await;
    assert_eq!(strings(&views, 2), ["daily"]);
    assert_eq!(strings(&views, 3), ["VIEW"]);
    let encoded = views.column(4).as_any().downcast_ref::<BinaryArray>();
    let columns = arrow_ipc::convert::try_schema_from_flatbuffer_bytes(encoded.unwrap().value(0))
      .or_else(|_| arrow_ipc::convert::try_schema_from_ipc_buffer(encoded.unwrap().value(0)));
    assert_eq!(columns.unwrap().field(0).name(), "n");

    let tables = list(&["TABLE"]).await;
    assert!(!strings(&tables, 2).contains(&"daily".to_string()));
    let all = list(&[]).await;
    assert_eq!(all.num_rows(), tables.num_rows() + 1);

    // A caller with a store of its own plans without the engine's views, so sees none.
    let scoped = metadata.with_store(create_test_store());
    let (_, batches) = scoped
      .get_tables(&None, &None, &None, &[], false)
      .await
      .unwrap();
    assert_eq!(batches[0].num_rows(), 0);
  }

  #[test]
  fn test_get_table_types() {
    let engine = create_test_engine();
    let (schema, batches) = engine.get_table_types().unwrap();
    assert_eq!(schema.fields().len(), 1);
    assert_eq!(schema.field(0).name(), "table_type");
    assert_eq!(strings(&batches[0], 0), ["TABLE", "VIEW"]);
  }

  #[test]
  fn test_get_primary_keys() {
    let engine = create_test_engine();
    let (schema, batches) = engine.get_primary_keys(&None, &None, "t").unwrap();
    assert_eq!(schema.fields().len(), 6);
    assert_eq!(batches[0].num_rows(), 0);
  }

  #[test]
  fn test_get_exported_keys() {
    let engine = create_test_engine();
    let (schema, batches) = engine.get_exported_keys(&None, &None, "t").unwrap();
    assert_eq!(schema.fields().len(), 13);
    assert_eq!(batches[0].num_rows(), 0);
  }

  #[test]
  fn test_get_imported_keys() {
    let engine = create_test_engine();
    let (schema, batches) = engine.get_imported_keys(&None, &None, "t").unwrap();
    assert_eq!(schema.fields().len(), 13);
    assert_eq!(batches[0].num_rows(), 0);
  }

  #[test]
  fn test_get_cross_reference() {
    let engine = create_test_engine();
    let (schema, batches) = engine
      .get_cross_reference(&None, &None, "pk", &None, &None, "fk")
      .unwrap();
    assert_eq!(schema.fields().len(), 13);
    assert_eq!(batches[0].num_rows(), 0);
  }

  #[test]
  fn test_get_sql_info() {
    let engine = create_test_engine();
    let (schema, batches) = engine.get_sql_info(&[]).unwrap();
    assert!(!schema.fields().is_empty());
    assert!(!batches.is_empty());
  }

  /// The `version` `Cargo.lock` resolves for `package`.
  fn locked_version(package: &str) -> String {
    let lock = include_str!("../../../Cargo.lock");
    let entry = format!("name = \"{package}\"\nversion = \"");
    let start = lock.find(&entry).expect("package in Cargo.lock") + entry.len();
    lock[start..]
      .split('"')
      .next()
      .expect("version string")
      .to_string()
  }

  #[test]
  fn test_advertised_arrow_version_is_the_locked_arrow_flight() {
    assert_eq!(ARROW_VERSION, locked_version("arrow-flight"));
  }

  #[test]
  fn test_sql_info_advertises_every_code() {
    use arrow_array::UInt32Array;

    let engine = create_test_engine();
    let (_, batches) = engine.get_sql_info(&[]).unwrap();
    let names = batches[0]
      .column(0)
      .as_any()
      .downcast_ref::<UInt32Array>()
      .unwrap();
    let mut codes: Vec<u32> = names.values().to_vec();
    codes.sort_unstable();
    let mut expected: Vec<u32> = [
      SqlInfo::FlightSqlServerName,
      SqlInfo::FlightSqlServerVersion,
      SqlInfo::FlightSqlServerArrowVersion,
      SqlInfo::FlightSqlServerReadOnly,
      SqlInfo::FlightSqlServerSql,
      SqlInfo::FlightSqlServerTransaction,
      SqlInfo::FlightSqlServerCancel,
      SqlInfo::SqlIdentifierQuoteChar,
      SqlInfo::SqlTransactionsSupported,
      SqlInfo::SqlIdentifierCase,
      SqlInfo::SqlQuotedIdentifierCase,
      SqlInfo::SqlDdlCatalog,
      SqlInfo::SqlDdlSchema,
      SqlInfo::SqlDdlTable,
      SqlInfo::SqlNullOrdering,
      SqlInfo::SqlKeywords,
      SqlInfo::SqlSupportsColumnAliasing,
      SqlInfo::SqlMaxColumnNameLength,
      SqlInfo::SqlMaxTableNameLength,
    ]
    .iter()
    .map(|info| *info as u32)
    .collect();
    expected.sort_unstable();
    assert_eq!(codes, expected);
  }

  /// The Int32 value GetSqlInfo returns for `info`.
  fn sql_info_int(engine: &MetadataEngine, info: SqlInfo) -> i32 {
    use arrow_array::UnionArray;

    let (_, batches) = engine.get_sql_info(&[info as u32]).unwrap();
    let values = batches[0]
      .column(1)
      .as_any()
      .downcast_ref::<UnionArray>()
      .unwrap();
    values
      .value(0)
      .as_any()
      .downcast_ref::<Int32Array>()
      .unwrap()
      .value(0)
  }

  #[test]
  fn test_sql_info_identifier_case_and_null_ordering_match_datafusion() {
    let engine = create_test_engine();
    assert_eq!(
      sql_info_int(&engine, SqlInfo::SqlIdentifierCase),
      SqlSupportedCaseSensitivity::SqlCaseSensitivityLowercase as i32
    );
    assert_eq!(
      sql_info_int(&engine, SqlInfo::SqlNullOrdering),
      SqlNullOrdering::SqlNullsSortedHigh as i32
    );
  }

  #[test]
  fn test_sql_info_advertises_no_transactions() {
    use arrow_array::{Array, BooleanArray, UInt32Array, UnionArray};

    let engine = create_test_engine();
    let (_, batches) = engine
      .get_sql_info(&[
        SqlInfo::FlightSqlServerTransaction as u32,
        SqlInfo::SqlTransactionsSupported as u32,
      ])
      .unwrap();
    let batch = &batches[0];
    assert_eq!(batch.num_rows(), 2);
    let names = batch
      .column(0)
      .as_any()
      .downcast_ref::<UInt32Array>()
      .unwrap();
    let values = batch
      .column(1)
      .as_any()
      .downcast_ref::<UnionArray>()
      .unwrap();
    for row in 0..batch.num_rows() {
      let value = values.value(row);
      if names.value(row) == SqlInfo::FlightSqlServerTransaction as u32 {
        let level = value.as_any().downcast_ref::<Int32Array>().unwrap();
        assert_eq!(level.value(0), 0, "FlightSqlServerTransaction");
      } else {
        assert_eq!(names.value(row), SqlInfo::SqlTransactionsSupported as u32);
        let supported = value.as_any().downcast_ref::<BooleanArray>().unwrap();
        assert!(!supported.value(0), "SqlTransactionsSupported");
      }
    }
  }

  #[test]
  fn test_get_xdbc_type_info_all() {
    let engine = create_test_engine();
    let (schema, batches) = engine.get_xdbc_type_info(None).unwrap();
    assert!(!schema.fields().is_empty());
    assert!(batches[0].num_rows() > 0);
  }

  /// Every advertised type name makes a column of the type its row says.
  #[tokio::test]
  async fn test_xdbc_type_names_create_the_types_they_advertise() {
    use arrow_array::cast::AsArray;
    use arrow_array::types::Int32Type;

    let store: Arc<dyn Store> = Arc::new(MemoryStore::new());
    let sql = crate::sql::SqlEngine::new(store.clone(), DEFAULT_CATALOG, DEFAULT_SCHEMA).await;
    let (_, batches) = create_test_engine().get_xdbc_type_info(None).unwrap();
    let rows = &batches[0];
    let column = |name: &str| rows.column_by_name(name).unwrap();
    let names = column("type_name").as_string::<i32>();
    let codes = column("data_type").as_primitive::<Int32Type>();
    let unsigned = column("unsigned_attribute").as_boolean();

    for row in 0..rows.num_rows() {
      let (name, unsigned) = (
        names.value(row),
        unsigned.is_valid(row) && unsigned.value(row),
      );
      let path = crate::DataPath::new(vec![format!("t{row}")]);
      let cmd = arrow_flight::sql::CommandStatementUpdate {
        query: format!("CREATE TABLE t{row} (c {name})"),
        transaction_id: None,
      };
      sql
        .execute_statement_update(&cmd)
        .await
        .unwrap_or_else(|e| panic!("{name}: {e}"));
      let schema = store.get_schema(&path).await.unwrap();
      let made = schema.field(0).data_type();
      let code = codes.value(row);
      let matches = match made {
        DataType::Int8 => code == XdbcDataType::XdbcTinyint as i32 && !unsigned,
        DataType::UInt8 => code == XdbcDataType::XdbcTinyint as i32 && unsigned,
        DataType::Int16 => code == XdbcDataType::XdbcSmallint as i32 && !unsigned,
        DataType::UInt16 => code == XdbcDataType::XdbcSmallint as i32 && unsigned,
        DataType::Int32 => code == XdbcDataType::XdbcInteger as i32 && !unsigned,
        DataType::UInt32 => code == XdbcDataType::XdbcInteger as i32 && unsigned,
        DataType::Int64 => code == XdbcDataType::XdbcBigint as i32 && !unsigned,
        DataType::UInt64 => code == XdbcDataType::XdbcBigint as i32 && unsigned,
        DataType::Float32 => code == XdbcDataType::XdbcReal as i32,
        DataType::Float64 => code == XdbcDataType::XdbcDouble as i32,
        DataType::Decimal128(..) => code == XdbcDataType::XdbcDecimal as i32,
        DataType::Boolean => code == XdbcDataType::XdbcBit as i32,
        DataType::Utf8 | DataType::Utf8View => code == XdbcDataType::XdbcVarchar as i32,
        DataType::Binary => code == XdbcDataType::XdbcVarbinary as i32,
        DataType::Date32 => code == XdbcDataType::XdbcDate as i32,
        DataType::Time64(_) => code == XdbcDataType::XdbcTime as i32,
        DataType::Timestamp(..) => code == XdbcDataType::XdbcTimestamp as i32,
        DataType::Interval(_) => code == XdbcDataType::XdbcInterval as i32,
        _ => false,
      };
      assert!(matches, "{name} (type {code}) made a {made} column");
    }
    assert_eq!(rows.num_rows(), 18);
  }

  #[test]
  fn test_xdbc_literals_and_create_params() {
    use arrow_array::cast::AsArray;

    let (_, batches) = create_test_engine().get_xdbc_type_info(None).unwrap();
    let rows = &batches[0];
    let column = |name: &str| rows.column_by_name(name).unwrap();
    let names = column("type_name").as_string::<i32>();
    let prefixes = column("literal_prefix").as_string::<i32>();
    let suffixes = column("literal_suffix").as_string::<i32>();
    let params = column("create_params").as_list::<i32>();
    for row in 0..rows.num_rows() {
      let name = names.value(row);
      let quoted = ["VARCHAR", "DATE", "TIME", "TIMESTAMP", "INTERVAL"].contains(&name);
      if quoted {
        assert_eq!((prefixes.value(row), suffixes.value(row)), ("'", "'"));
      } else if name != "BYTEA" {
        assert!(prefixes.is_null(row) && suffixes.is_null(row), "{name}");
      }
      assert_eq!(params.is_valid(row), name == "DECIMAL", "{name}");
    }
  }

  #[test]
  fn test_xdbc_type_info_filters_by_data_type() {
    use arrow_array::cast::AsArray;

    let engine = create_test_engine();
    let code = XdbcDataType::XdbcTinyint as i32;
    let (_, batches) = engine.get_xdbc_type_info(Some(code)).unwrap();
    let names = batches[0].column_by_name("type_name").unwrap();
    let names: Vec<_> = names.as_string::<i32>().iter().flatten().collect();
    assert_eq!(names, ["TINYINT", "TINYINT UNSIGNED"]);
  }

  #[tokio::test]
  async fn test_execute_metadata_query_table_types() {
    let engine = create_test_engine();
    let query = MetadataQuery::GetTableTypes;
    let (_, batches) = engine.execute_metadata_query(&query).await.unwrap();
    assert!(!batches.is_empty());
  }

  #[tokio::test]
  async fn test_execute_metadata_query_primary_keys() {
    let engine = create_test_engine();
    let query = MetadataQuery::GetPrimaryKeys {
      catalog: None,
      db_schema: None,
      table: "t".to_string(),
    };
    let (_, batches) = engine.execute_metadata_query(&query).await.unwrap();
    assert_eq!(batches[0].num_rows(), 0);
  }

  #[tokio::test]
  async fn test_execute_metadata_query_sql_info() {
    let engine = create_test_engine();
    let query = MetadataQuery::GetSqlInfo { info: vec![] };
    let (_, batches) = engine.execute_metadata_query(&query).await.unwrap();
    assert!(!batches.is_empty());
  }

  #[tokio::test]
  async fn test_execute_metadata_query_xdbc_type_info() {
    let engine = create_test_engine();
    let query = MetadataQuery::GetXdbcTypeInfo { data_type: None };
    let (_, batches) = engine.execute_metadata_query(&query).await.unwrap();
    assert!(batches[0].num_rows() > 0);
  }
}
