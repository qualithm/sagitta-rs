//! DataFusion catalog and schema providers for Store.
//!
//! Provides proper `catalog.schema.table` support for SQL queries.

use std::collections::hash_map::Entry;
use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, PoisonError, RwLock, RwLockReadGuard, RwLockWriteGuard};

use crate::DataPath;
use crate::Store;
use arrow_schema::SchemaRef;
use async_trait::async_trait;
use datafusion::catalog::{CatalogProvider, SchemaProvider};
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{Result as DfResult, plan_err};
use datafusion::datasource::{TableProvider, TableType, source_as_provider};
use datafusion::error::DataFusionError;
use datafusion::logical_expr::LogicalPlan;
use tracing::{debug, warn};

use crate::provider::StoreTableProvider;

/// Tables by name, with the store path each one reads.
type TablePaths = HashMap<String, DataPath>;

fn read<T>(lock: &RwLock<T>) -> RwLockReadGuard<'_, T> {
  lock.read().unwrap_or_else(PoisonError::into_inner)
}

/// Whether the view `table` reads a store table at one of `paths`. A view over
/// another view holds that one's plan, so this sees through any depth; a plan
/// that cannot be walked counts as reading them.
fn reads_any(table: &dyn TableProvider, paths: &[DataPath]) -> bool {
  let Some(plan) = table.get_logical_plan() else {
    return false;
  };
  let mut reads = false;
  let walked = plan.apply_with_subqueries(|node| {
    if let LogicalPlan::TableScan(scan) = node
      && let Ok(source) = source_as_provider(&scan.source)
      && let Some(stored) = source.downcast_ref::<StoreTableProvider>()
      && paths.contains(stored.path())
    {
      reads = true;
      return Ok(TreeNodeRecursion::Stop);
    }
    Ok(TreeNodeRecursion::Continue)
  });
  reads || walked.is_err()
}

/// The first of `prefixes` followed by `table` that `store` holds a dataset at.
async fn find_path(
  store: &dyn Store,
  prefixes: &[Vec<String>],
  table: &str,
) -> crate::Result<Option<DataPath>> {
  for prefix in prefixes {
    let mut segments = prefix.clone();
    segments.push(table.to_string());
    // A name no client could have written is not in the store.
    let Ok(path) = DataPath::try_new(segments) else {
      return Ok(None);
    };
    if store.contains(&path).await? {
      return Ok(Some(path));
    }
  }
  Ok(None)
}

fn write<T>(lock: &RwLock<T>) -> RwLockWriteGuard<'_, T> {
  lock.write().unwrap_or_else(PoisonError::into_inner)
}

/// A DataFusion CatalogProvider backed by Store.
///
/// This catalog provides access to tables stored in Store using
/// proper `catalog.schema.table` qualified names.
///
/// Its listing is a warm-up: a schema or table missing from it is looked up in
/// the store when a statement names it, so one the store created later, or
/// failed to list, still resolves.
pub struct StoreCatalog {
  store: Arc<dyn Store>,
  name: String,
  default_schema: String,
  schemas: RwLock<HashMap<String, Arc<StoreSchema>>>,
}

impl StoreCatalog {
  /// Create a new catalog with all tables from the store.
  ///
  /// Tables are organized by their DataPath:
  /// - `["table"]` → `{catalog}.{schema}.table`
  /// - `["schema", "table"]` → `{catalog}.schema.table`
  /// - `["catalog", "schema", "table"]` → `catalog.schema.table`
  ///
  /// A path of four or more segments has no SQL table and is left out.
  /// A store that fails to list its tables or schemas yields a catalog that
  /// does not list them, which logs a warning; they still resolve by name.
  /// [`Self::try_new`] returns the error instead.
  pub async fn new(store: Arc<dyn Store>, catalog_name: &str, default_schema: &str) -> Self {
    let catalog = Self::empty(store, catalog_name, default_schema);
    catalog.refresh().await;
    catalog
  }

  /// Like [`Self::new`], but returns the store's error when it fails to list
  /// its tables or schemas.
  ///
  /// # Errors
  ///
  /// Returns the error [`Store::list`] or [`Store::list_schemas`] returns.
  pub async fn try_new(
    store: Arc<dyn Store>,
    catalog_name: &str,
    default_schema: &str,
  ) -> crate::Result<Self> {
    let catalog = Self::empty(store, catalog_name, default_schema);
    let datasets = catalog.store.list(None).await?;
    let schemas = catalog.store.list_schemas().await?;
    catalog.relist(Some(datasets), Some(schemas));
    Ok(catalog)
  }

  fn empty(store: Arc<dyn Store>, catalog_name: &str, default_schema: &str) -> Self {
    Self {
      store,
      name: catalog_name.to_string(),
      default_schema: default_schema.to_string(),
      schemas: RwLock::new(HashMap::new()),
    }
  }

  /// List the store again, in place: tables and schemas it no longer holds go,
  /// new ones appear, and registered views and tables stay. What the store fails
  /// to list is logged and left as it was.
  pub(crate) async fn refresh(&self) {
    let datasets = self.store.list(None).await;
    let schemas = self.store.list_schemas().await;
    if let Err(error) = &datasets {
      warn!(%error, call = "list", "catalog_listing_failed");
    }
    if let Err(error) = &schemas {
      warn!(%error, call = "list_schemas", "catalog_listing_failed");
    }
    self.relist(datasets.ok(), schemas.ok());
  }

  fn relist(&self, datasets: Option<Vec<crate::Dataset>>, explicit: Option<Vec<String>>) {
    let complete = datasets.is_some() && explicit.is_some();
    let mut schemas = write(&self.schemas);
    if let Some(datasets) = datasets {
      let mut tables: HashMap<String, TablePaths> = HashMap::new();
      for ((schema, table), dataset) in Self::sql_tables(datasets, &self.name, &self.default_schema)
      {
        tables
          .entry(schema)
          .or_default()
          .insert(table, dataset.path);
      }
      for (name, schema) in schemas.iter() {
        *write(&schema.tables) = tables.remove(name).unwrap_or_default();
      }
      for (name, tables) in tables {
        let schema = self.store_schema(&name, tables);
        schemas.insert(name, Arc::new(schema));
      }
    }
    let explicit = explicit.unwrap_or_default();
    if complete {
      schemas.retain(|name, schema| explicit.contains(name) || !schema.is_empty());
    }
    for name in explicit.into_iter().chain([self.default_schema.clone()]) {
      if let Entry::Vacant(slot) = schemas.entry(name) {
        let schema = self.store_schema(slot.key(), TablePaths::new());
        slot.insert(Arc::new(schema));
      }
    }
  }

  /// `datasets` as the tables of `catalog_name`, by schema and table: the one
  /// listing `information_schema`, `GetTables` and `GetDbSchemas` all show.
  ///
  /// A dataset with no SQL table, or one under another catalog's name, is left
  /// out, since no query can reach it. Where two paths name one table, the one a
  /// query reads is listed and the other is logged.
  pub(crate) fn sql_tables(
    datasets: Vec<crate::Dataset>,
    catalog_name: &str,
    default_schema: &str,
  ) -> BTreeMap<(String, String), crate::Dataset> {
    let mut tables: BTreeMap<(String, String), crate::Dataset> = BTreeMap::new();
    for dataset in datasets {
      let Some((catalog, schema, table)) =
        Self::path_to_catalog_schema_table(&dataset.path, catalog_name, default_schema)
      else {
        continue;
      };
      if catalog != catalog_name {
        continue;
      }
      let prefixes = Self::schema_prefixes(&schema, catalog_name, default_schema);
      let rank = |path: &DataPath| {
        let segments = path.segments();
        let prefix = &segments[..segments.len() - 1];
        prefixes.iter().position(|p| p == prefix)
      };
      let key = (schema, table);
      let shadowed = match tables.get(&key) {
        Some(listed) if rank(&listed.path) <= rank(&dataset.path) => dataset,
        _ => match tables.insert(key.clone(), dataset) {
          Some(shadowed) => shadowed,
          None => continue,
        },
      };
      warn!(
        schema = key.0,
        table = key.1,
        path = %shadowed.path,
        "table_path_shadowed"
      );
    }
    tables
  }

  /// The path in `store` of the table a query of `schema.table` reads, if there
  /// is one.
  ///
  /// # Errors
  ///
  /// Returns the error [`Store::contains`] returns.
  pub(crate) async fn find_table(
    store: &dyn Store,
    catalog_name: &str,
    default_schema: &str,
    schema: &str,
    table: &str,
  ) -> crate::Result<Option<DataPath>> {
    let prefixes = Self::schema_prefixes(schema, catalog_name, default_schema);
    find_path(store, &prefixes, table).await
  }

  /// The registered views, as schema, name and columns, in name order.
  pub(crate) fn views(&self) -> Vec<(String, String, SchemaRef)> {
    let mut views = Vec::new();
    for (schema_name, schema) in read(&self.schemas).iter() {
      let tables = read(&schema.tables);
      for (name, view) in read(&schema.dynamic_tables).iter() {
        // A store table of the same name is what a query reads.
        if view.table_type() == TableType::View && !tables.contains_key(name) {
          views.push((schema_name.clone(), name.clone(), view.schema()));
        }
      }
    }
    views.sort_unstable_by(|a, b| (&a.0, &a.1).cmp(&(&b.0, &b.1)));
    views
  }

  /// Every path in `datasets` that names a table of `schema` in this catalog, two
  /// that name one table included.
  pub(crate) fn paths_in_schema(
    &self,
    datasets: Vec<crate::Dataset>,
    schema: &str,
  ) -> Vec<DataPath> {
    datasets
      .into_iter()
      .map(|dataset| dataset.path)
      .filter(|path| self.schema_table(path).is_some_and(|(s, _)| s == schema))
      .collect()
  }

  /// Forget the views registered in `schema`, and every view that reads one of
  /// the tables at `paths`.
  pub(crate) fn remove_views(&self, schema: &str, paths: &[DataPath]) {
    for (name, listed) in read(&self.schemas).iter() {
      write(&listed.dynamic_tables).retain(|_, table| {
        table.table_type() != TableType::View
          || (name != schema && !reads_any(table.as_ref(), paths))
      });
    }
  }

  fn store_schema(&self, name: &str, tables: TablePaths) -> StoreSchema {
    StoreSchema::new(self.store.clone(), tables.into_iter().collect()).with_store_lookup(
      Self::schema_prefixes(name, &self.name, &self.default_schema),
    )
  }

  /// List the table stored at `path`, and its schema, so both show up in
  /// `information_schema` before the next [`Self::refresh`].
  pub(crate) fn add_table(&self, path: &DataPath) {
    let Some((schema, table)) = self.schema_table(path) else {
      return;
    };
    let mut schemas = write(&self.schemas);
    let schema = schemas
      .entry(schema)
      .or_insert_with_key(|name| Arc::new(self.store_schema(name, TablePaths::new())));
    write(&schema.tables).insert(table, path.clone());
  }

  /// Stop listing the table stored at `path`.
  pub(crate) fn remove_table(&self, path: &DataPath) {
    if let Some((schema, table)) = self.schema_table(path)
      && let Some(schema) = read(&self.schemas).get(&schema)
    {
      write(&schema.tables).remove(&table);
    }
  }

  /// The schema and table `path` names in this catalog, if it names one.
  fn schema_table(&self, path: &DataPath) -> Option<(String, String)> {
    let (catalog, schema, table) =
      Self::path_to_catalog_schema_table(path, &self.name, &self.default_schema)?;
    (catalog == self.name).then_some((schema, table))
  }

  /// Whether `name` in `schema` is a registered view.
  pub(crate) fn is_view(&self, schema: &str, name: &str) -> bool {
    read(&self.schemas).get(schema).is_some_and(|schema| {
      let registered = read(&schema.dynamic_tables);
      let table = registered.get(name);
      table.is_some_and(|table| table.table_type() == TableType::View)
    })
  }

  /// Every [`DataPath`] prefix that [`Self::path_to_catalog_schema_table`] maps
  /// into `schema_name` of `catalog_name`, so a table name can be resolved back
  /// to its path.
  fn schema_prefixes(
    schema_name: &str,
    catalog_name: &str,
    default_schema: &str,
  ) -> Vec<Vec<String>> {
    let mut prefixes = vec![vec![schema_name.to_string()]];
    if schema_name == default_schema {
      prefixes.push(vec![]);
    }
    prefixes.push(vec![catalog_name.to_string(), schema_name.to_string()]);
    prefixes
  }

  /// Convert a DataPath to (catalog, schema, table) tuple.
  ///
  /// - `["table"]` → `(catalog_name, default_schema, "table")`
  /// - `["schema", "table"]` → `(catalog_name, "schema", "table")`
  /// - `["catalog", "schema", "table"]` → `("catalog", "schema", "table")`
  ///
  /// An empty path, or one of four or more segments, has no SQL table and
  /// maps to `None`: joining the extra segments into one table name would let
  /// two paths share a table.
  pub fn path_to_catalog_schema_table(
    path: &DataPath,
    catalog_name: &str,
    default_schema: &str,
  ) -> Option<(String, String, String)> {
    match path.segments() {
      [table] => Some((
        catalog_name.to_string(),
        default_schema.to_string(),
        table.clone(),
      )),
      [schema, table] => Some((catalog_name.to_string(), schema.clone(), table.clone())),
      [catalog, schema, table] => Some((catalog.clone(), schema.clone(), table.clone())),
      _ => None,
    }
  }
}

impl CatalogProvider for StoreCatalog {
  fn schema_names(&self) -> Vec<String> {
    read(&self.schemas).keys().cloned().collect()
  }

  /// Always a schema: one this catalog does not list may still hold tables in
  /// the store, which only a lookup by table name can tell. Nothing can be
  /// registered in such a schema.
  fn schema(&self, name: &str) -> Option<Arc<dyn SchemaProvider>> {
    if let Some(schema) = read(&self.schemas).get(name) {
      return Some(schema.clone());
    }
    let mut schema = self.store_schema(name, TablePaths::new());
    schema.unlisted = true;
    Some(Arc::new(schema))
  }
}

impl std::fmt::Debug for StoreCatalog {
  fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
    f.debug_struct("StoreCatalog")
      .field("name", &self.name)
      .field("schemas", &self.schema_names())
      .finish()
  }
}

/// A DataFusion SchemaProvider backed by Store.
///
/// This schema supports both Store tables and dynamically registered
/// views/tables.
pub struct StoreSchema {
  store: Arc<dyn Store>,
  /// Tables backed by Store
  tables: RwLock<TablePaths>,
  /// Path prefixes probed in the store for a table missing from `tables`, so a
  /// table created after this schema was built still resolves
  lookup_prefixes: Vec<Vec<String>>,
  /// Dynamically registered tables/views (not backed by Store)
  dynamic_tables: RwLock<HashMap<String, Arc<dyn TableProvider>>>,
  /// Whether the catalog does not list this schema, so a table registered in it
  /// would be lost
  unlisted: bool,
}

impl StoreSchema {
  /// Create a new schema provider with the given tables.
  pub fn new(store: Arc<dyn Store>, tables: Vec<(String, DataPath)>) -> Self {
    Self {
      store,
      tables: RwLock::new(tables.into_iter().collect()),
      lookup_prefixes: Vec::new(),
      dynamic_tables: RwLock::new(HashMap::new()),
      unlisted: false,
    }
  }

  /// Resolve a table missing from the initial listing by probing the store at
  /// each of `prefixes` followed by the table name, in order.
  #[must_use]
  pub fn with_store_lookup(mut self, prefixes: Vec<Vec<String>>) -> Self {
    self.lookup_prefixes = prefixes;
    self
  }

  /// Whether nothing is listed or registered here.
  fn is_empty(&self) -> bool {
    read(&self.tables).is_empty() && read(&self.dynamic_tables).is_empty()
  }

  /// The store path of a table created after this schema was built, if any.
  async fn lookup_in_store(&self, name: &str) -> DfResult<Option<DataPath>> {
    find_path(self.store.as_ref(), &self.lookup_prefixes, name)
      .await
      .map_err(|e| DataFusionError::External(Box::new(e)))
  }

  /// The table stored at `path` with its schema as it is now, or `None` when
  /// the store no longer holds it.
  async fn store_table(&self, path: DataPath) -> DfResult<Option<Arc<dyn TableProvider>>> {
    match StoreTableProvider::new(self.store.clone(), path).await {
      Ok(provider) => Ok(Some(Arc::new(provider))),
      Err(DataFusionError::External(e))
        if matches!(
          e.downcast_ref::<crate::Error>(),
          Some(crate::Error::NotFound(_))
        ) =>
      {
        Ok(None)
      }
      Err(e) => Err(e),
    }
  }
}

#[async_trait]
impl SchemaProvider for StoreSchema {
  fn table_names(&self) -> Vec<String> {
    let mut names: Vec<String> = read(&self.tables)
      .keys()
      .chain(read(&self.dynamic_tables).keys())
      .cloned()
      .collect();
    names.sort_unstable();
    names.dedup();
    names
  }

  async fn table(&self, name: &str) -> DfResult<Option<Arc<dyn TableProvider>>> {
    debug!(table = %name, "looking up table");

    // First check Store tables. One dropped behind this catalog's back is
    // listed but gone, and must not fail whoever walks the listing.
    let listed = read(&self.tables).get(name).cloned();
    if let Some(path) = listed
      && let Some(table) = self.store_table(path).await?
    {
      return Ok(Some(table));
    }

    // Then check dynamic tables (views)
    let registered = read(&self.dynamic_tables).get(name).cloned();
    if registered.is_some() {
      return Ok(registered);
    }

    // Finally ask the store, which may hold a table created since this schema
    // was built, e.g. by another node sharing the same backing catalog
    match self.lookup_in_store(name).await? {
      Some(path) => {
        debug!(table = %name, path = %path, "resolved table from store");
        self.store_table(path).await
      }
      None => Ok(None),
    }
  }

  fn table_exist(&self, name: &str) -> bool {
    read(&self.tables).contains_key(name) || read(&self.dynamic_tables).contains_key(name)
  }

  fn register_table(
    &self,
    name: String,
    table: Arc<dyn TableProvider>,
  ) -> DfResult<Option<Arc<dyn TableProvider>>> {
    debug!(table = %name, "registering dynamic table/view");
    if self.unlisted {
      return plan_err!("schema of '{name}' does not exist");
    }
    Ok(write(&self.dynamic_tables).insert(name, table))
  }

  fn deregister_table(&self, name: &str) -> DfResult<Option<Arc<dyn TableProvider>>> {
    debug!(table = %name, "deregistering table/view");
    write(&self.tables).remove(name);
    Ok(write(&self.dynamic_tables).remove(name))
  }
}

impl std::fmt::Debug for StoreSchema {
  fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
    f.debug_struct("StoreSchema")
      .field("tables", &self.table_names())
      .finish()
  }
}

#[cfg(test)]
mod tests {
  use super::*;
  use crate::MemoryStore;
  use arrow_array::RecordBatch;
  use arrow_array::builder::Int64Builder;
  use arrow_schema::{DataType, Field, Schema};

  use crate::metadata::{DEFAULT_CATALOG, DEFAULT_SCHEMA};

  async fn create_test_store() -> Arc<MemoryStore> {
    let store = Arc::new(MemoryStore::new());
    let schema = Arc::new(Schema::new(vec![
      Field::new("id", DataType::Int64, false),
      Field::new("value", DataType::Int64, false),
    ]));

    let mut id_builder = Int64Builder::new();
    let mut value_builder = Int64Builder::new();
    for i in 0..5 {
      id_builder.append_value(i);
      value_builder.append_value(i * 10);
    }

    let batch = RecordBatch::try_new(
      schema.clone(),
      vec![
        Arc::new(id_builder.finish()),
        Arc::new(value_builder.finish()),
      ],
    )
    .unwrap();

    // Table with 1 segment: public.simple
    store
      .put(
        DataPath::from(vec!["simple"]),
        schema.clone(),
        vec![batch.clone()],
      )
      .await
      .unwrap();

    // Table with 2 segments: myschema.users
    store
      .put(
        DataPath::from(vec!["myschema", "users"]),
        schema.clone(),
        vec![batch.clone()],
      )
      .await
      .unwrap();

    // Table with 3 segments: default.myschema.orders
    store
      .put(
        DataPath::from(vec!["default", "myschema", "orders"]),
        schema.clone(),
        vec![batch],
      )
      .await
      .unwrap();

    store
  }

  #[test]
  fn test_path_to_catalog_schema_table() {
    // 1 segment
    let (cat, schema, table) = StoreCatalog::path_to_catalog_schema_table(
      &DataPath::from(vec!["users"]),
      DEFAULT_CATALOG,
      DEFAULT_SCHEMA,
    )
    .unwrap();
    assert_eq!(cat, "default");
    assert_eq!(schema, "public");
    assert_eq!(table, "users");

    // 2 segments
    let (cat, schema, table) = StoreCatalog::path_to_catalog_schema_table(
      &DataPath::from(vec!["myschema", "users"]),
      DEFAULT_CATALOG,
      DEFAULT_SCHEMA,
    )
    .unwrap();
    assert_eq!(cat, "default");
    assert_eq!(schema, "myschema");
    assert_eq!(table, "users");

    // 3 segments
    let (cat, schema, table) = StoreCatalog::path_to_catalog_schema_table(
      &DataPath::from(vec!["mycat", "myschema", "orders"]),
      DEFAULT_CATALOG,
      DEFAULT_SCHEMA,
    )
    .unwrap();
    assert_eq!(cat, "mycat");
    assert_eq!(schema, "myschema");
    assert_eq!(table, "orders");

    // No segments: no table
    assert_eq!(
      StoreCatalog::path_to_catalog_schema_table(
        &DataPath::new(vec![]),
        DEFAULT_CATALOG,
        DEFAULT_SCHEMA,
      ),
      None
    );
  }

  #[test]
  fn test_four_segment_path_does_not_share_a_table_with_underscore_name() {
    let joined = StoreCatalog::path_to_catalog_schema_table(
      &DataPath::from(vec!["c", "s", "a", "b"]),
      DEFAULT_CATALOG,
      DEFAULT_SCHEMA,
    );
    let underscored = StoreCatalog::path_to_catalog_schema_table(
      &DataPath::from(vec!["c", "s", "a_b"]),
      DEFAULT_CATALOG,
      DEFAULT_SCHEMA,
    );
    assert_eq!(joined, None);
    assert_eq!(
      underscored,
      Some(("c".to_string(), "s".to_string(), "a_b".to_string()))
    );
    assert_ne!(joined, underscored);
  }

  #[tokio::test]
  async fn test_four_segment_path_is_not_a_sql_table() {
    let store: Arc<dyn Store> = Arc::new(MemoryStore::new());
    let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, false)]));
    for (segments, value) in [
      (vec!["c", "s", "a", "b"], 1_i64),
      (vec!["c", "s", "a_b"], 2),
    ] {
      let batch = RecordBatch::try_new(
        schema.clone(),
        vec![Arc::new(arrow_array::Int64Array::from(vec![value]))],
      )
      .unwrap();
      store
        .put(DataPath::from(segments), schema.clone(), vec![batch])
        .await
        .unwrap();
    }

    let catalog = StoreCatalog::new(store, "c", "s").await;
    let s = catalog.schema("s").unwrap();
    assert_eq!(s.table_names(), vec!["a_b".to_string()]);
    let table = s.table("a_b").await.unwrap().unwrap();
    let plan = table
      .scan(
        &datafusion::prelude::SessionContext::new().state(),
        None,
        &[],
        None,
      )
      .await
      .unwrap();
    let batches = datafusion::physical_plan::collect(
      plan,
      datafusion::prelude::SessionContext::new().task_ctx(),
    )
    .await
    .unwrap();
    let values = batches[0]
      .column(0)
      .as_any()
      .downcast_ref::<arrow_array::Int64Array>()
      .unwrap();
    assert_eq!(values.value(0), 2);
  }

  #[tokio::test]
  async fn test_catalog_schema_names() {
    let store = create_test_store().await;
    let catalog = StoreCatalog::new(store, DEFAULT_CATALOG, DEFAULT_SCHEMA).await;

    let schema_names = catalog.schema_names();
    assert!(schema_names.contains(&"public".to_string()));
    assert!(schema_names.contains(&"myschema".to_string()));
  }

  #[tokio::test]
  async fn test_schema_table_names() {
    let store = create_test_store().await;
    let catalog = StoreCatalog::new(store, DEFAULT_CATALOG, DEFAULT_SCHEMA).await;

    // Check public schema
    let public_schema = catalog.schema("public").unwrap();
    let public_tables = public_schema.table_names();
    assert!(public_tables.contains(&"simple".to_string()));

    // Check myschema
    let my_schema = catalog.schema("myschema").unwrap();
    let my_tables = my_schema.table_names();
    assert!(my_tables.contains(&"users".to_string()));
    assert!(my_tables.contains(&"orders".to_string()));
  }

  #[tokio::test]
  async fn test_schema_table_lookup() {
    let store = create_test_store().await;
    let catalog = StoreCatalog::new(store, DEFAULT_CATALOG, DEFAULT_SCHEMA).await;

    let schema = catalog.schema("public").unwrap();
    let table = schema.table("simple").await.unwrap();
    assert!(table.is_some());

    let missing = schema.table("nonexistent").await.unwrap();
    assert!(missing.is_none());
  }

  #[tokio::test]
  async fn test_schema_resolves_tables_created_after_build() {
    let store = create_test_store().await;
    let catalog = StoreCatalog::new(store.clone(), DEFAULT_CATALOG, DEFAULT_SCHEMA).await;
    let late = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));

    for path in [
      vec!["late_default"],
      vec!["myschema", "late_two"],
      vec!["default", "myschema", "late_three"],
    ] {
      store
        .put(DataPath::from(path), late.clone(), vec![])
        .await
        .unwrap();
    }

    let public = catalog.schema("public").unwrap();
    assert!(public.table("late_default").await.unwrap().is_some());
    let my_schema = catalog.schema("myschema").unwrap();
    assert!(my_schema.table("late_two").await.unwrap().is_some());
    assert!(my_schema.table("late_three").await.unwrap().is_some());
    assert!(my_schema.table("late_default").await.unwrap().is_none());
  }

  #[tokio::test]
  async fn test_schema_skips_a_listed_table_the_store_dropped() {
    let store = create_test_store().await;
    let catalog = StoreCatalog::new(store.clone(), DEFAULT_CATALOG, DEFAULT_SCHEMA).await;
    store.remove(&DataPath::from(vec!["simple"])).await.unwrap();

    let public = catalog.schema("public").unwrap();
    assert!(public.table_names().contains(&"simple".to_string()));
    assert!(public.table("simple").await.unwrap().is_none());
    assert!(public.table_type("simple").await.unwrap().is_none());
  }

  #[tokio::test]
  async fn test_refresh_follows_the_store() {
    let store = create_test_store().await;
    let catalog = StoreCatalog::new(store.clone(), DEFAULT_CATALOG, DEFAULT_SCHEMA).await;
    for path in [
      vec!["myschema", "users"],
      vec!["default", "myschema", "orders"],
    ] {
      store.remove(&DataPath::from(path)).await.unwrap();
    }
    store.create_schema("explicit").await.unwrap();
    catalog.refresh().await;

    let names = catalog.schema_names();
    assert!(!names.contains(&"myschema".to_string()), "{names:?}");
    assert!(names.contains(&"explicit".to_string()), "{names:?}");
    assert!(names.contains(&"public".to_string()), "{names:?}");
  }

  #[tokio::test]
  async fn test_failed_listings_are_made_up_for_by_lookups() {
    let store = Arc::new(crate::hook_store::HookStore::default());
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    let path = DataPath::from(vec!["metrics", "cpu"]);
    store.put(path, schema, vec![]).await.unwrap();
    let blip = || crate::Error::Unavailable("blip".to_string());
    store.fail_times("list", 1, blip);
    store.fail_times("list_schemas", 1, blip);

    let catalog = StoreCatalog::new(store.clone(), DEFAULT_CATALOG, DEFAULT_SCHEMA).await;
    assert_eq!(catalog.schema_names(), [DEFAULT_SCHEMA]);
    let metrics = catalog.schema("metrics").unwrap();
    assert!(metrics.table("cpu").await.unwrap().is_some());
    assert!(metrics.table("disk").await.unwrap().is_none());

    // A later listing that fails leaves what was listed in place.
    catalog.refresh().await;
    assert_eq!(catalog.schema_names().len(), 2);
    store.fail("list", blip);
    catalog.refresh().await;
    assert_eq!(catalog.schema_names().len(), 2);
    assert!(
      StoreCatalog::try_new(store, DEFAULT_CATALOG, DEFAULT_SCHEMA)
        .await
        .is_err()
    );
  }

  #[tokio::test]
  async fn test_unlisted_schema_takes_no_registrations() {
    let store = create_test_store().await;
    let catalog = StoreCatalog::new(store, DEFAULT_CATALOG, DEFAULT_SCHEMA).await;
    let public = catalog.schema("public").unwrap();
    let table = public.table("simple").await.unwrap().unwrap();
    let nowhere = catalog.schema("nowhere").unwrap();
    let refused = nowhere.register_table("t".to_string(), table.clone());
    assert!(refused.is_err());
    let replaced = public.register_table("t".to_string(), table).unwrap();
    assert!(replaced.is_none());
    assert!(!catalog.is_view("public", "t"), "a table is not a view");
  }

  #[tokio::test]
  async fn test_schema_without_store_lookup_ignores_late_tables() {
    let store = create_test_store().await;
    let schema = StoreSchema::new(store.clone(), vec![]);
    let late = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    store
      .put(DataPath::from(vec!["late"]), late, vec![])
      .await
      .unwrap();

    assert!(schema.table("late").await.unwrap().is_none());
  }
}
