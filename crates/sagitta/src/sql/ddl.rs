//! CREATE and DROP of tables, views and schemas.

use arrow_schema::SchemaRef;
use datafusion::common::SchemaReference;
use datafusion::logical_expr::{
  CreateCatalogSchema, CreateView, DdlStatement, DropCatalogSchema, DropTable, DropView,
};
use tracing::info;

use crate::DataPath;
use crate::sql::dml::{scanned_schemas, version_to_rewrite, write_back};
use crate::sql::engine::{CallerStore, SqlEngine};
use crate::sql::error::{SqlError, SqlResult, sql_error};
use crate::store::lock_table;

impl SqlEngine {
  /// Execute a DDL statement (CREATE TABLE, DROP TABLE, etc.).
  pub(super) async fn execute_ddl(
    &self,
    store: &CallerStore,
    ddl: &DdlStatement,
  ) -> SqlResult<(DataPath, i64)> {
    match ddl {
      DdlStatement::CreateMemoryTable(create) => {
        // Neither is stored or enforced, so refuse them rather than drop them unseen.
        if !create.column_defaults.is_empty() {
          return Err(SqlError::UnsupportedCommand(
            "column DEFAULT values in CREATE TABLE".to_string(),
          ));
        }
        if !create.constraints.is_empty() {
          return Err(SqlError::UnsupportedCommand(
            "PRIMARY KEY and UNIQUE constraints in CREATE TABLE".to_string(),
          ));
        }
        let path = self.table_path(store, &create.name).await?;
        let _write = lock_table(&path).await;

        // A view keeps its name until it is dropped.
        let is_view = self.is_view(store, &create.name);
        if is_view && create.or_replace {
          return Err(SqlError::InvalidCommand(format!(
            "'{}' is a view",
            create.name
          )));
        }
        // Check if table already exists
        if is_view || store.contains(&path).await? {
          if create.if_not_exists {
            info!(
                path = %path,
                "CREATE TABLE IF NOT EXISTS: table already exists, skipping"
            );
            return Ok((path, 0));
          }
          if !create.or_replace {
            return Err(SqlError::TableAlreadyExists(path.to_string()));
          }
          // OR REPLACE keeps the existing table until `put` overwrites it, so
          // the input may read it and a failure leaves it in place.
        }

        let planned = if create.or_replace {
          scanned_schemas(&create.input, &path)?
        } else {
          Vec::new()
        };
        let read_at = if planned.is_empty() {
          None
        } else {
          version_to_rewrite(store, &path, &planned).await?.0
        };

        // Get schema from the input plan
        let schema = create.input.schema();
        let arrow_schema: SchemaRef = schema.inner().clone();

        // Execute the input plan to get initial data (for CREATE TABLE AS SELECT)
        let ctx = self.statement_context(store).await?;
        let df = ctx
          .execute_logical_plan(create.input.as_ref().clone())
          .await
          .map_err(sql_error)?;

        let batches = df.collect().await.map_err(sql_error)?;

        let record_count: i64 = batches.iter().map(|b| b.num_rows() as i64).sum();

        // Store the table. Another server may have created it since the check.
        if create.or_replace {
          write_back(store, &path, read_at, arrow_schema, batches).await?;
        } else if !store
          .create_if_absent(path.clone(), arrow_schema, batches)
          .await?
        {
          if create.if_not_exists {
            return Ok((path, 0));
          }
          return Err(SqlError::TableAlreadyExists(path.to_string()));
        }

        self.catalog.add_table(&path);

        info!(
            path = %path,
            record_count,
            "CREATE TABLE executed"
        );

        Ok((path, record_count))
      }
      DdlStatement::DropTable(DropTable {
        name, if_exists, ..
      }) => {
        let path = self.table_path(store, name).await?;
        let _write = lock_table(&path).await;

        if !store.contains(&path).await? {
          if *if_exists {
            info!(
                path = %path,
                "DROP TABLE IF EXISTS: table does not exist, skipping"
            );
            return Ok((path, 0));
          }
          return Err(SqlError::TableNotFound(path.to_string()));
        }

        // Remove the table
        store.remove(&path).await?;

        self.catalog.remove_table(&path);

        info!(path = %path, "DROP TABLE executed");

        Ok((path, 0))
      }
      DdlStatement::CreateView(CreateView {
        name,
        input,
        or_replace,
        ..
      }) => {
        let view_name = name.to_string();
        let name = &self.full_name(store, name);

        // Register the view with DataFusion
        let ctx = self.ctx.clone();

        // A view may be replaced, a table may not
        if ctx.table_provider(name.clone()).await.is_ok() {
          if !*or_replace {
            return Err(SqlError::TableAlreadyExists(view_name.clone()));
          }
          if !self.is_view(store, name) {
            return Err(SqlError::InvalidCommand(format!(
              "'{view_name}' is not a view"
            )));
          }
        }

        // Create the view as a logical plan
        let df = ctx
          .execute_logical_plan(input.as_ref().clone())
          .await
          .map_err(sql_error)?;

        // Register the view
        ctx
          .register_table(name.clone(), df.into_view())
          .map_err(sql_error)?;

        info!(view_name = %view_name, "CREATE VIEW executed");

        Ok((DataPath::new(vec![view_name]), 0))
      }
      DdlStatement::DropView(DropView {
        name, if_exists, ..
      }) => {
        let view_name = name.to_string();
        let name = &self.full_name(store, name);
        let ctx = self.ctx.clone();

        if !self.is_view(store, name) {
          if ctx.table_provider(name.clone()).await.is_ok() {
            return Err(SqlError::InvalidCommand(format!(
              "'{view_name}' is not a view"
            )));
          }
          if *if_exists {
            info!(
                view_name = %view_name,
                "DROP VIEW IF EXISTS: view does not exist, skipping"
            );
            return Ok((DataPath::new(vec![view_name]), 0));
          }
          return Err(SqlError::TableNotFound(view_name.clone()));
        }

        // Deregister the view
        ctx
          .deregister_table(name.clone())
          .map_err(|e| SqlError::Internal(e.to_string()))?;

        info!(view_name = %view_name, "DROP VIEW executed");

        Ok((DataPath::new(vec![view_name]), 0))
      }
      DdlStatement::CreateCatalogSchema(CreateCatalogSchema {
        schema_name,
        if_not_exists,
        ..
      }) => {
        let schema_name_str = schema_name.to_string();

        if store.schema_exists(&schema_name_str).await? {
          if *if_not_exists {
            info!(
                schema_name = %schema_name_str,
                "CREATE SCHEMA IF NOT EXISTS: schema already exists, skipping"
            );
            return Ok((DataPath::new(vec![schema_name_str]), 0));
          }
          return Err(SqlError::TableAlreadyExists(format!(
            "schema '{schema_name_str}' already exists"
          )));
        }

        store.create_schema(&schema_name_str).await?;
        self.catalog.refresh().await;

        info!(
            schema_name = %schema_name_str,
            "CREATE SCHEMA executed"
        );

        Ok((DataPath::new(vec![schema_name_str]), 0))
      }
      DdlStatement::DropCatalogSchema(DropCatalogSchema {
        name,
        if_exists,
        cascade,
        ..
      }) => {
        let schema = name.schema_name().to_string();
        if let SchemaReference::Full { catalog, .. } = name
          && **catalog != *self.catalog_name
        {
          return Err(SqlError::InvalidCommand(format!(
            "catalog '{catalog}' does not exist"
          )));
        }
        if schema == self.default_schema {
          return Err(SqlError::InvalidCommand(format!(
            "cannot drop the default schema '{schema}'"
          )));
        }

        let paths = self
          .catalog
          .paths_in_schema(store.list(None).await?, &schema);
        let has_views = self.catalog.views().iter().any(|(s, ..)| *s == schema);
        if !*cascade && (has_views || !paths.is_empty()) {
          return Err(SqlError::InvalidCommand(format!(
            "schema '{schema}' is not empty; drop what it holds first, or use CASCADE"
          )));
        }
        for path in &paths {
          let _write = lock_table(path).await;
          match store.remove(path).await {
            // Another statement dropped it since the listing.
            Ok(()) => self.catalog.remove_table(path),
            Err(e) if matches!(e.kind(), crate::Error::NotFound(_)) => {
              self.catalog.remove_table(path);
            }
            Err(e) => return Err(e.into()),
          }
        }
        self.catalog.remove_views(&schema, &paths);

        // A schema may exist only through what it holds.
        let created = store.drop_schema(&schema).await?;
        if !created && !has_views && paths.is_empty() && !*if_exists {
          return Err(SqlError::TableNotFound(format!(
            "schema '{schema}' does not exist"
          )));
        }

        self.catalog.refresh().await;

        info!(
            schema_name = %schema,
            table_count = paths.len(),
            "DROP SCHEMA executed"
        );

        Ok((DataPath::new(vec![schema]), 0))
      }
      other => Err(SqlError::UnsupportedCommand(format!(
        "DDL statement not yet supported: {}",
        other.name()
      ))),
    }
  }
}

#[cfg(test)]
mod tests {
  use super::*;
  use crate::sql::testing::*;

  #[tokio::test]
  async fn test_update_path_refuses_external_tables_copy_and_set() {
    let engine = create_test_engine().await;
    let dir = tempfile::tempdir().unwrap();
    let secret = dir.path().join("secret.csv");
    std::fs::write(&secret, "secret\n").unwrap();
    let batch_size = engine.session_ctx().copied_config().batch_size();

    for sql in refused_statements(dir.path(), &secret)
      .into_iter()
      .filter(|sql| !sql.starts_with("CREATE VIEW") && !sql.starts_with("INSERT"))
    {
      let cmd = CommandStatementUpdate {
        query: sql.clone(),
        transaction_id: None,
      };
      assert!(
        engine.execute_statement_update(&cmd).await.is_err(),
        "update ran: {sql}"
      );
    }

    assert_untouched(&engine, dir.path(), batch_size).await;
  }

  #[tokio::test]
  async fn test_alter_table_quoted_identifiers_keep_their_case() {
    let (store, engine) = create_upsert_engine(&["id"], vec![vec![Some(1)]]).await;

    run_update(&engine, "ALTER TABLE test.m ADD COLUMN \"Name\" VARCHAR").await;
    assert_eq!(alter_columns(&store, "m").await, vec!["id", "Name"]);

    run_update(
      &engine,
      "ALTER TABLE test.m RENAME COLUMN \"Name\" TO \"Full Name\"",
    )
    .await;
    assert_eq!(alter_columns(&store, "m").await, vec!["id", "Full Name"]);

    run_update(&engine, "ALTER TABLE test.m DROP COLUMN \"Full Name\"").await;
    assert_eq!(alter_columns(&store, "m").await, vec!["id"]);
    assert_eq!(read_upsert_rows(&store).await, vec![vec![Some(1)]]);
  }

  #[tokio::test]
  async fn test_alter_table_applies_every_operation_in_order() {
    let (store, engine) = create_upsert_engine(&["id", "v"], vec![vec![Some(1), Some(10)]]).await;

    run_update(
      &engine,
      "ALTER TABLE test.m ADD COLUMN x BIGINT NULL, DROP COLUMN v, RENAME COLUMN x TO y",
    )
    .await;
    assert_eq!(alter_columns(&store, "m").await, vec!["id", "y"]);
    assert_eq!(read_upsert_rows(&store).await, vec![vec![Some(1), None]]);

    // IF NOT EXISTS and IF EXISTS skip what is already so.
    run_update(
      &engine,
      "ALTER TABLE test.m ADD COLUMN IF NOT EXISTS y BIGINT, DROP COLUMN IF EXISTS gone",
    )
    .await;
    assert_eq!(alter_columns(&store, "m").await, vec!["id", "y"]);
  }

  #[tokio::test]
  async fn test_alter_table_refusals_leave_the_table_unchanged() {
    let (store, engine) = create_upsert_engine(&["id", "v"], vec![vec![Some(1), Some(10)]]).await;

    for (query, unsupported) in [
      ("ALTER TABLE test.m ADD COLUMN z BIGINT DEFAULT 1", true),
      ("ALTER TABLE test.m RENAME TO other", true),
      ("ALTER TABLE IF EXISTS test.m ADD COLUMN z BIGINT", true),
      ("ALTER TABLE test.m ADD COLUMN z BIGINT NOT NULL", false),
      ("ALTER TABLE test.m ADD COLUMN v BIGINT", false),
      ("ALTER TABLE test.m RENAME COLUMN id TO v", false),
      ("ALTER TABLE test.m DROP COLUMN gone", false),
      ("ALTER TABLE test.m DROP COLUMN id, DROP COLUMN v", false),
      ("ALTER TABLE test.m ADD COLUMN z WHATEVER", false),
    ] {
      let result = try_update(&engine, query).await;
      if unsupported {
        assert!(
          matches!(result, Err(SqlError::UnsupportedCommand(_))),
          "{query}: {result:?}"
        );
      } else {
        assert!(
          matches!(
            result,
            Err(SqlError::InvalidCommand(_) | SqlError::SyntaxError(_))
          ),
          "{query}: {result:?}"
        );
      }
      assert_eq!(alter_columns(&store, "m").await, vec!["id", "v"], "{query}");
      assert_eq!(
        read_upsert_rows(&store).await,
        vec![vec![Some(1), Some(10)]],
        "{query}"
      );
    }
  }

  #[tokio::test]
  async fn test_create_table_refuses_defaults_and_constraints() {
    let (store, engine) = create_upsert_engine(&["id"], vec![]).await;

    for query in [
      "CREATE TABLE test.j (id INT, status VARCHAR DEFAULT 'new')",
      "CREATE TABLE test.j (id INT PRIMARY KEY, status VARCHAR)",
      "CREATE TABLE test.j (id INT UNIQUE)",
      "CREATE TABLE test.j (id INT, status VARCHAR, PRIMARY KEY (id))",
    ] {
      let result = try_update(&engine, query).await;
      assert!(
        matches!(result, Err(SqlError::UnsupportedCommand(_))),
        "{query}: {result:?}"
      );
      let path = DataPath::new(vec!["test".to_string(), "j".to_string()]);
      assert!(!store.contains(&path).await.unwrap(), "{query}");
    }
    run_update(
      &engine,
      "CREATE TABLE test.j (id INT NOT NULL, status VARCHAR)",
    )
    .await;
  }

  #[tokio::test]
  async fn test_alter_table_gives_the_types_create_table_gives() {
    let (store, engine) = create_upsert_engine(&["id"], vec![]).await;
    let columns = [
      "INT",
      "BIGINT",
      "SMALLINT",
      "TINYINT",
      "FLOAT",
      "DOUBLE",
      "DOUBLE PRECISION",
      "BOOLEAN",
      "VARCHAR",
      "VARCHAR(20)",
      "TEXT",
      "BYTEA",
      "DATE",
      "TIME",
      "TIMESTAMP",
      "TIMESTAMP WITH TIME ZONE",
      "DECIMAL(10,2)",
    ];
    let definitions: Vec<String> = columns
      .iter()
      .enumerate()
      .map(|(i, sql)| format!("c{i} {sql}"))
      .collect();

    run_update(
      &engine,
      &format!("CREATE TABLE test.created ({})", definitions.join(", ")),
    )
    .await;
    let adds: Vec<String> = definitions
      .iter()
      .map(|d| format!("ADD COLUMN {d}"))
      .collect();
    run_update(&engine, &format!("ALTER TABLE test.m {}", adds.join(", "))).await;

    let types = |name: &str| {
      let store = store.clone();
      let path = DataPath::new(vec!["test".to_string(), name.to_string()]);
      async move {
        let schema = store.get_schema(&path).await.unwrap();
        schema
          .fields()
          .iter()
          .filter(|f| f.name().starts_with('c'))
          .map(|f| (f.name().clone(), f.data_type().clone()))
          .collect::<Vec<_>>()
      }
    };
    let created = types("created").await;
    assert_eq!(created.len(), columns.len());
    assert_eq!(types("m").await, created);
  }

  #[tokio::test]
  async fn test_alter_table_keeps_the_schema_metadata() {
    use std::collections::HashMap;

    let store: Arc<dyn Store> = Arc::new(MemoryStore::new());
    let metadata = HashMap::from([("origin".to_string(), "pyarrow".to_string())]);
    let schema = Arc::new(Schema::new_with_metadata(
      vec![
        Field::new("id", DataType::Int64, true),
        Field::new("v", DataType::Int64, true),
      ],
      metadata.clone(),
    ));
    let path = DataPath::new(vec!["test".to_string(), "meta".to_string()]);
    store.put(path.clone(), schema, vec![]).await.unwrap();
    let engine = SqlEngine::new(store.clone(), DEFAULT_CATALOG, DEFAULT_SCHEMA).await;

    for statement in [
      "ALTER TABLE test.meta ADD COLUMN w BIGINT",
      "ALTER TABLE test.meta DROP COLUMN v",
      "ALTER TABLE test.meta RENAME COLUMN w TO x",
    ] {
      run_update(&engine, statement).await;
      let schema = store.get_schema(&path).await.unwrap();
      assert_eq!(schema.metadata(), &metadata, "{statement}");
    }
  }

  #[tokio::test]
  async fn test_alter_table_keeps_a_not_null_added_to_an_empty_table() {
    let (store, engine) = create_upsert_engine(&["id"], vec![]).await;
    run_update(&engine, "ALTER TABLE test.m ADD COLUMN n INTEGER NOT NULL").await;
    let path = DataPath::new(vec!["test".to_string(), "m".to_string()]);
    let schema = store.get_schema(&path).await.unwrap();
    assert!(!schema.field_with_name("n").unwrap().is_nullable());
  }

  #[tokio::test]
  async fn test_create_table() {
    let store = create_test_store().await;
    let engine = SqlEngine::new(store.clone(), DEFAULT_CATALOG, DEFAULT_SCHEMA).await;

    let cmd = CommandStatementUpdate {
      query: "CREATE TABLE new_table AS SELECT 1 as id, 'test' as name".to_string(),
      transaction_id: None,
    };
    let result = engine.execute_statement_update(&cmd).await.unwrap();
    assert_eq!(result.record_count, 1);

    // Verify the table was created
    let path = DataPath::new(vec!["new_table".to_string()]);
    assert!(store.contains(&path).await.unwrap());
  }

  #[tokio::test]
  async fn test_sql_refuses_invalid_table_name_segments() {
    let store = create_test_store().await;
    let engine = SqlEngine::new(store.clone(), DEFAULT_CATALOG, DEFAULT_SCHEMA).await;
    let before = store.list(None).await.unwrap().len();

    for name in [
      "\"a/b\"",
      "\"..\"",
      "\".\"",
      "\"a\\b\"",
      "\"a\u{202e}b\"",
      "\"a\u{1}b\"",
      "myschema.\"..\"",
    ] {
      for query in [
        format!("CREATE TABLE {name} AS SELECT 1 as id"),
        format!("CREATE TABLE {name} (id INT)"),
      ] {
        let cmd = CommandStatementUpdate {
          query: query.clone(),
          transaction_id: None,
        };
        match engine.execute_statement_update(&cmd).await {
          Err(SqlError::InvalidCommand(msg)) => {
            assert!(msg.contains("invalid table name"), "{query}: {msg}")
          }
          other => panic!("{query}: expected InvalidCommand, got {other:?}"),
        }
      }
      // A name that cannot be created names no table to write to or drop.
      for query in [
        format!("INSERT INTO {name} VALUES (1)"),
        format!("DROP TABLE {name}"),
      ] {
        let cmd = CommandStatementUpdate {
          query: query.clone(),
          transaction_id: None,
        };
        match engine.execute_statement_update(&cmd).await {
          Err(SqlError::InvalidCommand(_) | SqlError::TableNotFound(_)) => {}
          other => panic!("{query}: expected a refusal, got {other:?}"),
        }
      }
    }

    // An empty quoted identifier is refused, by the parser or the path check.
    let cmd = CommandStatementUpdate {
      query: "CREATE TABLE \"\" AS SELECT 1 as id".to_string(),
      transaction_id: None,
    };
    assert!(engine.execute_statement_update(&cmd).await.is_err());

    assert_eq!(store.list(None).await.unwrap().len(), before);
  }

  #[tokio::test]
  async fn test_create_table_qualified_name() {
    let store = create_test_store().await;
    let engine = SqlEngine::new(store.clone(), DEFAULT_CATALOG, DEFAULT_SCHEMA).await;

    let cmd = CommandStatementUpdate {
      query: "CREATE TABLE myschema.mytable AS SELECT 1 as id".to_string(),
      transaction_id: None,
    };
    let result = engine.execute_statement_update(&cmd).await.unwrap();
    assert_eq!(result.record_count, 1);

    // Verify the table was created with qualified path
    let path = DataPath::new(vec!["myschema".to_string(), "mytable".to_string()]);
    assert!(store.contains(&path).await.unwrap());
  }

  #[tokio::test]
  async fn test_create_table_if_not_exists() {
    let store = create_test_store().await;
    let engine = SqlEngine::new(store.clone(), DEFAULT_CATALOG, DEFAULT_SCHEMA).await;

    // First create
    let cmd = CommandStatementUpdate {
      query: "CREATE TABLE new_table AS SELECT 1 as id".to_string(),
      transaction_id: None,
    };
    engine.execute_statement_update(&cmd).await.unwrap();

    // Second create with IF NOT EXISTS should not error
    let cmd = CommandStatementUpdate {
      query: "CREATE TABLE IF NOT EXISTS new_table AS SELECT 1 as id".to_string(),
      transaction_id: None,
    };
    let result = engine.execute_statement_update(&cmd).await.unwrap();
    assert_eq!(result.record_count, 0); // 0 because table already exists
  }

  /// A store another server writes to: the table appears right after the engine looked for it.
  #[tokio::test]
  async fn test_create_table_never_overwrites_one_created_meanwhile() {
    let store = Arc::new(HookStore::default());
    let engine = SqlEngine::new(store.clone(), DEFAULT_CATALOG, DEFAULT_SCHEMA).await;
    store.hide_until_create();
    let create = async |query: &str| {
      let cmd = CommandStatementUpdate {
        query: query.to_string(),
        transaction_id: None,
      };
      engine.execute_statement_update(&cmd).await
    };
    create("CREATE TABLE other AS SELECT 1 AS id")
      .await
      .unwrap();

    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    let path = DataPath::new(vec!["late".to_string()]);
    store.inner.put(path, schema, vec![]).await.unwrap();
    let err = create("CREATE TABLE late AS SELECT 1 AS id")
      .await
      .unwrap_err();
    assert!(matches!(err, SqlError::TableAlreadyExists(_)), "{err}");
    let skipped = create("CREATE TABLE IF NOT EXISTS late AS SELECT 1 AS id").await;
    assert_eq!(skipped.unwrap().record_count, 0);
    let late = DataPath::new(vec!["late".to_string()]);
    assert_eq!(store.inner.get(&late).await.unwrap().total_records, Some(0));
  }

  #[tokio::test]
  async fn test_create_table_already_exists_error() {
    let store = create_test_store().await;
    let engine = SqlEngine::new(store.clone(), DEFAULT_CATALOG, DEFAULT_SCHEMA).await;

    // First create
    let cmd = CommandStatementUpdate {
      query: "CREATE TABLE new_table AS SELECT 1 as id".to_string(),
      transaction_id: None,
    };
    engine.execute_statement_update(&cmd).await.unwrap();

    // Second create without IF NOT EXISTS should error
    let cmd = CommandStatementUpdate {
      query: "CREATE TABLE new_table AS SELECT 2 as id".to_string(),
      transaction_id: None,
    };
    let result = engine.execute_statement_update(&cmd).await;
    assert!(matches!(result, Err(SqlError::TableAlreadyExists(_))));
  }

  #[tokio::test]
  async fn test_create_table_or_replace() {
    let store = create_test_store().await;
    let engine = SqlEngine::new(store.clone(), DEFAULT_CATALOG, DEFAULT_SCHEMA).await;

    // First create
    let cmd = CommandStatementUpdate {
      query: "CREATE TABLE new_table AS SELECT 1 as id".to_string(),
      transaction_id: None,
    };
    engine.execute_statement_update(&cmd).await.unwrap();

    // Create OR REPLACE should succeed
    let cmd = CommandStatementUpdate {
      query: "CREATE OR REPLACE TABLE new_table AS SELECT 2 as id".to_string(),
      transaction_id: None,
    };
    let result = engine.execute_statement_update(&cmd).await.unwrap();
    assert_eq!(result.record_count, 1);
  }

  #[tokio::test]
  async fn test_create_or_replace_reads_the_table_it_replaces() {
    let store = create_test_store().await;
    let engine = SqlEngine::new(store.clone(), DEFAULT_CATALOG, DEFAULT_SCHEMA).await;

    try_update(&engine, "CREATE TABLE r AS SELECT id FROM test.table")
      .await
      .unwrap();
    assert_eq!(table_ids(&store, "r").await, vec![1, 2, 3]);

    let count = try_update(
      &engine,
      "CREATE OR REPLACE TABLE r AS SELECT * FROM r WHERE id > 1",
    )
    .await
    .unwrap();
    assert_eq!(count, 2);
    assert_eq!(table_ids(&store, "r").await, vec![2, 3]);
  }

  #[tokio::test]
  async fn test_create_or_replace_failure_keeps_original() {
    let store = create_test_store().await;
    let engine = SqlEngine::new(store.clone(), DEFAULT_CATALOG, DEFAULT_SCHEMA).await;

    try_update(&engine, "CREATE TABLE r AS SELECT id FROM test.table")
      .await
      .unwrap();

    let result = try_update(
      &engine,
      "CREATE OR REPLACE TABLE r AS SELECT CAST('x' AS BIGINT) AS id",
    )
    .await;
    assert!(result.is_err(), "{result:?}");
    assert_eq!(table_ids(&store, "r").await, vec![1, 2, 3]);
  }

  #[tokio::test]
  async fn test_alter_table_put_failure_keeps_original() {
    let hook_store = Arc::new(HookStore::default());
    let store: Arc<dyn Store> = hook_store.clone();
    let engine = SqlEngine::new(store.clone(), DEFAULT_CATALOG, DEFAULT_SCHEMA).await;

    let path = DataPath::new(vec!["r".to_string()]);
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    let batch = RecordBatch::try_new(
      schema.clone(),
      vec![Arc::new(Int64Array::from(vec![1, 2, 3]))],
    )
    .unwrap();
    store.put(path.clone(), schema, vec![batch]).await.unwrap();

    hook_store.fail("put", || crate::Error::Internal("put refused".to_string()));
    let result = try_update(&engine, "ALTER TABLE r ADD COLUMN note VARCHAR").await;
    assert!(result.is_err(), "{result:?}");
    hook_store.restore();

    assert_eq!(store.get_schema(&path).await.unwrap().fields().len(), 1);
    assert_eq!(table_ids(&store, "r").await, vec![1, 2, 3]);
  }

  #[tokio::test]
  async fn test_views_survive_every_catalog_refresh() {
    let engine = create_test_engine().await;
    try_update(
      &engine,
      "CREATE VIEW vv AS SELECT id FROM test.\"table\" WHERE id > 1",
    )
    .await
    .unwrap();
    for statement in [
      "CREATE SCHEMA s2",
      "DROP SCHEMA s2",
      "DROP SCHEMA IF EXISTS missing",
    ] {
      try_update(&engine, statement).await.unwrap();
      assert_eq!(query_ids(&engine, "SELECT * FROM vv").await, [2, 3]);
    }
    engine.refresh_tables().await;
    assert_eq!(query_ids(&engine, "SELECT * FROM vv").await, [2, 3]);

    try_update(&engine, "DROP VIEW vv").await.unwrap();
    engine.refresh_tables().await;
    let gone = try_update(&engine, "INSERT INTO test.\"table\" SELECT id, id FROM vv").await;
    assert!(matches!(gone, Err(SqlError::TableNotFound(_))), "{gone:?}");
  }

  /// Every write reaches the table a query of the same name reads, however the statement and the
  /// stored path qualify it.
  #[tokio::test]
  async fn test_writes_reach_the_table_reads_do() {
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    let stored: [(&[&str], [&str; 3]); 2] = [
      (&["t"], ["t", "public.t", "\"default\".public.t"]),
      (&["public", "q"], ["q", "public.q", "\"default\".public.q"]),
    ];
    for (path, names) in stored {
      for name in names {
        let store: Arc<dyn Store> = Arc::new(MemoryStore::new());
        let batch = RecordBatch::try_new(
          schema.clone(),
          vec![Arc::new(Int64Array::from(vec![1, 2, 3]))],
        );
        store
          .put(
            DataPath::from(path.to_vec()),
            schema.clone(),
            vec![batch.unwrap()],
          )
          .await
          .unwrap();
        let engine = SqlEngine::new(store.clone(), DEFAULT_CATALOG, DEFAULT_SCHEMA).await;
        let select = format!("SELECT id FROM {name}");
        for (statement, ids) in [
          (format!("INSERT INTO {name} VALUES (4)"), vec![1, 2, 3, 4]),
          (
            format!("UPDATE {name} SET id = 9 WHERE id = 4"),
            vec![1, 2, 3, 9],
          ),
          (format!("DELETE FROM {name} WHERE id = 1"), vec![2, 3, 9]),
          (
            format!(
              "MERGE INTO {name} AS d USING (SELECT CAST(5 AS BIGINT) AS id) AS n ON d.id = n.id \
               WHEN NOT MATCHED THEN INSERT (id) VALUES (n.id)"
            ),
            vec![2, 3, 5, 9],
          ),
          (
            format!("INSERT INTO {name} (id) VALUES (5), (6) ON CONFLICT (id) DO NOTHING"),
            vec![2, 3, 5, 6, 9],
          ),
          (
            format!("ALTER TABLE {name} ADD COLUMN note VARCHAR"),
            vec![2, 3, 5, 6, 9],
          ),
          (format!("TRUNCATE TABLE {name}"), vec![]),
        ] {
          try_update(&engine, &statement)
            .await
            .unwrap_or_else(|e| panic!("{statement}: {e}"));
          assert_eq!(query_ids(&engine, &select).await, ids, "{statement}");
        }
        assert_eq!(store.list(None).await.unwrap().len(), 1, "{name}");
        try_update(&engine, &format!("DROP TABLE {name}"))
          .await
          .unwrap();
        assert!(store.list(None).await.unwrap().is_empty(), "{name}");
      }
    }
  }

  #[tokio::test]
  async fn test_one_name_never_makes_two_tables() {
    for (first, second) in [("x", "public.x"), ("public.x", "x")] {
      let store: Arc<dyn Store> = Arc::new(MemoryStore::new());
      let engine = SqlEngine::new(store.clone(), DEFAULT_CATALOG, DEFAULT_SCHEMA).await;
      try_update(&engine, &format!("CREATE TABLE {first} AS SELECT 1 AS id"))
        .await
        .unwrap();
      let again = try_update(&engine, &format!("CREATE TABLE {second} AS SELECT 2 AS id")).await;
      assert!(
        matches!(again, Err(SqlError::TableAlreadyExists(_))),
        "{again:?}"
      );
      let stored = store.list(None).await.unwrap();
      assert_eq!(stored.len(), 1);
      assert_eq!(stored[0].path, DataPath::from(vec!["x"]));
    }
    let engine = create_test_engine().await;
    let elsewhere = try_update(&engine, "CREATE TABLE other.s.x AS SELECT 1 AS id").await;
    assert!(
      matches!(elsewhere, Err(SqlError::InvalidCommand(_))),
      "{elsewhere:?}"
    );
  }

  #[tokio::test]
  async fn test_a_view_and_a_table_cannot_share_a_name() {
    let engine = create_test_engine().await;
    for (made, refused) in [
      (
        "CREATE VIEW v AS SELECT 1 AS id",
        "CREATE TABLE v AS SELECT 2 AS id",
      ),
      (
        "CREATE TABLE t AS SELECT 1 AS id",
        "CREATE VIEW t AS SELECT 2 AS id",
      ),
    ] {
      try_update(&engine, made).await.unwrap();
      let result = try_update(&engine, refused).await;
      assert!(
        matches!(result, Err(SqlError::TableAlreadyExists(_))),
        "{refused}: {result:?}"
      );
      let replace = refused.replace("CREATE", "CREATE OR REPLACE");
      let result = try_update(&engine, &replace).await;
      assert!(
        matches!(result, Err(SqlError::InvalidCommand(_))),
        "{replace}: {result:?}"
      );
    }
    try_update(&engine, "CREATE TABLE IF NOT EXISTS v AS SELECT 2 AS id")
      .await
      .unwrap();
    let write = try_update(&engine, "INSERT INTO v VALUES (3)").await;
    assert!(
      matches!(write, Err(SqlError::UnsupportedCommand(_))),
      "{write:?}"
    );
    let lost = try_update(&engine, "CREATE VIEW nowhere.v AS SELECT 1 AS id").await;
    assert!(matches!(lost, Err(SqlError::SyntaxError(_))), "{lost:?}");
  }

  #[tokio::test]
  async fn test_drop_schema_is_refused_while_it_holds_anything() {
    let store: Arc<dyn Store> = Arc::new(MemoryStore::new());
    let engine = SqlEngine::new(store.clone(), DEFAULT_CATALOG, DEFAULT_SCHEMA).await;
    for (create, drop) in [
      (
        "CREATE TABLE s.x AS SELECT CAST(1 AS BIGINT) AS id",
        "DROP TABLE s.x",
      ),
      (
        "CREATE VIEW s.x AS SELECT CAST(1 AS BIGINT) AS id",
        "DROP VIEW s.x",
      ),
    ] {
      try_update(&engine, "CREATE SCHEMA s").await.unwrap();
      try_update(&engine, create).await.unwrap();
      for refused in ["DROP SCHEMA s", "DROP SCHEMA IF EXISTS s RESTRICT"] {
        let err = try_update(&engine, refused).await.unwrap_err();
        assert!(matches!(err, SqlError::InvalidCommand(_)), "{err}");
        assert!(store.schema_exists("s").await.unwrap());
        assert_eq!(query_ids(&engine, "SELECT id FROM s.x").await, [1]);
      }
      try_update(&engine, drop).await.unwrap();
      try_update(&engine, "DROP SCHEMA s").await.unwrap();
      assert!(!store.schema_exists("s").await.unwrap());
    }
    let missing = try_update(&engine, "DROP SCHEMA s").await;
    assert!(
      matches!(missing, Err(SqlError::TableNotFound(_))),
      "{missing:?}"
    );
    try_update(&engine, "DROP SCHEMA IF EXISTS s")
      .await
      .unwrap();

    let default = try_update(&engine, "DROP SCHEMA public CASCADE").await;
    let err = default.unwrap_err().to_string();
    assert!(err.contains("default schema 'public'"), "{err}");
  }

  #[tokio::test]
  async fn test_drop_schema_cascade_takes_tables_and_the_views_over_them() {
    use datafusion::catalog::CatalogProvider;

    let store: Arc<dyn Store> = Arc::new(MemoryStore::new());
    let engine = SqlEngine::new(store.clone(), DEFAULT_CATALOG, DEFAULT_SCHEMA).await;
    for statement in [
      "CREATE SCHEMA s",
      "CREATE TABLE s.x AS SELECT CAST(1 AS BIGINT) AS id",
      "CREATE TABLE kept AS SELECT CAST(2 AS BIGINT) AS id",
      "CREATE VIEW s.inside AS SELECT id FROM kept",
      "CREATE VIEW over_x AS SELECT id FROM s.x",
      "CREATE VIEW over_over_x AS SELECT id FROM over_x",
      "CREATE VIEW filters_by_x AS SELECT id FROM kept WHERE id IN (SELECT id FROM s.x)",
      "CREATE VIEW over_kept AS SELECT id FROM kept",
      "DROP SCHEMA s CASCADE",
    ] {
      try_update(&engine, statement)
        .await
        .unwrap_or_else(|e| panic!("{statement}: {e}"));
    }
    for gone in ["s.x", "s.inside", "over_x", "over_over_x", "filters_by_x"] {
      let cmd = CommandStatementQuery {
        query: format!("SELECT * FROM {gone}"),
        transaction_id: None,
      };
      let result = engine.execute_statement_query(&cmd).await;
      assert!(
        matches!(result, Err(SqlError::TableNotFound(_))),
        "{gone}: {result:?}"
      );
    }
    assert_eq!(query_ids(&engine, "SELECT id FROM over_kept").await, [2]);
    assert_eq!(store.list(None).await.unwrap().len(), 1);
    assert!(!engine.catalog().schema_names().contains(&"s".to_string()));
  }

  #[tokio::test]
  async fn test_drop_schema_cascade_passes_a_table_already_gone() {
    let store = Arc::new(HookStore::default());
    let engine = SqlEngine::new(store.clone(), DEFAULT_CATALOG, DEFAULT_SCHEMA).await;
    let create = "CREATE TABLE s.x AS SELECT CAST(1 AS BIGINT) AS id";
    try_update(&engine, "CREATE SCHEMA s").await.unwrap();
    try_update(&engine, create).await.unwrap();
    // As when another statement drops it after this one lists the schema.
    store.fail_times("remove", 1, || crate::Error::NotFound("s/x".to_string()));
    try_update(&engine, "DROP SCHEMA s CASCADE").await.unwrap();
  }

  #[tokio::test]
  async fn test_drop_schema_takes_only_the_servers_catalog() {
    let store: Arc<dyn Store> = Arc::new(MemoryStore::new());
    let engine = SqlEngine::new(store.clone(), DEFAULT_CATALOG, DEFAULT_SCHEMA).await;
    try_update(&engine, "CREATE SCHEMA s").await.unwrap();
    let other = try_update(&engine, "DROP SCHEMA elsewhere.s").await;
    let err = other.unwrap_err().to_string();
    assert!(err.contains("catalog 'elsewhere' does not exist"), "{err}");
    assert!(store.schema_exists("s").await.unwrap());

    let own = format!("DROP SCHEMA {DEFAULT_CATALOG}.s");
    try_update(&engine, &own).await.unwrap();
    assert!(!store.schema_exists("s").await.unwrap());
  }

  #[tokio::test]
  async fn test_a_view_that_does_not_plan_is_not_reported_as_missing() {
    let engine = create_test_engine().await;
    let bad_column = "CREATE VIEW v AS SELECT nosuch FROM test.\"table\"";
    let err = try_update(&engine, bad_column).await.unwrap_err();
    assert!(
      matches!(&err, SqlError::SyntaxError(m) if m.contains("nosuch")),
      "{err:?}"
    );
  }

  #[tokio::test]
  async fn test_drop_schema_cascade_stops_at_a_failed_remove() {
    let store = Arc::new(HookStore::default());
    let engine = SqlEngine::new(store.clone(), DEFAULT_CATALOG, DEFAULT_SCHEMA).await;
    try_update(&engine, "CREATE SCHEMA s").await.unwrap();
    try_update(
      &engine,
      "CREATE TABLE s.x AS SELECT CAST(1 AS BIGINT) AS id",
    )
    .await
    .unwrap();
    store.fail("remove", || {
      crate::Error::PermissionDenied("not yours".to_string())
    });
    let refused = try_update(&engine, "DROP SCHEMA s CASCADE").await;
    assert!(
      matches!(
        refused,
        Err(SqlError::Store(crate::Error::PermissionDenied(_)))
      ),
      "{refused:?}"
    );
    assert!(store.schema_exists("s").await.unwrap());
    assert_eq!(query_ids(&engine, "SELECT id FROM s.x").await, [1]);
  }

  #[tokio::test]
  async fn test_drop_view_refuses_a_table() {
    let store = create_test_store().await;
    let engine = SqlEngine::new(store.clone(), DEFAULT_CATALOG, DEFAULT_SCHEMA).await;
    for statement in [
      "DROP VIEW test.\"table\"",
      "DROP VIEW IF EXISTS test.\"table\"",
    ] {
      let err = try_update(&engine, statement).await.unwrap_err();
      assert!(matches!(err, SqlError::InvalidCommand(_)), "{err}");
      assert!(err.to_string().contains("not a view"), "{err}");
    }
    assert_eq!(
      query_ids(&engine, "SELECT id FROM test.\"table\"").await,
      [1, 2, 3]
    );
  }

  #[tokio::test]
  async fn test_dropping_a_table_listed_at_startup_unlists_it() {
    let store = create_test_store().await;
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    store
      .put(DataPath::from(vec!["d"]), schema, vec![])
      .await
      .unwrap();
    let engine = SqlEngine::new(store.clone(), DEFAULT_CATALOG, DEFAULT_SCHEMA).await;
    let listed = |view: &'static str| {
      let query = format!("SELECT count(*) FROM information_schema.{view} WHERE table_name = 'd'");
      let engine = &engine;
      async move { query_ids(engine, &query).await }
    };
    assert_eq!(listed("tables").await, [1]);

    try_update(&engine, "DROP TABLE d").await.unwrap();
    assert_eq!(listed("tables").await, [0]);
    assert_eq!(listed("columns").await, [0]);
    let cmd = CommandStatementQuery {
      query: "SELECT * FROM d".to_string(),
      transaction_id: None,
    };
    let err = engine.execute_statement_query(&cmd).await.unwrap_err();
    assert!(matches!(err, SqlError::TableNotFound(_)), "{err}");

    try_update(&engine, "CREATE VIEW d AS SELECT CAST(1 AS BIGINT) AS id")
      .await
      .unwrap();
    assert_eq!(query_ids(&engine, "SELECT id FROM d").await, [1]);
    try_update(&engine, "DROP VIEW d").await.unwrap();
    try_update(&engine, "CREATE TABLE d AS SELECT CAST(7 AS BIGINT) AS id")
      .await
      .unwrap();
    assert_eq!(query_ids(&engine, "SELECT id FROM d").await, [7]);
    assert_eq!(listed("tables").await, [1]);

    // One the store drops on its own does not break the listing either.
    store.remove(&DataPath::from(vec!["d"])).await.unwrap();
    assert_eq!(listed("tables").await, [0]);
    assert_eq!(listed("columns").await, [0]);
  }

  #[tokio::test]
  async fn test_drop_table() {
    let store = create_test_store().await;
    let engine = SqlEngine::new(store.clone(), DEFAULT_CATALOG, DEFAULT_SCHEMA).await;

    // Create a table first
    let cmd = CommandStatementUpdate {
      query: "CREATE TABLE temp_table AS SELECT 1 as id".to_string(),
      transaction_id: None,
    };
    engine.execute_statement_update(&cmd).await.unwrap();

    let path = DataPath::new(vec!["temp_table".to_string()]);
    assert!(store.contains(&path).await.unwrap());

    // Drop the table
    let cmd = CommandStatementUpdate {
      query: "DROP TABLE temp_table".to_string(),
      transaction_id: None,
    };
    let result = engine.execute_statement_update(&cmd).await.unwrap();
    assert_eq!(result.record_count, 0);

    // Verify the table is gone
    assert!(!store.contains(&path).await.unwrap());
  }

  #[tokio::test]
  async fn test_drop_table_qualified_name() {
    let store = create_test_store().await;
    let engine = SqlEngine::new(store.clone(), DEFAULT_CATALOG, DEFAULT_SCHEMA).await;

    // Create a table with qualified name
    let cmd = CommandStatementUpdate {
      query: "CREATE TABLE myschema.temp AS SELECT 1 as id".to_string(),
      transaction_id: None,
    };
    engine.execute_statement_update(&cmd).await.unwrap();

    let path = DataPath::new(vec!["myschema".to_string(), "temp".to_string()]);
    assert!(store.contains(&path).await.unwrap());

    // Drop the table with qualified name
    let cmd = CommandStatementUpdate {
      query: "DROP TABLE myschema.temp".to_string(),
      transaction_id: None,
    };
    engine.execute_statement_update(&cmd).await.unwrap();

    assert!(!store.contains(&path).await.unwrap());
  }

  #[tokio::test]
  async fn test_drop_table_if_exists() {
    let engine = create_test_engine().await;

    // Drop non-existent table with IF EXISTS should not error
    let cmd = CommandStatementUpdate {
      query: "DROP TABLE IF EXISTS nonexistent".to_string(),
      transaction_id: None,
    };
    let result = engine.execute_statement_update(&cmd).await.unwrap();
    assert_eq!(result.record_count, 0);
  }

  #[tokio::test]
  async fn test_alter_table_add_column() {
    let store = Arc::new(MemoryStore::with_test_fixtures());
    let engine = SqlEngine::new(store.clone(), DEFAULT_CATALOG, DEFAULT_SCHEMA).await;

    // Create a table
    let create_query =
      "CREATE TABLE alter_test AS SELECT id, value FROM test.integers WHERE id < 5";
    let cmd = CommandStatementUpdate {
      query: create_query.to_string(),
      transaction_id: None,
    };
    engine.execute_statement_update(&cmd).await.unwrap();

    let path = DataPath::new(vec!["alter_test".to_string()]);

    // Verify initial schema
    let schema_before = store.get_schema(&path).await.unwrap();
    assert_eq!(schema_before.fields().len(), 2);

    // Add a new column
    let cmd = CommandStatementUpdate {
      query: "ALTER TABLE alter_test ADD COLUMN new_col VARCHAR".to_string(),
      transaction_id: None,
    };
    engine.execute_statement_update(&cmd).await.unwrap();

    // Verify schema has new column
    let schema_after = store.get_schema(&path).await.unwrap();
    assert_eq!(schema_after.fields().len(), 3);
    assert_eq!(schema_after.field(2).name(), "new_col");
    assert_eq!(schema_after.field(2).data_type(), &DataType::Utf8View);

    // Data should still be there with nulls in new column
    let batches: Vec<_> = {
      use futures::TryStreamExt;
      store
        .get_batches(&path)
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap()
    };
    let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(total_rows, 5);
  }

  #[tokio::test]
  async fn test_alter_table_add_column_without_keyword() {
    let store = Arc::new(MemoryStore::with_test_fixtures());
    let engine = SqlEngine::new(store.clone(), DEFAULT_CATALOG, DEFAULT_SCHEMA).await;

    // Create a table
    let create_query = "CREATE TABLE alter_test2 AS SELECT id FROM test.integers WHERE id < 3";
    let cmd = CommandStatementUpdate {
      query: create_query.to_string(),
      transaction_id: None,
    };
    engine.execute_statement_update(&cmd).await.unwrap();

    // Add without COLUMN keyword
    let cmd = CommandStatementUpdate {
      query: "ALTER TABLE alter_test2 ADD extra_col BIGINT".to_string(),
      transaction_id: None,
    };
    engine.execute_statement_update(&cmd).await.unwrap();

    let path = DataPath::new(vec!["alter_test2".to_string()]);
    let schema = store.get_schema(&path).await.unwrap();
    assert_eq!(schema.fields().len(), 2);
    assert_eq!(schema.field(1).name(), "extra_col");
  }

  #[tokio::test]
  async fn test_alter_table_drop_column() {
    let store = Arc::new(MemoryStore::with_test_fixtures());
    let engine = SqlEngine::new(store.clone(), DEFAULT_CATALOG, DEFAULT_SCHEMA).await;

    // Create a table with multiple columns
    let create_query = "CREATE TABLE drop_test AS SELECT id, value FROM test.integers WHERE id < 5";
    let cmd = CommandStatementUpdate {
      query: create_query.to_string(),
      transaction_id: None,
    };
    engine.execute_statement_update(&cmd).await.unwrap();

    let path = DataPath::new(vec!["drop_test".to_string()]);

    // Verify initial schema
    let schema_before = store.get_schema(&path).await.unwrap();
    assert_eq!(schema_before.fields().len(), 2);

    // Drop a column
    let cmd = CommandStatementUpdate {
      query: "ALTER TABLE drop_test DROP COLUMN value".to_string(),
      transaction_id: None,
    };
    engine.execute_statement_update(&cmd).await.unwrap();

    // Verify schema
    let schema_after = store.get_schema(&path).await.unwrap();
    assert_eq!(schema_after.fields().len(), 1);
    assert_eq!(schema_after.field(0).name(), "id");

    // Data should still be there
    let batches: Vec<_> = {
      use futures::TryStreamExt;
      store
        .get_batches(&path)
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap()
    };
    let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(total_rows, 5);
  }

  #[tokio::test]
  async fn test_alter_table_drop_last_column_fails() {
    let store = Arc::new(MemoryStore::with_test_fixtures());
    let engine = SqlEngine::new(store.clone(), DEFAULT_CATALOG, DEFAULT_SCHEMA).await;

    // Create a table with one column
    let create_query = "CREATE TABLE single_col AS SELECT id FROM test.integers WHERE id < 3";
    let cmd = CommandStatementUpdate {
      query: create_query.to_string(),
      transaction_id: None,
    };
    engine.execute_statement_update(&cmd).await.unwrap();

    // Try to drop the only column
    let cmd = CommandStatementUpdate {
      query: "ALTER TABLE single_col DROP COLUMN id".to_string(),
      transaction_id: None,
    };
    let result = engine.execute_statement_update(&cmd).await;

    assert!(result.is_err());
    let err = result.unwrap_err();
    assert!(matches!(err, SqlError::InvalidCommand(_)));
  }

  #[tokio::test]
  async fn test_alter_table_rename_column() {
    let store = Arc::new(MemoryStore::with_test_fixtures());
    let engine = SqlEngine::new(store.clone(), DEFAULT_CATALOG, DEFAULT_SCHEMA).await;

    // Create a table
    let create_query =
      "CREATE TABLE rename_test AS SELECT id, value FROM test.integers WHERE id < 5";
    let cmd = CommandStatementUpdate {
      query: create_query.to_string(),
      transaction_id: None,
    };
    engine.execute_statement_update(&cmd).await.unwrap();

    let path = DataPath::new(vec!["rename_test".to_string()]);

    // Verify initial schema
    let schema_before = store.get_schema(&path).await.unwrap();
    assert_eq!(schema_before.field(1).name(), "value");

    // Rename column
    let cmd = CommandStatementUpdate {
      query: "ALTER TABLE rename_test RENAME COLUMN value TO amount".to_string(),
      transaction_id: None,
    };
    engine.execute_statement_update(&cmd).await.unwrap();

    // Verify schema
    let schema_after = store.get_schema(&path).await.unwrap();
    assert_eq!(schema_after.fields().len(), 2);
    assert_eq!(schema_after.field(0).name(), "id");
    assert_eq!(schema_after.field(1).name(), "amount");

    // Data should still be there
    let batches: Vec<_> = {
      use futures::TryStreamExt;
      store
        .get_batches(&path)
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap()
    };
    let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(total_rows, 5);
  }

  #[tokio::test]
  async fn test_alter_table_rename_nonexistent_column() {
    let engine = create_fixture_engine().await;

    // Create a table
    let create_query = "CREATE TABLE rename_test2 AS SELECT id FROM test.integers WHERE id < 3";
    let cmd = CommandStatementUpdate {
      query: create_query.to_string(),
      transaction_id: None,
    };
    engine.execute_statement_update(&cmd).await.unwrap();

    // Try to rename nonexistent column
    let cmd = CommandStatementUpdate {
      query: "ALTER TABLE rename_test2 RENAME COLUMN nonexistent TO newname".to_string(),
      transaction_id: None,
    };
    let result = engine.execute_statement_update(&cmd).await;

    assert!(result.is_err());
    assert!(matches!(result.unwrap_err(), SqlError::InvalidCommand(_)));
  }

  #[tokio::test]
  async fn test_create_view_basic() {
    let engine = create_fixture_engine().await;

    // Create a view
    let cmd = CommandStatementUpdate {
      query: "CREATE VIEW test_view AS SELECT id, value FROM test.integers WHERE id < 10"
        .to_string(),
      transaction_id: None,
    };
    let result = engine.execute_statement_update(&cmd).await;
    assert!(result.is_ok());

    // Query the view
    let query_cmd = CommandStatementQuery {
      query: "SELECT * FROM test_view".to_string(),
      transaction_id: None,
    };
    let query_result = engine.execute_statement_query(&query_cmd).await.unwrap();
    assert_eq!(query_result.schema.fields().len(), 2);
  }

  #[tokio::test]
  async fn test_drop_view() {
    let engine = create_fixture_engine().await;

    // Create a view
    let cmd = CommandStatementUpdate {
      query: "CREATE VIEW drop_view_test AS SELECT * FROM test.integers".to_string(),
      transaction_id: None,
    };
    engine.execute_statement_update(&cmd).await.unwrap();

    // Drop the view
    let cmd = CommandStatementUpdate {
      query: "DROP VIEW drop_view_test".to_string(),
      transaction_id: None,
    };
    let result = engine.execute_statement_update(&cmd).await;
    assert!(result.is_ok());

    // Query should fail now
    let query_cmd = CommandStatementQuery {
      query: "SELECT * FROM drop_view_test".to_string(),
      transaction_id: None,
    };
    let query_result = engine.execute_statement_query(&query_cmd).await;
    assert!(query_result.is_err());
  }

  #[tokio::test]
  async fn test_drop_view_if_exists() {
    let engine = create_test_engine().await;

    // Drop non-existent view with IF EXISTS - should succeed
    let cmd = CommandStatementUpdate {
      query: "DROP VIEW IF EXISTS nonexistent_view".to_string(),
      transaction_id: None,
    };
    let result = engine.execute_statement_update(&cmd).await;
    assert!(result.is_ok());
  }

  #[tokio::test]
  async fn test_create_schema() {
    let engine = create_test_engine().await;

    // Create a schema (virtual for now)
    let cmd = CommandStatementUpdate {
      query: "CREATE SCHEMA new_schema".to_string(),
      transaction_id: None,
    };
    let result = engine.execute_statement_update(&cmd).await;
    assert!(result.is_ok());
  }

  #[tokio::test]
  async fn test_create_schema_if_not_exists() {
    let engine = create_test_engine().await;

    let cmd = CommandStatementUpdate {
      query: "CREATE SCHEMA IF NOT EXISTS another_schema".to_string(),
      transaction_id: None,
    };
    let result = engine.execute_statement_update(&cmd).await;
    assert!(result.is_ok());
  }

  #[tokio::test]
  async fn test_drop_schema() {
    let engine = create_test_engine().await;

    // Create then drop
    let cmd = CommandStatementUpdate {
      query: "CREATE SCHEMA temp_schema".to_string(),
      transaction_id: None,
    };
    engine.execute_statement_update(&cmd).await.unwrap();

    let cmd = CommandStatementUpdate {
      query: "DROP SCHEMA temp_schema".to_string(),
      transaction_id: None,
    };
    let result = engine.execute_statement_update(&cmd).await;
    assert!(result.is_ok());
  }

  #[tokio::test]
  async fn test_drop_schema_if_exists() {
    let engine = create_test_engine().await;

    let cmd = CommandStatementUpdate {
      query: "DROP SCHEMA IF EXISTS nonexistent_schema".to_string(),
      transaction_id: None,
    };
    let result = engine.execute_statement_update(&cmd).await;
    assert!(result.is_ok());
  }

  #[tokio::test]
  async fn test_create_schema_duplicate_error() {
    let engine = create_test_engine().await;

    let cmd = CommandStatementUpdate {
      query: "CREATE SCHEMA dupschema".to_string(),
      transaction_id: None,
    };
    engine.execute_statement_update(&cmd).await.unwrap();

    let cmd2 = CommandStatementUpdate {
      query: "CREATE SCHEMA dupschema".to_string(),
      transaction_id: None,
    };
    let result = engine.execute_statement_update(&cmd2).await;
    assert!(matches!(result, Err(SqlError::TableAlreadyExists(_))));
  }

  #[tokio::test]
  async fn test_drop_schema_not_found_error() {
    let engine = create_test_engine().await;

    let cmd = CommandStatementUpdate {
      query: "DROP SCHEMA nosuchschema".to_string(),
      transaction_id: None,
    };
    let result = engine.execute_statement_update(&cmd).await;
    assert!(result.is_err());
  }

  #[tokio::test]
  async fn test_create_or_replace_view() {
    let engine = create_test_engine().await;

    let cmd = CommandStatementUpdate {
      query: "CREATE VIEW v1 AS SELECT id FROM test.\"table\"".to_string(),
      transaction_id: None,
    };
    engine.execute_statement_update(&cmd).await.unwrap();

    let cmd2 = CommandStatementUpdate {
      query: "CREATE OR REPLACE VIEW v1 AS SELECT id FROM test.\"table\"".to_string(),
      transaction_id: None,
    };
    assert!(engine.execute_statement_update(&cmd2).await.is_ok());
  }

  #[tokio::test]
  async fn test_create_view_already_exists_error() {
    let engine = create_test_engine().await;

    let cmd = CommandStatementUpdate {
      query: "CREATE VIEW dupview AS SELECT id FROM test.\"table\"".to_string(),
      transaction_id: None,
    };
    engine.execute_statement_update(&cmd).await.unwrap();

    let cmd2 = CommandStatementUpdate {
      query: "CREATE VIEW dupview AS SELECT id FROM test.\"table\"".to_string(),
      transaction_id: None,
    };
    let result = engine.execute_statement_update(&cmd2).await;
    assert!(matches!(result, Err(SqlError::TableAlreadyExists(_))));
  }

  #[tokio::test]
  async fn test_drop_view_not_found_error() {
    let engine = create_test_engine().await;

    let cmd = CommandStatementUpdate {
      query: "DROP VIEW nosuchview".to_string(),
      transaction_id: None,
    };
    let result = engine.execute_statement_update(&cmd).await;
    assert!(matches!(result, Err(SqlError::TableNotFound(_))));
  }
}
