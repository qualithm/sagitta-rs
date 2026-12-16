//! What each SQL statement leaves in the table, read back over Flight SQL: a statement that
//! succeeds and reports a count can still have lost or duplicated rows.

mod common;

use common::Server;

/// `t` has a nullable column and a duplicated key.
const CREATE: &str = "CREATE TABLE t AS SELECT * FROM (VALUES \
  (1, 'a'), (2, 'b'), (2, NULL), (3, NULL)) AS v(id, name)";
const ROWS: [&str; 4] = ["1|a", "2|NULL", "2|b", "3|NULL"];

/// Statements run in order on a fresh `t`, then every row it must hold.
type Case = (&'static [&'static str], &'static [&'static str]);

const CASES: &[Case] = &[
  (&[], &ROWS),
  (
    &["INSERT INTO t VALUES (4, NULL), (1, 'a')"],
    &["1|a", "1|a", "2|NULL", "2|b", "3|NULL", "4|NULL"],
  ),
  (
    &["INSERT INTO t SELECT id + 10, name FROM t WHERE name IS NULL"],
    &["12|NULL", "13|NULL", "1|a", "2|NULL", "2|b", "3|NULL"],
  ),
  (
    &["INSERT OVERWRITE t SELECT id, name FROM t WHERE id = 2"],
    &["2|NULL", "2|b"],
  ),
  (
    &["UPDATE t SET name = 'x' WHERE id = 2"],
    &["1|a", "2|x", "2|x", "3|NULL"],
  ),
  (
    &["UPDATE t SET name = NULL WHERE name = 'a'"],
    &["1|NULL", "2|NULL", "2|b", "3|NULL"],
  ),
  // A NULL is neither equal nor unequal to 'a', so its row stays.
  (
    &["DELETE FROM t WHERE name <> 'a'"],
    &["1|a", "2|NULL", "3|NULL"],
  ),
  (&["DELETE FROM t WHERE id = 2"], &["1|a", "3|NULL"]),
  (&["DELETE FROM t"], &[]),
  (&["TRUNCATE TABLE t"], &[]),
  (
    &[
      "CREATE TABLE s AS SELECT * FROM (VALUES (2, 'm'), (5, NULL)) AS v(id, name)",
      "MERGE INTO t USING s ON t.id = s.id \
       WHEN MATCHED THEN UPDATE SET name = s.name \
       WHEN NOT MATCHED THEN INSERT (id, name) VALUES (s.id, s.name)",
    ],
    &["1|a", "2|m", "2|m", "3|NULL", "5|NULL"],
  ),
  (
    &["INSERT INTO t VALUES (3, 'c'), (7, NULL) \
       ON CONFLICT (id) DO UPDATE SET name = excluded.name"],
    &["1|a", "2|NULL", "2|b", "3|c", "7|NULL"],
  ),
  (
    &["INSERT INTO t VALUES (3, 'c'), (7, NULL) ON CONFLICT (id) DO NOTHING"],
    &["1|a", "2|NULL", "2|b", "3|NULL", "7|NULL"],
  ),
  (
    &["CREATE OR REPLACE TABLE t AS SELECT id FROM t WHERE name IS NULL"],
    &["2", "3"],
  ),
  (
    &["CREATE TABLE IF NOT EXISTS t AS SELECT 9 AS id, 'z' AS name"],
    &ROWS,
  ),
  (
    &["ALTER TABLE t ADD COLUMN note VARCHAR"],
    &["1|a|NULL", "2|NULL|NULL", "2|b|NULL", "3|NULL|NULL"],
  ),
  (&["ALTER TABLE t RENAME COLUMN name TO label"], &ROWS),
  (&["ALTER TABLE t DROP COLUMN name"], &["1", "2", "2", "3"]),
  (&["CREATE VIEW v AS SELECT id FROM t", "DROP VIEW v"], &ROWS),
  (&["CREATE SCHEMA other", "DROP SCHEMA other"], &ROWS),
];

#[tokio::test]
async fn each_statement_leaves_exactly_its_rows() {
  for (statements, expected) in CASES {
    let server = Server::start().await;
    let mut sql = server.sql("ada").await;
    sql.run(CREATE).await;
    for statement in *statements {
      sql.run(statement).await;
    }
    assert_eq!(
      sql.rows("SELECT * FROM t").await,
      *expected,
      "{statements:?}"
    );
  }
}

#[tokio::test]
async fn a_refused_statement_leaves_the_table_as_it_was() {
  let server = Server::start().await;
  let mut sql = server.sql("ada").await;
  sql.run(CREATE).await;
  for statement in [
    "REPLACE INTO t VALUES (1, 'z')",
    "CREATE TABLE t AS SELECT 9 AS id, 'z' AS name",
    "INSERT INTO t VALUES ('not a number', 'z')",
    "UPDATE t SET missing = 1",
    "ALTER TABLE t DROP COLUMN missing",
  ] {
    let refused = sql.try_run(statement).await;
    assert!(refused.is_err(), "{statement}");
    assert_eq!(sql.rows("SELECT * FROM t").await, ROWS, "{statement}");
  }
}

#[tokio::test]
async fn a_view_survives_create_schema_and_follows_its_table() {
  let server = Server::start().await;
  let (mut ada, mut bob) = (server.sql("ada").await, server.sql("bob").await);
  ada.run(CREATE).await;
  ada
    .run("CREATE VIEW v AS SELECT id FROM t WHERE name IS NULL")
    .await;
  bob.run("CREATE SCHEMA other").await;
  assert_eq!(ada.rows("SELECT * FROM v").await, ["2", "3"]);
  bob.run("INSERT INTO t VALUES (8, NULL)").await;
  assert_eq!(ada.rows("SELECT * FROM v").await, ["2", "3", "8"]);
  ada.run("DROP VIEW v").await;
  assert!(bob.try_rows("SELECT * FROM v").await.is_err());
}
