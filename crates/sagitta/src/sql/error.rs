//! SQL errors: what a failed statement reports, and the Flight status it becomes.

use arrow_flight::error::FlightError;
use arrow_schema::ArrowError;
use datafusion::error::DataFusionError;
use datafusion::prelude::SessionContext;
use datafusion::sql::parser::Statement as DfStatement;
use datafusion::sql::planner::object_name_to_table_reference;
use datafusion::sql::sqlparser::ast::Statement as SqlStatement;

use crate::error::{ERROR_DOMAIN, ErrorReason, limit_error};

/// Result type for SQL operations.
/// Result type for SQL operations.
pub type SqlResult<T> = std::result::Result<T, SqlError>;

/// Errors that can occur during SQL operations.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum SqlError {
  /// Invalid SQL command format.
  #[error("invalid command: {0}")]
  InvalidCommand(String),

  /// Unsupported SQL command.
  #[error("unsupported command: {0}")]
  UnsupportedCommand(String),

  /// SQL syntax error.
  #[error("sql syntax error: {0}")]
  SyntaxError(String),

  /// Table not found.
  #[error("table not found: {0}")]
  TableNotFound(String),

  /// Table already exists.
  #[error("table already exists: {0}")]
  TableAlreadyExists(String),

  /// Statement handle unknown or expired.
  #[error("statement not found: {0}")]
  StatementNotFound(String),

  /// Prepared statement not found.
  #[error("prepared statement not found: {0}")]
  PreparedStatementNotFound(String),

  /// The statement or action names a transaction or savepoint; neither is supported.
  #[error("transactions are not supported")]
  TransactionsUnsupported,

  /// Internal error.
  #[error("internal error: {0}")]
  Internal(String),

  /// Arrow error.
  #[error("arrow error: {0}")]
  Arrow(#[from] ArrowError),

  /// Query execution error.
  #[error("query execution error: {0}")]
  QueryExecution(String),

  /// The statement needs more of something than it may have. sagitta's own limits are
  /// [`Store`](Self::Store) errors whose reason names the limit.
  #[error("resource exhausted: {0}")]
  ResourceExhausted(String),

  /// The caller may not run the statement.
  #[error("permission denied: {0}")]
  PermissionDenied(String),

  /// The statement needs an authenticated caller.
  #[error("unauthenticated: {0}")]
  Unauthenticated(String),

  /// Something the statement needs is unreachable for now; the client may retry.
  #[error("unavailable: {0}")]
  Unavailable(String),

  /// The statement was cancelled before it finished.
  #[error("cancelled: {0}")]
  Cancelled(String),

  /// The result's columns changed after `GetFlightInfo` advertised them.
  #[error("result schema changed since GetFlightInfo; request the flight again")]
  SchemaChanged,

  /// The store failed or refused the statement; its gRPC status is the store error's. An
  /// interceptor returns an error with a reason of its own through this: see
  /// [`Error::with_reason`](crate::Error::with_reason).
  #[error(transparent)]
  Store(#[from] crate::Error),
}

impl SqlError {
  /// The reason sagitta sends with this error, under [`ERROR_DOMAIN`](crate::ERROR_DOMAIN), where
  /// its gRPC code alone does not tell it from another.
  fn reason(&self) -> Option<&'static str> {
    Some(match self {
      SqlError::InvalidCommand(_) => "INVALID_COMMAND",
      SqlError::SyntaxError(_) => "INVALID_STATEMENT",
      SqlError::UnsupportedCommand(_) => "UNSUPPORTED_COMMAND",
      SqlError::TransactionsUnsupported => "TRANSACTIONS_UNSUPPORTED",
      SqlError::TableNotFound(_) => "TABLE_NOT_FOUND",
      SqlError::TableAlreadyExists(_) => "TABLE_ALREADY_EXISTS",
      SqlError::StatementNotFound(_) => "STATEMENT_NOT_FOUND",
      SqlError::PreparedStatementNotFound(_) => "PREPARED_STATEMENT_NOT_FOUND",
      SqlError::SchemaChanged => "SCHEMA_CHANGED",
      SqlError::Internal(_)
      | SqlError::Arrow(_)
      | SqlError::QueryExecution(_)
      | SqlError::ResourceExhausted(_)
      | SqlError::PermissionDenied(_)
      | SqlError::Unauthenticated(_)
      | SqlError::Unavailable(_)
      | SqlError::Cancelled(_)
      | SqlError::Store(_) => return None,
    })
  }
}

impl From<SqlError> for tonic::Status {
  fn from(err: SqlError) -> Self {
    let reason = err.reason();
    let status = match err {
      SqlError::InvalidCommand(msg) => tonic::Status::invalid_argument(msg),
      SqlError::UnsupportedCommand(msg) => tonic::Status::unimplemented(msg),
      SqlError::SyntaxError(msg) => tonic::Status::invalid_argument(msg),
      SqlError::TableNotFound(msg) => tonic::Status::not_found(msg),
      SqlError::TableAlreadyExists(msg) => tonic::Status::already_exists(msg),
      SqlError::StatementNotFound(msg) => tonic::Status::not_found(msg),
      SqlError::PreparedStatementNotFound(msg) => tonic::Status::not_found(msg),
      SqlError::TransactionsUnsupported => {
        tonic::Status::unimplemented(SqlError::TransactionsUnsupported.to_string())
      }
      SqlError::Internal(msg) => crate::error::internal_status(msg),
      SqlError::Arrow(e) => crate::error::internal_status(e),
      SqlError::QueryExecution(msg) => crate::error::internal_status(msg),
      SqlError::ResourceExhausted(msg) => tonic::Status::resource_exhausted(msg),
      SqlError::PermissionDenied(msg) => tonic::Status::permission_denied(msg),
      SqlError::Unauthenticated(msg) => tonic::Status::unauthenticated(msg),
      SqlError::Unavailable(msg) => tonic::Status::unavailable(msg),
      SqlError::Cancelled(msg) => tonic::Status::cancelled(msg),
      SqlError::SchemaChanged => {
        tonic::Status::failed_precondition(SqlError::SchemaChanged.to_string())
      }
      SqlError::Store(e) => tonic::Status::from(e),
    };
    match reason {
      Some(reason) => ErrorReason::new(reason, ERROR_DOMAIN).attach(&status),
      None => status,
    }
  }
}

/// A DataFusion failure as a SQL error: an error a store or an interceptor raised inside it keeps
/// its kind, running out of memory or disk is resource exhausted, and a statement DataFusion
/// cannot plan is the caller's fault. Anything else is internal, since its message may quote
/// stored values.
pub(super) fn sql_error(e: DataFusionError) -> SqlError {
  if let Some(carried) = carried_error(&e) {
    return carried;
  }
  match e.find_root() {
    DataFusionError::ResourcesExhausted(msg) => limit_error("QUERY_MEMORY_LIMIT", msg).into(),
    DataFusionError::Plan(_) | DataFusionError::SQL(..) | DataFusionError::SchemaError(..) => {
      SqlError::SyntaxError(e.to_string())
    }
    _ => SqlError::QueryExecution(e.to_string()),
  }
}

/// A DataFusion failure as a store error, of the kind [`sql_error`] gives it.
pub(crate) fn store_error(e: DataFusionError) -> crate::Error {
  use crate::Error;
  match sql_error(e) {
    SqlError::Store(e) => e,
    SqlError::InvalidCommand(m) | SqlError::SyntaxError(m) => Error::InvalidRequest(m),
    SqlError::UnsupportedCommand(m) => Error::Unimplemented(m),
    SqlError::ResourceExhausted(m) => Error::ResourceExhausted(m),
    SqlError::PermissionDenied(m) => Error::PermissionDenied(m),
    SqlError::Unauthenticated(m) => Error::Unauthenticated(m),
    SqlError::Unavailable(m) => Error::Unavailable(m),
    SqlError::Cancelled(m) => Error::Cancelled(m),
    other => Error::Internal(other.to_string()),
  }
}

/// The error planning `query` in `session` failed with, as the caller's error: [`sql_error`],
/// except that an unknown table is not found, and any other failure not from the store is the
/// statement's fault. Planning reads no stored rows, so the message quotes only the caller's own
/// statement.
pub(super) async fn planning_error(
  session: &SessionContext,
  query: &str,
  e: DataFusionError,
) -> SqlError {
  let store_failed = matches!(e.find_root(), DataFusionError::External(_));
  match sql_error(e) {
    SqlError::SyntaxError(msg) | SqlError::QueryExecution(msg) if !store_failed => {
      match missing_table(session, query).await {
        Some(table) => SqlError::TableNotFound(table),
        None => SqlError::SyntaxError(msg),
      }
    }
    other => other,
  }
}

/// The first table `query` reads or writes that does not resolve in `session`, if any. The name a
/// CREATE statement gives its new table or view is not one.
async fn missing_table(session: &SessionContext, query: &str) -> Option<String> {
  let state = session.state();
  let parser = &state.config_options().sql_parser;
  let statement = state.sql_to_statement(query, &parser.dialect).ok()?;
  let created = match &statement {
    DfStatement::Statement(statement) => match statement.as_ref() {
      SqlStatement::CreateTable(create) => Some(&create.name),
      SqlStatement::CreateView(create) => Some(&create.name),
      _ => None,
    },
    _ => None,
  };
  let created = created.and_then(|name| {
    object_name_to_table_reference(name.clone(), parser.enable_ident_normalization).ok()
  });
  for table in state.resolve_table_references(&statement).ok()? {
    if created.as_ref() == Some(&table) || state.table_functions().contains_key(table.table()) {
      continue;
    }
    if let Err(e) = session.table_provider(table.clone()).await
      && carried_error(&e).is_none()
    {
      let defaults = &state.config_options().catalog;
      let table = table.resolve(&defaults.default_catalog, &defaults.default_schema);
      return Some(table.to_string());
    }
  }
  None
}

/// A store error looking up `table`: a missing dataset is a missing table, and anything else keeps
/// its status.
pub(super) fn table_error(error: crate::Error, table: String) -> SqlError {
  match error {
    crate::Error::NotFound(_) => SqlError::TableNotFound(table),
    other => SqlError::Store(other),
  }
}

/// The error a store (through a catalog lookup or a scan) or an interceptor's stream raised inside
/// a DataFusion error, if there is one whose kind the caller should see.
fn carried_error(error: &(dyn std::error::Error + 'static)) -> Option<SqlError> {
  let mut current = Some(error);
  while let Some(err) = current {
    if let Some(store) = err.downcast_ref::<crate::Error>() {
      return copy_store_error(store).map(SqlError::Store);
    }
    if let Some(sql) = err.downcast_ref::<SqlError>() {
      return copy_sql_error(sql);
    }
    current = err.source();
  }
  None
}

/// A copy of a store error seen through a shared reference; `None` for the kinds that reach a
/// client as internal.
fn copy_store_error(error: &crate::Error) -> Option<crate::Error> {
  use crate::Error;
  Some(match error {
    Error::NotFound(m) => Error::NotFound(m.clone()),
    Error::InvalidRequest(m) => Error::InvalidRequest(m.clone()),
    Error::Unauthenticated(m) => Error::Unauthenticated(m.clone()),
    Error::PermissionDenied(m) => Error::PermissionDenied(m.clone()),
    Error::Unimplemented(m) => Error::Unimplemented(m.clone()),
    Error::Aborted(m) => Error::Aborted(m.clone()),
    Error::Unavailable(m) => Error::Unavailable(m.clone()),
    Error::DeadlineExceeded(m) => Error::DeadlineExceeded(m.clone()),
    Error::Cancelled(m) => Error::Cancelled(m.clone()),
    Error::ResourceExhausted(m) => Error::ResourceExhausted(m.clone()),
    Error::AlreadyExists(m) => Error::AlreadyExists(m.clone()),
    Error::WithReason { error, reason } => copy_store_error(error)
      .unwrap_or_else(|| Error::Internal(error.to_string()))
      .with_reason(reason.as_ref().clone()),
    Error::Internal(_) | Error::Arrow(_) | Error::Flight(_) => return None,
  })
}

/// A copy of a SQL error seen through a shared reference; `None` for the kinds that reach a client
/// as internal.
fn copy_sql_error(error: &SqlError) -> Option<SqlError> {
  Some(match error {
    SqlError::InvalidCommand(m) => SqlError::InvalidCommand(m.clone()),
    SqlError::UnsupportedCommand(m) => SqlError::UnsupportedCommand(m.clone()),
    SqlError::SyntaxError(m) => SqlError::SyntaxError(m.clone()),
    SqlError::TableNotFound(m) => SqlError::TableNotFound(m.clone()),
    SqlError::TableAlreadyExists(m) => SqlError::TableAlreadyExists(m.clone()),
    SqlError::StatementNotFound(m) => SqlError::StatementNotFound(m.clone()),
    SqlError::PreparedStatementNotFound(m) => SqlError::PreparedStatementNotFound(m.clone()),
    SqlError::TransactionsUnsupported => SqlError::TransactionsUnsupported,
    SqlError::SchemaChanged => SqlError::SchemaChanged,
    SqlError::ResourceExhausted(m) => SqlError::ResourceExhausted(m.clone()),
    SqlError::PermissionDenied(m) => SqlError::PermissionDenied(m.clone()),
    SqlError::Unauthenticated(m) => SqlError::Unauthenticated(m.clone()),
    SqlError::Unavailable(m) => SqlError::Unavailable(m.clone()),
    SqlError::Cancelled(m) => SqlError::Cancelled(m.clone()),
    SqlError::Store(e) => SqlError::Store(copy_store_error(e)?),
    SqlError::Internal(_) | SqlError::Arrow(_) | SqlError::QueryExecution(_) => return None,
  })
}

/// A batch stream's error as the status the caller sees: one that already carries a status keeps
/// it, and one wrapping a store or DataFusion error keeps that error's.
pub(crate) fn status_from_flight_error(error: FlightError) -> tonic::Status {
  match error {
    FlightError::Tonic(status) => *status,
    FlightError::ExternalError(e) => match e.downcast::<DataFusionError>() {
      Ok(e) => sql_error(*e).into(),
      Err(e) => match e.downcast::<crate::Error>() {
        Ok(e) => (*e).into(),
        Err(e) => crate::error::internal_status(e),
      },
    },
    other => crate::error::internal_status(other),
  }
}

#[cfg(test)]
mod tests {
  use super::*;
  use crate::sql::testing::*;

  #[tokio::test]
  async fn test_table_not_found() {
    let engine = create_test_engine().await;

    let cmd = CommandStatementQuery {
      query: "SELECT * FROM nonexistent".to_string(),
      transaction_id: None,
    };

    let result = engine.execute_statement_query(&cmd).await;
    assert!(
      matches!(result, Err(SqlError::TableNotFound(_))),
      "{result:?}"
    );
  }

  #[tokio::test]
  async fn test_drop_table_not_found() {
    let engine = create_test_engine().await;

    // Drop non-existent table without IF EXISTS should error
    let cmd = CommandStatementUpdate {
      query: "DROP TABLE nonexistent".to_string(),
      transaction_id: None,
    };
    let result = engine.execute_statement_update(&cmd).await;
    assert!(matches!(result, Err(SqlError::TableNotFound(_))));
  }

  #[test]
  fn test_sql_error_to_status_conversions() {
    use tonic::Status;

    let cases: Vec<(SqlError, tonic::Code)> = vec![
      (
        SqlError::InvalidCommand("bad".into()),
        tonic::Code::InvalidArgument,
      ),
      (
        SqlError::UnsupportedCommand("x".into()),
        tonic::Code::Unimplemented,
      ),
      (
        SqlError::SyntaxError("s".into()),
        tonic::Code::InvalidArgument,
      ),
      (SqlError::TableNotFound("t".into()), tonic::Code::NotFound),
      (
        SqlError::TableAlreadyExists("t".into()),
        tonic::Code::AlreadyExists,
      ),
      (
        SqlError::PreparedStatementNotFound("p".into()),
        tonic::Code::NotFound,
      ),
      (
        SqlError::TransactionsUnsupported,
        tonic::Code::Unimplemented,
      ),
      (
        SqlError::PermissionDenied("p".into()),
        tonic::Code::PermissionDenied,
      ),
      (
        SqlError::Unauthenticated("u".into()),
        tonic::Code::Unauthenticated,
      ),
      (
        SqlError::ResourceExhausted("r".into()),
        tonic::Code::ResourceExhausted,
      ),
      (SqlError::Unavailable("u".into()), tonic::Code::Unavailable),
      (SqlError::Cancelled("c".into()), tonic::Code::Cancelled),
      (
        crate::Error::Aborted("a".into()).into(),
        tonic::Code::Aborted,
      ),
      (SqlError::Internal("x".into()), tonic::Code::Internal),
      (SqlError::QueryExecution("q".into()), tonic::Code::Internal),
    ];

    for (err, expected_code) in cases {
      let status: Status = err.into();
      assert_eq!(status.code(), expected_code);
    }
  }

  #[test]
  fn test_sql_error_keeps_the_kind_raised_inside_datafusion() {
    use tonic::Code;

    let external = |e: crate::Error| DataFusionError::External(Box::new(e));
    let msg = || "m".to_string();
    let cases = vec![
      (external(crate::Error::NotFound(msg())), Code::NotFound),
      (
        external(crate::Error::InvalidRequest(msg())),
        Code::InvalidArgument,
      ),
      (
        external(crate::Error::Unauthenticated(msg())),
        Code::Unauthenticated,
      ),
      (
        external(crate::Error::PermissionDenied(msg())),
        Code::PermissionDenied,
      ),
      (
        external(crate::Error::Unimplemented(msg())),
        Code::Unimplemented,
      ),
      (external(crate::Error::Aborted(msg())), Code::Aborted),
      (
        external(crate::Error::Unavailable(msg())),
        Code::Unavailable,
      ),
      (
        external(crate::Error::DeadlineExceeded(msg())),
        Code::DeadlineExceeded,
      ),
      (external(crate::Error::Cancelled(msg())), Code::Cancelled),
      (
        external(crate::Error::ResourceExhausted(msg())),
        Code::ResourceExhausted,
      ),
      (external(crate::Error::Internal(msg())), Code::Internal),
      (
        external(crate::Error::PermissionDenied(msg())).context("while scanning"),
        Code::PermissionDenied,
      ),
      (
        DataFusionError::ResourcesExhausted(msg()),
        Code::ResourceExhausted,
      ),
      (DataFusionError::Plan(msg()), Code::InvalidArgument),
      (DataFusionError::Execution(msg()), Code::Internal),
      (
        DataFusionError::from(ArrowError::DivideByZero),
        Code::Internal,
      ),
    ];
    for (error, code) in cases {
      let text = error.to_string();
      assert_eq!(tonic::Status::from(sql_error(error)).code(), code, "{text}");
    }
  }

  #[test]
  fn test_sql_error_keeps_an_interceptor_error() {
    let msg = || "m".to_string();
    let kept: Vec<fn(String) -> SqlError> = vec![
      SqlError::InvalidCommand,
      SqlError::UnsupportedCommand,
      SqlError::SyntaxError,
      SqlError::TableNotFound,
      SqlError::TableAlreadyExists,
      SqlError::StatementNotFound,
      SqlError::PreparedStatementNotFound,
      SqlError::ResourceExhausted,
      SqlError::PermissionDenied,
      SqlError::Unauthenticated,
      SqlError::Unavailable,
      SqlError::Cancelled,
      |m| SqlError::Store(crate::Error::Aborted(m)),
      |_| SqlError::TransactionsUnsupported,
    ];
    for make in kept {
      let carried = sql_error(DataFusionError::External(Box::new(make(msg()))));
      assert_eq!(carried.to_string(), make(msg()).to_string());
    }
    for hidden in [SqlError::Internal(msg()), SqlError::QueryExecution(msg())] {
      let error = sql_error(DataFusionError::External(Box::new(hidden)));
      assert!(matches!(error, SqlError::QueryExecution(_)), "{error}");
    }
  }

  #[test]
  fn test_sql_error_keeps_a_reason_raised_inside_datafusion() {
    use tonic::Code;
    use tonic_types::StatusExt;

    let reason = || ErrorReason::new("SCAN_BUDGET_EXHAUSTED", "warehouse");
    let cases = [
      (
        crate::Error::ResourceExhausted("busy".to_string()),
        Code::ResourceExhausted,
      ),
      (crate::Error::Internal("disk 7".to_string()), Code::Internal),
    ];
    for (error, code) in cases {
      let error = DataFusionError::External(Box::new(error.with_reason(reason())));
      let status = tonic::Status::from(sql_error(error.context("while scanning")));
      assert_eq!(status.code(), code);
      assert!(!status.message().contains("disk 7"), "{status}");
      let info = status.get_details_error_info().unwrap();
      assert_eq!(
        (info.reason.as_str(), info.domain.as_str()),
        ("SCAN_BUDGET_EXHAUSTED", "warehouse")
      );
    }
  }

  #[test]
  fn test_errors_sharing_a_code_have_their_own_reason() {
    use tonic_types::StatusExt;

    let msg = || "m".to_string();
    let reasons: Vec<Option<String>> = [
      SqlError::InvalidCommand(msg()),
      SqlError::SyntaxError(msg()),
      SqlError::UnsupportedCommand(msg()),
      SqlError::TransactionsUnsupported,
      SqlError::TableNotFound(msg()),
      SqlError::TableAlreadyExists(msg()),
      SqlError::StatementNotFound(msg()),
      SqlError::PreparedStatementNotFound(msg()),
      SqlError::SchemaChanged,
      SqlError::PermissionDenied(msg()),
      SqlError::QueryExecution(msg()),
      SqlError::Store(crate::Error::NotFound(msg())),
    ]
    .into_iter()
    .map(|error| {
      let info = tonic::Status::from(error).get_details_error_info()?;
      assert_eq!(info.domain, ERROR_DOMAIN);
      Some(info.reason)
    })
    .collect();
    let expected = [
      Some("INVALID_COMMAND"),
      Some("INVALID_STATEMENT"),
      Some("UNSUPPORTED_COMMAND"),
      Some("TRANSACTIONS_UNSUPPORTED"),
      Some("TABLE_NOT_FOUND"),
      Some("TABLE_ALREADY_EXISTS"),
      Some("STATEMENT_NOT_FOUND"),
      Some("PREPARED_STATEMENT_NOT_FOUND"),
      Some("SCHEMA_CHANGED"),
      None,
      None,
      None,
    ];
    assert_eq!(reasons, expected.map(|reason| reason.map(String::from)));
  }

  #[test]
  fn test_stream_errors_become_the_status_they_carry() {
    use tonic::Code;

    let denied = || crate::Error::PermissionDenied("not yours".to_string());
    let cases = [
      (
        FlightError::ExternalError(Box::new(DataFusionError::External(Box::new(denied())))),
        Code::PermissionDenied,
      ),
      (
        FlightError::ExternalError(Box::new(denied())),
        Code::PermissionDenied,
      ),
      (
        FlightError::Tonic(Box::new(tonic::Status::unavailable("down"))),
        Code::Unavailable,
      ),
      (
        FlightError::ExternalError(Box::new(std::fmt::Error)),
        Code::Internal,
      ),
      (FlightError::Arrow(ArrowError::DivideByZero), Code::Internal),
    ];
    for (error, code) in cases {
      assert_eq!(status_from_flight_error(error).code(), code);
    }
  }

  #[tokio::test]
  async fn test_planning_errors_are_the_callers() {
    let engine = create_test_engine().await;
    let query = async |sql: &str| {
      let cmd = CommandStatementQuery {
        query: sql.to_string(),
        transaction_id: None,
      };
      engine.execute_statement_query(&cmd).await.unwrap_err()
    };
    for sql in [
      "SELECT * FROM nonexistent",
      "SELECT * FROM nowhere.nonexistent",
      "SELECT t.id FROM test.\"table\" t JOIN nonexistent n ON n.id = t.id",
      "WITH c AS (SELECT * FROM nonexistent) SELECT * FROM c",
    ] {
      let err = query(sql).await;
      assert!(matches!(err, SqlError::TableNotFound(_)), "{sql}: {err}");
    }
    for sql in [
      "SELEC 1",
      "SELECT nope FROM test.\"table\"",
      "SELECT nope FROM generate_series(1, 3)",
      "WITH c AS (SELECT 1 AS a) SELECT nope FROM c",
    ] {
      let err = query(sql).await;
      assert!(matches!(err, SqlError::SyntaxError(_)), "{sql}: {err}");
    }

    // The name a CREATE gives its new table is not a missing table.
    let err = try_update(
      &engine,
      "CREATE TABLE made AS SELECT nope FROM test.\"table\"",
    )
    .await
    .unwrap_err();
    assert!(matches!(err, SqlError::SyntaxError(_)), "{err}");
    let err = try_update(&engine, "INSERT INTO nonexistent VALUES (1)")
      .await
      .unwrap_err();
    assert!(matches!(err, SqlError::TableNotFound(_)), "{err}");
  }

  #[tokio::test]
  async fn test_planning_over_a_failing_store_is_not_a_missing_table() {
    let store = Arc::new(HookStore::default());
    let engine = SqlEngine::new(store.clone(), DEFAULT_CATALOG, DEFAULT_SCHEMA).await;
    let cmd = CommandStatementQuery {
      query: "SELECT * FROM t".to_string(),
      transaction_id: None,
    };
    store.fail("contains", || crate::Error::Internal("disk".to_string()));
    let err = engine.execute_statement_query(&cmd).await.unwrap_err();
    assert!(matches!(err, SqlError::QueryExecution(_)), "{err}");
    store.fail("contains", || crate::Error::Unavailable("blip".to_string()));
    let err = engine.execute_statement_query(&cmd).await.unwrap_err();
    assert!(
      matches!(err, SqlError::Store(crate::Error::Unavailable(_))),
      "{err}"
    );
  }

  #[tokio::test]
  async fn test_writes_keep_the_store_error_kind() {
    type Make = fn() -> crate::Error;
    let cases: [(Make, tonic::Code); 3] = [
      (
        || crate::Error::PermissionDenied("no".to_string()),
        tonic::Code::PermissionDenied,
      ),
      (
        || crate::Error::NotFound("gone".to_string()),
        tonic::Code::NotFound,
      ),
      (
        || crate::Error::Unimplemented("read-only store".to_string()),
        tonic::Code::Unimplemented,
      ),
    ];
    let store = Arc::new(HookStore::default());
    let engine = SqlEngine::new(store.clone(), DEFAULT_CATALOG, DEFAULT_SCHEMA).await;
    try_update(&engine, "CREATE TABLE t AS SELECT 1 AS id")
      .await
      .unwrap();
    for (error, code) in cases {
      store.fail("append_batches", error);
      store.fail("put", error);
      for sql in [
        "INSERT INTO t VALUES (2)",
        "CREATE TABLE u AS SELECT 1 AS id",
      ] {
        let err = try_update(&engine, sql).await.unwrap_err();
        assert_eq!(tonic::Status::from(err).code(), code, "{sql}");
      }
    }
  }

  #[tokio::test]
  async fn test_refusal_mid_stream_keeps_its_status() {
    let stream = opened(refusal_stream(false)).await.unwrap();
    let mut stream = QueryDataStream::new(stream);
    let first = futures::StreamExt::next(&mut stream).await.unwrap();
    assert_eq!(first.unwrap().num_rows(), 1);
    let err = futures::StreamExt::next(&mut stream)
      .await
      .unwrap()
      .unwrap_err();
    let FlightError::Tonic(status) = err else {
      panic!("expected a status, got {err}");
    };
    assert_eq!(status.code(), tonic::Code::PermissionDenied);
    assert_eq!(status.message(), "scan is not yours");
  }
}
