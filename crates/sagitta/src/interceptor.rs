//! Pluggable statement interception for the SQL engine.

use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use async_trait::async_trait;

use crate::sql::SqlResult;

/// The materialized result of an intercepted query.
///
/// Returned by [`StatementInterceptor::intercept_query`] to fully satisfy a
/// `SELECT` outside the default DataFusion path (for example, a time-travel
/// read against historical state).
pub struct QueryInterception {
  /// Arrow schema of the returned batches.
  pub schema: SchemaRef,
  /// The rows to stream back to the client.
  pub batches: Vec<RecordBatch>,
}

/// Request context describing the caller that issued a request.
///
/// Passed to the `*_with_context` interceptor methods, to
/// [`Store::for_caller`](crate::Store::for_caller) and to
/// [`Store::ingest_with_context`](crate::Store::ingest_with_context) so an
/// embedder can attribute a statement or write to the authenticated caller.
/// Per-table authorization belongs in [`Store::for_caller`](crate::Store::for_caller):
/// `ListFlights`, `GetFlightInfo`, `PollFlightInfo`, `GetSchema`, `DoGet` with a
/// path ticket, `DoExchange` store mode, `GetTables`, `GetDbSchemas` and every
/// SQL statement the engine plans (queries, updates and prepared statements)
/// read and write through the store it returns, and `DoPut` with a path descriptor
/// through `ingest_with_context`. An interceptor sees only the statement text.
/// The struct is `#[non_exhaustive]`: construct it with
/// [`InterceptContext::default`] and set the fields you need, so new fields can
/// be added without breaking embedders.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct InterceptContext {
  /// Authenticated principal (username) that issued the statement, if any.
  ///
  /// `None` when the statement was issued anonymously or the engine is invoked
  /// outside an authenticated request.
  pub principal: Option<String>,
  /// Whether the caller is limited to read-only access.
  pub read_only: bool,
}

/// A hook consulted by the SQL engine before its default statement handling.
///
/// An interceptor lets an embedder own dialect extensions and custom execution
/// without forking the engine. Each method returns `Ok(None)` to fall through
/// to the engine's built-in behavior, or `Ok(Some(..))` to short-circuit it.
///
/// Prepared statements are intercepted the same way as ad-hoc statements, so
/// an interceptor is a complete authorization point for Flight SQL:
///
/// - `CreatePreparedStatement` consults
///   [`intercept_query_with_context`](Self::intercept_query_with_context) for a
///   query as the creating caller, so a refusal fails the create.
/// - `GetFlightInfo` and `DoGet` on a prepared query consult it again as the
///   redeeming caller, with bound parameters substituted. A result produced at
///   `GetFlightInfo` is held for that caller's `DoGet`, as for an ad-hoc query.
/// - `DoPut(CommandPreparedStatementUpdate)` consults
///   [`intercept_update_with_context`](Self::intercept_update_with_context)
///   with bound parameters substituted, before the engine runs the update. An
///   update is not consulted at create, since handling it would execute it.
#[async_trait]
pub trait StatementInterceptor: Send + Sync {
  /// Consulted before default update (DML/DDL) handling.
  ///
  /// Return `Ok(Some(n))` to report `n` affected rows and skip the engine's own
  /// execution, or `Ok(None)` to let the engine handle the statement.
  ///
  /// # Errors
  ///
  /// Returns an error if the interceptor recognized the statement but failed to
  /// execute it.
  async fn intercept_update(&self, sql: &str) -> SqlResult<Option<i64>>;

  /// Consulted before default query (`SELECT`) handling.
  ///
  /// Return `Ok(Some(interception))` to satisfy the query from the interceptor,
  /// or `Ok(None)` to let DataFusion execute it.
  ///
  /// The engine consults the interceptor at `GetFlightInfo` and holds the
  /// result briefly for that caller's `DoGet`. It consults the interceptor
  /// again at `DoGet` only when no held result matches the redeeming caller's
  /// [`InterceptContext`], so a ticket never bypasses the interceptor's checks.
  ///
  /// # Errors
  ///
  /// Returns an error if the interceptor recognized the query but failed to
  /// execute it.
  async fn intercept_query(&self, sql: &str) -> SqlResult<Option<QueryInterception>>;

  /// Context-aware variant of [`intercept_update`](Self::intercept_update).
  ///
  /// The SQL engine calls this method, passing the [`InterceptContext`] for the
  /// request that issued `sql`. The default implementation ignores the context
  /// and delegates to [`intercept_update`](Self::intercept_update), so existing
  /// interceptors keep working unchanged; override it to read the caller.
  ///
  /// # Errors
  ///
  /// Returns an error if the interceptor recognized the statement but failed to
  /// execute it.
  async fn intercept_update_with_context(
    &self,
    ctx: &InterceptContext,
    sql: &str,
  ) -> SqlResult<Option<i64>> {
    let _ = ctx;
    self.intercept_update(sql).await
  }

  /// Context-aware variant of [`intercept_query`](Self::intercept_query).
  ///
  /// The SQL engine calls this method, passing the [`InterceptContext`] for the
  /// request that issued `sql`. The default implementation ignores the context
  /// and delegates to [`intercept_query`](Self::intercept_query), so existing
  /// interceptors keep working unchanged; override it to read the caller.
  ///
  /// # Errors
  ///
  /// Returns an error if the interceptor recognized the query but failed to
  /// execute it.
  async fn intercept_query_with_context(
    &self,
    ctx: &InterceptContext,
    sql: &str,
  ) -> SqlResult<Option<QueryInterception>> {
    let _ = ctx;
    self.intercept_query(sql).await
  }
}

/// Shared handle to a registered [`StatementInterceptor`].
pub type SharedInterceptor = Arc<dyn StatementInterceptor>;
