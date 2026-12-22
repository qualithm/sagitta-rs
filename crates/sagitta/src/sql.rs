//! Flight SQL command handling.

mod ddl;
mod dml;
mod engine;
mod error;
mod params;
mod prepared;
mod rewrite;
mod statement;
#[cfg(test)]
mod testing;

pub use engine::{
  DEFAULT_QUERY_MEMORY_BYTES, QueryLimits, SqlEngine, read_only_sql_options,
  restricted_session_state,
};
pub use error::{SqlError, SqlResult};
pub(crate) use error::{status_from_flight_error, store_error};
pub use prepared::{
  DEFAULT_HANDLE_IDLE_TIMEOUT, DEFAULT_MAX_PREPARED_STATEMENTS_PER_PRINCIPAL, HandleLimits,
  create_prepared_statement_result,
};
pub use statement::QueryDataStream;
