//! # sagitta
//!
//! Rust framework for building analytical data services on Arrow Flight and DataFusion.
//!
//! [`Sagitta::builder`] takes your parts and serves them over Flight and Flight SQL:
//!
//! ```no_run
//! use std::sync::Arc;
//!
//! use sagitta::{AccessLevel, Config, InMemoryUserStore, MemoryStore, Sagitta, TlsConfig};
//!
//! # async fn serve() -> anyhow::Result<()> {
//! let mut users = InMemoryUserStore::new();
//! users.add_user("ada", &std::env::var("ADA_PASSWORD")?, AccessLevel::FullAccess);
//! Sagitta::builder()
//!   .config(Config::default().with_tls(TlsConfig::new("tls.crt", "tls.key")))
//!   .store(Arc::new(MemoryStore::new()))
//!   .user_store(Arc::new(users))
//!   .serve()
//!   .await
//! # }
//! ```
//!
//! # The parts you can bring
//!
//! | Trait | Decides | Consulted by |
//! | --- | --- | --- |
//! | [`Store`] | where data lives, and what each caller sees of it | every RPC that reads or writes data |
//! | [`UserStore`] | who a caller is, and whether it may write | every RPC but the health check |
//! | [`StatementInterceptor`] | what one SQL statement does | `GetFlightInfo`, `DoGet` and `DoPut` with a Flight SQL command, and `CreatePreparedStatement` for a query |
//! | [`SessionExtension`] | which SQL functions and optimizer rules exist | once, when the server is built |
//! | [`CustomAction`] | an action of your own | `DoAction` and `ListActions` |
//! | [`ExchangeHandler`] | a two-way stream of your own | `DoExchange` on its path |
//!
//! Start with a [`Store`]. Its docs map each call to the methods it reaches and say what must be
//! atomic, and [`custom_store.rs`] is a small one.
//!
//! # Claiming a statement
//!
//! An interceptor sees each statement before the engine does. It can refuse one, answer it, or let
//! it through:
//!
//! ```
//! use sagitta::{QueryInterception, SqlError, SqlResult, StatementInterceptor};
//!
//! /// Lets clients read and insert, and nothing else.
//! struct AppendOnly;
//!
//! #[async_trait::async_trait]
//! impl StatementInterceptor for AppendOnly {
//!   async fn intercept_update(&self, sql: &str) -> SqlResult<Option<i64>> {
//!     if sql.trim_start().to_uppercase().starts_with("INSERT") {
//!       return Ok(None);
//!     }
//!     Err(SqlError::PermissionDenied("tables are append-only".to_string()))
//!   }
//!
//!   async fn intercept_query(&self, _: &str) -> SqlResult<Option<QueryInterception>> {
//!     Ok(None)
//!   }
//! }
//!
//! # tokio::runtime::Runtime::new().unwrap().block_on(async {
//! let refused = AppendOnly.intercept_update("DELETE FROM sales").await;
//! assert!(matches!(refused, Err(SqlError::PermissionDenied(_))));
//! # });
//! ```
//!
//! # Versions
//!
//! Use the [`arrow_schema`], [`arrow_array`], [`arrow_flight`] and [`datafusion`] re-exported here:
//! a type from another version of them is another type. Before 1.0 a minor version may break; the
//! [changelog] says what to change.
//!
//! [`custom_store.rs`]: https://github.com/qualithm/sagitta-rs/blob/main/crates/sagitta/examples/custom_store.rs
//! [changelog]: https://github.com/qualithm/sagitta-rs/blob/main/CHANGELOG.md

#![warn(missing_docs)]

mod auth;
mod catalog;
mod config;
mod error;
mod expanded;
mod extension;
#[cfg(test)]
mod hook_store;
mod interceptor;
mod ipc_guard;
mod memory;
mod metadata;
mod observed;
mod provider;
mod rpc_metrics;
mod server;
mod service;
mod session;
mod sql;
mod statement_cache;
mod statement_log;
mod store;
mod stored;
#[cfg(any(test, feature = "testing"))]
pub mod testing;
mod ticket;
mod ticket_key;
mod tls_reload;
mod types;
mod wire;
#[cfg(test)]
mod yielding_store;

pub use auth::{
  AccessLevel, AuthToken, DEFAULT_MAX_TOKENS, DEFAULT_MAX_TOKENS_PER_USER, InMemoryUserStore,
  TEST_ADMIN_PASSWORD_ENV, TEST_READER_PASSWORD_ENV, User, UserStore, check_password_hash,
  client_cert_common_name,
};
pub use config::{
  Config, GrpcCompression, IpcCompression, LoggingConfig, ServerConfig, SessionConfig, TlsConfig,
  UserAccess, UserConfig,
};
pub use error::{ERROR_DOMAIN, Error, ErrorReason, Result};
pub use extension::{SessionExtension, SharedSessionExtension};
pub use interceptor::{
  InterceptContext, QueryInterception, SharedInterceptor, StatementInterceptor,
};
pub use ipc_guard::{DEFAULT_MAX_DECOMPRESSED_MESSAGE_BYTES, IpcLimits};
pub use memory::MemoryStore;
pub use rpc_metrics::{
  FLIGHT_RPC_DURATION_SECONDS, FLIGHT_RPC_ERRORS_TOTAL, FLIGHT_RPC_HANDSHAKES_TOTAL,
  FLIGHT_RPC_REQUESTS_TOTAL, FLIGHT_RPC_SHED_TOTAL, describe_metrics,
};
pub use server::Sagitta;
pub use service::{
  CustomAction, DEFAULT_MAX_AUTHENTICATION_WAIT_MS, ExchangeHandler, ExchangeInput, ExchangeOutput,
  SagittaService, SagittaServiceBuilder, client_gone, default_max_concurrent_authentications,
};
pub use sql::{
  DEFAULT_HANDLE_IDLE_TIMEOUT, DEFAULT_MAX_PREPARED_STATEMENTS_PER_PRINCIPAL,
  DEFAULT_QUERY_MEMORY_BYTES, HandleLimits, QueryLimits, SqlError, SqlResult,
  read_only_sql_options, restricted_session_state,
};
pub use statement_cache::{
  DEFAULT_INTERCEPTION_HELD_TTL, DEFAULT_INTERCEPTION_MAX_HELD,
  DEFAULT_INTERCEPTION_MAX_HELD_BYTES, InterceptionLimits,
};
pub use store::{
  Dataset, DatasetVersion, ScanRequest, Store, conform_batch, project_stream, store_for_caller,
};
pub use ticket_key::TicketKey;
/// The DER certificate type [`UserStore::user_for_certificate`] takes, re-exported so
/// implementors need no matching `tonic` dependency.
pub use tonic::transport::CertificateDer;
pub use types::{DataPath, FlightDescriptorExt};
/// The Arrow, Flight and DataFusion versions sagitta's API is built on. Take them from here, so an
/// embedder's types are the ones the traits name.
pub use {arrow_array, arrow_flight, arrow_schema, datafusion};

/// The README's examples, compiled with the doc tests.
#[cfg(doctest)]
#[doc = include_str!("../../../README.md")]
struct Readme;

/// Internal implementation details.
///
/// Types in this module are not part of the stable public API and may
/// change between minor versions.
pub mod internals {
  pub use crate::catalog::{StoreCatalog, StoreSchema};
  pub use crate::metadata::{DEFAULT_CATALOG, DEFAULT_SCHEMA, MetadataEngine, MetadataQuery};
  pub use crate::provider::StoreTableProvider;
  pub use crate::sql::{QueryDataStream, SqlEngine};
}
