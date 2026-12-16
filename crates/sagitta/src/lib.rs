//! # sagitta
//!
//! Rust framework for building analytical data services on Arrow Flight and DataFusion.

#![warn(missing_docs)]

mod auth;
mod catalog;
mod config;
mod error;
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
mod sql;
mod statement_cache;
mod statement_log;
mod store;
mod ticket;
mod tls_reload;
mod types;
mod wire;

pub use auth::{
  AccessLevel, AuthToken, DEFAULT_MAX_TOKENS, DEFAULT_MAX_TOKENS_PER_USER, InMemoryUserStore,
  TEST_ADMIN_PASSWORD_ENV, TEST_READER_PASSWORD_ENV, User, UserStore, check_password_hash,
  client_cert_common_name,
};
pub use config::{
  Config, GrpcCompression, IpcCompression, LoggingConfig, ServerConfig, SessionConfig, TlsConfig,
  UserAccess, UserConfig,
};
pub use error::{Error, Result};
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
  CustomAction, ExchangeHandler, ExchangeInput, ExchangeOutput, SagittaService,
  SagittaServiceBuilder, default_max_concurrent_authentications,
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
pub use store::{Dataset, ScanRequest, Store, conform_batch, project_stream, store_for_caller};
/// The DER certificate type [`UserStore::user_for_certificate`] takes, re-exported so
/// implementors need no matching `tonic` dependency.
pub use tonic::transport::CertificateDer;
pub use types::{DataPath, FlightDescriptorExt};
/// The Arrow, Flight and DataFusion versions sagitta's API is built on. Take them from here, so an
/// embedder's types are the ones the traits name.
pub use {arrow_array, arrow_flight, arrow_schema, datafusion};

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
