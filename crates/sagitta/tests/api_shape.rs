//! The public API as an embedding crate sees it: every type it must build can be built, with no
//! dependency but sagitta.

use std::path::Path;
use std::sync::Arc;

use sagitta::arrow_array::{Int64Array, RecordBatch};
use sagitta::arrow_schema::{DataType, Field, Schema, SchemaRef};
use sagitta::datafusion::prelude::{Expr, lit};
use sagitta::{
  AccessLevel, Config, DataPath, Dataset, Error, MemoryStore, QueryInterception, ScanRequest,
  ServerConfig, Store, TlsConfig, User,
};

fn schema() -> SchemaRef {
  Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]))
}

#[test]
fn a_tls_config_needs_no_toml() {
  let tls = TlsConfig::new("server.pem", "server.key").with_client_ca("ca.pem");
  assert_eq!(tls.cert_path, Path::new("server.pem"));
  assert_eq!(tls.key_path, Path::new("server.key"));
  assert_eq!(tls.ca_path.as_deref(), Some(Path::new("ca.pem")));
  assert!(!tls.client_auth_optional);
  assert_eq!(tls.cert_reload_interval_secs, 300);
  assert_eq!(tls.tls_handshake_timeout_ms, 10_000);
  assert_eq!(tls.tls_max_pending_handshakes, 256);
}

#[test]
fn a_config_is_built_from_its_default() {
  let mut server = ServerConfig::default();
  server.max_connections = 7;
  let config = Config::default()
    .with_listen_addr(([127, 0, 0, 1], 0))
    .with_tls(TlsConfig::new("server.pem", "server.key"))
    .with_server(server);
  assert_eq!(config.listen_addr.to_string(), "127.0.0.1:0");
  assert_eq!(config.tls.unwrap().cert_path, Path::new("server.pem"));
  assert_eq!(config.server.max_connections, 7);
}

#[test]
fn a_dataset_is_built_with_setters() {
  let path = DataPath::new(vec!["sales".to_string()]);
  let dataset = Dataset::new(path.clone(), schema())
    .with_total_records(3)
    .with_total_bytes(24)
    .with_created_at(1)
    .with_updated_at(2)
    .with_tags([("team".to_string(), "ops".to_string())].into());
  assert_eq!(dataset.path, path);
  assert_eq!(
    (dataset.total_records, dataset.total_bytes),
    (Some(3), Some(24))
  );
  assert_eq!((dataset.created_at, dataset.updated_at), (Some(1), Some(2)));
  assert_eq!(dataset.tags["team"], "ops");
}

#[test]
fn an_interception_is_built_from_batches() {
  let ids = Arc::new(Int64Array::from(vec![1, 2]));
  let batch = RecordBatch::try_new(schema(), vec![ids]).unwrap();
  let interception = QueryInterception::new(schema(), vec![batch]);
  assert_eq!(interception.schema(), schema());
  assert_eq!(interception.total_records(), 2);
}

#[test]
fn a_user_is_built_with_its_access() {
  let user = User::new("ada", AccessLevel::ReadOnly);
  assert_eq!(user.username, "ada");
  assert!(!user.can_write());
}

#[test]
fn a_scan_takes_the_reexported_expr() {
  let filters: Vec<Expr> = vec![lit(true)];
  assert_eq!(ScanRequest::new(None, &filters, Some(1)).filters.len(), 1);
}

#[tokio::test]
async fn creating_a_schema_twice_already_exists() {
  let store = MemoryStore::new();
  store.create_schema("s").await.unwrap();
  let err = store.create_schema("s").await.unwrap_err();
  assert!(matches!(err, Error::AlreadyExists(_)), "{err}");
}
