//! Flight over mutual TLS from a `Config`, as an embedder starts it.

mod common;

use std::path::Path;

use common::Server;
use rcgen::{
  BasicConstraints, CertificateParams, CertifiedIssuer, ExtendedKeyUsagePurpose, IsCa, KeyPair,
};
use sagitta::{Config, TlsConfig};
use tonic::transport::{Certificate, ClientTlsConfig, Identity};

/// A certificate for `localhost` and its key, in PEM, signed by `ca`.
fn issue(ca: &CertifiedIssuer<'_, KeyPair>, purpose: ExtendedKeyUsagePurpose) -> (String, String) {
  let mut params = CertificateParams::new(vec!["localhost".to_string()]).unwrap();
  params.extended_key_usages = vec![purpose];
  let key = KeyPair::generate().unwrap();
  let certificate = params.signed_by(&key, ca).unwrap();
  (certificate.pem(), key.serialize_pem())
}

fn write(directory: &Path, name: &str, pem: &str) -> String {
  let path = directory.join(name);
  std::fs::write(&path, pem).unwrap();
  path.display().to_string()
}

#[tokio::test]
async fn a_client_writes_and_reads_over_mutual_tls() {
  let mut params = CertificateParams::new(Vec::<String>::new()).unwrap();
  params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
  let ca = CertifiedIssuer::self_signed(params, KeyPair::generate().unwrap()).unwrap();
  let (server_certificate, server_key) = issue(&ca, ExtendedKeyUsagePurpose::ServerAuth);
  let (client_certificate, client_key) = issue(&ca, ExtendedKeyUsagePurpose::ClientAuth);

  let directory = tempfile::tempdir().unwrap();
  let certificate_path = write(directory.path(), "tls.crt", &server_certificate);
  let key_path = write(directory.path(), "tls.key", &server_key);
  let ca_path = write(directory.path(), "ca.crt", &ca.pem());
  let tls = TlsConfig::new(certificate_path, key_path).with_client_ca(ca_path);
  let mut config = Config::default().with_tls(tls);
  config.server.max_connections = 4;
  let client_tls = ClientTlsConfig::new()
    .domain_name("localhost")
    .ca_certificate(Certificate::from_pem(ca.pem()))
    .identity(Identity::from_pem(client_certificate, client_key));

  let server = Server::start_with(config, Some(client_tls)).await;
  let mut sql = server.sql("ada").await;
  assert_eq!(sql.run("CREATE TABLE t AS SELECT 1 AS id").await, 1);
  assert_eq!(sql.run("INSERT INTO t VALUES (2)").await, 1);
  assert_eq!(sql.rows("SELECT id FROM t").await, ["1", "2"]);
}
