//! The key exchange a TLS client gets from a server built on `aws-lc-rs`.

#![cfg(feature = "tls-aws-lc")]

mod common;

use std::sync::Arc;

use common::Server;
use rustls::crypto::{CryptoProvider, SupportedKxGroup, aws_lc_rs};
use rustls::pki_types::CertificateDer;
use rustls::pki_types::pem::PemObject;
use rustls::{ClientConfig, NamedGroup, RootCertStore};
use sagitta::{Config, TlsConfig};
use tokio::net::TcpStream;
use tokio_rustls::TlsConnector;
use tonic::transport::{Certificate, ClientTlsConfig};

/// The group a client that offers only `group` agrees with `server`.
async fn agreed(server: &Server, ca: &str, group: &'static dyn SupportedKxGroup) -> NamedGroup {
  let mut roots = RootCertStore::empty();
  roots
    .add(CertificateDer::from_pem_slice(ca.as_bytes()).unwrap())
    .unwrap();
  let provider = CryptoProvider {
    kx_groups: vec![group],
    ..aws_lc_rs::default_provider()
  };
  let mut config = ClientConfig::builder_with_provider(Arc::new(provider))
    .with_safe_default_protocol_versions()
    .unwrap()
    .with_root_certificates(roots)
    .with_no_client_auth();
  config.alpn_protocols.push(b"h2".to_vec());
  let stream = TcpStream::connect(server.address).await.unwrap();
  let stream = TlsConnector::from(Arc::new(config))
    .connect("localhost".try_into().unwrap(), stream)
    .await
    .unwrap();
  let (_, session) = stream.get_ref();
  session.negotiated_key_exchange_group().unwrap().name()
}

#[tokio::test]
async fn a_client_may_offer_a_post_quantum_group_alone_or_x25519_alone() {
  let certified = rcgen::generate_simple_self_signed(["localhost".to_string()]).unwrap();
  let ca = certified.cert.pem();
  let directory = tempfile::tempdir().unwrap();
  let certificate_path = directory.path().join("tls.crt");
  let key_path = directory.path().join("tls.key");
  std::fs::write(&certificate_path, &ca).unwrap();
  std::fs::write(&key_path, certified.signing_key.serialize_pem()).unwrap();
  let tls = TlsConfig::new(
    certificate_path.display().to_string(),
    key_path.display().to_string(),
  );
  let client_tls = ClientTlsConfig::new()
    .domain_name("localhost")
    .ca_certificate(Certificate::from_pem(&ca));
  let server = Server::start_with(Config::default().with_tls(tls), Some(client_tls)).await;

  for group in [
    aws_lc_rs::kx_group::X25519MLKEM768,
    aws_lc_rs::kx_group::X25519,
  ] {
    assert_eq!(agreed(&server, &ca, group).await, group.name());
  }
}
