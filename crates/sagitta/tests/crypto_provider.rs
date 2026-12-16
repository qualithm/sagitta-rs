//! The crypto provider embedders get, in a process where nothing has installed one.

use rustls::crypto::CryptoProvider;

#[test]
fn rustls_picks_its_provider_unaided() {
  assert!(CryptoProvider::get_default().is_none());
  let _ = rustls::ServerConfig::builder();
  assert!(CryptoProvider::get_default().is_some());
}
