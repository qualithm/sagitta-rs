//! The crypto provider embedders get, in a process where nothing has installed one.
//! rustls has no default when a build enables both.

#![cfg(not(all(feature = "tls-ring", feature = "tls-aws-lc")))]

use rustls::crypto::CryptoProvider;

#[test]
fn rustls_picks_its_provider_unaided() {
  assert!(CryptoProvider::get_default().is_none());
  let _ = rustls::ServerConfig::builder();
  assert!(CryptoProvider::get_default().is_some());
}
