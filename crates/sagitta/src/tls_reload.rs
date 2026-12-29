//! Hot-reloading server identity and client CA for Flight TLS.
//!
//! cert-manager (and rotation generally) rewrites the cert, key and CA files in
//! place; a rustls [`ServerConfig`] built once at startup would keep serving the
//! old certificate, and trusting the old CA, until the process restarts.
//! [`ReloadingTls`] instead hands each new connection the config built from the
//! files as last loaded, and its watcher rebuilds that config whenever their
//! mtimes change. Established connections keep what they negotiated.

use std::path::Path;
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, SystemTime};

#[cfg(feature = "tls-aws-lc")]
use rustls::crypto::aws_lc_rs::default_provider;
#[cfg(all(feature = "tls-ring", not(feature = "tls-aws-lc")))]
use rustls::crypto::ring::default_provider;
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use rustls::server::danger::ClientCertVerifier;
use rustls::server::{ClientHello, ResolvesServerCert, WebPkiClientVerifier};
use rustls::sign::CertifiedKey;
use rustls::{RootCertStore, ServerConfig};
use tokio::task::AbortHandle;
use tokio_rustls::TlsAcceptor;
use tracing::{error, info};

use crate::config::TlsConfig;

/// The listener's TLS state: the identity it serves and the CA it verifies
/// clients against, each as last loaded from disk. Cloning shares the state.
#[derive(Clone)]
pub(crate) struct ReloadingTls {
  tls: TlsConfig,
  active: Arc<RwLock<Arc<ServerConfig>>>,
  loaded: Arc<Mutex<Loaded>>,
}

/// What the active config was built from.
struct Loaded {
  identity: Arc<CertifiedKey>,
  identity_mtimes: [Option<SystemTime>; 2],
  verifier: Option<Arc<dyn ClientCertVerifier>>,
  ca_mtime: Option<SystemTime>,
}

impl ReloadingTls {
  /// Load the identity, and the client CA when `tls` names one.
  ///
  /// # Errors
  ///
  /// Returns an error if a file cannot be read or holds no usable PEM.
  pub(crate) fn load(tls: &TlsConfig) -> anyhow::Result<Self> {
    // Read the mtimes first, so a rewrite during the load is seen as a change.
    let identity_mtimes = [mtime(&tls.cert_path), mtime(&tls.key_path)];
    let ca_mtime = tls.ca_path.as_deref().and_then(mtime);
    let identity = Arc::new(load_certified_key(&tls.cert_path, &tls.key_path)?);
    let verifier = match &tls.ca_path {
      None => None,
      Some(ca_path) => Some(load_client_verifier(ca_path, tls.client_auth_optional)?),
    };
    let loaded = Loaded {
      identity,
      identity_mtimes,
      verifier,
      ca_mtime,
    };
    Ok(Self {
      tls: tls.clone(),
      active: Arc::new(RwLock::new(loaded.server_config())),
      loaded: Arc::new(Mutex::new(loaded)),
    })
  }

  /// The acceptor for one new connection, over the files as last loaded.
  pub(crate) fn acceptor(&self) -> TlsAcceptor {
    TlsAcceptor::from(
      self
        .active
        .read()
        .expect("tls config lock poisoned")
        .clone(),
    )
  }

  /// Spawn a task that reloads changed files every `cert_reload_interval_secs`,
  /// or nothing when that is 0. The files are read off the async workers. The
  /// task runs until it is aborted or its runtime ends.
  pub(crate) fn watch(&self) -> Option<AbortHandle> {
    if self.tls.cert_reload_interval_secs == 0 {
      return None;
    }
    let this = self.clone();
    let task = tokio::spawn(async move {
      let interval = Duration::from_secs(this.tls.cert_reload_interval_secs);
      let mut ticker = tokio::time::interval(interval);
      ticker.tick().await;
      loop {
        ticker.tick().await;
        let this = this.clone();
        if let Err(e) = tokio::task::spawn_blocking(move || this.reload_changed()).await {
          error!(error = %e, "tls_reload_task_failed");
        }
      }
    });
    Some(task.abort_handle())
  }

  /// Reload whichever of the identity and the client CA changed on disk. One
  /// that fails to load is logged and tried again on the next call, and what it
  /// replaces stays in use.
  fn reload_changed(&self) {
    let mut loaded = self.loaded.lock().expect("tls files lock poisoned");
    let mut changed = false;

    let (cert_path, key_path) = (&self.tls.cert_path, &self.tls.key_path);
    let identity_mtimes = [mtime(cert_path), mtime(key_path)];
    if identity_mtimes != loaded.identity_mtimes {
      match load_certified_key(cert_path, key_path) {
        Ok(identity) => {
          loaded.identity = Arc::new(identity);
          loaded.identity_mtimes = identity_mtimes;
          changed = true;
          info!(
            cert_path = %cert_path.display(),
            key_path = %key_path.display(),
            "tls_identity_reloaded"
          );
        }
        // A partially-written rotation must not take the listener down.
        Err(e) => error!(
          cert_path = %cert_path.display(),
          key_path = %key_path.display(),
          error = %e,
          "tls_identity_reload_failed"
        ),
      }
    }

    if let Some(ca_path) = &self.tls.ca_path {
      let ca_mtime = mtime(ca_path);
      if ca_mtime != loaded.ca_mtime {
        match load_client_verifier(ca_path, self.tls.client_auth_optional) {
          Ok(verifier) => {
            loaded.verifier = Some(verifier);
            loaded.ca_mtime = ca_mtime;
            changed = true;
            info!(ca_path = %ca_path.display(), "tls_client_ca_reloaded");
          }
          Err(e) => {
            error!(ca_path = %ca_path.display(), error = %e, "tls_client_ca_reload_failed");
          }
        }
      }
    }

    if changed {
      *self.active.write().expect("tls config lock poisoned") = loaded.server_config();
    }
  }
}

impl Loaded {
  /// A config over this identity and verifier. Each one starts with no resumable
  /// sessions, so a client the new CA does not trust cannot resume its way in.
  fn server_config(&self) -> Arc<ServerConfig> {
    let builder = ServerConfig::builder();
    let builder = match &self.verifier {
      None => builder.with_no_client_auth(),
      Some(verifier) => builder.with_client_cert_verifier(verifier.clone()),
    };
    let mut config = builder.with_cert_resolver(Arc::new(FixedCert(self.identity.clone())));
    config.alpn_protocols.push(b"h2".to_vec());
    Arc::new(config)
  }
}

/// Serves one identity to every client.
#[derive(Debug)]
struct FixedCert(Arc<CertifiedKey>);

impl ResolvesServerCert for FixedCert {
  fn resolve(&self, _client_hello: ClientHello<'_>) -> Option<Arc<CertifiedKey>> {
    Some(self.0.clone())
  }
}

#[cfg(not(any(feature = "tls-ring", feature = "tls-aws-lc")))]
compile_error!("sagitta needs the `tls-ring` or the `tls-aws-lc` feature");

/// Install the crypto provider the crate's features choose as the process
/// default, and return it.
///
/// A provider already installed, by an embedder or a concurrent caller, is kept.
fn crypto_provider() -> Arc<rustls::crypto::CryptoProvider> {
  if let Some(provider) = rustls::crypto::CryptoProvider::get_default() {
    return provider.clone();
  }
  // Losing an install race to another caller leaves that caller's provider in place.
  let _ = rustls::crypto::CryptoProvider::install_default(default_provider());
  rustls::crypto::CryptoProvider::get_default()
    .expect("crypto provider installed above")
    .clone()
}

/// Load a certificate chain and private key from PEM files.
fn load_certified_key(cert_path: &Path, key_path: &Path) -> anyhow::Result<CertifiedKey> {
  let cert_pem = std::fs::read(cert_path)?;
  let key_pem = std::fs::read(key_path)?;

  let certs: Vec<CertificateDer<'static>> = CertificateDer::pem_slice_iter(&cert_pem)
    .collect::<Result<Vec<_>, _>>()
    .map_err(|e| anyhow::anyhow!("parsing certificates from {}: {e}", cert_path.display()))?;
  if certs.is_empty() {
    anyhow::bail!("no PEM certificates found in {}", cert_path.display());
  }

  let key: PrivateKeyDer<'static> = PrivateKeyDer::from_pem_slice(&key_pem)
    .map_err(|e| anyhow::anyhow!("parsing private key from {}: {e}", key_path.display()))?;

  CertifiedKey::from_der(certs, key, &crypto_provider())
    .map_err(|e| anyhow::anyhow!("certificate/key pair is not usable: {e}"))
}

/// A verifier for client certificates signed by any CA in the bundle at `ca_path`.
fn load_client_verifier(
  ca_path: &Path,
  optional: bool,
) -> anyhow::Result<Arc<dyn ClientCertVerifier>> {
  let ca_pem = std::fs::read(ca_path)?;
  let mut roots = RootCertStore::empty();
  let (added, _) = roots.add_parsable_certificates(
    CertificateDer::pem_slice_iter(&ca_pem)
      .collect::<Result<Vec<_>, _>>()
      .map_err(|e| anyhow::anyhow!("parsing CA certificates from {}: {e}", ca_path.display()))?,
  );
  if added == 0 {
    anyhow::bail!("no PEM certificates found in {}", ca_path.display());
  }
  let mut builder = WebPkiClientVerifier::builder_with_provider(roots.into(), crypto_provider());
  if optional {
    builder = builder.allow_unauthenticated();
  }
  builder
    .build()
    .map_err(|e| anyhow::anyhow!("building client certificate verifier: {e}"))
}

/// When the file at `path` was last modified; `None` when it cannot be read.
fn mtime(path: impl AsRef<Path>) -> Option<SystemTime> {
  std::fs::metadata(path).and_then(|m| m.modified()).ok()
}

#[cfg(test)]
mod tests {
  use super::*;

  struct Files {
    dir: tempfile::TempDir,
    tls: TlsConfig,
  }

  impl Files {
    fn new() -> Self {
      let dir = tempfile::tempdir().unwrap();
      let path = |name: &str| dir.path().join(name).to_str().unwrap().to_string();
      let tls = toml::from_str(&format!(
        "cert_path = \"{}\"\nkey_path = \"{}\"\nca_path = \"{}\"\n",
        path("tls.crt"),
        path("tls.key"),
        path("ca.crt")
      ))
      .unwrap();
      let files = Self { dir, tls };
      files.write_identity("first");
      files.write("ca.crt", &self_signed("ca-one").0);
      files
    }

    fn write(&self, name: &str, contents: &str) {
      let path = self.dir.path().join(name);
      // Move the mtime on even where the clock is coarser than the test.
      let last = mtime(&path);
      std::fs::write(&path, contents).unwrap();
      if let Some(last) = last {
        let file = std::fs::File::options().write(true).open(&path).unwrap();
        file.set_modified(last + Duration::from_secs(2)).unwrap();
      }
    }

    fn write_identity(&self, cn: &str) {
      let (cert, key) = self_signed(cn);
      self.write("tls.crt", &cert);
      self.write("tls.key", &key);
    }
  }

  fn self_signed(cn: &str) -> (String, String) {
    let params = rcgen::CertificateParams::new(vec![cn.to_string()]).unwrap();
    let key_pair = rcgen::KeyPair::generate().unwrap();
    let cert = params.self_signed(&key_pair).unwrap();
    (cert.pem(), key_pair.serialize_pem())
  }

  /// The config new connections get, the served leaf and the verifier.
  fn snapshot(
    tls: &ReloadingTls,
  ) -> (
    Arc<ServerConfig>,
    CertificateDer<'static>,
    Arc<dyn ClientCertVerifier>,
  ) {
    let active = tls.active.read().unwrap().clone();
    let loaded = tls.loaded.lock().unwrap();
    (
      active,
      loaded.identity.cert[0].clone(),
      loaded.verifier.clone().unwrap(),
    )
  }

  #[test]
  fn unchanged_files_keep_the_active_config() {
    let files = Files::new();
    let tls = ReloadingTls::load(&files.tls).unwrap();
    let (before, ..) = snapshot(&tls);
    tls.reload_changed();
    assert!(Arc::ptr_eq(&before, &snapshot(&tls).0));
  }

  #[test]
  fn a_new_ca_replaces_the_verifier_and_keeps_the_identity() {
    let files = Files::new();
    let tls = ReloadingTls::load(&files.tls).unwrap();
    let (config, leaf, verifier) = snapshot(&tls);

    files.write("ca.crt", "not a certificate");
    tls.reload_changed();
    let kept = snapshot(&tls);
    assert!(Arc::ptr_eq(&config, &kept.0));
    assert!(Arc::ptr_eq(&verifier, &kept.2));

    let bundle = self_signed("ca-one").0 + &self_signed("ca-two").0;
    files.write("ca.crt", &bundle);
    tls.reload_changed();
    let reloaded = snapshot(&tls);
    assert!(!Arc::ptr_eq(&config, &reloaded.0));
    assert!(!Arc::ptr_eq(&verifier, &reloaded.2));
    assert_eq!(leaf, reloaded.1);
  }

  #[test]
  fn a_bad_ca_does_not_hold_back_a_new_identity() {
    let files = Files::new();
    let tls = ReloadingTls::load(&files.tls).unwrap();
    let (_, leaf, verifier) = snapshot(&tls);

    files.write("ca.crt", "");
    files.write_identity("second");
    tls.reload_changed();
    let reloaded = snapshot(&tls);
    assert_ne!(leaf, reloaded.1);
    assert!(Arc::ptr_eq(&verifier, &reloaded.2));
  }

  #[test]
  fn a_mismatched_identity_is_kept_out_until_it_is_fixed() {
    let files = Files::new();
    let tls = ReloadingTls::load(&files.tls).unwrap();
    let (_, leaf, _) = snapshot(&tls);

    files.write("tls.key", &self_signed("other").1);
    tls.reload_changed();
    assert_eq!(leaf, snapshot(&tls).1);

    files.write_identity("second");
    tls.reload_changed();
    assert_ne!(leaf, snapshot(&tls).1);
  }

  /// The clock is paused, so it moves only while the watcher and its reload are idle: each sleep
  /// past a tick returns after that tick's reload has finished.
  #[tokio::test(start_paused = true)]
  async fn the_watcher_reloads_on_its_interval_and_keeps_the_identity_a_bad_file_replaces() {
    let mut files = Files::new();
    files.tls.cert_reload_interval_secs = 30;
    let tls = ReloadingTls::load(&files.tls).unwrap();
    let (_, first, _) = snapshot(&tls);
    let watcher = tls.watch().unwrap();

    files.write_identity("second");
    tokio::time::sleep(Duration::from_secs(29)).await;
    assert_eq!(first, snapshot(&tls).1, "reloaded before the interval");
    tokio::time::sleep(Duration::from_secs(2)).await;
    let (config, second, _) = snapshot(&tls);
    assert_ne!(first, second);

    files.write("tls.crt", "not a certificate");
    tokio::time::sleep(Duration::from_secs(30)).await;
    let kept = snapshot(&tls);
    assert!(Arc::ptr_eq(&config, &kept.0));
    assert_eq!(second, kept.1);

    files.write_identity("third");
    tokio::time::sleep(Duration::from_secs(30)).await;
    let (_, third, _) = snapshot(&tls);
    assert_ne!(second, third, "a failed reload stopped the watcher");

    watcher.abort();
    files.write_identity("fourth");
    tokio::time::sleep(Duration::from_secs(60)).await;
    assert!(watcher.is_finished());
    assert_eq!(third, snapshot(&tls).1);
  }

  #[tokio::test]
  async fn a_zero_interval_starts_no_watcher() {
    let mut files = Files::new();
    files.tls.cert_reload_interval_secs = 0;
    assert!(ReloadingTls::load(&files.tls).unwrap().watch().is_none());
  }

  #[test]
  fn load_refuses_a_missing_or_empty_ca() {
    let files = Files::new();
    files.write("ca.crt", "");
    assert!(ReloadingTls::load(&files.tls).is_err());
    std::fs::remove_file(files.dir.path().join("ca.crt")).unwrap();
    assert!(ReloadingTls::load(&files.tls).is_err());
  }
}
