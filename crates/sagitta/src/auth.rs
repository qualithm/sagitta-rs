//! Authentication types and utilities.

use std::collections::HashMap;
use std::sync::Arc;

use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use rand::RngCore;
use rand::rngs::OsRng;
use subtle::ConstantTimeEq;
use tonic::transport::CertificateDer;
use x509_parser::prelude::{FromDer, X509Certificate};

/// Random bytes in each token minted by [`InMemoryUserStore`].
const TOKEN_BYTES: usize = 32;

/// Environment variable holding the password of the insecure test user `admin`.
pub const TEST_ADMIN_PASSWORD_ENV: &str = "SAGITTA_TEST_ADMIN_PASSWORD";

/// Environment variable holding the password of the insecure test user `reader`.
pub const TEST_READER_PASSWORD_ENV: &str = "SAGITTA_TEST_READER_PASSWORD";

/// The insecure test users, each with the environment variable holding its password: `admin`
/// with full access and `reader` with read-only access.
pub(crate) const INSECURE_TEST_USERS: [(&str, &str, AccessLevel); 2] = [
  ("admin", TEST_ADMIN_PASSWORD_ENV, AccessLevel::FullAccess),
  ("reader", TEST_READER_PASSWORD_ENV, AccessLevel::ReadOnly),
];

/// Read an environment variable, treating unset, empty and non-UTF-8 values alike.
fn env_lookup(var: &str) -> Option<String> {
  std::env::var(var).ok()
}

/// A password generated at runtime, so no literal credential reaches a user store in tests.
#[cfg(test)]
pub(crate) fn random_password() -> String {
  let mut bytes = [0u8; 16];
  OsRng.fill_bytes(&mut bytes);
  URL_SAFE_NO_PAD.encode(bytes)
}

/// A user store holding `admin` (full access) and `reader` (read-only) with passwords
/// generated at runtime, for tests that need signed-in users.
#[cfg(test)]
pub(crate) struct TestUsers {
  /// The store holding both users.
  pub(crate) store: InMemoryUserStore,
  /// Password of `admin`.
  pub(crate) admin_password: String,
  /// Password of `reader`.
  pub(crate) reader_password: String,
}

#[cfg(test)]
impl TestUsers {
  /// Create `admin` and `reader`, each with a fresh random password.
  pub(crate) fn new() -> Self {
    let admin_password = random_password();
    let reader_password = random_password();
    let mut store = InMemoryUserStore::new();
    store.add_user("admin", &admin_password, AccessLevel::FullAccess);
    store.add_user("reader", &reader_password, AccessLevel::ReadOnly);
    Self {
      store,
      admin_password,
      reader_password,
    }
  }
}

/// User access level.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AccessLevel {
  /// Read-only access.
  ReadOnly,
  /// Full read/write access.
  FullAccess,
}

/// Authenticated user information.
#[derive(Debug, Clone)]
pub struct User {
  /// Username.
  pub username: String,
  /// Access level.
  pub access: AccessLevel,
}

impl User {
  /// Create a new user.
  pub fn new(username: impl Into<String>, access: AccessLevel) -> Self {
    Self {
      username: username.into(),
      access,
    }
  }

  /// Check if user has write access.
  pub fn can_write(&self) -> bool {
    self.access == AccessLevel::FullAccess
  }
}

/// Bearer token for authenticated sessions.
///
/// `Debug` redacts the token value.
#[derive(Clone, PartialEq, Eq, Hash)]
pub struct AuthToken(String);

impl std::fmt::Debug for AuthToken {
  fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
    f.write_str("AuthToken(<redacted>)")
  }
}

impl AuthToken {
  /// Create a new auth token.
  pub fn new(token: impl Into<String>) -> Self {
    Self(token.into())
  }

  /// Get the token string.
  pub fn as_str(&self) -> &str {
    &self.0
  }

  /// Convert to bytes for wire format.
  pub fn as_bytes(&self) -> &[u8] {
    self.0.as_bytes()
  }
}

impl std::fmt::Display for AuthToken {
  fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
    write!(f, "{}", self.0)
  }
}

/// Pluggable authentication backend.
///
/// Implement this trait to integrate custom identity providers (LDAP,
/// OAuth, database-backed, etc.).
pub trait UserStore: Send + Sync {
  /// Validate credentials and return user if valid.
  fn authenticate(&self, username: &str, password: &str) -> Option<User>;

  /// Look up user by token.
  fn user_for_token(&self, token: &AuthToken) -> Option<User>;

  /// Create and store a token for an authenticated user.
  fn create_token(&self, user: &User) -> AuthToken;

  /// Look up the user a verified mTLS client certificate belongs to.
  ///
  /// Called with the leaf certificate when a request carries no bearer token; `None` refuses the
  /// request. The default recognises no certificate, so `ca_path` alone only gates the transport.
  /// [`client_cert_common_name`] reads the subject CN for a store that maps by name; when the
  /// subject carries more than one CN, the first wins.
  fn user_for_certificate(&self, cert: &CertificateDer<'_>) -> Option<User> {
    let _ = cert;
    None
  }
}

/// The subject Common Name of a DER-encoded X.509 certificate, if it has one.
///
/// When the subject carries more than one CN, the first wins.
#[must_use]
pub fn client_cert_common_name(cert: &CertificateDer<'_>) -> Option<String> {
  let (_, cert) = X509Certificate::from_der(cert.as_ref()).ok()?;
  cert
    .subject()
    .iter_common_name()
    .next()
    .and_then(|cn| cn.as_str().ok())
    .map(str::to_string)
}

/// In-memory [`UserStore`] for development and tests only.
///
/// Passwords are kept in plaintext and compared in constant time; tokens are 32 random bytes
/// from the OS CSPRNG, held in memory and lost on restart. Tokens expire after `token_ttl_secs`
/// seconds (default 3600). For production, implement [`UserStore`] against an identity provider.
/// `Debug` lists usernames and access levels and redacts passwords and tokens.
pub struct InMemoryUserStore {
  users: HashMap<String, (String, AccessLevel)>,
  tokens: std::sync::RwLock<HashMap<AuthToken, (User, std::time::Instant)>>,
  /// Token time-to-live in seconds. Zero means tokens never expire.
  token_ttl_secs: u64,
}

impl std::fmt::Debug for InMemoryUserStore {
  fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
    let mut users: Vec<(&str, AccessLevel)> = self
      .users
      .iter()
      .map(|(name, (_, access))| (name.as_str(), *access))
      .collect();
    users.sort_unstable_by_key(|(name, _)| *name);
    let token_count = self.tokens.read().map_or(0, |tokens| tokens.len());
    f.debug_struct("InMemoryUserStore")
      .field("users", &users)
      .field("token_count", &token_count)
      .field("token_ttl_secs", &self.token_ttl_secs)
      .finish()
  }
}

impl Default for InMemoryUserStore {
  fn default() -> Self {
    Self::new()
  }
}

impl InMemoryUserStore {
  /// Create a new empty user store with a 1-hour token TTL.
  pub fn new() -> Self {
    Self {
      users: HashMap::new(),
      tokens: std::sync::RwLock::new(HashMap::new()),
      token_ttl_secs: 3600,
    }
  }

  /// Create a new empty user store with a custom token TTL.
  ///
  /// Pass `0` to disable token expiry.
  pub fn with_token_ttl(token_ttl_secs: u64) -> Self {
    Self {
      users: HashMap::new(),
      tokens: std::sync::RwLock::new(HashMap::new()),
      token_ttl_secs,
    }
  }

  /// Create a user store holding the insecure test users `admin` (full access) and `reader`
  /// (read-only).
  ///
  /// Their passwords come from [`TEST_ADMIN_PASSWORD_ENV`] and [`TEST_READER_PASSWORD_ENV`]; a
  /// user whose variable is unset or empty is not installed, with a warning naming the
  /// variable. Only for tests and local development, behind the `test-fixtures` feature.
  #[cfg(any(test, feature = "test-fixtures"))]
  pub fn with_insecure_test_users() -> Self {
    Self::insecure_test_users()
  }

  /// The store behind [`with_insecure_test_users`](Self::with_insecure_test_users), also used by
  /// `Sagitta` when `enable_test_fixtures` is set.
  pub(crate) fn insecure_test_users() -> Self {
    Self::insecure_test_users_from(env_lookup)
  }

  /// The insecure test users, with each password read from `lookup` by variable name.
  pub(crate) fn insecure_test_users_from(lookup: impl Fn(&str) -> Option<String>) -> Self {
    let mut store = Self::new();
    for (username, variable, access) in INSECURE_TEST_USERS {
      match lookup(variable).filter(|password| !password.is_empty()) {
        Some(password) => store.add_user(username, &password, access),
        None => tracing::warn!(variable, "test_user_password_unset"),
      }
    }
    store
  }

  /// Number of users in the store.
  pub(crate) fn user_count(&self) -> usize {
    self.users.len()
  }

  /// Add a user to the store.
  pub fn add_user(&mut self, username: &str, password: &str, access: AccessLevel) {
    self
      .users
      .insert(username.to_string(), (password.to_string(), access));
  }

  /// Remove expired tokens from the store.
  fn evict_expired(&self) {
    if self.token_ttl_secs == 0 {
      return;
    }
    let now = std::time::Instant::now();
    let ttl = std::time::Duration::from_secs(self.token_ttl_secs);
    let mut tokens = self.tokens.write().unwrap();
    tokens.retain(|_, (_, created_at)| now.duration_since(*created_at) < ttl);
  }

  /// Generate and store a token for a user.
  ///
  /// The token is 32 bytes from the OS CSPRNG, URL-safe base64 encoded without padding.
  ///
  /// # Panics
  ///
  /// Panics if the OS random number generator fails.
  pub fn create_token(&self, user: &User) -> AuthToken {
    let mut bytes = [0u8; TOKEN_BYTES];
    OsRng.fill_bytes(&mut bytes);
    let token = AuthToken::new(URL_SAFE_NO_PAD.encode(bytes));

    let mut tokens = self.tokens.write().unwrap();
    tokens.insert(token.clone(), (user.clone(), std::time::Instant::now()));

    token
  }
}

impl UserStore for InMemoryUserStore {
  fn authenticate(&self, username: &str, password: &str) -> Option<User> {
    self
      .users
      .get(username)
      .and_then(|(stored_password, access)| {
        if bool::from(stored_password.as_bytes().ct_eq(password.as_bytes())) {
          Some(User::new(username, *access))
        } else {
          None
        }
      })
  }

  fn user_for_token(&self, token: &AuthToken) -> Option<User> {
    self.evict_expired();
    let tokens = self.tokens.read().unwrap();
    if self.token_ttl_secs == 0 {
      tokens.get(token).map(|(user, _)| user.clone())
    } else {
      let ttl = std::time::Duration::from_secs(self.token_ttl_secs);
      tokens.get(token).and_then(|(user, created_at)| {
        if std::time::Instant::now().duration_since(*created_at) < ttl {
          Some(user.clone())
        } else {
          None
        }
      })
    }
  }

  fn create_token(&self, user: &User) -> AuthToken {
    InMemoryUserStore::create_token(self, user)
  }
}

impl UserStore for Arc<InMemoryUserStore> {
  fn authenticate(&self, username: &str, password: &str) -> Option<User> {
    self.as_ref().authenticate(username, password)
  }

  fn user_for_token(&self, token: &AuthToken) -> Option<User> {
    self.as_ref().user_for_token(token)
  }

  fn create_token(&self, user: &User) -> AuthToken {
    self.as_ref().create_token(user)
  }
}

#[cfg(test)]
mod tests {
  use super::*;

  #[test]
  fn test_client_cert_common_name() {
    use rcgen::{CertificateParams, DnType, KeyPair};

    let key = KeyPair::generate().unwrap();
    let mut params = CertificateParams::default();
    params
      .distinguished_name
      .push(DnType::CommonName, "test-client");
    let cert = CertificateDer::from(params.self_signed(&key).unwrap().der().to_vec());
    assert_eq!(
      client_cert_common_name(&cert).as_deref(),
      Some("test-client")
    );

    let mut params = CertificateParams::default();
    params.distinguished_name = rcgen::DistinguishedName::new();
    let cert = CertificateDer::from(params.self_signed(&key).unwrap().der().to_vec());
    assert_eq!(client_cert_common_name(&cert), None);

    assert_eq!(
      client_cert_common_name(&CertificateDer::from(vec![0u8; 4])),
      None
    );
  }

  #[test]
  fn test_in_memory_store_recognises_no_certificate() {
    let cert = CertificateDer::from(vec![0u8; 4]);
    assert!(TestUsers::new().store.user_for_certificate(&cert).is_none());
    assert!(
      Arc::new(TestUsers::new().store)
        .user_for_certificate(&cert)
        .is_none()
    );
  }

  #[test]
  fn test_authenticate_valid_user() {
    let users = TestUsers::new();
    let user = users.store.authenticate("admin", &users.admin_password);
    assert!(user.is_some());
    let user = user.unwrap();
    assert_eq!(user.username, "admin");
    assert_eq!(user.access, AccessLevel::FullAccess);
  }

  #[test]
  fn test_authenticate_invalid_password() {
    let users = TestUsers::new();
    let user = users.store.authenticate("admin", &users.reader_password);
    assert!(user.is_none());
  }

  #[test]
  fn test_authenticate_unknown_user() {
    let users = TestUsers::new();
    let user = users.store.authenticate("unknown", &users.admin_password);
    assert!(user.is_none());
  }

  #[test]
  fn test_token_creation_and_lookup() {
    let TestUsers {
      store,
      reader_password,
      ..
    } = TestUsers::new();
    let user = store.authenticate("reader", &reader_password).unwrap();
    let token = store.create_token(&user);

    let looked_up = store.user_for_token(&token);
    assert!(looked_up.is_some());
    assert_eq!(looked_up.unwrap().username, "reader");
  }

  #[test]
  fn test_reader_cannot_write() {
    let users = TestUsers::new();
    let user = users
      .store
      .authenticate("reader", &users.reader_password)
      .unwrap();
    assert!(!user.can_write());
  }

  #[test]
  fn test_admin_can_write() {
    let users = TestUsers::new();
    let user = users
      .store
      .authenticate("admin", &users.admin_password)
      .unwrap();
    assert!(user.can_write());
  }

  #[test]
  fn test_auth_token_new_and_as_str() {
    let token = AuthToken::new("my-token-value");
    assert_eq!(token.as_str(), "my-token-value");
  }

  #[test]
  fn test_auth_token_as_bytes() {
    let token = AuthToken::new("hello");
    assert_eq!(token.as_bytes(), b"hello");
  }

  #[test]
  fn test_auth_token_display() {
    let token = AuthToken::new("display-token");
    assert_eq!(format!("{token}"), "display-token");
  }

  #[test]
  fn test_auth_token_equality() {
    let t1 = AuthToken::new("same");
    let t2 = AuthToken::new("same");
    assert_eq!(t1, t2);
  }

  #[test]
  fn test_add_user() {
    let password = random_password();
    let mut store = InMemoryUserStore::new();
    store.add_user("alice", &password, AccessLevel::FullAccess);
    let user = store.authenticate("alice", &password);
    assert!(user.is_some());
    assert_eq!(user.unwrap().username, "alice");
  }

  #[test]
  fn test_with_token_ttl_zero_tokens_never_expire() {
    let store = InMemoryUserStore::with_token_ttl(0);
    // Add a user manually
    let mut store = store;
    let password = random_password();
    store.add_user("user", &password, AccessLevel::ReadOnly);

    let user = store.authenticate("user", &password).unwrap();
    let token = store.create_token(&user);

    // With TTL=0, token should always be valid
    let looked_up = store.user_for_token(&token);
    assert!(looked_up.is_some());
    assert_eq!(looked_up.unwrap().username, "user");
  }

  #[test]
  fn test_invalid_token_returns_none() {
    let store = TestUsers::new().store;
    let bad_token = AuthToken::new("nonexistent-token");
    assert!(store.user_for_token(&bad_token).is_none());
  }

  #[test]
  fn test_arc_user_store_authenticate_delegates() {
    use std::sync::Arc;
    let users = TestUsers::new();
    let store = Arc::new(users.store);
    let user = store.authenticate("admin", &users.admin_password);
    assert!(user.is_some());
  }

  fn unix_secs() -> u64 {
    std::time::SystemTime::now()
      .duration_since(std::time::UNIX_EPOCH)
      .unwrap_or_default()
      .as_secs()
  }

  #[test]
  fn test_token_is_random_bytes_without_username_or_timestamp() {
    let store = InMemoryUserStore::new();
    let user = User::new("reader", AccessLevel::ReadOnly);
    let before = unix_secs();
    let token = store.create_token(&user);
    let after = unix_secs();

    let decoded = URL_SAFE_NO_PAD
      .decode(token.as_str())
      .expect("token is url-safe base64 without padding");
    assert!(decoded.len() >= 32, "token carries {} bytes", decoded.len());

    let text = String::from_utf8_lossy(&decoded);
    assert!(!token.as_str().contains("reader"));
    assert!(!text.contains("reader"));
    for secs in before.saturating_sub(1)..=after + 1 {
      assert!(!text.contains(&secs.to_string()));
    }

    let other = store.create_token(&user);
    assert_ne!(token, other);
  }

  #[test]
  fn test_token_forged_from_reader_token_is_rejected() {
    use base64::engine::general_purpose::STANDARD;

    fn xorshift(mut x: u64) -> u64 {
      x ^= x << 13;
      x ^= x >> 7;
      x ^= x << 17;
      x
    }

    let store = InMemoryUserStore::new();
    let reader = store.create_token(&User::new("reader", AccessLevel::ReadOnly));

    // The old scheme was base64("{username}:{unix_secs}:{xorshift state}"). Recover the state
    // the way an attacker would; a random token yields no state, so take its first bytes.
    let decoded = STANDARD
      .decode(reader.as_str())
      .or_else(|_| URL_SAFE_NO_PAD.decode(reader.as_str()))
      .unwrap_or_default();
    let state = String::from_utf8(decoded.clone())
      .ok()
      .and_then(|text| text.rsplit(':').next()?.parse::<u64>().ok())
      .unwrap_or_else(|| {
        let mut first = [0u8; 8];
        let n = decoded.len().min(8);
        first[..n].copy_from_slice(&decoded[..n]);
        u64::from_le_bytes(first)
      });
    let next = xorshift(state);

    let now = unix_secs();
    let admin = store.create_token(&User::new("admin", AccessLevel::FullAccess));
    for secs in now.saturating_sub(1)..=now + 1 {
      let candidate = AuthToken::new(STANDARD.encode(format!("admin:{secs}:{next}")));
      assert_ne!(candidate, admin);
      assert!(store.user_for_token(&candidate).is_none());
    }
    assert!(store.user_for_token(&admin).unwrap().can_write());
  }

  #[test]
  fn test_authenticate_rejects_near_miss_passwords() {
    let password = random_password();
    let mut store = InMemoryUserStore::new();
    store.add_user("alice", &password, AccessLevel::ReadOnly);

    assert!(store.authenticate("alice", &password).is_some());
    assert!(
      store
        .authenticate("alice", &password[..password.len() - 1])
        .is_none()
    );
    assert!(
      store
        .authenticate("alice", &format!("{password}x"))
        .is_none()
    );
    let mut flipped = password.clone().into_bytes();
    flipped[0] ^= 1;
    let flipped = String::from_utf8(flipped).unwrap();
    assert!(store.authenticate("alice", &flipped).is_none());
    assert!(store.authenticate("alice", &password[..0]).is_none());
  }

  #[test]
  fn test_debug_redacts_passwords_and_tokens() {
    let password = random_password();
    let mut store = InMemoryUserStore::new();
    store.add_user("alice", &password, AccessLevel::FullAccess);
    let token = store.create_token(&User::new("alice", AccessLevel::FullAccess));

    let store_debug = format!("{store:?}");
    assert!(store_debug.contains("alice"));
    assert!(!store_debug.contains(&password));
    assert!(!store_debug.contains(token.as_str()));

    let token_debug = format!("{token:?}");
    assert!(!token_debug.contains(token.as_str()));
    assert!(token_debug.contains("AuthToken"));
  }

  #[test]
  fn test_arc_user_store_create_token_delegates() {
    use std::sync::Arc;
    let users = TestUsers::new();
    let store = Arc::new(users.store);
    let user = store
      .authenticate("reader", &users.reader_password)
      .unwrap();
    let token = store.create_token(&user);
    let looked_up = store.user_for_token(&token);
    assert!(looked_up.is_some());
  }

  /// The insecure test users take their passwords from the variables, never a fixed value.
  #[test]
  fn test_insecure_test_users_read_passwords_from_variables() {
    let admin_password = random_password();
    let reader_password = random_password();
    let store = InMemoryUserStore::insecure_test_users_from(|variable| match variable {
      TEST_ADMIN_PASSWORD_ENV => Some(admin_password.clone()),
      TEST_READER_PASSWORD_ENV => Some(reader_password.clone()),
      _ => None,
    });
    assert_eq!(store.user_count(), 2);
    let admin = store.authenticate("admin", &admin_password).unwrap();
    assert_eq!(admin.access, AccessLevel::FullAccess);
    let reader = store.authenticate("reader", &reader_password).unwrap();
    assert_eq!(reader.access, AccessLevel::ReadOnly);
    assert!(store.authenticate("admin", &reader_password).is_none());
  }

  /// A test user whose variable is unset or empty is not installed.
  #[test]
  fn test_insecure_test_users_skip_unset_or_empty_variables() {
    let store = InMemoryUserStore::insecure_test_users_from(|_| None);
    assert_eq!(store.user_count(), 0);

    let reader_password = random_password();
    let store = InMemoryUserStore::insecure_test_users_from(|variable| match variable {
      TEST_ADMIN_PASSWORD_ENV => Some(String::new()),
      _ => Some(reader_password.clone()),
    });
    assert_eq!(store.user_count(), 1);
    assert!(store.authenticate("reader", &reader_password).is_some());
    assert!(store.authenticate("admin", &reader_password).is_none());
  }
}
