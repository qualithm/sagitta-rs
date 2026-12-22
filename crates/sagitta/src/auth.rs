//! Authentication types and utilities.

use std::collections::{HashMap, VecDeque};
use std::net::SocketAddr;
use std::panic::{RefUnwindSafe, UnwindSafe};
use std::sync::Arc;
use std::time::{Duration, Instant};

use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use rand::RngCore;
use rand::rngs::OsRng;
use subtle::ConstantTimeEq;
use tonic::transport::CertificateDer;
use x509_parser::prelude::{FromDer, X509Certificate};

/// Random bytes in each token minted by [`InMemoryUserStore`].
const TOKEN_BYTES: usize = 32;

/// Default cap on live tokens in an [`InMemoryUserStore`], across every user.
pub const DEFAULT_MAX_TOKENS: usize = 100_000;

/// Default cap on live tokens one user may hold in an [`InMemoryUserStore`].
pub const DEFAULT_MAX_TOKENS_PER_USER: usize = 100;

/// Inserts between full sweeps of expired tokens, whatever the TTL.
const SWEEP_EVERY_INSERTS: usize = 1024;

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
#[non_exhaustive]
pub enum AccessLevel {
  /// Read-only access.
  ReadOnly,
  /// Full read/write access.
  FullAccess,
}

/// Authenticated user information.
#[derive(Debug, Clone)]
#[non_exhaustive]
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
///
/// # Threading
///
/// Handshake calls [`try_authenticate_from`](Self::try_authenticate_from),
/// [`create_token`](Self::create_token) and [`revoke_token`](Self::revoke_token) on Tokio's
/// blocking pool, at most
/// [`with_max_concurrent_authentications`](crate::SagittaService::with_max_concurrent_authentications)
/// at once, so they may be slow: a password hash or a directory lookup. Every other RPC calls
/// [`user_for_token`](Self::user_for_token) and
/// [`user_for_certificate`](Self::user_for_certificate) on the request path, on the async
/// workers, so those must be cheap and must not block.
///
/// # Unknown users
///
/// Spend the same work on an unknown username as on a wrong password, for example by verifying
/// against a fixed dummy hash, so response time does not reveal which usernames exist.
pub trait UserStore: Send + Sync {
  /// Validate credentials and return user if valid. Runs on the blocking pool; see the
  /// threading notes above.
  fn authenticate(&self, username: &str, password: &str) -> Option<User>;

  /// Validate credentials sent from `peer`, the handshake caller's address, and return the user
  /// if valid. Runs on the blocking pool; see the threading notes above.
  ///
  /// The Flight handshake calls this through the default
  /// [`try_authenticate_from`](Self::try_authenticate_from), so a store can key policy such as
  /// failure backoff on the caller. `peer` is `None` when the transport has no socket address,
  /// such as a Unix socket or an in-process call. The default ignores `peer` and calls
  /// [`authenticate`](Self::authenticate).
  fn authenticate_from(
    &self,
    peer: Option<SocketAddr>,
    username: &str,
    password: &str,
  ) -> Option<User> {
    let _ = peer;
    self.authenticate(username, password)
  }

  /// Validate credentials sent from `peer`, or refuse the handshake for a reason other than the
  /// credentials. Runs on the blocking pool; see the threading notes above.
  ///
  /// The Flight handshake calls this. `Ok(None)` refuses the credentials with `UNAUTHENTICATED`;
  /// an error is sent to the client as its own code and [reason](crate::Error::with_reason), so a
  /// store shedding load can refuse with [`Error::ResourceExhausted`](crate::Error::ResourceExhausted)
  /// or [`Error::Unavailable`](crate::Error::Unavailable) and the client can back off and retry.
  /// An [`Error::Unauthenticated`](crate::Error::Unauthenticated) counts as refused credentials.
  /// The default calls [`authenticate_from`](Self::authenticate_from) and never refuses.
  ///
  /// Decide a refusal without regard to whether `username` exists, so it reveals no accounts.
  /// The error's message and reason reach the client and the server log, so keep credentials
  /// out of them. A store that wraps another must forward this method as well as
  /// `authenticate_from`. A token refresh takes no part here but waits for the same
  /// authentication slots, so under load it can be refused with `TOO_MANY_HANDSHAKES` too.
  ///
  /// # Errors
  ///
  /// Returns the error to send the client instead of checking the credentials.
  fn try_authenticate_from(
    &self,
    peer: Option<SocketAddr>,
    username: &str,
    password: &str,
  ) -> crate::Result<Option<User>> {
    Ok(self.authenticate_from(peer, username, password))
  }

  /// Look up user by token. Runs on the request path, so it must be cheap.
  fn user_for_token(&self, token: &AuthToken) -> Option<User>;

  /// Create and store a token for an authenticated user.
  fn create_token(&self, user: &User) -> AuthToken;

  /// Revoke a token, so later lookups no longer find it.
  ///
  /// The default does nothing, for stores whose tokens can't be revoked.
  fn revoke_token(&self, token: &AuthToken) {
    let _ = token;
  }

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
/// seconds (default 3600). At most [`DEFAULT_MAX_TOKENS`] tokens live at once, and at most
/// [`DEFAULT_MAX_TOKENS_PER_USER`] per user; minting past either cap evicts the oldest token
/// first ([`with_token_limits`](Self::with_token_limits) changes both). A lookup takes only a
/// read lock; expired tokens are swept while minting. For production, implement [`UserStore`]
/// against an identity provider. `Debug` lists usernames and access levels and redacts
/// passwords and tokens.
pub struct InMemoryUserStore {
  users: HashMap<String, (Credential, AccessLevel)>,
  tokens: std::sync::RwLock<Tokens>,
  /// Token time-to-live in seconds. Zero means tokens never expire.
  token_ttl_secs: u64,
  /// Most live tokens across every user.
  max_tokens: usize,
  /// Most live tokens one user may hold.
  max_tokens_per_user: usize,
  /// Reads the time tokens are minted and expire by; tests replace it.
  clock: Box<Clock>,
}

/// Reads the time. Unwind-safe, so a store holding one still is.
type Clock = dyn Fn() -> Instant + Send + Sync + UnwindSafe + RefUnwindSafe;

/// How a user's password is checked.
enum Credential {
  /// A plaintext password, compared in constant time; for tests and development.
  Plain(String),
  /// An Argon2 password hash in PHC string format.
  Argon2(String),
}

impl Credential {
  fn accepts(&self, password: &str) -> bool {
    match self {
      Self::Plain(stored) => bool::from(stored.as_bytes().ct_eq(password.as_bytes())),
      Self::Argon2(hash) => argon2::PasswordHash::new(hash).is_ok_and(|hash| {
        argon2::PasswordVerifier::verify_password(
          &argon2::Argon2::default(),
          password.as_bytes(),
          &hash,
        )
        .is_ok()
      }),
    }
  }
}

/// Check that `hash` is an Argon2 password hash in PHC string format.
///
/// # Errors
///
/// Returns a message naming what is wrong with it.
pub fn check_password_hash(hash: &str) -> std::result::Result<(), String> {
  let parsed =
    argon2::PasswordHash::new(hash).map_err(|e| format!("not a PHC password hash: {e}"))?;
  argon2::Algorithm::try_from(parsed.algorithm)
    .map_err(|_| format!("`{}` is not an Argon2 algorithm", parsed.algorithm))?;
  if parsed.salt.is_none() || parsed.hash.is_none() {
    return Err("the hash has no salt or no output".to_string());
  }
  argon2::Params::try_from(&parsed).map_err(|e| format!("bad Argon2 parameters: {e}"))?;
  Ok(())
}

/// A hash of a random password with the crate's default costs, checked when no user has the name
/// given, so an unknown name takes as long to refuse as a wrong password and timing does not tell
/// which names exist.
fn dummy_argon2_hash() -> &'static str {
  use argon2::password_hash::{PasswordHasher, SaltString, rand_core::OsRng};
  static HASH: std::sync::OnceLock<String> = std::sync::OnceLock::new();
  HASH.get_or_init(|| {
    let mut password = [0u8; 16];
    OsRng.fill_bytes(&mut password);
    argon2::Argon2::default()
      .hash_password(&password, &SaltString::generate(&mut OsRng))
      .map(|hash| hash.to_string())
      .unwrap_or_default()
  })
}

/// The live tokens, oldest first both overall and per user.
#[derive(Default)]
struct Tokens {
  by_token: HashMap<AuthToken, (User, Instant)>,
  /// Every token in minting order; may still name tokens already removed.
  order: VecDeque<AuthToken>,
  /// Each user's live tokens in minting order.
  by_user: HashMap<String, VecDeque<AuthToken>>,
  inserts_since_sweep: usize,
  last_sweep: Option<Instant>,
}

impl Tokens {
  fn len(&self) -> usize {
    self.by_token.len()
  }

  /// Remove `token`, returning whether it was live.
  fn remove(&mut self, token: &AuthToken) -> bool {
    let Some((user, _)) = self.by_token.remove(token) else {
      return false;
    };
    if let Some(tokens) = self.by_user.get_mut(&user.username) {
      tokens.retain(|t| t != token);
      if tokens.is_empty() {
        self.by_user.remove(&user.username);
      }
    }
    true
  }

  /// Remove every token at least `ttl` old and drop removed tokens from the minting order.
  fn sweep(&mut self, ttl: Option<Duration>, now: Instant) {
    if let Some(ttl) = ttl {
      self
        .by_token
        .retain(|_, (_, created_at)| now.duration_since(*created_at) < ttl);
      let live = &self.by_token;
      self.by_user.retain(|_, tokens| {
        tokens.retain(|t| live.contains_key(t));
        !tokens.is_empty()
      });
    }
    let live = &self.by_token;
    self.order.retain(|t| live.contains_key(t));
    self.inserts_since_sweep = 0;
    self.last_sweep = Some(now);
  }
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
      .field("max_tokens", &self.max_tokens)
      .field("max_tokens_per_user", &self.max_tokens_per_user)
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
    Self::with_token_ttl(3600)
  }

  /// Create a new empty user store with a custom token TTL.
  ///
  /// Pass `0` to disable token expiry.
  pub fn with_token_ttl(token_ttl_secs: u64) -> Self {
    Self {
      users: HashMap::new(),
      tokens: std::sync::RwLock::new(Tokens::default()),
      token_ttl_secs,
      max_tokens: DEFAULT_MAX_TOKENS,
      max_tokens_per_user: DEFAULT_MAX_TOKENS_PER_USER,
      clock: Box::new(Instant::now),
    }
  }

  /// Read the time from `clock` instead of the system's monotonic clock.
  #[cfg(test)]
  fn with_clock(
    mut self,
    clock: impl Fn() -> Instant + Send + Sync + UnwindSafe + RefUnwindSafe + 'static,
  ) -> Self {
    self.clock = Box::new(clock);
    self
  }

  /// Set the most live tokens across every user and per user; each is at least 1. Minting past
  /// either evicts the oldest token it covers.
  #[must_use]
  pub fn with_token_limits(mut self, max_tokens: usize, max_tokens_per_user: usize) -> Self {
    self.max_tokens = max_tokens.max(1);
    self.max_tokens_per_user = max_tokens_per_user.max(1);
    self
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
  /// `Sagitta` when `enable_test_users` is set.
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

  /// Add a user to the store with a plaintext password, for tests and development.
  pub fn add_user(&mut self, username: &str, password: &str, access: AccessLevel) {
    self.users.insert(
      username.to_string(),
      (Credential::Plain(password.to_string()), access),
    );
  }

  /// Add a user whose password is checked against an Argon2 hash in PHC string format, as
  /// `argon2 <salt> -id -e` prints it.
  ///
  /// # Errors
  ///
  /// Returns a message when `password_hash` is not an Argon2 PHC string.
  pub fn add_user_with_hash(
    &mut self,
    username: &str,
    password_hash: &str,
    access: AccessLevel,
  ) -> std::result::Result<(), String> {
    check_password_hash(password_hash)?;
    self.users.insert(
      username.to_string(),
      (Credential::Argon2(password_hash.to_string()), access),
    );
    Ok(())
  }

  /// The token TTL, or `None` when tokens never expire.
  fn ttl(&self) -> Option<Duration> {
    (self.token_ttl_secs > 0).then(|| Duration::from_secs(self.token_ttl_secs))
  }

  /// Whether a full sweep is due: every [`SWEEP_EVERY_INSERTS`] mints, or once a tenth of the
  /// TTL has passed since the last one.
  fn sweep_due(&self, tokens: &Tokens, now: Instant) -> bool {
    if tokens.inserts_since_sweep >= SWEEP_EVERY_INSERTS {
      return true;
    }
    match (self.ttl(), tokens.last_sweep) {
      (Some(ttl), Some(last)) => now.duration_since(last) >= ttl / 10,
      (Some(_), None) => true,
      (None, _) => false,
    }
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

    let now = (self.clock)();
    let mut tokens = self.tokens.write().unwrap();
    if self.sweep_due(&tokens, now) {
      tokens.sweep(self.ttl(), now);
    }
    tokens.inserts_since_sweep += 1;
    tokens.by_token.insert(token.clone(), (user.clone(), now));
    tokens.order.push_back(token.clone());
    let Tokens {
      by_token, by_user, ..
    } = &mut *tokens;
    let mine = by_user.entry(user.username.clone()).or_default();
    mine.push_back(token.clone());
    while mine.len() > self.max_tokens_per_user {
      let Some(oldest) = mine.pop_front() else {
        break;
      };
      by_token.remove(&oldest);
    }
    while tokens.len() > self.max_tokens {
      let Some(oldest) = tokens.order.pop_front() else {
        break;
      };
      tokens.remove(&oldest);
    }

    token
  }
}

impl UserStore for InMemoryUserStore {
  fn authenticate(&self, username: &str, password: &str) -> Option<User> {
    self.users.get(username).map_or_else(
      || {
        let _ = Credential::Argon2(dummy_argon2_hash().to_string()).accepts(password);
        None
      },
      |(credential, access)| {
        credential
          .accepts(password)
          .then(|| User::new(username, *access))
      },
    )
  }

  fn user_for_token(&self, token: &AuthToken) -> Option<User> {
    // A read lock only: expired tokens are swept while minting, so a lookup checks expiry itself.
    let tokens = self.tokens.read().unwrap();
    let (user, created_at) = tokens.by_token.get(token)?;
    match self.ttl() {
      Some(ttl) if (self.clock)().duration_since(*created_at) >= ttl => None,
      _ => Some(user.clone()),
    }
  }

  fn create_token(&self, user: &User) -> AuthToken {
    InMemoryUserStore::create_token(self, user)
  }

  fn revoke_token(&self, token: &AuthToken) {
    self.tokens.write().unwrap().remove(token);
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

  fn revoke_token(&self, token: &AuthToken) {
    self.as_ref().revoke_token(token);
  }
}

#[cfg(test)]
mod tests {
  use super::*;

  fn alice() -> User {
    User::new("alice", AccessLevel::FullAccess)
  }

  #[test]
  fn test_token_map_keeps_at_most_the_total_cap_evicting_the_oldest() {
    let store = InMemoryUserStore::new().with_token_limits(5, 100);
    let tokens: Vec<AuthToken> = (0..15)
      .map(|i| store.create_token(&User::new(format!("user{i}"), AccessLevel::ReadOnly)))
      .collect();
    assert_eq!(store.tokens.read().unwrap().len(), 5);
    for (i, token) in tokens.iter().enumerate() {
      assert_eq!(store.user_for_token(token).is_some(), i >= 10, "token {i}");
    }
  }

  #[test]
  fn test_per_user_cap_keeps_the_newest_and_spares_other_users() {
    let store = InMemoryUserStore::new().with_token_limits(100, 3);
    let bob = store.create_token(&User::new("bob", AccessLevel::ReadOnly));
    let mine: Vec<AuthToken> = (0..5).map(|_| store.create_token(&alice())).collect();
    for (i, token) in mine.iter().enumerate() {
      assert_eq!(store.user_for_token(token).is_some(), i >= 2, "token {i}");
    }
    assert!(store.user_for_token(&bob).is_some());
    assert_eq!(store.tokens.read().unwrap().len(), 4);
  }

  #[test]
  fn test_lookup_takes_no_write_lock() {
    let store = Arc::new(InMemoryUserStore::new());
    let token = store.create_token(&alice());
    let (held, hold) = std::sync::mpsc::channel();
    let (release, wait) = std::sync::mpsc::channel::<()>();
    let holder = {
      let store = store.clone();
      std::thread::spawn(move || {
        let _guard = store.tokens.read().unwrap();
        held.send(()).unwrap();
        wait.recv().unwrap();
      })
    };
    hold.recv().unwrap();
    // A write lock here would wait for the reader on the other thread forever.
    let (found, done) = std::sync::mpsc::channel();
    let lookup = {
      let store = store.clone();
      std::thread::spawn(move || {
        found
          .send(store.user_for_token(&token).map(|u| u.username))
          .unwrap();
      })
    };
    let user = done
      .recv_timeout(Duration::from_secs(5))
      .expect("lookup blocked behind a reader");
    assert_eq!(user.as_deref(), Some("alice"));
    release.send(()).unwrap();
    holder.join().unwrap();
    lookup.join().unwrap();
  }

  /// A store whose clock stands still until the returned handle moves it on.
  fn clocked_store(token_ttl_secs: u64) -> (InMemoryUserStore, impl Fn(Duration)) {
    let now = Arc::new(std::sync::Mutex::new(Instant::now()));
    let clock = now.clone();
    let store =
      InMemoryUserStore::with_token_ttl(token_ttl_secs).with_clock(move || *clock.lock().unwrap());
    (store, move |by| *now.lock().unwrap() += by)
  }

  #[test]
  fn test_the_store_is_unwind_safe() {
    fn check<T: UnwindSafe + RefUnwindSafe + Send + Sync>() {}
    check::<InMemoryUserStore>();
  }

  #[test]
  fn test_token_expires_at_its_ttl_before_any_sweep() {
    let (store, advance) = clocked_store(60);
    let token = store.create_token(&alice());
    advance(Duration::from_secs(60) - Duration::from_nanos(1));
    assert!(store.user_for_token(&token).is_some());
    advance(Duration::from_nanos(1));
    assert!(store.user_for_token(&token).is_none());
    assert_eq!(store.tokens.read().unwrap().len(), 1);
  }

  #[test]
  fn test_token_without_a_ttl_never_expires() {
    let (store, advance) = clocked_store(0);
    let token = store.create_token(&alice());
    advance(Duration::from_secs(10 * 365 * 24 * 3600));
    assert!(store.user_for_token(&token).is_some());
  }

  #[test]
  fn test_minting_sweeps_expired_tokens() {
    let (store, advance) = clocked_store(10);
    store.create_token(&alice());
    advance(Duration::from_secs(20));
    let fresh = store.create_token(&alice());
    let tokens = store.tokens.read().unwrap();
    assert_eq!(tokens.len(), 1);
    assert!(tokens.by_token.contains_key(&fresh));
    assert_eq!(tokens.order.len(), 1);
    assert_eq!(tokens.by_user["alice"].len(), 1);
  }

  #[test]
  fn test_revoke_token_ends_it() {
    let store = Arc::new(InMemoryUserStore::new());
    let token = UserStore::create_token(&store, &alice());
    store.revoke_token(&token);
    assert!(store.user_for_token(&token).is_none());
    assert!(!store.tokens.read().unwrap().by_user.contains_key("alice"));
    // The default does nothing.
    struct Fixed;
    impl UserStore for Fixed {
      fn authenticate(&self, _: &str, _: &str) -> Option<User> {
        None
      }
      fn user_for_token(&self, _: &AuthToken) -> Option<User> {
        Some(alice())
      }
      fn create_token(&self, _: &User) -> AuthToken {
        AuthToken::new("t")
      }
    }
    Fixed.revoke_token(&AuthToken::new("t"));
    assert!(Fixed.user_for_token(&AuthToken::new("t")).is_some());
  }

  #[test]
  fn test_minting_order_stays_bounded_without_expiry() {
    let store = InMemoryUserStore::with_token_ttl(0).with_token_limits(1000, 10);
    for _ in 0..3000 {
      store.create_token(&alice());
    }
    let tokens = store.tokens.read().unwrap();
    assert_eq!(tokens.len(), 10);
    assert!(
      tokens.order.len() <= 10 + SWEEP_EVERY_INSERTS,
      "{}",
      tokens.order.len()
    );
  }

  #[test]
  fn test_token_limits_are_at_least_one() {
    let store = InMemoryUserStore::new().with_token_limits(0, 0);
    let token = store.create_token(&alice());
    assert!(store.user_for_token(&token).is_some());
    assert!(format!("{store:?}").contains("max_tokens: 1"));
  }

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
