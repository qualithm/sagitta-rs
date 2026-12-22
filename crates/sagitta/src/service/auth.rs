//! Who is calling: the handshake, bearer tokens and write access.

use std::sync::Arc;

use arrow_flight::{BasicAuth, HandshakeRequest, HandshakeResponse};
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64_STANDARD;
use futures::StreamExt;
use prost::Message;
use tonic::{Request, Response, Status, Streaming};
use tracing::{debug, info, warn};

use crate::interceptor::InterceptContext;
use crate::service::{BoxedFlightStream, SagittaService};
use crate::{AuthToken, User, UserStore};

/// A request carried more than one `authorization` value.
#[derive(Debug)]
struct RepeatedAuthorization;

/// Split an `authorization` value into its scheme and credential.
///
/// The scheme ends at the first run of whitespace (RFC 9110 section 11.1); the credential is
/// trimmed. Returns `None` when either part is empty.
fn split_authorization(value: &str) -> Option<(&str, &str)> {
  let (scheme, credential) = value.trim().split_once(char::is_whitespace)?;
  let credential = credential.trim();
  (!scheme.is_empty() && !credential.is_empty()).then_some((scheme, credential))
}

/// The default most handshakes authenticated at once: one per available CPU, since each runs a
/// blocking [`UserStore::authenticate`] (a password hash, say) on the blocking pool.
#[must_use]
pub fn default_max_concurrent_authentications() -> usize {
  std::thread::available_parallelism().map_or(4, std::num::NonZeroUsize::get)
}

/// The default longest a handshake waits for an authentication slot, in milliseconds.
pub const DEFAULT_MAX_AUTHENTICATION_WAIT_MS: u64 = 10_000;

/// What a Handshake's `authorization` header presents.
#[derive(Debug, PartialEq, Eq)]
enum HandshakeHeader {
  /// No `authorization` header.
  Absent,
  /// `Basic <base64 username:password>`.
  Basic(String, String),
  /// `Bearer <token>`, as arrow-rs's `FlightSqlServiceClient` sends once it holds a token.
  Bearer(AuthToken),
}

/// How a Handshake ended, the `outcome` label of `sagitta_flight_rpc_handshakes_total`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum HandshakeOutcome {
  /// Basic credentials were accepted and a token issued.
  Authenticated,
  /// A valid bearer token was exchanged for a fresh one.
  Refreshed,
  /// No credentials, with anonymous handshake enabled; no token issued.
  Anonymous,
  /// No credentials, with anonymous handshake disabled.
  MissingCredentials,
  /// An `authorization` header or payload that could not be read.
  MalformedCredentials,
  /// An `authorization` header with a scheme other than Basic or Bearer.
  UnsupportedScheme,
  /// Basic credentials the user store refused.
  InvalidCredentials,
  /// A bearer token the user store does not know or has expired.
  InvalidToken,
  /// The user store refused the handshake for a reason other than the credentials.
  Refused,
  /// No authentication slot came free within the wait bound.
  Busy,
}

impl HandshakeOutcome {
  fn label(self) -> &'static str {
    match self {
      Self::Authenticated => "authenticated",
      Self::Refreshed => "refreshed",
      Self::Anonymous => "anonymous",
      Self::MissingCredentials => "missing_credentials",
      Self::MalformedCredentials => "malformed_credentials",
      Self::UnsupportedScheme => "unsupported_scheme",
      Self::InvalidCredentials => "invalid_credentials",
      Self::InvalidToken => "invalid_token",
      Self::Refused => "refused",
      Self::Busy => "busy",
    }
  }
}

impl SagittaService {
  /// Extract the bearer token from a request's single `authorization` value.
  ///
  /// The scheme is matched without regard to case. Returns `None` when the header is absent,
  /// repeated, not a bearer token or has no credential.
  pub(super) fn extract_bearer_token<T>(request: &Request<T>) -> Option<AuthToken> {
    let value = Self::single_authorization(request.metadata()).ok()??;
    let (scheme, credential) = split_authorization(value.to_str().ok()?)?;
    scheme
      .eq_ignore_ascii_case("bearer")
      .then(|| AuthToken::new(credential))
  }

  /// The request's `authorization` value, `None` when absent, or an error when it is repeated.
  fn single_authorization(
    metadata: &tonic::metadata::MetadataMap,
  ) -> Result<Option<&tonic::metadata::AsciiMetadataValue>, RepeatedAuthorization> {
    let mut values = metadata.get_all("authorization").iter();
    let first = values.next();
    if values.next().is_some() {
      return Err(RepeatedAuthorization);
    }
    Ok(first)
  }

  /// Read the `authorization` header a Handshake carries.
  ///
  /// arrow-rs's `FlightSqlServiceClient::handshake` sends an empty payload with
  /// `Basic <base64>` credentials in this header, replaced by `Bearer <token>`
  /// once the client holds a token. Anything else is refused.
  fn handshake_header(
    metadata: &tonic::metadata::MetadataMap,
  ) -> Result<HandshakeHeader, HandshakeOutcome> {
    let value =
      Self::single_authorization(metadata).map_err(|_| HandshakeOutcome::MalformedCredentials)?;
    let Some(value) = value else {
      return Ok(HandshakeHeader::Absent);
    };
    let value = value
      .to_str()
      .map_err(|_| HandshakeOutcome::MalformedCredentials)?;
    let (scheme, credential) =
      split_authorization(value).ok_or(HandshakeOutcome::MalformedCredentials)?;
    if scheme.eq_ignore_ascii_case("bearer") {
      return Ok(HandshakeHeader::Bearer(AuthToken::new(credential)));
    }
    if !scheme.eq_ignore_ascii_case("basic") {
      return Err(HandshakeOutcome::UnsupportedScheme);
    }
    let encoded = credential;
    let malformed = |_| HandshakeOutcome::MalformedCredentials;
    let decoded = BASE64_STANDARD.decode(encoded).map_err(malformed)?;
    let decoded = String::from_utf8(decoded).map_err(|_| HandshakeOutcome::MalformedCredentials)?;
    let (username, password) = decoded
      .split_once(':')
      .ok_or(HandshakeOutcome::MalformedCredentials)?;
    Ok(HandshakeHeader::Basic(
      username.to_string(),
      password.to_string(),
    ))
  }

  /// Decide a Handshake from its `authorization` header and first payload, and
  /// count the outcome.
  ///
  /// Returns the token to hand the client, or `None` for an anonymous handshake.
  pub(super) async fn authorize_handshake(
    &self,
    peer: Option<std::net::SocketAddr>,
    metadata: &tonic::metadata::MetadataMap,
    payload: &[u8],
  ) -> Result<Option<AuthToken>, Status> {
    // The user store may block (a password hash, a directory lookup), so the decision runs on the
    // blocking pool, and the semaphore bounds how many run at once. A client that drops
    // mid-handshake lets the decision finish, so a dropped refresh has still replaced its token,
    // but its outcome goes unrecorded.
    let acquire = Arc::clone(&self.auth_permits).acquire_owned();
    let acquired = match self.auth_wait {
      Some(wait) => tokio::time::timeout(wait, acquire).await,
      None => Ok(acquire.await),
    };
    let permit = match acquired {
      Ok(permit) => permit.map_err(|_| Status::unavailable("authentication is unavailable"))?,
      Err(_) => {
        let outcome = HandshakeOutcome::Busy;
        crate::rpc_metrics::record_handshake(outcome.label());
        warn!(outcome = outcome.label(), "handshake_refused");
        let error = crate::error::limit_error("TOO_MANY_HANDSHAKES", "too many handshakes waiting");
        return Err(error.into());
      }
    };
    let user_store = Arc::clone(&self.user_store);
    let anonymous_handshake = self.anonymous_handshake;
    let metadata = metadata.clone();
    let payload = payload.to_vec();
    let decided = tokio::task::spawn_blocking(move || {
      let _permit = permit;
      Self::decide_handshake(
        user_store.as_ref(),
        peer,
        anonymous_handshake,
        &metadata,
        &payload,
      )
    })
    .await;
    match decided {
      Ok((outcome, result)) => {
        crate::rpc_metrics::record_handshake(outcome.label());
        match &result {
          Ok(_) => debug!(outcome = outcome.label(), "handshake_accepted"),
          Err(_) => warn!(outcome = outcome.label(), "handshake_refused"),
        }
        result
      }
      // A panicking user store panics the handshake, as it did before the blocking pool.
      Err(error) if error.is_panic() => std::panic::resume_unwind(error.into_panic()),
      Err(_) => Err(Status::unavailable("authentication was cancelled")),
    }
  }

  #[allow(clippy::result_large_err)]
  fn decide_handshake(
    user_store: &dyn UserStore,
    peer: Option<std::net::SocketAddr>,
    anonymous_handshake: bool,
    metadata: &tonic::metadata::MetadataMap,
    payload: &[u8],
  ) -> (HandshakeOutcome, Result<Option<AuthToken>, Status>) {
    let header = match Self::handshake_header(metadata) {
      Ok(header) => header,
      Err(outcome) => {
        let message = match outcome {
          HandshakeOutcome::UnsupportedScheme => "unsupported authorization scheme",
          _ => "malformed credentials in authorization header",
        };
        return (outcome, Err(Status::unauthenticated(message)));
      }
    };

    // Credentials in the payload, as BasicAuth, take precedence over the header.
    if !payload.is_empty() {
      return match BasicAuth::decode(payload) {
        Ok(basic) => Self::authenticate_basic(user_store, peer, &basic.username, &basic.password),
        Err(e) => (
          HandshakeOutcome::MalformedCredentials,
          Err(Status::invalid_argument(format!(
            "invalid BasicAuth payload: {e}"
          ))),
        ),
      };
    }

    match header {
      HandshakeHeader::Basic(username, password) => {
        Self::authenticate_basic(user_store, peer, &username, &password)
      }
      HandshakeHeader::Bearer(token) => match user_store.user_for_token(&token) {
        Some(user) => {
          // A refresh replaces the token, so repeated refreshes never fill the user's token cap.
          let fresh = user_store.create_token(&user);
          user_store.revoke_token(&token);
          (HandshakeOutcome::Refreshed, Ok(Some(fresh)))
        }
        None => (
          HandshakeOutcome::InvalidToken,
          Err(Status::unauthenticated("invalid or expired token")),
        ),
      },
      HandshakeHeader::Absent if anonymous_handshake => (HandshakeOutcome::Anonymous, Ok(None)),
      HandshakeHeader::Absent => (
        HandshakeOutcome::MissingCredentials,
        Err(Status::unauthenticated("missing credentials")),
      ),
    }
  }

  /// Check Basic credentials from `peer` against the user store and issue a token.
  #[allow(clippy::result_large_err)]
  fn authenticate_basic(
    user_store: &dyn UserStore,
    peer: Option<std::net::SocketAddr>,
    username: &str,
    password: &str,
  ) -> (HandshakeOutcome, Result<Option<AuthToken>, Status>) {
    match user_store.try_authenticate_from(peer, username, password) {
      Err(error) => {
        let outcome = match error.kind() {
          crate::Error::Unauthenticated(_) => HandshakeOutcome::InvalidCredentials,
          _ => HandshakeOutcome::Refused,
        };
        warn!(username = %username, error = %error, "authentication_refused");
        (outcome, Err(error.into()))
      }
      Ok(Some(user)) => {
        info!(username = %user.username, access = ?user.access, "user_authenticated");
        (
          HandshakeOutcome::Authenticated,
          Ok(Some(user_store.create_token(&user))),
        )
      }
      Ok(None) => {
        warn!(username = %username, "authentication_failed");
        (
          HandshakeOutcome::InvalidCredentials,
          Err(Status::unauthenticated("invalid credentials")),
        )
      }
    }
  }

  /// Read the first Handshake message and answer it with a token, in the
  /// payload and an `authorization: Bearer` response header.
  pub(super) async fn handshake_impl(
    &self,
    request: Request<Streaming<HandshakeRequest>>,
  ) -> Result<Response<BoxedFlightStream<HandshakeResponse>>, Status> {
    let metadata = request.metadata().clone();
    // `None` when the transport has no socket address, such as a Unix socket.
    let peer = request.remote_addr();
    let mut stream = request.into_inner();
    let handshake_request = stream
      .next()
      .await
      .ok_or_else(|| Status::invalid_argument("empty handshake stream"))?
      .map_err(|e| Status::invalid_argument(format!("failed to read handshake: {e}")))?;

    let token = self
      .authorize_handshake(peer, &metadata, &handshake_request.payload)
      .await?;
    Self::handshake_response(handshake_request.protocol_version, token)
  }

  /// Build a Handshake response carrying `token`, or an empty one without.
  #[allow(clippy::result_large_err)]
  fn handshake_response(
    protocol_version: u64,
    token: Option<AuthToken>,
  ) -> Result<Response<BoxedFlightStream<HandshakeResponse>>, Status> {
    let payload = token
      .as_ref()
      .map(|token| bytes::Bytes::from(token.as_str().to_string()))
      .unwrap_or_default();
    let message = HandshakeResponse {
      protocol_version,
      payload,
    };
    let stream: BoxedFlightStream<HandshakeResponse> =
      Box::pin(futures::stream::once(async { Ok(message) }));
    let mut response = Response::new(stream);
    if let Some(token) = token {
      response.metadata_mut().insert(
        "authorization",
        format!("Bearer {token}")
          .parse()
          .map_err(|_| crate::error::internal_status("failed to create authorization header"))?,
      );
    }
    Ok(response)
  }

  /// Authenticate a request by its bearer token or, without one, by its client certificate.
  ///
  /// An `authorization` header always decides when present: a valid `Bearer <token>` is looked
  /// up and anything else is refused. Without one, the leaf certificate the client presented
  /// over mTLS goes to [`UserStore::user_for_certificate`], which assigns the access.
  #[allow(clippy::result_large_err)]
  pub(super) fn authenticate_request<T>(&self, request: &Request<T>) -> Result<User, Status> {
    let user = self.authenticated_user(request)?;
    crate::observed::record_user(&user.username);
    Ok(user)
  }

  #[allow(clippy::result_large_err)]
  fn authenticated_user<T>(&self, request: &Request<T>) -> Result<User, Status> {
    if request.metadata().contains_key("authorization") {
      if Self::single_authorization(request.metadata()).is_err() {
        return Err(Status::unauthenticated(
          "more than one authorization header",
        ));
      }
      let token = Self::extract_bearer_token(request)
        .ok_or_else(|| Status::unauthenticated("authorization header is not a bearer token"))?;
      return self
        .user_store
        .user_for_token(&token)
        .ok_or_else(|| Status::unauthenticated("invalid or expired token"));
    }

    let peer_certs = request.peer_certs();
    let Some(leaf) = peer_certs.as_deref().and_then(|certs| certs.first()) else {
      return Err(Status::unauthenticated("missing authorization header"));
    };
    let user = self
      .user_store
      .user_for_certificate(leaf)
      .ok_or_else(|| Status::unauthenticated("client certificate not recognised"))?;
    debug!("authenticated_via_client_certificate");
    Ok(user)
  }

  /// Convert an authenticated user into an [`InterceptContext`].
  pub(super) fn intercept_context(user: &User) -> InterceptContext {
    InterceptContext {
      principal: Some(user.username.clone()),
      read_only: !user.can_write(),
      ..InterceptContext::default()
    }
  }
}

/// Refuse a read-only caller with `PERMISSION_DENIED`.
#[allow(clippy::result_large_err)]
pub(super) fn require_write(ctx: &InterceptContext) -> Result<(), Status> {
  if ctx.read_only {
    return Err(Status::permission_denied("write access required"));
  }
  Ok(())
}

#[cfg(test)]
mod tests {
  use super::*;
  use crate::service::testing::*;

  fn encode_basic_auth(username: &str, password: &str) -> bytes::Bytes {
    let auth = BasicAuth {
      username: username.to_string(),
      password: password.to_string(),
    };
    bytes::Bytes::from(auth.encode_to_vec())
  }

  #[test]
  fn test_intercept_context_from_user() {
    let full = User::new("alice", AccessLevel::FullAccess);
    let ctx = SagittaService::intercept_context(&full);
    assert_eq!(ctx.principal.as_deref(), Some("alice"));
    assert!(!ctx.read_only);

    let reader = User::new("bob", AccessLevel::ReadOnly);
    let ctx = SagittaService::intercept_context(&reader);
    assert_eq!(ctx.principal.as_deref(), Some("bob"));
    assert!(ctx.read_only);
  }

  #[test]
  fn test_basic_auth_encoding() {
    let password = random_password();
    let payload = encode_basic_auth("admin", &password);
    let decoded = BasicAuth::decode(payload.as_ref()).unwrap();
    assert_eq!(decoded.username, "admin");
    assert_eq!(decoded.password, password);
  }

  #[test]
  fn test_user_store_authentication() {
    let TestUsers {
      store,
      admin_password,
      reader_password,
    } = TestUsers::new();

    // Valid admin
    let user = store.authenticate("admin", &admin_password);
    assert!(user.is_some());
    let user = user.unwrap();
    assert!(user.can_write());

    // Valid reader
    let user = store.authenticate("reader", &reader_password);
    assert!(user.is_some());
    let user = user.unwrap();
    assert!(!user.can_write());

    // Invalid credentials
    assert!(store.authenticate("admin", &reader_password).is_none());
    assert!(store.authenticate("unknown", &admin_password).is_none());
  }

  #[test]
  fn test_token_generation_and_lookup() {
    let users = TestUsers::new();
    let store = users.store;
    let user = store.authenticate("admin", &users.admin_password).unwrap();
    let token = store.create_token(&user);

    // Token should look up the user
    let looked_up = store.user_for_token(&token);
    assert!(looked_up.is_some());
    assert_eq!(looked_up.unwrap().username, "admin");

    // Invalid token should fail
    let bad_token = crate::AuthToken::new("invalid");
    assert!(store.user_for_token(&bad_token).is_none());
  }

  #[test]
  fn test_unauthenticated_error_code() {
    use crate::Error;

    // Verify the Unauthenticated error maps to the correct gRPC status
    let err = Error::Unauthenticated("invalid credentials".to_string());
    let status: Status = err.into();

    assert_eq!(status.code(), tonic::Code::Unauthenticated);
    assert!(status.message().contains("invalid credentials"));
  }

  #[tokio::test]
  async fn test_extract_bearer_token_valid() {
    use crate::MemoryStore;
    use tonic::metadata::MetadataValue;

    let store = Arc::new(MemoryStore::new());
    let service = SagittaService::builder(store).build().await;

    // Create request with valid Bearer token
    let mut request = Request::new(());
    request.metadata_mut().insert(
      "authorization",
      MetadataValue::try_from("Bearer test-token-123").unwrap(),
    );

    let token = SagittaService::extract_bearer_token(&request);
    assert!(token.is_some());
    assert_eq!(token.unwrap().as_str(), "test-token-123");

    // Verify service is created (silence unused variable warning)
    let _ = service;
  }

  #[test]
  fn test_extract_bearer_token_missing() {
    // Request without authorization header
    let request: Request<()> = Request::new(());

    let token = SagittaService::extract_bearer_token(&request);
    assert!(token.is_none());
  }

  #[test]
  fn test_extract_bearer_token_wrong_scheme() {
    use tonic::metadata::MetadataValue;

    // Request with Basic auth instead of Bearer
    let mut request = Request::new(());
    request.metadata_mut().insert(
      "authorization",
      MetadataValue::try_from(basic_header(&format!("user:{}", random_password()))).unwrap(),
    );

    let token = SagittaService::extract_bearer_token(&request);
    assert!(token.is_none());
  }

  #[tokio::test]
  async fn test_authenticate_request_valid_token() {
    use crate::MemoryStore;
    use tonic::metadata::MetadataValue;

    let store = Arc::new(MemoryStore::new());
    let users = TestUsers::new();
    let user_store = Arc::new(users.store);

    // Create a token for admin user
    let admin = user_store
      .authenticate("admin", &users.admin_password)
      .unwrap();
    let token = user_store.create_token(&admin);

    let service = SagittaService::with_user_store(store, user_store).await;

    // Create request with the valid token
    let mut request = Request::new(());
    request.metadata_mut().insert(
      "authorization",
      MetadataValue::try_from(format!("Bearer {token}")).unwrap(),
    );

    let result = service.authenticate_request(&request);
    assert!(result.is_ok());
    let user = result.unwrap();
    assert_eq!(user.username, "admin");
    assert!(user.can_write());
  }

  #[tokio::test]
  async fn test_authenticate_request_invalid_token() {
    use crate::MemoryStore;
    use tonic::metadata::MetadataValue;

    let store = Arc::new(MemoryStore::new());
    let service = SagittaService::builder(store).build().await;

    // Create request with invalid token
    let mut request = Request::new(());
    request.metadata_mut().insert(
      "authorization",
      MetadataValue::try_from("Bearer invalid-token").unwrap(),
    );

    let result = service.authenticate_request(&request);
    assert!(result.is_err());
    let status = result.unwrap_err();
    assert_eq!(status.code(), tonic::Code::Unauthenticated);
  }

  #[test]
  fn test_extract_bearer_token_reads_any_case_and_spacing() {
    use tonic::metadata::MetadataValue;

    for value in [
      "bearer test-token",
      "BEARER test-token",
      "Bearer  test-token",
      "Bearer\ttest-token ",
    ] {
      let mut request = Request::new(());
      request
        .metadata_mut()
        .insert("authorization", MetadataValue::try_from(value).unwrap());
      let token = SagittaService::extract_bearer_token(&request);
      assert_eq!(
        token.as_ref().map(AuthToken::as_str),
        Some("test-token"),
        "{value:?}"
      );
    }
  }

  #[tokio::test]
  async fn test_authenticate_request_reads_a_lowercase_scheme() {
    use crate::MemoryStore;
    use tonic::metadata::MetadataValue;

    let store = Arc::new(MemoryStore::new());
    let users = TestUsers::new();
    let user_store = Arc::new(users.store);
    let admin = user_store
      .authenticate("admin", &users.admin_password)
      .unwrap();
    let token = user_store.create_token(&admin);
    let service = SagittaService::with_user_store(store, user_store).await;

    let mut request = Request::new(());
    request.metadata_mut().insert(
      "authorization",
      MetadataValue::try_from(format!("bearer  {token}")).unwrap(),
    );
    assert_eq!(
      service.authenticate_request(&request).unwrap().username,
      "admin"
    );
  }

  #[tokio::test]
  async fn test_authenticate_request_refusals_say_why() {
    use crate::MemoryStore;
    use tonic::metadata::MetadataValue;

    let store = Arc::new(MemoryStore::new());
    let service = SagittaService::builder(store).build().await;
    let refusal = |values: &[&str]| {
      let mut request = Request::new(());
      for value in values {
        request
          .metadata_mut()
          .append("authorization", MetadataValue::try_from(*value).unwrap());
      }
      let status = service.authenticate_request(&request).unwrap_err();
      assert_eq!(status.code(), tonic::Code::Unauthenticated);
      status.message().to_string()
    };

    let messages = [
      refusal(&[]),
      refusal(&["Digest abc"]),
      refusal(&["Bearer unknown-token"]),
      refusal(&["Bearer a", "Bearer b"]),
    ];
    assert_eq!(
      messages,
      [
        "missing authorization header",
        "authorization header is not a bearer token",
        "invalid or expired token",
        "more than one authorization header",
      ]
    );
  }

  #[tokio::test]
  async fn test_authenticate_request_missing_header() {
    use crate::MemoryStore;

    let store = Arc::new(MemoryStore::new());
    let service = SagittaService::builder(store).build().await;

    let request: Request<()> = Request::new(());

    let result = service.authenticate_request(&request);
    assert!(result.is_err());
    let status = result.unwrap_err();
    assert_eq!(status.code(), tonic::Code::Unauthenticated);
  }

  #[tokio::test]
  async fn do_put_passes_the_authenticated_caller_to_ingest() {
    use arrow_flight::flight_service_server::FlightServiceServer;
    use tonic::transport::server::TcpIncoming;
    use tonic::transport::{Channel, Server};

    use crate::Store;

    let store = Arc::new(CallerStore::refusing("intruder"));
    let users = Arc::new(InMemoryUserStore::new());
    let token = |name: &str, access: AccessLevel| {
      users
        .create_token(&User::new(name, access))
        .as_str()
        .to_string()
    };
    let writer = token("writer", AccessLevel::FullAccess);
    let intruder = token("intruder", AccessLevel::FullAccess);
    let reader = token("reader", AccessLevel::ReadOnly);
    let service = SagittaService::with_user_store(store.clone(), Arc::new(users.clone())).await;

    let incoming = TcpIncoming::bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let addr = incoming.local_addr().unwrap();
    let server = tokio::spawn(
      Server::builder()
        .add_service(FlightServiceServer::new(service))
        .serve_with_incoming(incoming),
    );
    let channel = Channel::from_shared(format!("http://{addr}"))
      .unwrap()
      .connect()
      .await
      .unwrap();

    // The authenticated principal reaches the store.
    flight_put(channel.clone(), &writer, &["ingest", "first"])
      .await
      .unwrap();
    let expected = |name: &str| InterceptContext {
      principal: Some(name.to_string()),
      read_only: false,
      ..InterceptContext::default()
    };
    assert_eq!(store.seen(), vec![expected("writer")]);

    // A store refusal surfaces as PermissionDenied with the store's message.
    let refused = flight_put(channel.clone(), &intruder, &["ingest", "first"])
      .await
      .unwrap_err();
    assert_eq!(refused.code(), tonic::Code::PermissionDenied);
    assert_eq!(refused.message(), "`intruder` lacks `write:ingest/first`");

    // A read-only caller is refused before ingest runs.
    let read_only = flight_put(channel.clone(), &reader, &["ingest", "first"])
      .await
      .unwrap_err();
    assert_eq!(read_only.code(), tonic::Code::PermissionDenied);
    assert_eq!(read_only.message(), "write access required");

    // An unauthenticated caller is refused before ingest runs.
    let anonymous = flight_put(channel.clone(), "not-a-token", &["ingest", "first"])
      .await
      .unwrap_err();
    assert_eq!(anonymous.code(), tonic::Code::Unauthenticated);

    assert_eq!(store.seen(), vec![expected("writer"), expected("intruder")]);

    // The server keeps serving after a refusal.
    flight_put(channel, &writer, &["ingest", "second"])
      .await
      .unwrap();
    assert!(
      store
        .contains(&DataPath::from(vec!["ingest", "second"]))
        .await
        .unwrap()
    );
    assert_eq!(store.seen().len(), 3);

    server.abort();
  }

  /// Call `rpc` (a Flight RPC, or otherwise a DoAction type) over `client`
  /// with `authorization` set to `auth`, draining any response stream.
  async fn call_rpc(
    mut client: arrow_flight::flight_service_client::FlightServiceClient<tonic::transport::Channel>,
    rpc: &str,
    auth: Option<&str>,
    admin_password: &str,
  ) -> Result<(), Status> {
    fn with_auth<T>(inner: T, auth: Option<&str>) -> Request<T> {
      let mut request = Request::new(inner);
      if let Some(auth) = auth {
        request
          .metadata_mut()
          .insert("authorization", auth.parse().unwrap());
      }
      request
    }

    let descriptor =
      || FlightDescriptor::new_path(vec!["test".to_string(), "integers".to_string()]);
    let data = || futures::stream::iter(vec![FlightData::default()]);
    match rpc {
      "Handshake" => {
        let request = HandshakeRequest {
          protocol_version: 0,
          payload: encode_basic_auth("admin", admin_password),
        };
        let stream = futures::stream::iter(vec![request]);
        let _: Vec<_> = client
          .handshake(with_auth(stream, auth))
          .await?
          .into_inner()
          .try_collect()
          .await?;
      }
      "ListFlights" => {
        let _: Vec<_> = client
          .list_flights(with_auth(Criteria::default(), auth))
          .await?
          .into_inner()
          .try_collect()
          .await?;
      }
      "GetFlightInfo" => {
        client
          .get_flight_info(with_auth(descriptor(), auth))
          .await?;
      }
      "PollFlightInfo" => {
        client
          .poll_flight_info(with_auth(descriptor(), auth))
          .await?;
      }
      "GetSchema" => {
        client.get_schema(with_auth(descriptor(), auth)).await?;
      }
      "DoGet" => {
        let _: Vec<_> = client
          .do_get(with_auth(path_ticket(&["test", "integers"]), auth))
          .await?
          .into_inner()
          .try_collect()
          .await?;
      }
      "DoPut" => {
        let _: Vec<_> = client
          .do_put(with_auth(data(), auth))
          .await?
          .into_inner()
          .try_collect()
          .await?;
      }
      "DoExchange" => {
        let _: Vec<_> = client
          .do_exchange(with_auth(data(), auth))
          .await?
          .into_inner()
          .try_collect()
          .await?;
      }
      "ListActions" => {
        let _: Vec<_> = client
          .list_actions(with_auth(Empty {}, auth))
          .await?
          .into_inner()
          .try_collect()
          .await?;
      }
      action => {
        let action = Action {
          r#type: action.to_string(),
          body: bytes::Bytes::new(),
        };
        let _: Vec<_> = client
          .do_action(with_auth(action, auth))
          .await?
          .into_inner()
          .try_collect()
          .await?;
      }
    }
    Ok(())
  }

  /// Every RPC, every built-in action and a custom action refuse a caller with
  /// no `authorization` header and one with a bad token, except the anonymous
  /// allowlist: Handshake and the `healthcheck` action.
  #[tokio::test]
  async fn test_every_rpc_and_action_requires_authentication_over_the_wire() {
    use arrow_flight::flight_service_client::FlightServiceClient;
    use arrow_flight::flight_service_server::FlightServiceServer;
    use tonic::transport::server::TcpIncoming;
    use tonic::transport::{Channel, Server};

    struct Probe;

    #[tonic::async_trait]
    impl CustomAction for Probe {
      fn action_type(&self) -> &str {
        "probe"
      }
      fn description(&self) -> &str {
        "custom action under test"
      }
      async fn execute_with_context(
        &self,
        _ctx: &InterceptContext,
        _body: bytes::Bytes,
      ) -> Result<Vec<bytes::Bytes>, Status> {
        Ok(vec![bytes::Bytes::from_static(b"ran")])
      }
    }

    let (service, _, token, password) =
      service_with_admin(Arc::new(crate::MemoryStore::with_test_fixtures())).await;
    let service = service
      .register_action(Arc::new(Probe))
      .with_demo_rpcs(true);
    let incoming = TcpIncoming::bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let addr = incoming.local_addr().unwrap();
    let server = tokio::spawn(
      Server::builder()
        .add_service(FlightServiceServer::new(service))
        .serve_with_incoming(incoming),
    );
    let channel = Channel::from_shared(format!("http://{addr}"))
      .unwrap()
      .connect()
      .await
      .unwrap();
    let client = FlightServiceClient::new(channel);

    // The actions ListActions advertises, so a new built-in is covered too.
    let valid = format!("Bearer {token}");
    let mut advertised: Vec<String> = client
      .clone()
      .list_actions(token_request(Empty {}, &token))
      .await
      .unwrap()
      .into_inner()
      .map_ok(|action| action.r#type)
      .try_collect()
      .await
      .unwrap();
    assert!(advertised.iter().any(|a| a == "probe"));
    assert_eq!(advertised.len(), 11);

    let mut rpcs: Vec<String> = [
      "Handshake",
      "ListFlights",
      "GetFlightInfo",
      "PollFlightInfo",
      "GetSchema",
      "DoGet",
      "DoPut",
      "DoExchange",
      "ListActions",
    ]
    .iter()
    .map(|s| s.to_string())
    .collect();
    rpcs.append(&mut advertised);
    // Refused, so not advertised, but still behind authentication.
    rpcs.extend(
      [
        "BeginTransaction",
        "EndTransaction",
        "BeginSavepoint",
        "EndSavepoint",
      ]
      .map(String::from),
    );
    let anonymous_allowed = ["Handshake", "healthcheck"];

    for rpc in &rpcs {
      for auth in [None, Some("Bearer not-a-valid-token")] {
        let result = call_rpc(client.clone(), rpc, auth, &password).await;
        if anonymous_allowed.contains(&rpc.as_str()) {
          assert!(result.is_ok(), "{rpc} with {auth:?}: {result:?}");
        } else {
          let status = result.expect_err(&format!("{rpc} with {auth:?} was accepted"));
          assert_eq!(
            status.code(),
            tonic::Code::Unauthenticated,
            "{rpc} with {auth:?}: {status:?}"
          );
        }
      }
    }

    // A valid token passes authentication, so the refusals above are about the caller.
    call_rpc(client.clone(), "ListActions", Some(&valid), &password)
      .await
      .unwrap();
    call_rpc(client, "probe", Some(&valid), &password)
      .await
      .unwrap();

    server.abort();
  }

  #[tokio::test]
  async fn test_write_authorization_denied_for_reader() {
    use crate::MemoryStore;
    use tonic::metadata::MetadataValue;

    let store = Arc::new(MemoryStore::new());
    let users = TestUsers::new();
    let user_store = Arc::new(users.store);

    // Create token for read-only user
    let reader = user_store
      .authenticate("reader", &users.reader_password)
      .unwrap();
    let token = user_store.create_token(&reader);

    let service = SagittaService::with_user_store(store, user_store).await;

    // Create request with reader token
    let mut request: Request<()> = Request::new(());
    request.metadata_mut().insert(
      "authorization",
      MetadataValue::try_from(format!("Bearer {token}")).unwrap(),
    );

    // Authenticate succeeds
    let user = service.authenticate_request(&request).unwrap();
    assert_eq!(user.username, "reader");

    // But write access is denied
    assert!(!user.can_write());

    // This would result in PERMISSION_DENIED in do_put/do_exchange
  }

  #[tokio::test]
  async fn test_write_authorization_granted_for_admin() {
    use crate::MemoryStore;
    use tonic::metadata::MetadataValue;

    let store = Arc::new(MemoryStore::new());
    let users = TestUsers::new();
    let user_store = Arc::new(users.store);

    // Create token for admin user
    let admin = user_store
      .authenticate("admin", &users.admin_password)
      .unwrap();
    let token = user_store.create_token(&admin);

    let service = SagittaService::with_user_store(store, user_store).await;

    // Create request with admin token
    let mut request: Request<()> = Request::new(());
    request.metadata_mut().insert(
      "authorization",
      MetadataValue::try_from(format!("Bearer {token}")).unwrap(),
    );

    // Authenticate succeeds
    let user = service.authenticate_request(&request).unwrap();
    assert_eq!(user.username, "admin");

    // Write access is granted
    assert!(user.can_write());
  }

  #[test]
  fn test_permission_denied_error_code() {
    // Verify PERMISSION_DENIED status code is correct
    let status = Status::permission_denied("write access required");
    assert_eq!(status.code(), tonic::Code::PermissionDenied);
  }

  /// Call `handshake` over a loopback connection with a Basic header for `credentials`.
  async fn handshake(
    service: SagittaService,
    credentials: &str,
  ) -> Result<Response<Streaming<HandshakeResponse>>, Status> {
    let messages = futures::stream::iter([HandshakeRequest {
      protocol_version: 7,
      payload: bytes::Bytes::new(),
    }]);
    let mut request = Request::new(messages);
    *request.metadata_mut() = auth_metadata(Some(&basic_header(credentials)));
    loopback_client(service).await.handshake(request).await
  }

  #[tokio::test]
  async fn test_handshake_returns_a_token_the_service_accepts() {
    let (service, password) = handshake_service().await;
    let users = service.user_store.clone();
    let response = handshake(service, &format!("admin:{password}"))
      .await
      .unwrap();
    let header = response.metadata().get("authorization").unwrap().clone();

    let messages: Vec<HandshakeResponse> = response.into_inner().try_collect().await.unwrap();
    let [message] = messages.as_slice() else {
      panic!("{} handshake responses", messages.len());
    };
    assert_eq!(message.protocol_version, 7);
    let token = std::str::from_utf8(&message.payload).unwrap();
    assert_eq!(header, format!("Bearer {token}"));
    let user = users.user_for_token(&crate::AuthToken::new(token)).unwrap();
    assert_eq!(user.username, "admin");
  }

  #[tokio::test]
  async fn test_handshake_refuses_a_wrong_password() {
    let (service, password) = handshake_service().await;
    let err = handshake(service, &format!("admin:{password}x"))
      .await
      .unwrap_err();
    assert_eq!(err.code(), tonic::Code::Unauthenticated);
  }

  /// A service whose only user is `admin`, with the returned password.
  async fn handshake_service() -> (SagittaService, String) {
    let password = random_password();
    let mut users = InMemoryUserStore::new();
    users.add_user("admin", &password, AccessLevel::FullAccess);
    let service =
      SagittaService::with_user_store(Arc::new(crate::MemoryStore::new()), Arc::new(users)).await;
    (service, password)
  }

  #[tokio::test]
  async fn test_a_panicking_user_store_panics_the_handshake() {
    struct Panics(InMemoryUserStore);

    impl UserStore for Panics {
      fn authenticate(&self, _: &str, _: &str) -> Option<crate::User> {
        panic!("the user store broke")
      }
      fn user_for_token(&self, token: &crate::AuthToken) -> Option<crate::User> {
        self.0.user_for_token(token)
      }
      fn create_token(&self, user: &crate::User) -> crate::AuthToken {
        self.0.create_token(user)
      }
    }

    let users = Arc::new(Panics(InMemoryUserStore::new()));
    let service = SagittaService::with_user_store(Arc::new(crate::MemoryStore::new()), users).await;
    let handshake = tokio::spawn(async move {
      let header = auth_metadata(Some(&basic_header("admin:x")));
      service.authorize_handshake(None, &header, &[]).await
    });
    let panicked = handshake.await.expect_err("the handshake answered");
    let message = panicked.into_panic();
    assert_eq!(
      message.downcast_ref::<&str>(),
      Some(&"the user store broke")
    );
  }

  #[test]
  fn test_a_handshake_cancelled_by_shutdown_is_unavailable() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let (service, password) = runtime.block_on(handshake_service());
    let handle = runtime.handle().clone();
    runtime.shutdown_background();

    // The blocking pool drops the decision unrun.
    let _entered = handle.enter();
    let header = auth_metadata(Some(&basic_header(&format!("admin:{password}"))));
    let decided = futures::executor::block_on(service.authorize_handshake(None, &header, &[]));
    assert_eq!(decided.unwrap_err().code(), tonic::Code::Unavailable);
  }

  /// A user store whose `authenticate` blocks its thread for `delay`, like a password hash, and
  /// records how many calls ran at once.
  struct SlowUserStore {
    inner: InMemoryUserStore,
    delay: std::time::Duration,
    active: std::sync::atomic::AtomicUsize,
    peak: std::sync::atomic::AtomicUsize,
  }

  impl SlowUserStore {
    fn new(inner: InMemoryUserStore, delay: std::time::Duration) -> Self {
      Self {
        inner,
        delay,
        active: std::sync::atomic::AtomicUsize::new(0),
        peak: std::sync::atomic::AtomicUsize::new(0),
      }
    }
  }

  impl UserStore for SlowUserStore {
    fn authenticate(&self, username: &str, password: &str) -> Option<crate::User> {
      use std::sync::atomic::Ordering;
      let now = self.active.fetch_add(1, Ordering::SeqCst) + 1;
      self.peak.fetch_max(now, Ordering::SeqCst);
      std::thread::sleep(self.delay);
      self.active.fetch_sub(1, Ordering::SeqCst);
      self.inner.authenticate(username, password)
    }

    fn user_for_token(&self, token: &crate::AuthToken) -> Option<crate::User> {
      self.inner.user_for_token(token)
    }

    fn create_token(&self, user: &crate::User) -> crate::AuthToken {
      self.inner.create_token(user)
    }
  }

  /// A service over a slow store holding `admin`, its password, and a token minted directly.
  async fn slow_handshake_service(
    delay: std::time::Duration,
    max_authentications: usize,
  ) -> (
    Arc<SagittaService>,
    Arc<SlowUserStore>,
    String,
    crate::AuthToken,
  ) {
    let password = random_password();
    let mut users = InMemoryUserStore::new();
    users.add_user("admin", &password, AccessLevel::FullAccess);
    let user = users
      .authenticate("admin", &password)
      .expect("admin signs in");
    let token = users.create_token(&user);
    let store = Arc::new(SlowUserStore::new(users, delay));
    let service = SagittaService::with_user_store(
      Arc::new(crate::MemoryStore::new()),
      Arc::clone(&store) as Arc<dyn UserStore>,
    )
    .await
    .with_max_concurrent_authentications(max_authentications);
    (Arc::new(service), store, password, token)
  }

  /// Slow password checks run off the async workers: with every worker's worth of handshakes
  /// blocked in `authenticate`, a token-authenticated RPC still answers at once.
  #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
  async fn test_slow_authenticate_does_not_stall_other_rpcs() {
    let delay = std::time::Duration::from_millis(400);
    let (service, store, password, token) = slow_handshake_service(delay, 8).await;

    let header = basic_header(&format!("admin:{password}"));
    let handshakes: Vec<_> = (0..8)
      .map(|_| {
        let service = Arc::clone(&service);
        let header = header.clone();
        tokio::spawn(async move {
          service
            .authorize_handshake(None, &auth_metadata(Some(&header)), &[])
            .await
        })
      })
      .collect();
    // Let the handshakes reach the blocking pool.
    while store.active.load(std::sync::atomic::Ordering::SeqCst) == 0 {
      tokio::task::yield_now().await;
    }

    // The probe runs on a worker too, so it would starve if the password checks held them.
    let probe = {
      let service = Arc::clone(&service);
      tokio::spawn(async move {
        service
          .list_flights(token_request(Criteria::default(), &token))
          .await
          .map(|_| ())
      })
    };
    tokio::time::timeout(delay / 2, probe)
      .await
      .expect("ListFlights is not held behind the password checks")
      .expect("joined")
      .expect("a token-authenticated RPC is served");

    for handshake in handshakes {
      let token = handshake
        .await
        .expect("joined")
        .expect("handshake succeeds");
      assert!(token.is_some());
    }
  }

  /// Handshakes beyond the limit wait for a slot instead of all running at once, and still
  /// succeed.
  #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
  async fn test_handshakes_beyond_the_limit_wait() {
    // A limit above the worker count: work on the workers would cap the peak at 2, and no
    // semaphore would let all 8 run.
    let (service, store, password, _) =
      slow_handshake_service(std::time::Duration::from_millis(200), 3).await;

    let header = basic_header(&format!("admin:{password}"));
    let handshakes: Vec<_> = (0..8)
      .map(|_| {
        let service = Arc::clone(&service);
        let header = header.clone();
        tokio::spawn(async move {
          service
            .authorize_handshake(None, &auth_metadata(Some(&header)), &[])
            .await
        })
      })
      .collect();
    for handshake in handshakes {
      let token = handshake
        .await
        .expect("joined")
        .expect("handshake succeeds");
      assert!(token.is_some());
    }

    assert_eq!(store.peak.load(std::sync::atomic::Ordering::SeqCst), 3);
  }

  #[tokio::test]
  async fn test_zero_max_authentications_still_serves_one_at_a_time() {
    let (service, store, password, _) =
      slow_handshake_service(std::time::Duration::from_millis(1), 0).await;
    let token = service
      .authorize_handshake(
        None,
        &auth_metadata(Some(&basic_header(&format!("admin:{password}")))),
        &[],
      )
      .await
      .expect("handshake succeeds");
    assert!(token.is_some());
    assert_eq!(store.peak.load(std::sync::atomic::Ordering::SeqCst), 1);
  }

  #[test]
  fn test_handshake_header_reads_basic_credentials() {
    let password = format!("pa:{}", random_password());
    let header = SagittaService::handshake_header(&auth_metadata(Some(&basic_header(&format!(
      "admin:{password}"
    )))));
    assert_eq!(
      header,
      Ok(HandshakeHeader::Basic("admin".to_string(), password))
    );
  }

  #[test]
  fn test_handshake_header_reads_bearer_and_absent() {
    assert_eq!(
      SagittaService::handshake_header(&auth_metadata(Some("Bearer abc"))),
      Ok(HandshakeHeader::Bearer(AuthToken::new("abc")))
    );
    assert_eq!(
      SagittaService::handshake_header(&auth_metadata(None)),
      Ok(HandshakeHeader::Absent)
    );
  }

  #[test]
  fn test_handshake_header_reads_schemes_in_any_case() {
    assert_eq!(
      SagittaService::handshake_header(&auth_metadata(Some("basic YTpi"))),
      Ok(HandshakeHeader::Basic("a".to_string(), "b".to_string()))
    );
    assert_eq!(
      SagittaService::handshake_header(&auth_metadata(Some("BEARER  abc "))),
      Ok(HandshakeHeader::Bearer(AuthToken::new("abc")))
    );
  }

  #[test]
  fn test_handshake_header_refuses_a_repeated_or_empty_header() {
    let mut repeated = auth_metadata(Some("Bearer abc"));
    repeated.append(
      "authorization",
      tonic::metadata::MetadataValue::from_static("Bearer def"),
    );
    assert_eq!(
      SagittaService::handshake_header(&repeated),
      Err(HandshakeOutcome::MalformedCredentials)
    );
    assert_eq!(
      SagittaService::handshake_header(&auth_metadata(Some("Bearer"))),
      Err(HandshakeOutcome::MalformedCredentials)
    );
  }

  #[test]
  fn test_handshake_header_refuses_malformed_and_other_schemes() {
    let non_utf8 = format!("Basic {}", BASE64_STANDARD.encode([0xff, 0xfe, b':']));
    for value in [
      "Basic not-base64!!".to_string(),
      basic_header("no-colon-here"),
      non_utf8,
    ] {
      assert_eq!(
        SagittaService::handshake_header(&auth_metadata(Some(&value))),
        Err(HandshakeOutcome::MalformedCredentials),
        "{value}"
      );
    }
    let mut non_ascii = tonic::metadata::MetadataMap::new();
    non_ascii.insert(
      "authorization",
      tonic::metadata::MetadataValue::try_from(&b"Basic \xe9"[..]).unwrap(),
    );
    assert_eq!(
      SagittaService::handshake_header(&non_ascii),
      Err(HandshakeOutcome::MalformedCredentials)
    );
    for value in ["Digest abc", "Token abc"] {
      assert_eq!(
        SagittaService::handshake_header(&auth_metadata(Some(value))),
        Err(HandshakeOutcome::UnsupportedScheme),
        "{value}"
      );
    }
  }

  #[tokio::test]
  async fn test_handshake_refuses_malformed_basic_header() {
    let (service, _) = handshake_service().await;
    for value in ["Basic not-base64!!".to_string(), basic_header("no-colon")] {
      let err = service
        .authorize_handshake(None, &auth_metadata(Some(&value)), &[])
        .await
        .unwrap_err();
      assert_eq!(err.code(), tonic::Code::Unauthenticated, "{value}");
      assert!(err.message().contains("malformed credentials"), "{value}");
    }
  }

  #[tokio::test]
  async fn test_handshake_refuses_unknown_scheme() {
    let (service, _) = handshake_service().await;
    let err = service
      .authorize_handshake(None, &auth_metadata(Some("Digest abc")), &[])
      .await
      .unwrap_err();
    assert_eq!(err.code(), tonic::Code::Unauthenticated);
    assert_eq!(err.message(), "unsupported authorization scheme");
  }

  #[tokio::test]
  async fn test_handshake_basic_header_and_payload_issue_tokens() {
    let (service, password) = handshake_service().await;
    let token = service
      .authorize_handshake(
        None,
        &auth_metadata(Some(&basic_header(&format!("admin:{password}")))),
        &[],
      )
      .await
      .unwrap()
      .unwrap();
    assert!(service.user_store.user_for_token(&token).is_some());

    let payload = BasicAuth {
      username: "admin".to_string(),
      password,
    }
    .encode_to_vec();
    let token = service
      .authorize_handshake(None, &auth_metadata(None), &payload)
      .await
      .unwrap()
      .unwrap();
    assert!(service.user_store.user_for_token(&token).is_some());

    let wrong = BasicAuth {
      username: "admin".to_string(),
      password: random_password(),
    }
    .encode_to_vec();
    let err = service
      .authorize_handshake(None, &auth_metadata(None), &wrong)
      .await
      .unwrap_err();
    assert_eq!(err.code(), tonic::Code::Unauthenticated);

    let err = service
      .authorize_handshake(None, &auth_metadata(None), b"\xff\xff")
      .await
      .unwrap_err();
    assert_eq!(err.code(), tonic::Code::InvalidArgument);
  }

  /// Records the peer each `authenticate_from` call receives.
  struct PeerRecordingStore {
    inner: InMemoryUserStore,
    peers: std::sync::Mutex<Vec<Option<std::net::SocketAddr>>>,
  }

  impl UserStore for PeerRecordingStore {
    fn authenticate(&self, _: &str, _: &str) -> Option<crate::User> {
      unreachable!("the handshake calls authenticate_from")
    }

    fn authenticate_from(
      &self,
      peer: Option<std::net::SocketAddr>,
      username: &str,
      password: &str,
    ) -> Option<crate::User> {
      self.peers.lock().unwrap().push(peer);
      self.inner.authenticate(username, password)
    }

    fn user_for_token(&self, token: &crate::AuthToken) -> Option<crate::User> {
      self.inner.user_for_token(token)
    }

    fn create_token(&self, user: &crate::User) -> crate::AuthToken {
      self.inner.create_token(user)
    }
  }

  /// Basic credentials in the header or the payload reach the store with the handshake's peer,
  /// or `None` when it has none, and a wrong password still does.
  #[tokio::test]
  async fn test_handshake_passes_peer_to_user_store() {
    let password = random_password();
    let mut users = InMemoryUserStore::new();
    users.add_user("admin", &password, AccessLevel::FullAccess);
    let store = Arc::new(PeerRecordingStore {
      inner: users,
      peers: std::sync::Mutex::new(Vec::new()),
    });
    let service = SagittaService::with_user_store(
      Arc::new(crate::MemoryStore::new()),
      Arc::clone(&store) as Arc<dyn UserStore>,
    )
    .await;
    let peer: std::net::SocketAddr = "192.0.2.7:40123".parse().unwrap();

    let header = auth_metadata(Some(&basic_header(&format!("admin:{password}"))));
    assert!(
      service
        .authorize_handshake(Some(peer), &header, &[])
        .await
        .unwrap()
        .is_some()
    );
    let payload = BasicAuth {
      username: "admin".to_string(),
      password: random_password(),
    }
    .encode_to_vec();
    assert!(
      service
        .authorize_handshake(None, &auth_metadata(None), &payload)
        .await
        .is_err()
    );
    assert_eq!(*store.peers.lock().unwrap(), [Some(peer), None]);
  }

  /// A store that implements only `authenticate` still signs callers in through the default
  /// `authenticate_from`.
  #[test]
  fn test_authenticate_from_defaults_to_authenticate() {
    let password = random_password();
    let mut users = InMemoryUserStore::new();
    users.add_user("admin", &password, AccessLevel::FullAccess);
    let peer = Some("192.0.2.7:40123".parse().unwrap());
    assert!(users.authenticate_from(peer, "admin", &password).is_some());
    assert!(
      users
        .authenticate_from(None, "admin", &random_password())
        .is_none()
    );
  }

  #[tokio::test]
  async fn test_handshake_refreshes_valid_bearer_and_refuses_invalid() {
    let (service, password) = handshake_service().await;
    let user = service.user_store.authenticate("admin", &password).unwrap();
    let old = service.user_store.create_token(&user);

    let fresh = service
      .authorize_handshake(None, &auth_metadata(Some(&format!("Bearer {old}"))), &[])
      .await
      .unwrap()
      .unwrap();
    assert_ne!(fresh, old);
    assert_eq!(
      service.user_store.user_for_token(&fresh).unwrap().username,
      "admin"
    );
    // The refreshed token is revoked, so refreshing never fills the user's token cap.
    assert!(service.user_store.user_for_token(&old).is_none());
    let mut current = fresh;
    for _ in 0..200 {
      current = service
        .authorize_handshake(
          None,
          &auth_metadata(Some(&format!("Bearer {current}"))),
          &[],
        )
        .await
        .unwrap()
        .unwrap();
    }
    assert!(service.user_store.user_for_token(&current).is_some());

    let err = service
      .authorize_handshake(None, &auth_metadata(Some("Bearer not-a-token")), &[])
      .await
      .unwrap_err();
    assert_eq!(err.code(), tonic::Code::Unauthenticated);
    assert_eq!(err.message(), "invalid or expired token");
  }

  #[tokio::test]
  async fn test_handshake_anonymous_only_when_enabled() {
    let (service, _) = handshake_service().await;
    let err = service
      .authorize_handshake(None, &auth_metadata(None), &[])
      .await
      .unwrap_err();
    assert_eq!(err.code(), tonic::Code::Unauthenticated);
    assert_eq!(err.message(), "missing credentials");

    let service = service.with_anonymous_handshake(true);
    assert!(
      service
        .authorize_handshake(None, &auth_metadata(None), &[])
        .await
        .unwrap()
        .is_none()
    );
    // Opting in does not admit a malformed header.
    assert!(
      service
        .authorize_handshake(None, &auth_metadata(Some("Basic !!")), &[])
        .await
        .is_err()
    );
  }

  #[test]
  fn test_handshake_outcomes_are_counted() {
    use metrics_util::debugging::{DebugValue, DebuggingRecorder};

    // The metrics are recorded on the calling task, so a current-thread runtime keeps them under
    // this thread's local recorder.
    let runtime = tokio::runtime::Builder::new_current_thread()
      .enable_all()
      .build()
      .expect("runtime");
    let (service, password) = runtime.block_on(handshake_service());
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    metrics::with_local_recorder(&recorder, || {
      runtime.block_on(async {
        let _ = service
          .authorize_handshake(
            None,
            &auth_metadata(Some(&basic_header(&format!("admin:{password}")))),
            &[],
          )
          .await;
        let _ = service
          .authorize_handshake(None, &auth_metadata(Some("Basic !!")), &[])
          .await;
        let _ = service
          .authorize_handshake(None, &auth_metadata(Some("Digest x")), &[])
          .await;
        let _ = service
          .authorize_handshake(None, &auth_metadata(None), &[])
          .await;
      });
    });

    let mut outcomes: Vec<(String, u64)> = snapshotter
      .snapshot()
      .into_vec()
      .into_iter()
      .filter(|(key, ..)| key.key().name() == "sagitta_flight_rpc_handshakes_total")
      .map(|(key, _, _, value)| {
        let outcome = key
          .key()
          .labels()
          .find(|l| l.key() == "outcome")
          .unwrap()
          .value()
          .to_string();
        let DebugValue::Counter(count) = value else {
          panic!("not a counter")
        };
        (outcome, count)
      })
      .collect();
    outcomes.sort();
    assert_eq!(
      outcomes,
      vec![
        ("authenticated".to_string(), 1),
        ("malformed_credentials".to_string(), 1),
        ("missing_credentials".to_string(), 1),
        ("unsupported_scheme".to_string(), 1),
      ]
    );
  }

  #[test]
  fn test_handshake_outcome_labels_are_distinct() {
    let outcomes = [
      HandshakeOutcome::Authenticated,
      HandshakeOutcome::Refreshed,
      HandshakeOutcome::Anonymous,
      HandshakeOutcome::MissingCredentials,
      HandshakeOutcome::MalformedCredentials,
      HandshakeOutcome::UnsupportedScheme,
      HandshakeOutcome::InvalidCredentials,
      HandshakeOutcome::InvalidToken,
      HandshakeOutcome::Refused,
      HandshakeOutcome::Busy,
    ];
    let labels: std::collections::HashSet<_> = outcomes.iter().map(|o| o.label()).collect();
    assert_eq!(labels.len(), outcomes.len());
  }

  /// Refuses every handshake as overloaded, with its own reason.
  struct SheddingStore;

  impl UserStore for SheddingStore {
    fn authenticate(&self, _: &str, _: &str) -> Option<crate::User> {
      unreachable!("the handshake calls try_authenticate_from")
    }

    fn try_authenticate_from(
      &self,
      _: Option<std::net::SocketAddr>,
      _: &str,
      _: &str,
    ) -> crate::Result<Option<crate::User>> {
      let reason = crate::ErrorReason::new("VERIFY_LIMIT", "store.example.com")
        .with_retry_after(std::time::Duration::from_millis(50));
      Err(crate::Error::ResourceExhausted("too many sign-ins".to_string()).with_reason(reason))
    }

    fn user_for_token(&self, _: &crate::AuthToken) -> Option<crate::User> {
      None
    }

    fn create_token(&self, _: &crate::User) -> crate::AuthToken {
      unreachable!("no user signs in")
    }
  }

  /// A store's refusal reaches the client with its code and reason, not as `UNAUTHENTICATED`.
  #[tokio::test]
  async fn test_user_store_refusal_reaches_the_client() {
    use tonic_types::StatusExt;

    let service =
      SagittaService::with_user_store(Arc::new(crate::MemoryStore::new()), Arc::new(SheddingStore))
        .await;
    let status = service
      .authorize_handshake(
        None,
        &auth_metadata(Some(&basic_header("admin:secret"))),
        &[],
      )
      .await
      .unwrap_err();
    assert_eq!(status.code(), tonic::Code::ResourceExhausted, "{status}");
    let info = status.get_details_error_info().expect("reason sent");
    assert_eq!(info.reason, "VERIFY_LIMIT");
    assert!(status.get_details_retry_info().is_some());

    // The payload form is refused the same way.
    let payload = BasicAuth {
      username: "admin".to_string(),
      password: "secret".to_string(),
    }
    .encode_to_vec();
    let status = service
      .authorize_handshake(None, &auth_metadata(None), &payload)
      .await
      .unwrap_err();
    assert_eq!(status.code(), tonic::Code::ResourceExhausted, "{status}");
  }

  /// A store that implements only `authenticate` keeps signing callers in, and refusing wrong
  /// passwords as `None`, through the default `try_authenticate_from`.
  #[test]
  fn test_try_authenticate_from_defaults_to_authenticate_from() {
    let password = random_password();
    let mut users = InMemoryUserStore::new();
    users.add_user("admin", &password, AccessLevel::FullAccess);
    assert!(
      users
        .try_authenticate_from(None, "admin", &password)
        .unwrap()
        .is_some()
    );
    assert!(
      users
        .try_authenticate_from(None, "admin", &random_password())
        .unwrap()
        .is_none()
    );
  }

  /// A handshake that waits for a slot longer than the bound is refused as busy, with sagitta's
  /// reason, while the one holding the slot still succeeds.
  #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
  async fn test_handshake_wait_is_bounded() {
    use tonic_types::StatusExt;

    let (service, store, password, _) =
      slow_handshake_service(std::time::Duration::from_millis(500), 1).await;
    let service = Arc::new(
      Arc::into_inner(service)
        .expect("sole owner")
        .with_max_authentication_wait(std::time::Duration::from_millis(20)),
    );
    let header = basic_header(&format!("admin:{password}"));

    let first = {
      let service = Arc::clone(&service);
      let header = header.clone();
      tokio::spawn(async move {
        service
          .authorize_handshake(None, &auth_metadata(Some(&header)), &[])
          .await
      })
    };
    while store.active.load(std::sync::atomic::Ordering::SeqCst) == 0 {
      tokio::task::yield_now().await;
    }

    let status = service
      .authorize_handshake(None, &auth_metadata(Some(&header)), &[])
      .await
      .unwrap_err();
    assert_eq!(status.code(), tonic::Code::ResourceExhausted, "{status}");
    let info = status.get_details_error_info().expect("reason sent");
    assert_eq!(info.reason, "TOO_MANY_HANDSHAKES");
    assert_eq!(info.domain, crate::ERROR_DOMAIN);

    let token = first.await.expect("joined").expect("handshake succeeds");
    assert!(token.is_some());
  }

  /// Refuses by username: `shed` as overloaded, `denied` as bad credentials, and `slow` after
  /// holding its slot a while.
  struct RefusingStore {
    active: std::sync::atomic::AtomicUsize,
  }

  impl UserStore for RefusingStore {
    fn authenticate(&self, _: &str, _: &str) -> Option<crate::User> {
      unreachable!("the handshake calls try_authenticate_from")
    }

    fn try_authenticate_from(
      &self,
      _: Option<std::net::SocketAddr>,
      username: &str,
      _: &str,
    ) -> crate::Result<Option<crate::User>> {
      match username {
        "shed" => Err(crate::Error::ResourceExhausted("shedding".to_string())),
        "denied" => Err(crate::Error::Unauthenticated("denied".to_string())),
        _ => {
          self
            .active
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
          std::thread::sleep(std::time::Duration::from_millis(300));
          Ok(None)
        }
      }
    }

    fn user_for_token(&self, _: &crate::AuthToken) -> Option<crate::User> {
      None
    }

    fn create_token(&self, _: &crate::User) -> crate::AuthToken {
      unreachable!("no user signs in")
    }
  }

  /// A store's `UNAUTHENTICATED` counts as invalid credentials, any other refusal as refused, and
  /// a handshake that outwaits the bound as busy.
  #[test]
  fn test_handshake_refusals_are_counted() {
    use metrics_util::debugging::{DebugValue, DebuggingRecorder};

    let runtime = tokio::runtime::Builder::new_current_thread()
      .enable_all()
      .build()
      .expect("runtime");
    let store = Arc::new(RefusingStore {
      active: std::sync::atomic::AtomicUsize::new(0),
    });
    let service = Arc::new(
      runtime
        .block_on(SagittaService::with_user_store(
          Arc::new(crate::MemoryStore::new()),
          Arc::clone(&store) as Arc<dyn UserStore>,
        ))
        .with_max_concurrent_authentications(1)
        .with_max_authentication_wait(std::time::Duration::from_millis(20)),
    );
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    metrics::with_local_recorder(&recorder, || {
      runtime.block_on(async {
        let shed = auth_metadata(Some(&basic_header("shed:x")));
        let status = service
          .authorize_handshake(None, &shed, &[])
          .await
          .unwrap_err();
        assert_eq!(status.code(), tonic::Code::ResourceExhausted);
        let denied = auth_metadata(Some(&basic_header("denied:x")));
        let status = service
          .authorize_handshake(None, &denied, &[])
          .await
          .unwrap_err();
        assert_eq!(status.code(), tonic::Code::Unauthenticated);

        let slow = auth_metadata(Some(&basic_header("slow:x")));
        let first = {
          let service = Arc::clone(&service);
          let slow = slow.clone();
          tokio::spawn(async move { service.authorize_handshake(None, &slow, &[]).await })
        };
        while store.active.load(std::sync::atomic::Ordering::SeqCst) == 0 {
          tokio::task::yield_now().await;
        }
        let status = service
          .authorize_handshake(None, &slow, &[])
          .await
          .unwrap_err();
        assert_eq!(status.code(), tonic::Code::ResourceExhausted);
        assert!(first.await.expect("joined").is_err());
      });
    });

    let mut outcomes: Vec<(String, u64)> = snapshotter
      .snapshot()
      .into_vec()
      .into_iter()
      .filter(|(key, ..)| key.key().name() == "sagitta_flight_rpc_handshakes_total")
      .map(|(key, _, _, value)| {
        let outcome = key
          .key()
          .labels()
          .find(|l| l.key() == "outcome")
          .unwrap()
          .value()
          .to_string();
        let DebugValue::Counter(count) = value else {
          panic!("not a counter")
        };
        (outcome, count)
      })
      .collect();
    outcomes.sort();
    assert_eq!(
      outcomes,
      vec![
        ("busy".to_string(), 1),
        ("invalid_credentials".to_string(), 2),
        ("refused".to_string(), 1),
      ]
    );
  }

  /// The server's handshake settings reach the service, a zero wait as no bound.
  #[tokio::test]
  async fn test_authentication_config_reaches_the_service() {
    let server = crate::config::ServerConfig {
      max_concurrent_authentications: 3,
      max_authentication_wait_ms: 250,
      ..crate::config::ServerConfig::default()
    };
    let service = SagittaService::builder(Arc::new(crate::MemoryStore::new()))
      .build()
      .await
      .with_authentication_config(&server);
    assert_eq!(service.auth_permits.available_permits(), 3);
    assert_eq!(
      service.auth_wait,
      Some(std::time::Duration::from_millis(250))
    );

    let server = crate::config::ServerConfig {
      max_authentication_wait_ms: 0,
      ..server
    };
    let service = service.with_authentication_config(&server);
    assert_eq!(service.auth_wait, None);

    let defaults = SagittaService::builder(Arc::new(crate::MemoryStore::new()))
      .build()
      .await;
    assert_eq!(
      defaults.auth_wait,
      Some(std::time::Duration::from_millis(
        DEFAULT_MAX_AUTHENTICATION_WAIT_MS
      ))
    );
  }

  /// A zero bound waits for a slot as long as it takes.
  #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
  async fn test_zero_handshake_wait_is_unbounded() {
    let (service, _, password, _) =
      slow_handshake_service(std::time::Duration::from_millis(50), 1).await;
    let service = Arc::new(
      Arc::into_inner(service)
        .expect("sole owner")
        .with_max_authentication_wait(std::time::Duration::ZERO),
    );
    let header = basic_header(&format!("admin:{password}"));
    let handshakes: Vec<_> = (0..3)
      .map(|_| {
        let service = Arc::clone(&service);
        let header = header.clone();
        tokio::spawn(async move {
          service
            .authorize_handshake(None, &auth_metadata(Some(&header)), &[])
            .await
        })
      })
      .collect();
    for handshake in handshakes {
      assert!(
        handshake
          .await
          .expect("joined")
          .expect("succeeds")
          .is_some()
      );
    }
  }

  /// arrow-rs's `FlightSqlServiceClient` re-handshakes with `Bearer <token>`
  /// in place of its Basic header; it must get a fresh token or an explicit
  /// refusal, never OK with no token.
  #[tokio::test]
  async fn test_arrow_rs_client_rehandshake_gets_fresh_token_or_refusal() {
    use arrow_flight::flight_service_server::FlightServiceServer;
    use arrow_flight::sql::client::FlightSqlServiceClient;
    use tonic::transport::server::TcpIncoming;
    use tonic::transport::{Channel, Server};

    let mut users = InMemoryUserStore::with_token_ttl(1);
    let password = random_password();
    users.add_user("alice", &password, AccessLevel::FullAccess);
    let service =
      SagittaService::with_user_store(Arc::new(crate::MemoryStore::new()), Arc::new(users)).await;
    let incoming = TcpIncoming::bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let addr = incoming.local_addr().unwrap();
    let server = tokio::spawn(
      Server::builder()
        .add_service(FlightServiceServer::new(service))
        .serve_with_incoming(incoming),
    );
    let channel = Channel::from_shared(format!("http://{addr}"))
      .unwrap()
      .connect()
      .await
      .unwrap();

    let mut client = FlightSqlServiceClient::new(channel.clone());
    let first = client.handshake("alice", &password).await.unwrap();
    assert!(!first.is_empty());
    assert_eq!(client.token().unwrap().as_bytes(), first.as_ref());

    // A live token is exchanged for a fresh one.
    let second = client.handshake("alice", &password).await.unwrap();
    assert!(!second.is_empty());
    assert_ne!(first, second);
    assert_eq!(client.token().unwrap().as_bytes(), second.as_ref());

    // Once it expires, the re-handshake is refused rather than answered empty.
    tokio::time::sleep(std::time::Duration::from_millis(1100)).await;
    let err = client.handshake("alice", &password).await.unwrap_err();
    assert!(
      err.to_string().contains("invalid or expired token"),
      "{err}"
    );

    // A client without a token still authenticates with Basic.
    let mut fresh_client = FlightSqlServiceClient::new(channel);
    assert!(
      !fresh_client
        .handshake("alice", &password)
        .await
        .unwrap()
        .is_empty()
    );

    server.abort();
  }
}
