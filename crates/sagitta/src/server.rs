//! Server builder for Sagitta.

use std::future::Future;
use std::io;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use crate::{InMemoryUserStore, UserStore};
use crate::{MemoryStore, Store};
use arrow_flight::flight_service_server::FlightServiceServer;
use futures::stream::FuturesUnordered;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio_stream::Stream;
use tonic::transport::Server;
use tonic::transport::server::{Connected, TcpConnectInfo};
use tracing::info;

use crate::config::{Config, ServerConfig};
use crate::extension::SharedSessionExtension;
use crate::interceptor::SharedInterceptor;
use crate::service::{CustomAction, SagittaService};

// ---------------------------------------------------------------------------
// Connection-limited TCP incoming stream
// ---------------------------------------------------------------------------

/// State machine for [`LimitedIncoming`].
enum LimitedIncomingState {
  /// No accepted connection waiting — poll the listener next.
  Idle,
  /// A connection has been accepted from the OS; waiting for a semaphore permit.
  Accepted {
    stream: TcpStream,
    acquiring:
      Pin<Box<dyn Future<Output = Result<OwnedSemaphorePermit, tokio::sync::AcquireError>> + Send>>,
  },
}

/// A TCP incoming stream that limits the number of concurrent connections.
///
/// When the active connection count reaches `max_connections`, new TCP
/// connections are accepted from the OS but held until a permit becomes
/// available, providing back-pressure without closing connections.
struct LimitedIncoming {
  listener: TcpListener,
  semaphore: Arc<Semaphore>,
  state: LimitedIncomingState,
}

impl LimitedIncoming {
  fn new(listener: TcpListener, max_connections: usize) -> Self {
    Self {
      listener,
      semaphore: Arc::new(Semaphore::new(max_connections)),
      state: LimitedIncomingState::Idle,
    }
  }
}

/// A [`TcpStream`] that may carry a semaphore permit.
///
/// When a permit is present, dropping this value releases it, decrementing the
/// active connection count.
struct LimitedStream {
  inner: TcpStream,
  _permit: Option<OwnedSemaphorePermit>,
}

impl LimitedStream {
  fn from_parts(inner: TcpStream, permit: OwnedSemaphorePermit) -> Self {
    Self {
      inner,
      _permit: Some(permit),
    }
  }

  fn unlimited(inner: TcpStream) -> Self {
    Self {
      inner,
      _permit: None,
    }
  }
}

impl AsyncRead for LimitedStream {
  fn poll_read(
    self: Pin<&mut Self>,
    cx: &mut Context<'_>,
    buf: &mut ReadBuf<'_>,
  ) -> Poll<io::Result<()>> {
    Pin::new(&mut self.get_mut().inner).poll_read(cx, buf)
  }
}

impl AsyncWrite for LimitedStream {
  fn poll_write(self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &[u8]) -> Poll<io::Result<usize>> {
    Pin::new(&mut self.get_mut().inner).poll_write(cx, buf)
  }

  fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
    Pin::new(&mut self.get_mut().inner).poll_flush(cx)
  }

  fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
    Pin::new(&mut self.get_mut().inner).poll_shutdown(cx)
  }
}

impl Connected for LimitedStream {
  type ConnectInfo = TcpConnectInfo;

  fn connect_info(&self) -> Self::ConnectInfo {
    self.inner.connect_info()
  }
}

impl Stream for LimitedIncoming {
  type Item = io::Result<LimitedStream>;

  fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
    let this = self.get_mut();

    loop {
      match &mut this.state {
        LimitedIncomingState::Idle => {
          // Accept the next TCP connection.
          match this.listener.poll_accept(cx) {
            Poll::Ready(Ok((stream, _))) => {
              let sem = Arc::clone(&this.semaphore);
              this.state = LimitedIncomingState::Accepted {
                stream,
                acquiring: Box::pin(async move { sem.acquire_owned().await }),
              };
              // Fall through to poll the acquiring future.
            }
            Poll::Ready(Err(e)) => return Poll::Ready(Some(Err(e))),
            Poll::Pending => return Poll::Pending,
          }
        }
        LimitedIncomingState::Accepted {
          stream: _,
          acquiring,
        } => {
          match acquiring.as_mut().poll(cx) {
            Poll::Ready(Ok(permit)) => {
              // Swap state back to Idle and return the stream.
              let old = std::mem::replace(&mut this.state, LimitedIncomingState::Idle);
              if let LimitedIncomingState::Accepted { stream, .. } = old {
                return Poll::Ready(Some(Ok(LimitedStream::from_parts(stream, permit))));
              }
              unreachable!()
            }
            Poll::Ready(Err(_)) => return Poll::Ready(None), // semaphore closed
            Poll::Pending => return Poll::Pending,
          }
        }
      }
    }
  }
}

/// Builder for configuring and running an Arrow Flight server.
///
/// # Errors
///
/// Returns an error from `serve` if binding or TLS configuration fails.
#[non_exhaustive]
pub struct Sagitta {
  config: Config,
  store: Option<Arc<dyn Store>>,
  user_store: Option<Arc<dyn UserStore>>,
  custom_actions: Vec<Arc<dyn CustomAction>>,
  interceptor: Option<SharedInterceptor>,
  session_extension: Option<SharedSessionExtension>,
}

impl Sagitta {
  /// Create a new builder with default configuration.
  pub fn builder() -> Self {
    Self {
      config: Config::default(),
      store: None,
      user_store: None,
      custom_actions: Vec::new(),
      interceptor: None,
      session_extension: None,
    }
  }

  /// Set the server configuration.
  pub fn config(mut self, config: Config) -> Self {
    self.config = config;
    self
  }

  /// Set the storage backend.
  pub fn store(mut self, store: Arc<dyn Store>) -> Self {
    self.store = Some(store);
    self
  }

  /// Set the user store for authentication.
  pub fn user_store(mut self, user_store: Arc<dyn UserStore>) -> Self {
    self.user_store = Some(user_store);
    self
  }

  /// Register a custom action handler.
  pub fn action(mut self, action: Arc<dyn CustomAction>) -> Self {
    self.custom_actions.push(action);
    self
  }

  /// Register a [`StatementInterceptor`](crate::StatementInterceptor) consulted
  /// by the SQL engine before its default statement handling.
  pub fn interceptor(mut self, interceptor: SharedInterceptor) -> Self {
    self.interceptor = Some(interceptor);
    self
  }

  /// Register a [`SessionExtension`](crate::SessionExtension) that applies
  /// embedder DataFusion extensions (`ScalarUDF`s, table functions, optimizer
  /// rules) to the SQL engine's
  /// [`SessionContext`](datafusion::prelude::SessionContext).
  pub fn session_extension(mut self, extension: SharedSessionExtension) -> Self {
    self.session_extension = Some(extension);
    self
  }

  /// Build and start the server, blocking until shutdown.
  ///
  /// # Errors
  ///
  /// Returns an error if the listen address is invalid, TLS configuration
  /// fails, or the server cannot bind.
  pub async fn serve(self) -> anyhow::Result<()> {
    let config = &self.config;
    let addr: SocketAddr = config.listen_addr.parse()?;

    let store: Arc<dyn Store> = self.store.unwrap_or_else(|| {
      if config.enable_test_fixtures {
        Arc::new(MemoryStore::with_test_fixtures())
      } else {
        Arc::new(MemoryStore::new())
      }
    });

    let user_store: Arc<dyn UserStore> = self.user_store.unwrap_or_else(|| {
      if config.enable_test_fixtures {
        Arc::new(InMemoryUserStore::with_test_users())
      } else {
        Arc::new(InMemoryUserStore::new())
      }
    });

    let mut service = SagittaService::build(
      store,
      user_store,
      &config.catalog_name,
      &config.default_schema,
    )
    .await;

    if let Some(interceptor) = self.interceptor {
      service = service.with_interceptor(interceptor);
    }

    if let Some(extension) = self.session_extension {
      service = service.with_session_extension(extension);
    }

    for action in self.custom_actions {
      service = service.register_action(action);
    }

    service = service.with_ipc_limits(config.server.ipc_limits());

    let mut server = transport(&config.server);

    let shutdown_timeout = Duration::from_secs(config.server.shutdown_timeout_secs);
    let max_connections = config.server.max_connections;

    let shutdown_signal = async {
      tokio::signal::ctrl_c()
        .await
        .expect("failed to install signal handler");
      info!("shutdown signal received, draining connections...");
    };

    if let Some(tls_config) = &config.tls {
      // The acceptor's certificate resolver re-reads the identity from a
      // shared holder on every new connection, so a cert-manager renewal
      // (kubelet refreshes the mounted files) takes effect with no restart.
      // Established connections keep the identity they negotiated.
      let resolver = crate::tls_reload::ReloadingCertResolver::from_paths(
        &tls_config.cert_path,
        &tls_config.key_path,
      )?;
      let rustls_config = crate::tls_reload::reloading_server_config(tls_config, resolver.clone())?;
      crate::tls_reload::watch_identity(
        resolver,
        tls_config.cert_path.clone(),
        tls_config.key_path.clone(),
        tls_config.cert_reload_interval_secs,
      );
      let acceptor = crate::tls_reload::reloading_acceptor(rustls_config);
      info!(
          address = %addr,
          tls = true,
          mtls = tls_config.ca_path.is_some(),
          "sagitta starting"
      );

      let router = server.add_service(FlightServiceServer::new(service));
      let listener = TcpListener::bind(addr).await?;
      let incoming = TlsIncoming::new(
        listener,
        acceptor,
        max_connections,
        Duration::from_millis(tls_config.tls_handshake_timeout_ms),
        (config.server.tcp_keepalive_secs > 0)
          .then(|| Duration::from_secs(config.server.tcp_keepalive_secs)),
      );
      router
        .serve_with_incoming_shutdown(incoming, shutdown_signal)
        .await?;

      tokio::time::sleep(shutdown_timeout).await;
      info!("shutdown complete");
      return Ok(());
    }

    info!(address = %addr, tls = false, "sagitta starting");
    let router = server.add_service(FlightServiceServer::new(service));

    if max_connections > 0 {
      info!(max_connections, "connection limit active");
      let listener = TcpListener::bind(addr).await?;
      let incoming = LimitedIncoming::new(listener, max_connections);
      router
        .serve_with_incoming_shutdown(incoming, shutdown_signal)
        .await?;
    } else {
      router.serve_with_shutdown(addr, shutdown_signal).await?;
    }

    tokio::time::sleep(shutdown_timeout).await;
    info!("shutdown complete");

    Ok(())
  }
}

/// The tonic transport for `server`: TCP keepalive, and a connection age after which the server
/// sends GOAWAY so clients reconnect and spread over replicas behind a per-connection balancer.
fn transport(server: &ServerConfig) -> Server {
  let mut builder = Server::builder();
  if server.tcp_keepalive_secs > 0 {
    builder = builder.tcp_keepalive(Some(Duration::from_secs(server.tcp_keepalive_secs)));
  }
  // No age grace: with one, tonic skips the GOAWAY and force-closes at age plus grace. Without
  // one, the aged connection's calls in flight finish before it closes.
  if server.max_connection_age_secs > 0 {
    builder = builder.max_connection_age(Duration::from_secs(server.max_connection_age_secs));
  }
  builder
}

// ---------------------------------------------------------------------------
// TLS incoming stream with hot-reloaded identity
// ---------------------------------------------------------------------------

/// The shortest gap between two handshake-failure warnings; failures in between are counted and
/// reported with the next warning.
const HANDSHAKE_WARN_INTERVAL: Duration = Duration::from_secs(10);

type TlsConn = tokio_rustls::server::TlsStream<LimitedStream>;

/// Why a TLS handshake did not complete.
enum HandshakeFailure {
  /// The handshake itself failed, e.g. a missing or invalid client certificate under mTLS.
  Failed(io::Error),
  /// The peer did not finish the handshake in time.
  TimedOut,
}

type Handshake =
  Pin<Box<dyn Future<Output = (SocketAddr, Result<TlsConn, HandshakeFailure>)> + Send>>;

/// A [`TcpListener`] incoming stream that runs each accepted connection's TLS handshake
/// concurrently and under a timeout, using an acceptor whose certificate identity is hot-reloaded
/// from disk. A slow, silent or failing peer never holds up the others.
struct TlsIncoming {
  listener: TcpListener,
  acceptor: tokio_rustls::TlsAcceptor,
  semaphore: Option<Arc<Semaphore>>,
  handshake_timeout: Duration,
  keepalive: Option<Duration>,
  handshakes: FuturesUnordered<Handshake>,
  warnings: WarnLimiter,
}

impl TlsIncoming {
  fn new(
    listener: TcpListener,
    acceptor: tokio_rustls::TlsAcceptor,
    max_connections: usize,
    handshake_timeout: Duration,
    keepalive: Option<Duration>,
  ) -> Self {
    Self {
      listener,
      acceptor,
      semaphore: (max_connections > 0).then(|| Arc::new(Semaphore::new(max_connections))),
      handshake_timeout,
      keepalive,
      handshakes: FuturesUnordered::new(),
      warnings: WarnLimiter::new(HANDSHAKE_WARN_INTERVAL),
    }
  }

  /// Start the handshake for a freshly accepted socket, or drop the socket when the connection
  /// limit is reached so the client retries.
  fn start_handshake(&mut self, stream: TcpStream, peer_addr: SocketAddr) {
    // The permit is taken at accept and rides the TLS stream, so a pending handshake counts
    // against the limit and the permit is released when tonic closes the connection.
    let stream = match &self.semaphore {
      None => LimitedStream::unlimited(stream),
      Some(semaphore) => match semaphore.clone().try_acquire_owned() {
        Ok(permit) => LimitedStream::from_parts(stream, permit),
        Err(_) => return,
      },
    };
    if let Some(keepalive) = self.keepalive
      && let Err(error) = socket2::SockRef::from(&stream.inner)
        .set_tcp_keepalive(&socket2::TcpKeepalive::new().with_time(keepalive))
    {
      tracing::debug!(%peer_addr, %error, "tcp_keepalive_failed");
    }
    let acceptor = self.acceptor.clone();
    let timeout = self.handshake_timeout;
    self.handshakes.push(Box::pin(async move {
      let result = match tokio::time::timeout(timeout, acceptor.accept(stream)).await {
        Ok(Ok(tls_stream)) => Ok(tls_stream),
        Ok(Err(error)) => Err(HandshakeFailure::Failed(error)),
        Err(_) => Err(HandshakeFailure::TimedOut),
      };
      (peer_addr, result)
    }));
  }

  fn log_failure(&mut self, peer_addr: SocketAddr, failure: &HandshakeFailure) {
    let Some(suppressed) = self.warnings.admit(Instant::now()) else {
      return;
    };
    match failure {
      HandshakeFailure::Failed(error) => {
        tracing::warn!(%peer_addr, %error, suppressed, "tls_handshake_failed");
      }
      HandshakeFailure::TimedOut => {
        let timeout_ms = u64::try_from(self.handshake_timeout.as_millis()).unwrap_or(u64::MAX);
        tracing::warn!(%peer_addr, timeout_ms, suppressed, "tls_handshake_timed_out");
      }
    }
  }
}

impl Stream for TlsIncoming {
  type Item = io::Result<TlsConn>;

  fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
    let this = self.get_mut();

    // Accept everything the listener has ready, so new connections start their handshakes
    // while earlier ones are still pending.
    loop {
      match this.listener.poll_accept(cx) {
        Poll::Ready(Ok((stream, peer_addr))) => this.start_handshake(stream, peer_addr),
        Poll::Ready(Err(error)) => return Poll::Ready(Some(Err(error))),
        Poll::Pending => break,
      }
    }

    // A failed or timed-out handshake is logged and dropped; it never ends the stream.
    loop {
      match Pin::new(&mut this.handshakes).poll_next(cx) {
        Poll::Ready(Some((_, Ok(tls_stream)))) => return Poll::Ready(Some(Ok(tls_stream))),
        Poll::Ready(Some((peer_addr, Err(failure)))) => this.log_failure(peer_addr, &failure),
        Poll::Ready(None) | Poll::Pending => return Poll::Pending,
      }
    }
  }
}

/// Lets one warning through per interval and counts the ones it holds back.
struct WarnLimiter {
  interval: Duration,
  last: Option<Instant>,
  suppressed: u64,
}

impl WarnLimiter {
  fn new(interval: Duration) -> Self {
    Self {
      interval,
      last: None,
      suppressed: 0,
    }
  }

  /// Whether to warn at `now`: `Some` with the count held back since the last warning, or `None`
  /// to hold this one back.
  fn admit(&mut self, now: Instant) -> Option<u64> {
    match self.last {
      Some(last) if now.duration_since(last) < self.interval => {
        self.suppressed += 1;
        None
      }
      _ => {
        self.last = Some(now);
        Some(std::mem::take(&mut self.suppressed))
      }
    }
  }
}

#[cfg(test)]
mod tests {
  use super::*;
  use crate::{InMemoryUserStore, MemoryStore};

  #[test]
  fn test_builder_creates_default_config() {
    let sagitta = Sagitta::builder();
    assert!(sagitta.store.is_none());
    assert!(sagitta.user_store.is_none());
    assert!(sagitta.custom_actions.is_empty());
  }

  #[test]
  fn test_builder_with_config() {
    let config = Config {
      listen_addr: "127.0.0.1:12345".to_string(),
      ..Default::default()
    };
    let sagitta = Sagitta::builder().config(config.clone());
    assert_eq!(sagitta.config.listen_addr, "127.0.0.1:12345");
  }

  #[test]
  fn test_builder_with_store() {
    let store = Arc::new(MemoryStore::new());
    let sagitta = Sagitta::builder().store(store);
    assert!(sagitta.store.is_some());
  }

  #[test]
  fn test_builder_with_user_store() {
    let user_store = Arc::new(InMemoryUserStore::new());
    let sagitta = Sagitta::builder().user_store(user_store);
    assert!(sagitta.user_store.is_some());
  }

  #[test]
  fn test_builder_with_action() {
    use crate::service::CustomAction;
    use bytes::Bytes;
    use tonic::Status;

    struct NoopAction;
    impl CustomAction for NoopAction {
      fn action_type(&self) -> &str {
        "noop"
      }
      fn description(&self) -> &str {
        "does nothing"
      }
      fn execute(&self, _body: Bytes) -> Result<Vec<Bytes>, Status> {
        Ok(vec![])
      }
    }

    let action = NoopAction;
    assert_eq!(action.action_type(), "noop");
    assert_eq!(action.description(), "does nothing");
    assert!(action.execute(Bytes::new()).unwrap().is_empty());

    let sagitta = Sagitta::builder().action(Arc::new(NoopAction));
    assert_eq!(sagitta.custom_actions.len(), 1);
  }

  #[test]
  fn test_builder_with_interceptor() {
    use crate::interceptor::{QueryInterception, StatementInterceptor};
    use crate::sql::SqlResult;

    struct NoopInterceptor;

    #[async_trait::async_trait]
    impl StatementInterceptor for NoopInterceptor {
      async fn intercept_update(&self, _sql: &str) -> SqlResult<Option<i64>> {
        Ok(None)
      }
      async fn intercept_query(&self, _sql: &str) -> SqlResult<Option<QueryInterception>> {
        Ok(None)
      }
    }

    let sagitta = Sagitta::builder().interceptor(Arc::new(NoopInterceptor));
    assert!(sagitta.interceptor.is_some());
  }

  #[test]
  fn test_builder_with_session_extension() {
    use datafusion::prelude::SessionContext;

    let sagitta = Sagitta::builder().session_extension(Arc::new(|_ctx: &SessionContext| {}));
    assert!(sagitta.session_extension.is_some());
  }

  /// Serve `server`'s transport on an ephemeral port, counting accepted TCP connections.
  async fn serve_counting(
    server: &ServerConfig,
  ) -> (SocketAddr, Arc<std::sync::atomic::AtomicUsize>) {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio_stream::StreamExt;
    use tokio_stream::wrappers::TcpListenerStream;

    let service = SagittaService::build(
      Arc::new(MemoryStore::new()),
      Arc::new(InMemoryUserStore::new()),
      "default",
      "public",
    )
    .await;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let accepted = Arc::new(AtomicUsize::new(0));
    let counter = accepted.clone();
    let incoming = TcpListenerStream::new(listener).map(move |conn| {
      counter.fetch_add(1, Ordering::SeqCst);
      conn
    });
    let router = transport(server).add_service(FlightServiceServer::new(service));
    tokio::spawn(router.serve_with_incoming(incoming));
    (addr, accepted)
  }

  async fn flight_client(
    addr: SocketAddr,
  ) -> arrow_flight::flight_service_client::FlightServiceClient<tonic::transport::Channel> {
    let channel = tonic::transport::Endpoint::from_shared(format!("http://{addr}"))
      .unwrap()
      .connect()
      .await
      .unwrap();
    arrow_flight::flight_service_client::FlightServiceClient::new(channel)
  }

  async fn list_actions(
    client: &mut arrow_flight::flight_service_client::FlightServiceClient<
      tonic::transport::Channel,
    >,
  ) {
    let mut stream = client
      .list_actions(arrow_flight::Empty {})
      .await
      .unwrap()
      .into_inner();
    while stream.message().await.unwrap().is_some() {}
  }

  #[tokio::test]
  async fn test_aged_connection_is_replaced() {
    use std::sync::atomic::Ordering;

    let server = ServerConfig {
      max_connection_age_secs: 1,
      ..ServerConfig::default()
    };
    let (addr, accepted) = serve_counting(&server).await;
    let mut client = flight_client(addr).await;

    list_actions(&mut client).await;
    assert_eq!(accepted.load(Ordering::SeqCst), 1);

    // The age carries jitter and the client reconnects lazily, so call until it does.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
    while accepted.load(Ordering::SeqCst) < 2 {
      assert!(
        tokio::time::Instant::now() < deadline,
        "the client never opened a second connection"
      );
      tokio::time::sleep(Duration::from_millis(250)).await;
      list_actions(&mut client).await;
    }
  }

  #[tokio::test]
  async fn test_connection_without_age_is_kept() {
    use std::sync::atomic::Ordering;

    let server = ServerConfig {
      max_connection_age_secs: 0,
      ..ServerConfig::default()
    };
    let (addr, accepted) = serve_counting(&server).await;
    let mut client = flight_client(addr).await;

    list_actions(&mut client).await;
    tokio::time::sleep(Duration::from_millis(2500)).await;
    list_actions(&mut client).await;
    assert_eq!(accepted.load(Ordering::SeqCst), 1);
  }

  #[test]
  fn test_tls_reload_missing_cert_file() {
    let result = crate::tls_reload::ReloadingCertResolver::from_paths(
      "/nonexistent/cert.pem",
      "/nonexistent/key.pem",
    );
    assert!(result.is_err());
  }

  /// Serve with TLS, swap the cert/key files, and assert a new connection
  /// presents the new leaf — the cert-manager renewal path with no restart.
  #[tokio::test]
  async fn test_served_certificate_follows_file_rewrite() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let dir = tempfile::tempdir().unwrap();
    let cert_path = dir.path().join("tls.crt");
    let key_path = dir.path().join("tls.key");
    write_self_signed(&cert_path, &key_path, "first");

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let tls = crate::config::TlsConfig {
      cert_path: cert_path.to_str().unwrap().to_string(),
      key_path: key_path.to_str().unwrap().to_string(),
      ca_path: None,
      client_auth_optional: false,
      cert_reload_interval_secs: 0,
      tls_handshake_timeout_ms: 10_000,
    };
    let resolver =
      crate::tls_reload::ReloadingCertResolver::from_paths(&tls.cert_path, &tls.key_path).unwrap();
    let rustls_config = crate::tls_reload::reloading_server_config(&tls, resolver.clone()).unwrap();
    let acceptor = crate::tls_reload::reloading_acceptor(rustls_config);
    let mut incoming = TlsIncoming::new(listener, acceptor, 0, Duration::from_secs(10), None);

    // A 1s watcher would keep the test fast enough while still exercising the
    // file-watch path rather than a manual resolver.replace. Resolver is
    // Arc-backed, so cloning it for the manual swap below is cheap.
    crate::tls_reload::watch_identity(
      resolver.clone(),
      tls.cert_path.clone(),
      tls.key_path.clone(),
      1,
    );

    let server = tokio::spawn(async move {
      use futures::StreamExt;
      while let Some(conn) = incoming.next().await {
        let mut stream = conn.unwrap();
        // Drain until the client closes; the handshake is what matters.
        let mut buf = [0u8; 256];
        let _ = stream.read(&mut buf).await;
        let _ = stream.shutdown().await;
      }
    });

    let before = presented_cert(addr, &cert_path, "first").await;

    // Rotate into a "second" identity. The resolver-serving loop is covered
    // in tls_reload::tests::resolver_serves_replaced_identity; this test wants
    // the served-handshake to follow the swap, so drive the swap manually
    // rather than depending on the fs-watcher.
    write_self_signed(&cert_path, &key_path, "second");
    resolver.replace(crate::tls_reload::load_certified_key(&tls.cert_path, &tls.key_path).unwrap());
    let after = presented_cert(addr, &cert_path, "second").await;

    assert_ne!(before, after);

    server.abort();
  }

  /// A CA plus a server identity for `localhost` and a client identity it signed.
  struct TestPki {
    ca_path: String,
    cert_path: String,
    key_path: String,
    ca_pem: String,
    client_cert_pem: String,
    client_key_pem: String,
  }

  fn write_pki(dir: &std::path::Path) -> TestPki {
    use rcgen::{
      BasicConstraints, CertificateParams, ExtendedKeyUsagePurpose, IsCa, Issuer, KeyPair,
    };

    let mut ca_params = CertificateParams::new(Vec::<String>::new()).unwrap();
    ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    let ca_key = KeyPair::generate().unwrap();
    let ca_cert = ca_params.self_signed(&ca_key).unwrap();
    let issuer = Issuer::new(ca_params, ca_key);

    let issue = |purpose: ExtendedKeyUsagePurpose| {
      let mut params = CertificateParams::new(vec!["localhost".to_string()]).unwrap();
      params.extended_key_usages = vec![purpose];
      let key = KeyPair::generate().unwrap();
      let cert = params.signed_by(&key, &issuer).unwrap();
      (cert.pem(), key.serialize_pem())
    };
    let (server_cert, server_key) = issue(ExtendedKeyUsagePurpose::ServerAuth);
    let (client_cert_pem, client_key_pem) = issue(ExtendedKeyUsagePurpose::ClientAuth);

    let write = |name: &str, pem: &str| {
      let path = dir.join(name);
      std::fs::write(&path, pem).unwrap();
      path.to_str().unwrap().to_string()
    };
    TestPki {
      ca_path: write("ca.crt", &ca_cert.pem()),
      cert_path: write("tls.crt", &server_cert),
      key_path: write("tls.key", &server_key),
      ca_pem: ca_cert.pem(),
      client_cert_pem,
      client_key_pem,
    }
  }

  /// Serve Flight over TLS (mTLS when `mtls`) on an ephemeral port.
  async fn serve_tls(pki: &TestPki, mtls: bool, handshake_timeout: Duration) -> SocketAddr {
    let tls = crate::config::TlsConfig {
      cert_path: pki.cert_path.clone(),
      key_path: pki.key_path.clone(),
      ca_path: mtls.then(|| pki.ca_path.clone()),
      client_auth_optional: false,
      cert_reload_interval_secs: 0,
      tls_handshake_timeout_ms: 0,
    };
    let resolver =
      crate::tls_reload::ReloadingCertResolver::from_paths(&tls.cert_path, &tls.key_path).unwrap();
    let rustls_config = crate::tls_reload::reloading_server_config(&tls, resolver).unwrap();
    let acceptor = crate::tls_reload::reloading_acceptor(rustls_config);

    let service = SagittaService::build(
      Arc::new(MemoryStore::new()),
      Arc::new(InMemoryUserStore::new()),
      "default",
      "public",
    )
    .await;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let incoming = TlsIncoming::new(listener, acceptor, 4, handshake_timeout, None);
    let router = transport(&ServerConfig::default()).add_service(FlightServiceServer::new(service));
    tokio::spawn(router.serve_with_incoming(incoming));
    addr
  }

  /// Open a Flight client over TLS, presenting the client identity when `mtls`.
  async fn tls_flight_client(
    addr: SocketAddr,
    pki: &TestPki,
    mtls: bool,
  ) -> arrow_flight::flight_service_client::FlightServiceClient<tonic::transport::Channel> {
    use tonic::transport::{Certificate, ClientTlsConfig, Identity};

    let mut tls = ClientTlsConfig::new()
      .domain_name("localhost")
      .ca_certificate(Certificate::from_pem(&pki.ca_pem));
    if mtls {
      tls = tls.identity(Identity::from_pem(
        &pki.client_cert_pem,
        &pki.client_key_pem,
      ));
    }
    let channel = tonic::transport::Endpoint::from_shared(format!("https://{addr}"))
      .unwrap()
      .tls_config(tls)
      .unwrap()
      .connect()
      .await
      .unwrap();
    arrow_flight::flight_service_client::FlightServiceClient::new(channel)
  }

  /// Hold one TCP connection open without a ClientHello and assert a second client still
  /// completes its handshake and a Flight call.
  async fn assert_handshake_beside_idle_connection(mtls: bool) {
    let dir = tempfile::tempdir().unwrap();
    let pki = write_pki(dir.path());
    let addr = serve_tls(&pki, mtls, Duration::from_secs(60)).await;

    let _idle = TcpStream::connect(addr).await.unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;

    tokio::time::timeout(Duration::from_secs(10), async {
      let mut client = tls_flight_client(addr, &pki, mtls).await;
      list_actions(&mut client).await;
    })
    .await
    .expect("an idle connection stalled the second client's handshake");
  }

  #[tokio::test]
  async fn test_idle_connection_does_not_stall_tls_handshake() {
    assert_handshake_beside_idle_connection(false).await;
  }

  #[tokio::test]
  async fn test_idle_connection_does_not_stall_mtls_handshake() {
    assert_handshake_beside_idle_connection(true).await;
  }

  /// A listener on an ephemeral port with a self-signed `first` identity, whose accepted
  /// connections report whether TCP keepalive is on and are then drained.
  struct TlsListener {
    addr: SocketAddr,
    cert_path: std::path::PathBuf,
    keepalive_rx: tokio::sync::mpsc::UnboundedReceiver<bool>,
    server: tokio::task::JoinHandle<()>,
    _dir: tempfile::TempDir,
  }

  async fn spawn_tls_listener(handshake_timeout: Duration, max_connections: usize) -> TlsListener {
    use futures::StreamExt;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let dir = tempfile::tempdir().unwrap();
    let cert_path = dir.path().join("tls.crt");
    let key_path = dir.path().join("tls.key");
    write_self_signed(&cert_path, &key_path, "first");
    let tls = crate::config::TlsConfig {
      cert_path: cert_path.to_str().unwrap().to_string(),
      key_path: key_path.to_str().unwrap().to_string(),
      ca_path: None,
      client_auth_optional: false,
      cert_reload_interval_secs: 0,
      tls_handshake_timeout_ms: 0,
    };
    let resolver =
      crate::tls_reload::ReloadingCertResolver::from_paths(&tls.cert_path, &tls.key_path).unwrap();
    let rustls_config = crate::tls_reload::reloading_server_config(&tls, resolver).unwrap();
    let acceptor = crate::tls_reload::reloading_acceptor(rustls_config);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let mut incoming = TlsIncoming::new(
      listener,
      acceptor,
      max_connections,
      handshake_timeout,
      Some(Duration::from_secs(60)),
    );
    let (keepalive_tx, keepalive_rx) = tokio::sync::mpsc::unbounded_channel();
    let server = tokio::spawn(async move {
      while let Some(conn) = incoming.next().await {
        let mut stream = conn.unwrap();
        let keepalive = socket2::SockRef::from(&stream.get_ref().0.inner)
          .keepalive()
          .unwrap();
        keepalive_tx.send(keepalive).unwrap();
        let mut buf = [0u8; 256];
        let _ = stream.read(&mut buf).await;
        let _ = stream.shutdown().await;
      }
    });
    TlsListener {
      addr,
      cert_path,
      keepalive_rx,
      server,
      _dir: dir,
    }
  }

  /// Read from `stream` until the server closes it, returning how long that took.
  async fn time_until_closed(stream: &mut TcpStream) -> Duration {
    use tokio::io::AsyncReadExt;

    let started = std::time::Instant::now();
    let mut buf = [0u8; 256];
    loop {
      match tokio::time::timeout(Duration::from_secs(5), stream.read(&mut buf))
        .await
        .expect("the server never closed the connection")
      {
        Ok(0) | Err(_) => return started.elapsed(),
        Ok(_) => {}
      }
    }
  }

  /// A connection that never sends a ClientHello is closed once the handshake timeout passes,
  /// and the listener keeps serving, with TCP keepalive on the accepted socket.
  #[tokio::test]
  async fn test_silent_connection_closed_after_handshake_timeout() {
    let mut listener = spawn_tls_listener(Duration::from_millis(200), 0).await;

    let mut silent = TcpStream::connect(listener.addr).await.unwrap();
    assert!(time_until_closed(&mut silent).await >= Duration::from_millis(150));

    presented_cert(listener.addr, &listener.cert_path, "first").await;
    assert!(
      listener.keepalive_rx.recv().await.unwrap(),
      "accepted socket has no keepalive"
    );
    listener.server.abort();
  }

  /// A malformed handshake is dropped at once, not held until the timeout, and the listener keeps
  /// serving.
  #[tokio::test]
  async fn test_malformed_handshake_is_dropped() {
    use tokio::io::AsyncWriteExt;

    let listener = spawn_tls_listener(Duration::from_secs(60), 0).await;

    // The second failure lands inside the warning interval and is held back.
    for _ in 0..2 {
      let mut malformed = TcpStream::connect(listener.addr).await.unwrap();
      malformed
        .write_all(b"GET / HTTP/1.1\r\n\r\n")
        .await
        .unwrap();
      assert!(time_until_closed(&mut malformed).await < Duration::from_secs(5));
    }

    presented_cert(listener.addr, &listener.cert_path, "first").await;
    listener.server.abort();
  }

  /// A connection past `max_connections` is dropped, the pending handshake holding its permit.
  #[tokio::test]
  async fn test_connection_over_limit_is_dropped() {
    let listener = spawn_tls_listener(Duration::from_secs(60), 1).await;

    let _holding = TcpStream::connect(listener.addr).await.unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;
    let mut over = TcpStream::connect(listener.addr).await.unwrap();
    time_until_closed(&mut over).await;
    listener.server.abort();
  }

  /// `Sagitta::serve` with a `[tls]` section answers Flight calls over TLS.
  #[tokio::test]
  async fn test_serve_with_tls() {
    let dir = tempfile::tempdir().unwrap();
    let pki = write_pki(dir.path());
    let addr = TcpListener::bind("127.0.0.1:0")
      .await
      .unwrap()
      .local_addr()
      .unwrap();
    let config = Config::parse_toml(&format!(
      r#"
        listen_addr = "{addr}"
        [tls]
        cert_path = "{}"
        key_path = "{}"
      "#,
      pki.cert_path, pki.key_path
    ))
    .unwrap();
    let server = tokio::spawn(Sagitta::builder().config(config).serve());

    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while TcpStream::connect(addr).await.is_err() {
      assert!(
        tokio::time::Instant::now() < deadline,
        "server never listened"
      );
      tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let mut client = tls_flight_client(addr, &pki, false).await;
    list_actions(&mut client).await;
    server.abort();
  }

  #[test]
  fn test_warn_limiter_holds_back_and_counts() {
    let mut limiter = WarnLimiter::new(Duration::from_secs(10));
    let start = Instant::now();
    assert_eq!(limiter.admit(start), Some(0));
    assert_eq!(limiter.admit(start + Duration::from_secs(1)), None);
    assert_eq!(limiter.admit(start + Duration::from_secs(9)), None);
    assert_eq!(limiter.admit(start + Duration::from_secs(10)), Some(2));
    assert_eq!(limiter.admit(start + Duration::from_secs(11)), None);
  }

  /// Connect with a client that trusts whatever `ca_cert_path` currently holds
  /// and return the leaf the server presented. Panics on any failure.
  async fn presented_cert(
    addr: SocketAddr,
    ca_cert_path: &std::path::Path,
    server_name: &str,
  ) -> rustls::pki_types::CertificateDer<'static> {
    try_presented_cert(addr, ca_cert_path, server_name)
      .await
      .expect("connect failed")
  }

  /// Like `presented_cert`, but returns Result so retry loops can treat a
  /// resolver that hasn't caught the rewritten file yet as transient.
  async fn try_presented_cert(
    addr: SocketAddr,
    ca_cert_path: &std::path::Path,
    server_name: &str,
  ) -> Result<rustls::pki_types::CertificateDer<'static>, Box<dyn std::error::Error + Send + Sync>>
  {
    use rustls::pki_types::ServerName;
    use rustls::pki_types::pem::PemObject;

    let certs = std::fs::read(ca_cert_path)?;
    let mut roots = rustls::RootCertStore::empty();
    for cert in rustls::pki_types::CertificateDer::pem_slice_iter(&certs) {
      roots.add(cert?)?;
    }
    let client_config = rustls::ClientConfig::builder()
      .with_root_certificates(roots)
      .with_no_client_auth();
    let connector = tokio_rustls::TlsConnector::from(Arc::new(client_config));
    let tcp = TcpStream::connect(addr).await?;
    let tls_stream = connector
      .connect(ServerName::try_from(server_name.to_string())?, tcp)
      .await?;
    let (_, session) = tls_stream.get_ref();
    Ok(
      session
        .peer_certificates()
        .ok_or("no peer certs")?
        .first()
        .ok_or("no leaf")?
        .clone(),
    )
  }

  fn write_self_signed(cert_path: &std::path::Path, key_path: &std::path::Path, cn: &str) {
    let mut params = rcgen::CertificateParams::new(vec![cn.to_string()]).unwrap();
    params.distinguished_name = rcgen::DistinguishedName::new();
    params
      .distinguished_name
      .push(rcgen::DnType::CommonName, cn);
    let key_pair = rcgen::KeyPair::generate().unwrap();
    let cert = params.self_signed(&key_pair).unwrap();
    std::fs::write(cert_path, cert.pem()).unwrap();
    std::fs::write(key_path, key_pair.serialize_pem()).unwrap();
  }
}
