//! Server builder for Sagitta.

use std::future::Future;
use std::io;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use crate::{InMemoryUserStore, InterceptionLimits, TicketKey, UserStore};
use crate::{MemoryStore, Store};
use arrow_flight::flight_service_server::FlightServiceServer;
use arrow_flight::sql::metadata::{SqlInfoData, SqlInfoDataBuilder, XdbcTypeInfoData};
use datafusion::execution::runtime_env::RuntimeEnv;
use futures::stream::FuturesUnordered;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio_stream::Stream;
use tonic::codec::CompressionEncoding;
use tonic::codegen::http;
use tonic::transport::Server;
use tonic::transport::server::{Connected, TcpConnectInfo};
use tracing::{info, warn};

use crate::config::{Config, GrpcCompression, ServerConfig, TlsConfig};
use crate::extension::SharedSessionExtension;
use crate::interceptor::SharedInterceptor;
use crate::metadata::edited_sql_info;
use crate::observed::{Observed, SpanHook};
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

/// The plaintext TCP incoming stream: sets the socket options from [`tune_accepted`] on each
/// accepted connection and, with a connection limit, holds it back until a permit is free.
///
/// When the active connection count reaches `max_connections`, new TCP
/// connections are accepted from the OS but held until a permit becomes
/// available, providing back-pressure without closing connections.
struct LimitedIncoming {
  listener: TcpListener,
  semaphore: Option<Arc<Semaphore>>,
  keepalive: Option<Duration>,
  state: LimitedIncomingState,
}

impl LimitedIncoming {
  /// `max_connections` of 0 is no limit; `keepalive` is the TCP keepalive idle time, if any.
  fn new(listener: TcpListener, max_connections: usize, keepalive: Option<Duration>) -> Self {
    Self {
      listener,
      semaphore: (max_connections > 0).then(|| Arc::new(Semaphore::new(max_connections))),
      keepalive,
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
            Poll::Ready(Ok((stream, peer_addr))) => {
              tune_accepted(&stream, peer_addr, this.keepalive);
              let Some(semaphore) = &this.semaphore else {
                return Poll::Ready(Some(Ok(LimitedStream::unlimited(stream))));
              };
              let sem = Arc::clone(semaphore);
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
  exchange_handlers: Vec<Arc<dyn crate::ExchangeHandler>>,
  interceptor: Option<SharedInterceptor>,
  session_extension: Option<SharedSessionExtension>,
  anonymous_handshake: bool,
  interception_limits: InterceptionLimits,
  ticket_key: Option<TicketKey>,
  runtime_env: Option<Arc<RuntimeEnv>>,
  sql_info: Option<SqlInfoData>,
  xdbc_type_info: Option<XdbcTypeInfoData>,
  span_hook: Option<SpanHook>,
}

impl Sagitta {
  /// Create a new builder with default configuration.
  pub fn builder() -> Self {
    Self {
      config: Config::default(),
      store: None,
      user_store: None,
      custom_actions: Vec::new(),
      exchange_handlers: Vec::new(),
      interceptor: None,
      session_extension: None,
      anonymous_handshake: false,
      interception_limits: InterceptionLimits::default(),
      ticket_key: None,
      runtime_env: None,
      sql_info: None,
      xdbc_type_info: None,
      span_hook: None,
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
  ///
  /// # Panics
  ///
  /// Panics when its [`action_type`](CustomAction::action_type) is a built-in action's or one
  /// already registered.
  pub fn action(mut self, action: Arc<dyn CustomAction>) -> Self {
    crate::service::add_action(&mut self.custom_actions, action);
    self
  }

  /// Register an exchange handler; see [`SagittaServiceBuilder::exchange_handler`](crate::SagittaServiceBuilder::exchange_handler).
  pub fn exchange_handler(mut self, handler: Arc<dyn crate::ExchangeHandler>) -> Self {
    self.exchange_handlers.push(handler);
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

  /// Set the limits on interceptor results held between `GetFlightInfo` and `DoGet`.
  /// See [`InterceptionLimits`].
  pub fn interception_limits(mut self, limits: InterceptionLimits) -> Self {
    self.interception_limits = limits;
    self
  }

  /// Let every replica built with the same `key` redeem this one's statement tickets. See
  /// [`TicketKey`](crate::TicketKey).
  pub fn ticket_key(mut self, key: TicketKey) -> Self {
    self.ticket_key = Some(key);
    self
  }

  /// Run SQL in `runtime` instead of one sagitta builds; its memory pool then replaces
  /// `server.query_memory_limit_bytes`. See
  /// [`SagittaServiceBuilder::runtime_env`](crate::SagittaServiceBuilder::runtime_env).
  pub fn runtime_env(mut self, runtime: Arc<RuntimeEnv>) -> Self {
    self.runtime_env = Some(runtime);
    self
  }

  /// Change what `GetSqlInfo` reports, such as the server's name and version. See
  /// [`SagittaServiceBuilder::sql_info`](crate::SagittaServiceBuilder::sql_info).
  ///
  /// # Panics
  ///
  /// Panics when the values can't be put in one Arrow batch.
  pub fn sql_info(mut self, edit: impl FnOnce(&mut SqlInfoDataBuilder)) -> Self {
    self.sql_info = Some(edited_sql_info(edit));
    self
  }

  /// Report `types` from `GetXdbcTypeInfo` instead of every type sagitta's own SQL has. See
  /// [`SagittaServiceBuilder::xdbc_type_info`](crate::SagittaServiceBuilder::xdbc_type_info).
  pub fn xdbc_type_info(mut self, types: XdbcTypeInfoData) -> Self {
    self.xdbc_type_info = Some(types);
    self
  }

  /// Run `hook` on each call's `flight_rpc` span and request headers, before the call is
  /// authenticated or handled. An embedder that exports spans can join them to the caller's trace
  /// here, by giving the span the parent its `traceparent` header names.
  ///
  /// The headers hold the caller's credentials: log and export none of them.
  pub fn request_span(
    mut self,
    hook: impl Fn(&tracing::Span, &http::HeaderMap) + Send + Sync + 'static,
  ) -> Self {
    self.span_hook = Some(Arc::new(hook));
    self
  }

  /// Let a Handshake with no credentials succeed without a token; off by default.
  /// See [`SagittaService::with_anonymous_handshake`].
  pub fn anonymous_handshake(mut self, enabled: bool) -> Self {
    self.anonymous_handshake = enabled;
    self
  }

  /// Build and start the server, serving until SIGINT, or SIGTERM on unix.
  ///
  /// Shutdown drains as [`Self::serve_with_shutdown`] describes.
  ///
  /// # Errors
  ///
  /// Returns an error if the signal handlers cannot be installed, the configuration is invalid,
  /// TLS configuration fails, or the server cannot bind.
  pub async fn serve(self) -> anyhow::Result<()> {
    let signal = shutdown_signal()?;
    self.serve_with_shutdown(signal).await
  }

  /// Build and start the server, serving until `signal` completes.
  ///
  /// Once `signal` completes the server accepts no new connections and waits for in-flight calls
  /// to finish, for at most `server.shutdown_timeout_secs`. It returns as soon as they finish, or
  /// at the timeout without waiting for the rest, which keep running until the runtime shuts down.
  ///
  /// # Errors
  ///
  /// Returns an error if the configuration is invalid, TLS configuration fails, or the server
  /// cannot bind.
  pub async fn serve_with_shutdown(
    self,
    signal: impl Future<Output = ()> + Send,
  ) -> anyhow::Result<()> {
    self.drain(None, signal).await
  }

  /// Build and start the server on `listener`, serving until `signal` completes.
  ///
  /// The configured `listen_addr` must still be valid, but is not used. Bind the listener yourself to know its port before
  /// the server starts, as a test on port 0 does, or to serve on a socket another process handed
  /// over. Shutdown drains as [`Self::serve_with_shutdown`] describes.
  ///
  /// # Errors
  ///
  /// Returns an error if the configuration is invalid or TLS configuration fails.
  pub async fn serve_with_listener(
    self,
    listener: TcpListener,
    signal: impl Future<Output = ()> + Send,
  ) -> anyhow::Result<()> {
    self.drain(Some(listener), signal).await
  }

  /// [`Self::run`] until `signal` completes, then let the drain run for at most the shutdown
  /// timeout.
  async fn drain(
    self,
    listener: Option<TcpListener>,
    signal: impl Future<Output = ()>,
  ) -> anyhow::Result<()> {
    let shutdown_timeout_secs = self.config.server.shutdown_timeout_secs;
    let (fired_tx, fired_rx) = tokio::sync::oneshot::channel();
    let signal = async move {
      signal.await;
      info!(shutdown_timeout_secs, "shutdown_signal_received");
      let _ = fired_tx.send(());
    };
    let deadline = async move {
      match fired_rx.await {
        Ok(()) => tokio::time::sleep(Duration::from_secs(shutdown_timeout_secs)).await,
        Err(_) => std::future::pending().await,
      }
    };
    tokio::select! {
      result = self.run(listener, signal) => result?,
      () = deadline => warn!(shutdown_timeout_secs, "shutdown_drain_timed_out"),
    }
    info!("shutdown_complete");
    Ok(())
  }

  /// Serve on `listener`, or on a socket bound to the configured address, until `shutdown`
  /// completes.
  async fn run(
    self,
    listener: Option<TcpListener>,
    shutdown: impl Future<Output = ()>,
  ) -> anyhow::Result<()> {
    self.config.validate()?;
    let config = &self.config;
    let addr: SocketAddr = config.listen_addr.parse()?;

    let store: Arc<dyn Store> = self.store.unwrap_or_else(|| {
      if config.enable_test_fixtures {
        Arc::new(MemoryStore::with_test_fixtures())
      } else {
        Arc::new(MemoryStore::new())
      }
    });

    let user_store: Arc<dyn UserStore> = match self.user_store {
      Some(user_store) => user_store,
      None => Arc::new(configured_users(config)?),
    };

    let mut builder = SagittaService::builder(store)
      .user_store(user_store)
      .catalog_name(config.catalog_name.as_str())
      .default_schema(config.default_schema.as_str())
      .query_limits(config.server.query_limits())
      .info(self.sql_info, self.xdbc_type_info);

    if let Some(runtime) = self.runtime_env {
      builder = builder.runtime_env(runtime);
    }

    if let Some(key) = self.ticket_key {
      builder = builder.ticket_key(key);
    }

    if let Some(interceptor) = self.interceptor {
      builder = builder.interceptor(interceptor);
    }

    if let Some(extension) = self.session_extension {
      builder = builder.session_extension(extension);
    }

    for action in self.custom_actions {
      builder = builder.action(action);
    }

    for handler in self.exchange_handlers {
      builder = builder.exchange_handler(handler);
    }

    let mut service = builder
      .build()
      .await
      .with_handle_limits(config.sessions.handle_limits())
      .with_interception_limits(self.interception_limits)
      .with_anonymous_handshake(self.anonymous_handshake)
      .with_authentication_config(&config.server)
      .with_demo_rpcs(config.enable_demo_rpcs);

    service = service
      .with_ipc_limits(config.server.ipc_limits())
      .with_canonical_types(config.server.canonical_types)
      .with_ipc_compression(config.server.ipc_compression);

    let mut server = transport(&config.server);
    let max_connections = config.server.max_connections;

    if let Some(tls_config) = &config.tls {
      // Each new connection uses the identity and client CA as last loaded, so a
      // cert-manager renewal (kubelet refreshes the mounted files) takes effect with
      // no restart. Established connections keep what they negotiated.
      let reloading = crate::tls_reload::ReloadingTls::load(tls_config)?;
      reloading.watch();
      let listener = bind(listener, addr).await?;
      info!(
          address = %listener.local_addr()?,
          tls = true,
          mtls = tls_config.ca_path.is_some(),
          "sagitta starting"
      );

      let router = server.add_service(flight_service(service, &config.server, self.span_hook));
      let incoming = TlsIncoming::new(
        listener,
        reloading,
        TlsListenerOptions::new(tls_config, &config.server),
      );
      router
        .serve_with_incoming_shutdown(incoming, shutdown)
        .await?;
      return Ok(());
    }

    let listener = bind(listener, addr).await?;
    info!(address = %listener.local_addr()?, tls = false, "sagitta starting");
    let router = server.add_service(flight_service(service, &config.server, self.span_hook));

    if max_connections > 0 {
      info!(max_connections, "connection limit active");
    }
    let incoming = LimitedIncoming::new(
      listener,
      max_connections,
      tcp_keepalive_time(&config.server),
    );
    router
      .serve_with_incoming_shutdown(incoming, shutdown)
      .await?;
    Ok(())
  }
}

/// A future that completes on SIGINT or SIGTERM. The SIGTERM handler is installed before this
/// returns, so a SIGTERM sent after it is never lost.
#[cfg(unix)]
fn shutdown_signal() -> io::Result<impl Future<Output = ()> + Send + 'static> {
  use tokio::signal::unix::{SignalKind, signal};

  let mut terminate = signal(SignalKind::terminate())?;
  Ok(async move {
    tokio::select! {
      () = interrupt() => {}
      _ = terminate.recv() => {}
    }
  })
}

/// A future that completes on Ctrl-C.
#[cfg(not(unix))]
fn shutdown_signal() -> io::Result<impl Future<Output = ()> + Send + 'static> {
  Ok(interrupt())
}

/// Complete on SIGINT; never complete if its handler cannot be installed.
async fn interrupt() {
  if let Err(error) = tokio::signal::ctrl_c().await {
    warn!(error = %error, "interrupt_handler_unavailable");
    std::future::pending::<()>().await;
  }
}

/// `listener`, or a new socket bound to `addr`.
async fn bind(listener: Option<TcpListener>, addr: SocketAddr) -> io::Result<TcpListener> {
  match listener {
    Some(listener) => Ok(listener),
    None => TcpListener::bind(addr).await,
  }
}

/// The admission limits `transport` and [`Admitted`] apply, with each count of 0 raised to 1 so no
/// setting leaves a limit unset.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Admission {
  max_concurrent_streams: u32,
  concurrency_limit_per_connection: usize,
  load_shed: bool,
  http2_max_pending_accept_reset_streams: Option<usize>,
  http2_max_local_error_reset_streams: Option<usize>,
}

impl Admission {
  fn new(server: &ServerConfig) -> Self {
    Self {
      max_concurrent_streams: server.max_concurrent_streams.max(1),
      // Semaphore::new panics above MAX_PERMITS.
      concurrency_limit_per_connection: server
        .max_concurrent_requests_per_connection
        .clamp(1, Semaphore::MAX_PERMITS),
      load_shed: server.load_shed,
      http2_max_pending_accept_reset_streams: Some(
        server.http2_max_pending_accept_reset_streams.max(1),
      ),
      http2_max_local_error_reset_streams: Some(server.http2_max_local_error_reset_streams.max(1)),
    }
  }
}

/// The message a shed call fails with.
const SHED_MESSAGE: &str = "too many active requests on this connection";

/// `service` as the Flight gRPC service, under `server`'s message size limits and per-connection
/// request limit, with every call counted, timed and logged, and `span_hook` run on its span.
fn flight_service(
  service: SagittaService,
  server: &ServerConfig,
  span_hook: Option<SpanHook>,
) -> Observed<Admitted<FlightServiceServer<SagittaService>>> {
  let bytes = |limit: u64| usize::try_from(limit).unwrap_or(usize::MAX);
  let encoding = match server.max_encoding_message_size_bytes {
    0 => usize::MAX,
    limit => bytes(limit),
  };
  let mut service = FlightServiceServer::new(service)
    .max_decoding_message_size(bytes(server.max_decoding_message_size_bytes))
    .max_encoding_message_size(encoding)
    .accept_compressed(CompressionEncoding::Gzip)
    .accept_compressed(CompressionEncoding::Zstd);
  match server.grpc_compression {
    GrpcCompression::None => {}
    GrpcCompression::Gzip => service = service.send_compressed(CompressionEncoding::Gzip),
    GrpcCompression::Zstd => service = service.send_compressed(CompressionEncoding::Zstd),
  }
  Observed::new(Admitted::new(service, Admission::new(server)), span_hook)
}

/// A service that admits at most `concurrency_limit_per_connection` calls per connection whose
/// handler has not yet returned its response; a call holds its slot until then. Past the limit a
/// call waits for a slot, or with `load_shed` fails at once with `RESOURCE_EXHAUSTED`, counted and
/// logged. tonic's own limit sheds out of sight of every layer, so this replaces it.
#[derive(Clone)]
struct Admitted<S> {
  inner: S,
  gate: Arc<AdmissionGate>,
}

/// The per-connection slots [`Admitted`] hands out, shared by every clone.
struct AdmissionGate {
  limit: usize,
  load_shed: bool,
  connections: std::sync::Mutex<ConnectionSlots>,
  shed_warning: std::sync::Mutex<WarnLimiter>,
}

/// One semaphore per connection, keyed by its local and remote address. Each call in flight holds
/// the semaphore, so an entry dies with the connection's last call; dead entries are swept as the
/// map grows.
struct ConnectionSlots {
  slots: std::collections::HashMap<(SocketAddr, SocketAddr), std::sync::Weak<Semaphore>>,
  sweep_at: usize,
}

/// The map size below which [`ConnectionSlots`] never sweeps.
const MIN_SWEEP_AT: usize = 64;

impl<S> Admitted<S> {
  fn new(inner: S, admission: Admission) -> Self {
    Self {
      inner,
      gate: Arc::new(AdmissionGate {
        limit: admission.concurrency_limit_per_connection,
        load_shed: admission.load_shed,
        connections: std::sync::Mutex::new(ConnectionSlots {
          slots: std::collections::HashMap::new(),
          sweep_at: MIN_SWEEP_AT,
        }),
        shed_warning: std::sync::Mutex::new(WarnLimiter::new(WARN_INTERVAL)),
      }),
    }
  }
}

impl<S: tonic::server::NamedService> tonic::server::NamedService for Admitted<S> {
  const NAME: &'static str = S::NAME;
}

/// The local and remote address of the connection `request` arrived on, from the connect info
/// every listener here attaches.
pub(crate) fn connection_key<B>(request: &http::Request<B>) -> Option<(SocketAddr, SocketAddr)> {
  let extensions = request.extensions();
  let tcp = extensions.get::<TcpConnectInfo>().or_else(|| {
    extensions
      .get::<tonic::transport::server::TlsConnectInfo<TcpConnectInfo>>()
      .map(tonic::transport::server::TlsConnectInfo::get_ref)
  })?;
  Some((tcp.local_addr()?, tcp.remote_addr()?))
}

impl AdmissionGate {
  /// The semaphore for the connection `key` names, made on its first call.
  fn semaphore(&self, key: (SocketAddr, SocketAddr)) -> Arc<Semaphore> {
    let mut connections = self
      .connections
      .lock()
      .unwrap_or_else(std::sync::PoisonError::into_inner);
    if let Some(semaphore) = connections
      .slots
      .get(&key)
      .and_then(std::sync::Weak::upgrade)
    {
      return semaphore;
    }
    if connections.slots.len() >= connections.sweep_at {
      connections
        .slots
        .retain(|_, semaphore| semaphore.strong_count() > 0);
      connections.sweep_at = (connections.slots.len() * 2).max(MIN_SWEEP_AT);
    }
    let semaphore = Arc::new(Semaphore::new(self.limit));
    connections.slots.insert(key, Arc::downgrade(&semaphore));
    semaphore
  }

  /// Count a shed call and warn, at most once per [`WARN_INTERVAL`].
  fn shed(&self, remote_addr: SocketAddr, method: &'static str) {
    crate::rpc_metrics::record_shed(method);
    let admitted = self
      .shed_warning
      .lock()
      .unwrap_or_else(std::sync::PoisonError::into_inner)
      .admit(Instant::now());
    if let Some(suppressed) = admitted {
      warn!(
        remote_addr = %remote_addr,
        method,
        limit = self.limit,
        suppressed,
        "request_shed"
      );
    }
  }
}

impl<S> tonic::codegen::Service<http::Request<tonic::body::Body>> for Admitted<S>
where
  S: tonic::codegen::Service<
      http::Request<tonic::body::Body>,
      Response = http::Response<tonic::body::Body>,
      Error = std::convert::Infallible,
    > + Clone
    + Send
    + 'static,
  S::Future: Send + 'static,
{
  type Response = http::Response<tonic::body::Body>;
  type Error = std::convert::Infallible;
  type Future = tonic::codegen::BoxFuture<Self::Response, Self::Error>;

  fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
    self.inner.poll_ready(cx)
  }

  fn call(&mut self, request: http::Request<tonic::body::Body>) -> Self::Future {
    // The ready service is the one to call; leave a fresh clone in its place.
    let clone = self.inner.clone();
    let mut inner = std::mem::replace(&mut self.inner, clone);
    let Some(key) = connection_key(&request) else {
      return Box::pin(inner.call(request));
    };
    let semaphore = self.gate.semaphore(key);
    if self.gate.load_shed {
      let Ok(permit) = semaphore.try_acquire_owned() else {
        self.gate.shed(
          key.1,
          crate::rpc_metrics::flight_method(request.uri().path()),
        );
        let shed = crate::error::limit_error("TOO_MANY_REQUESTS", SHED_MESSAGE);
        let response = tonic::Status::from(shed).into_http();
        return Box::pin(std::future::ready(Ok(response)));
      };
      return Box::pin(async move {
        let response = inner.call(request).await;
        drop(permit);
        response
      });
    }
    Box::pin(async move {
      let permit = semaphore.acquire_owned().await;
      let response = inner.call(request).await;
      drop(permit);
      response
    })
  }
}

/// The tonic transport for `server`: HTTP/2 keepalive PINGs, a connection age after which the
/// server sends GOAWAY so clients reconnect and spread over replicas behind a per-connection
/// balancer, and the HTTP/2 stream limits. tonic's own defaults leave streams per connection
/// uncapped and h2's reset-flood guards off, so every limit is set explicitly; [`Admitted`] limits
/// the calls. Socket options are set at accept by [`tune_accepted`], since tonic sets none on an
/// incoming stream it is handed.
fn transport(server: &ServerConfig) -> Server {
  let admission = Admission::new(server);
  let mut builder = Server::builder()
    .max_concurrent_streams(admission.max_concurrent_streams)
    .http2_max_pending_accept_reset_streams(admission.http2_max_pending_accept_reset_streams)
    .http2_max_local_error_reset_streams(admission.http2_max_local_error_reset_streams);
  let window = |bytes: u32| (bytes > 0).then_some(bytes);
  builder = builder
    .initial_stream_window_size(window(server.http2_stream_window_bytes))
    .initial_connection_window_size(window(server.http2_connection_window_bytes))
    .http2_adaptive_window(Some(server.http2_adaptive_window));
  if server.request_timeout_secs > 0 {
    builder = builder.timeout(Duration::from_secs(server.request_timeout_secs));
  }
  if server.http2_keepalive_interval_secs > 0 {
    builder = builder
      .http2_keepalive_interval(Some(Duration::from_secs(
        server.http2_keepalive_interval_secs,
      )))
      .http2_keepalive_timeout(Some(Duration::from_secs(
        server.http2_keepalive_timeout_secs,
      )));
  }
  // No age grace: with one, tonic skips the GOAWAY and force-closes at age plus grace. Without
  // one, the aged connection's calls in flight finish before it closes.
  if server.max_connection_age_secs > 0 {
    builder = builder.max_connection_age(Duration::from_secs(server.max_connection_age_secs));
  }
  builder
}

/// The gap between TCP keepalive probes once a connection has been idle for the keepalive time.
#[cfg(any(target_os = "linux", target_os = "macos"))]
const TCP_KEEPALIVE_INTERVAL: Duration = Duration::from_secs(10);

/// Unanswered TCP keepalive probes before the kernel drops the connection.
#[cfg(any(target_os = "linux", target_os = "macos"))]
const TCP_KEEPALIVE_RETRIES: u32 = 3;

/// The TCP keepalive idle time `server` sets, if any.
fn tcp_keepalive_time(server: &ServerConfig) -> Option<Duration> {
  (server.tcp_keepalive_secs > 0).then(|| Duration::from_secs(server.tcp_keepalive_secs))
}

/// Turn off Nagle's algorithm on an accepted socket and, with `keepalive`, turn on TCP keepalive
/// after that idle time, so a peer that vanished without FIN or RST is found. A failure is logged
/// and the connection kept.
fn tune_accepted(stream: &TcpStream, peer_addr: SocketAddr, keepalive: Option<Duration>) {
  if let Err(error) = stream.set_nodelay(true) {
    tracing::debug!(%peer_addr, %error, "tcp_nodelay_failed");
  }
  let Some(time) = keepalive else { return };
  let params = socket2::TcpKeepalive::new().with_time(time);
  #[cfg(any(target_os = "linux", target_os = "macos"))]
  let params = params
    .with_interval(TCP_KEEPALIVE_INTERVAL)
    .with_retries(TCP_KEEPALIVE_RETRIES);
  if let Err(error) = socket2::SockRef::from(stream).set_tcp_keepalive(&params) {
    tracing::debug!(%peer_addr, %error, "tcp_keepalive_failed");
  }
}

// ---------------------------------------------------------------------------
// TLS incoming stream with hot-reloaded identity and client CA
// ---------------------------------------------------------------------------

/// The shortest gap between two warnings of one kind; those in between are counted and reported
/// with the next.
const WARN_INTERVAL: Duration = Duration::from_secs(10);

/// How long the listener stops accepting after an accept error that is not about one connection,
/// such as running out of file descriptors, so the error does not spin the accept loop.
const ACCEPT_ERROR_BACKOFF: Duration = Duration::from_secs(1);

type TlsConn = tokio_rustls::server::TlsStream<LimitedStream>;

/// Why a TLS handshake did not complete.
enum HandshakeFailure {
  /// The peer closed the connection before it sent a byte, as a TCP health check does.
  Unused,
  /// The handshake itself failed, e.g. a missing or invalid client certificate under mTLS.
  Failed(io::Error),
  /// The peer did not finish the handshake in time.
  TimedOut,
}

type HandshakeOutcome = (SocketAddr, Result<TlsConn, HandshakeFailure>);

/// A handshake running on its own task, so handshakes use every runtime worker; dropping it
/// aborts the task.
struct HandshakeTask(tokio::task::JoinHandle<HandshakeOutcome>);

impl Future for HandshakeTask {
  type Output = Result<HandshakeOutcome, tokio::task::JoinError>;

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    Pin::new(&mut self.get_mut().0).poll(cx)
  }
}

impl Drop for HandshakeTask {
  fn drop(&mut self) {
    self.0.abort();
  }
}

/// A source of accepted TCP sockets.
trait Accept: Send + Unpin + 'static {
  fn poll_accept(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<(TcpStream, SocketAddr)>>;
}

impl Accept for TcpListener {
  fn poll_accept(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<(TcpStream, SocketAddr)>> {
    TcpListener::poll_accept(self, cx)
  }
}

/// Limits and socket options for [`TlsIncoming`].
#[derive(Debug, Clone, Copy)]
struct TlsListenerOptions {
  /// Most connections open at once, handshaking ones included (0 for no limit).
  max_connections: usize,
  /// Most handshakes in flight at once; at the cap the listener stops accepting.
  max_pending_handshakes: usize,
  handshake_timeout: Duration,
  keepalive: Option<Duration>,
}

impl TlsListenerOptions {
  fn new(tls: &TlsConfig, server: &ServerConfig) -> Self {
    Self {
      max_connections: server.max_connections,
      max_pending_handshakes: tls.tls_max_pending_handshakes,
      handshake_timeout: Duration::from_millis(tls.tls_handshake_timeout_ms),
      keepalive: tcp_keepalive_time(server),
    }
  }
}

/// One [`WarnLimiter`] per kind of warning, so one kind never hides another.
struct Warnings {
  handshake_failed: WarnLimiter,
  handshake_timed_out: WarnLimiter,
  connection_limit: WarnLimiter,
  accept_failed: WarnLimiter,
}

impl Warnings {
  fn new() -> Self {
    Self {
      handshake_failed: WarnLimiter::new(WARN_INTERVAL),
      handshake_timed_out: WarnLimiter::new(WARN_INTERVAL),
      connection_limit: WarnLimiter::new(WARN_INTERVAL),
      accept_failed: WarnLimiter::new(WARN_INTERVAL),
    }
  }
}

/// A [`TcpListener`] incoming stream that runs each accepted connection's TLS handshake on its own
/// task under a timeout, with the identity and client CA last reloaded from disk. A
/// slow, silent or failing peer never holds up the others. A connection-limit permit is taken at
/// accept, so a silent peer holds one until its handshake times out; the pending-handshake cap
/// bounds how many it can hold.
struct TlsIncoming<L = TcpListener> {
  listener: L,
  tls: crate::tls_reload::ReloadingTls,
  semaphore: Option<Arc<Semaphore>>,
  options: TlsListenerOptions,
  handshakes: FuturesUnordered<HandshakeTask>,
  accept_backoff: Option<Pin<Box<tokio::time::Sleep>>>,
  warnings: Warnings,
}

impl<L: Accept> TlsIncoming<L> {
  fn new(listener: L, tls: crate::tls_reload::ReloadingTls, options: TlsListenerOptions) -> Self {
    let max_connections = options.max_connections;
    Self {
      listener,
      tls,
      semaphore: (max_connections > 0).then(|| Arc::new(Semaphore::new(max_connections))),
      options,
      handshakes: FuturesUnordered::new(),
      accept_backoff: None,
      warnings: Warnings::new(),
    }
  }

  /// Start the handshake for a freshly accepted socket, or drop the socket when the connection
  /// limit is reached so the client retries.
  fn start_handshake(&mut self, stream: TcpStream, peer_addr: SocketAddr) {
    // The permit rides the TLS stream, so a pending handshake counts against the limit and the
    // permit is released when tonic closes the connection.
    let stream = match &self.semaphore {
      None => LimitedStream::unlimited(stream),
      Some(semaphore) => match semaphore.clone().try_acquire_owned() {
        Ok(permit) => LimitedStream::from_parts(stream, permit),
        Err(_) => {
          if let Some(suppressed) = self.warnings.connection_limit.admit(Instant::now()) {
            let max_connections = self.options.max_connections;
            tracing::warn!(%peer_addr, max_connections, suppressed, "tls_connection_limit_reached");
          }
          return;
        }
      },
    };
    tune_accepted(&stream.inner, peer_addr, self.options.keepalive);
    let acceptor = self.tls.acceptor();
    let timeout = self.options.handshake_timeout;
    self.handshakes.push(HandshakeTask(tokio::spawn(async move {
      let handshake = async {
        if !matches!(stream.inner.peek(&mut [0]).await, Ok(1..)) {
          return Err(HandshakeFailure::Unused);
        }
        let accepted = acceptor.accept(stream).await;
        accepted.map_err(HandshakeFailure::Failed)
      };
      let result = tokio::time::timeout(timeout, handshake).await;
      let result = result.unwrap_or(Err(HandshakeFailure::TimedOut));
      (peer_addr, result)
    })));
  }

  fn log_failure(&mut self, peer_addr: SocketAddr, failure: &HandshakeFailure) {
    let now = Instant::now();
    match failure {
      HandshakeFailure::Unused => tracing::debug!(%peer_addr, "tls_connection_unused"),
      HandshakeFailure::Failed(error) => {
        if let Some(suppressed) = self.warnings.handshake_failed.admit(now) {
          tracing::warn!(%peer_addr, %error, suppressed, "tls_handshake_failed");
        }
      }
      HandshakeFailure::TimedOut => {
        if let Some(suppressed) = self.warnings.handshake_timed_out.admit(now) {
          let timeout_ms =
            u64::try_from(self.options.handshake_timeout.as_millis()).unwrap_or(u64::MAX);
          tracing::warn!(%peer_addr, timeout_ms, suppressed, "tls_handshake_timed_out");
        }
      }
    }
  }

  /// Log an accept error and, unless it concerns only the one connection, pause accepting.
  fn accept_failed(&mut self, error: &io::Error) {
    if is_connection_error(error) {
      tracing::debug!(%error, "tcp_accept_failed");
      return;
    }
    if let Some(suppressed) = self.warnings.accept_failed.admit(Instant::now()) {
      let backoff_ms = u64::try_from(ACCEPT_ERROR_BACKOFF.as_millis()).unwrap_or(u64::MAX);
      tracing::warn!(%error, backoff_ms, suppressed, "tcp_accept_failed");
    }
    self.accept_backoff = Some(Box::pin(tokio::time::sleep(ACCEPT_ERROR_BACKOFF)));
  }
}

/// Whether an accept error concerns only the connection being accepted, so the next accept can
/// go ahead at once.
fn is_connection_error(error: &io::Error) -> bool {
  matches!(
    error.kind(),
    io::ErrorKind::ConnectionRefused
      | io::ErrorKind::ConnectionAborted
      | io::ErrorKind::ConnectionReset
  )
}

impl<L: Accept> Stream for TlsIncoming<L> {
  type Item = io::Result<TlsConn>;

  fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
    let this = self.get_mut();

    loop {
      // Finished handshakes first: a failed or timed-out one is logged and dropped, and never
      // ends the stream.
      match Pin::new(&mut this.handshakes).poll_next(cx) {
        Poll::Ready(Some(Ok((_, Ok(tls_stream))))) => return Poll::Ready(Some(Ok(tls_stream))),
        Poll::Ready(Some(Ok((peer_addr, Err(failure))))) => {
          this.log_failure(peer_addr, &failure);
          continue;
        }
        Poll::Ready(Some(Err(error))) => {
          tracing::warn!(%error, "tls_handshake_task_failed");
          continue;
        }
        Poll::Ready(None) | Poll::Pending => {}
      }

      // Then accept, unless backing off from an accept error or at the pending-handshake cap; a
      // finishing handshake wakes the stream to accept again.
      if let Some(backoff) = &mut this.accept_backoff {
        if backoff.as_mut().poll(cx).is_pending() {
          return Poll::Pending;
        }
        this.accept_backoff = None;
      }
      if this.handshakes.len() >= this.options.max_pending_handshakes {
        return Poll::Pending;
      }
      match this.listener.poll_accept(cx) {
        Poll::Ready(Ok((stream, peer_addr))) => this.start_handshake(stream, peer_addr),
        Poll::Ready(Err(error)) => this.accept_failed(&error),
        Poll::Pending => return Poll::Pending,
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

/// The user store the standalone server signs callers in with: the `[[users]]` from `config`,
/// plus the insecure test users when `enable_test_users` is set, with a warning.
fn configured_users(config: &Config) -> anyhow::Result<InMemoryUserStore> {
  let mut users = if config.enable_test_users {
    let users = InMemoryUserStore::insecure_test_users();
    warn!(
      users = "admin,reader",
      installed = users.user_count(),
      "test_users_installed"
    );
    users
  } else {
    InMemoryUserStore::new()
  };
  for user in &config.users {
    users
      .add_user_with_hash(&user.username, &user.password_hash, user.access.into())
      .map_err(|e| anyhow::anyhow!("users: `{}` has a bad password_hash: {e}", user.username))?;
  }
  Ok(users)
}

#[cfg(test)]
mod tests {
  use super::*;
  use crate::{AccessLevel, AuthToken, InMemoryUserStore, MemoryStore, User};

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
  #[allow(deprecated)]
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
  fn test_builder_sets_interception_limits() {
    assert_eq!(
      Sagitta::builder().interception_limits,
      InterceptionLimits::default()
    );
    let limits = InterceptionLimits {
      held_ttl: Duration::from_secs(5),
      max_held: 3,
      max_held_bytes: 1024,
    };
    let sagitta = Sagitta::builder().interception_limits(limits);
    assert_eq!(sagitta.interception_limits, limits);
  }

  #[test]
  fn test_builder_with_session_extension() {
    use datafusion::prelude::SessionContext;

    let sagitta = Sagitta::builder().session_extension(Arc::new(|_ctx: &SessionContext| {}));
    assert!(sagitta.session_extension.is_some());
  }

  #[test]
  fn test_builder_anonymous_handshake_defaults_off() {
    assert!(!Sagitta::builder().anonymous_handshake);
    assert!(
      Sagitta::builder()
        .anonymous_handshake(true)
        .anonymous_handshake
    );
  }

  /// Serve `server`'s transport on an ephemeral port, counting accepted TCP connections.
  async fn serve_counting(
    server: &ServerConfig,
  ) -> (SocketAddr, Arc<std::sync::atomic::AtomicUsize>) {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio_stream::StreamExt;
    use tokio_stream::wrappers::TcpListenerStream;

    let service = SagittaService::builder(Arc::new(MemoryStore::new()))
      .user_store(Arc::new(InMemoryUserStore::new()))
      .build()
      .await;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let accepted = Arc::new(AtomicUsize::new(0));
    let counter = accepted.clone();
    let incoming = TcpListenerStream::new(listener).map(move |conn| {
      counter.fetch_add(1, Ordering::SeqCst);
      conn
    });
    let router = transport(server).add_service(flight_service(service, server, None));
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

  /// Round-trip the `healthcheck` action, which needs no token.
  async fn healthcheck(
    client: &mut arrow_flight::flight_service_client::FlightServiceClient<
      tonic::transport::Channel,
    >,
  ) {
    let action = arrow_flight::Action {
      r#type: "healthcheck".to_string(),
      body: bytes::Bytes::new(),
    };
    let mut stream = client.do_action(action).await.unwrap().into_inner();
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

    healthcheck(&mut client).await;
    assert_eq!(accepted.load(Ordering::SeqCst), 1);

    // The age carries jitter and the client reconnects lazily, so call until it does.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
    while accepted.load(Ordering::SeqCst) < 2 {
      assert!(
        tokio::time::Instant::now() < deadline,
        "the client never opened a second connection"
      );
      tokio::time::sleep(Duration::from_millis(250)).await;
      healthcheck(&mut client).await;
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

    healthcheck(&mut client).await;
    tokio::time::sleep(Duration::from_millis(2500)).await;
    healthcheck(&mut client).await;
    assert_eq!(accepted.load(Ordering::SeqCst), 1);
  }

  #[test]
  fn test_admission_sets_every_limit() {
    let defaults = Admission::new(&ServerConfig::default());
    assert_eq!(
      defaults,
      Admission {
        max_concurrent_streams: 200,
        concurrency_limit_per_connection: 200,
        load_shed: true,
        http2_max_pending_accept_reset_streams: Some(20),
        http2_max_local_error_reset_streams: Some(1024),
      }
    );

    let zeroed = Admission::new(&ServerConfig {
      max_concurrent_streams: 0,
      max_concurrent_requests_per_connection: 0,
      http2_max_pending_accept_reset_streams: 0,
      http2_max_local_error_reset_streams: 0,
      ..ServerConfig::default()
    });
    assert_eq!(zeroed.max_concurrent_streams, 1);
    assert_eq!(zeroed.concurrency_limit_per_connection, 1);
    assert_eq!(zeroed.http2_max_pending_accept_reset_streams, Some(1));
    assert_eq!(zeroed.http2_max_local_error_reset_streams, Some(1));

    // A limit past what a semaphore can hold is lowered to the most it can, rather than panic.
    let huge = Admission::new(&ServerConfig {
      max_concurrent_requests_per_connection: usize::MAX,
      ..ServerConfig::default()
    });
    assert_eq!(
      huge.concurrency_limit_per_connection,
      Semaphore::MAX_PERMITS
    );
    let gate = Admitted::new((), huge).gate;
    let key = (
      "127.0.0.1:1".parse().unwrap(),
      "127.0.0.1:2".parse().unwrap(),
    );
    assert_eq!(
      gate.semaphore(key).available_permits(),
      Semaphore::MAX_PERMITS
    );
  }

  /// A custom action that counts the calls inside it and holds each until `release` gives it a
  /// permit.
  struct HeldAction {
    in_flight: std::sync::atomic::AtomicUsize,
    max_in_flight: std::sync::atomic::AtomicUsize,
    entered: tokio::sync::watch::Sender<usize>,
    release: Semaphore,
  }

  impl HeldAction {
    fn new() -> Arc<Self> {
      Arc::new(Self {
        in_flight: std::sync::atomic::AtomicUsize::new(0),
        max_in_flight: std::sync::atomic::AtomicUsize::new(0),
        entered: tokio::sync::watch::channel(0).0,
        release: Semaphore::new(0),
      })
    }

    /// Wait until `count` calls have entered the action in all.
    async fn wait_entered(&self, count: usize) {
      let mut entered = self.entered.subscribe();
      tokio::time::timeout(Duration::from_secs(10), entered.wait_for(|n| *n >= count))
        .await
        .expect("calls never entered the action")
        .unwrap();
    }
  }

  #[tonic::async_trait]
  impl CustomAction for HeldAction {
    fn action_type(&self) -> &str {
      "held"
    }
    fn description(&self) -> &str {
      "waits for the test to release it"
    }
    async fn execute_with_context(
      &self,
      _ctx: &crate::InterceptContext,
      _body: bytes::Bytes,
    ) -> Result<Vec<bytes::Bytes>, tonic::Status> {
      use std::sync::atomic::Ordering;

      let now = self.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
      self.max_in_flight.fetch_max(now, Ordering::SeqCst);
      self.entered.send_modify(|n| *n += 1);
      self.release.acquire().await.unwrap().forget();
      self.in_flight.fetch_sub(1, Ordering::SeqCst);
      Ok(vec![bytes::Bytes::from_static(b"done")])
    }
  }

  /// Serve `server`'s transport with `action` on an ephemeral port; returns one client connection
  /// and a token for it.
  async fn serve_held(
    server: &ServerConfig,
    action: Arc<HeldAction>,
  ) -> (
    arrow_flight::flight_service_client::FlightServiceClient<tonic::transport::Channel>,
    AuthToken,
  ) {
    let password = crate::auth::random_password();
    let mut users = InMemoryUserStore::new();
    users.add_user("admin", &password, AccessLevel::FullAccess);
    let users = Arc::new(users);
    let token = users.create_token(&users.authenticate("admin", &password).unwrap());
    let service = SagittaService::builder(Arc::new(MemoryStore::new()))
      .user_store(users)
      .action(action)
      .build()
      .await;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let router = transport(server).add_service(flight_service(service, server, None));
    tokio::spawn(
      router.serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener)),
    );
    let mut client = flight_client(addr).await;
    // One round trip first, so the client has the server's SETTINGS and its stream limit;
    // streams opened before then over the limit are refused rather than held.
    healthcheck(&mut client).await;
    (client, token)
  }

  /// Call the `held` action on `client`, returning its status code.
  async fn call_held(
    mut client: arrow_flight::flight_service_client::FlightServiceClient<tonic::transport::Channel>,
    token: AuthToken,
  ) -> tonic::Code {
    let mut request = tonic::Request::new(arrow_flight::Action {
      r#type: "held".to_string(),
      body: bytes::Bytes::new(),
    });
    request
      .metadata_mut()
      .insert("authorization", format!("Bearer {token}").parse().unwrap());
    match client.do_action(request).await {
      Ok(response) => {
        let mut stream = response.into_inner();
        while stream.message().await.unwrap().is_some() {}
        tonic::Code::Ok
      }
      Err(status) => status.code(),
    }
  }

  /// Serve `server`'s transport on an ephemeral port; returns a client and a token for it.
  async fn serve_authorized(
    server: &ServerConfig,
  ) -> (
    arrow_flight::flight_service_client::FlightServiceClient<tonic::transport::Channel>,
    AuthToken,
  ) {
    let password = crate::auth::random_password();
    let mut users = InMemoryUserStore::new();
    users.add_user("admin", &password, AccessLevel::FullAccess);
    let users = Arc::new(users);
    let token = users.create_token(&users.authenticate("admin", &password).unwrap());
    let service = SagittaService::builder(Arc::new(MemoryStore::new()))
      .user_store(users)
      .build()
      .await;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let router = transport(server).add_service(flight_service(service, server, None));
    tokio::spawn(
      router.serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener)),
    );
    (flight_client(addr).await, token)
  }

  /// DoPut one record batch whose single FlightData message carries `bytes` bytes of data to a
  /// server with `server`'s limits.
  async fn put_one_message(server: &ServerConfig, bytes: usize) -> Result<(), tonic::Status> {
    use arrow_flight::FlightDescriptor;
    use arrow_flight::encode::FlightDataEncoderBuilder;
    use arrow_schema::{DataType, Field, Schema};
    use futures::TryStreamExt;

    let (mut client, token) = serve_authorized(server).await;
    let schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Binary, false)]));
    let value = vec![7u8; bytes];
    let batch = arrow_array::RecordBatch::try_new(
      schema.clone(),
      vec![Arc::new(arrow_array::BinaryArray::from_vec(vec![
        value.as_slice(),
      ]))],
    )
    .unwrap();
    let data: Vec<_> = FlightDataEncoderBuilder::new()
      .with_max_flight_data_size(usize::MAX)
      .with_schema(schema)
      .with_flight_descriptor(Some(FlightDescriptor::new_path(vec![
        "limits".to_string(),
        "t".to_string(),
      ])))
      .build(futures::stream::once(async move { Ok(batch) }))
      .try_collect()
      .await
      .unwrap();
    let mut request = tonic::Request::new(futures::stream::iter(data));
    request
      .metadata_mut()
      .insert("authorization", format!("Bearer {token}").parse().unwrap());
    let mut response = client.do_put(request).await?.into_inner();
    while response.message().await?.is_some() {}
    Ok(())
  }

  /// A client that compresses, and accepts compressed answers, puts and gets the same rows
  /// whatever the server compresses with.
  #[tokio::test]
  async fn test_a_compressing_client_puts_and_gets() {
    use arrow_flight::decode::FlightRecordBatchStream;
    use arrow_flight::encode::FlightDataEncoderBuilder;
    use futures::TryStreamExt;

    let ids = Arc::new(arrow_array::Int64Array::from(vec![7; 4096]));
    let batch = arrow_array::RecordBatch::try_from_iter([("id", ids as _)]).unwrap();
    let path = arrow_flight::FlightDescriptor::new_path(vec!["zipped".to_string()]);
    for compression in [
      GrpcCompression::None,
      GrpcCompression::Gzip,
      GrpcCompression::Zstd,
    ] {
      let server = ServerConfig {
        grpc_compression: compression,
        ..ServerConfig::default()
      };
      let (client, token) = serve_authorized(&server).await;
      let mut client = client
        .send_compressed(CompressionEncoding::Zstd)
        .accept_compressed(CompressionEncoding::Gzip)
        .accept_compressed(CompressionEncoding::Zstd);
      let bearer: tonic::metadata::MetadataValue<_> = format!("Bearer {token}").parse().unwrap();

      let data: Vec<_> = FlightDataEncoderBuilder::new()
        .with_flight_descriptor(Some(path.clone()))
        .build(futures::stream::iter([Ok(batch.clone())]))
        .try_collect()
        .await
        .unwrap();
      let mut put = tonic::Request::new(futures::stream::iter(data));
      put.metadata_mut().insert("authorization", bearer.clone());
      let mut stored = client.do_put(put).await.unwrap().into_inner();
      while stored.message().await.unwrap().is_some() {}

      let mut info = tonic::Request::new(path.clone());
      info.metadata_mut().insert("authorization", bearer.clone());
      let info = client.get_flight_info(info).await.unwrap().into_inner();
      let mut get = tonic::Request::new(info.endpoint[0].ticket.clone().unwrap());
      get.metadata_mut().insert("authorization", bearer);
      let response = client.do_get(get).await.unwrap();
      let encoding = response.metadata().get("grpc-encoding");
      let encoding = encoding.map(|e| e.to_str().unwrap().to_string());
      let expected = match compression {
        GrpcCompression::None => None,
        GrpcCompression::Gzip => Some("gzip"),
        GrpcCompression::Zstd => Some("zstd"),
      };
      assert_eq!(encoding.as_deref(), expected);
      let stream = response
        .into_inner()
        .map_err(|e| arrow_flight::error::FlightError::Tonic(Box::new(e)));
      let read: Vec<_> = FlightRecordBatchStream::new_from_flight_data(stream)
        .try_collect()
        .await
        .unwrap();
      assert_eq!(read, std::slice::from_ref(&batch));
    }
  }

  /// The reason in `status`'s details.
  fn reason_of(status: &tonic::Status) -> String {
    let info = tonic_types::StatusExt::get_details_error_info(status);
    info.unwrap_or_else(|| panic!("no reason: {status}")).reason
  }

  /// The reason a store gives its error reaches the client of each RPC, in the response headers or
  /// in the trailers of a stream that had begun.
  #[test]
  fn test_a_store_errors_reason_reaches_the_client() {
    use arrow_flight::FlightDescriptor;
    use arrow_flight::encode::FlightDataEncoderBuilder;
    use arrow_flight::sql::ProstMessageExt;
    use futures::{StreamExt, TryStreamExt};
    use prost::Message;

    fn busy(call: &str) -> crate::Error {
      let reason = crate::ErrorReason::new(call, "warehouse");
      crate::Error::ResourceExhausted("busy".to_string()).with_reason(reason)
    }

    let store = Arc::new(crate::hook_store::HookStore::default());
    for (method, reason) in [
      ("get", "GET"),
      ("get_schema", "GET_SCHEMA"),
      ("contains", "CONTAINS"),
    ] {
      store.fail(method, move || busy(reason));
    }
    observe(store, async |server| {
      let mut client = server.client;
      let path = || FlightDescriptor::new_path(vec!["t".to_string()]);

      let request = ObservedServer::request(path(), &server.admin);
      let status = client.get_flight_info(request).await.unwrap_err();
      assert_eq!(reason_of(&status), "GET");

      let query = arrow_flight::sql::CommandStatementQuery {
        query: "SELECT * FROM t".to_string(),
        transaction_id: None,
      };
      let query = FlightDescriptor::new_cmd(query.as_any().encode_to_vec());
      let request = ObservedServer::request(query, &server.admin);
      let status = client.get_flight_info(request).await.unwrap_err();
      assert_eq!(status.code(), tonic::Code::ResourceExhausted);
      assert_eq!(reason_of(&status), "CONTAINS");

      let request = ObservedServer::request(ticket_for_t(), &server.admin);
      let status = client.do_get(request).await.unwrap_err();
      assert_eq!(reason_of(&status), "GET_SCHEMA");
    });

    let store = futures::executor::block_on(store_ending_in(|| {
      let lost = datafusion::error::DataFusionError::External(Box::new(busy("SCAN")));
      futures::stream::iter([Err(lost)]).boxed()
    }));
    observe(store, async |server| {
      let mut client = server.client;
      let request = ObservedServer::request(ticket_for_t(), &server.admin);
      let stream = client.do_get(request).await.unwrap().into_inner();
      let status = stream.try_collect::<Vec<_>>().await.unwrap_err();
      assert_eq!(reason_of(&status), "SCAN");
    });

    let store = Arc::new(crate::hook_store::HookStore::default());
    store.fail("put", || busy("PUT"));
    observe(store, async |server| {
      let mut client = server.client;
      let ids = Arc::new(arrow_array::Int64Array::from(vec![7]));
      let batch = arrow_array::RecordBatch::try_from_iter([("id", ids as _)]).unwrap();
      let path = FlightDescriptor::new_path(vec!["t".to_string()]);
      let data: Vec<_> = FlightDataEncoderBuilder::new()
        .with_flight_descriptor(Some(path))
        .build(futures::stream::iter([Ok(batch)]))
        .try_collect()
        .await
        .unwrap();
      let request = ObservedServer::request(futures::stream::iter(data), &server.admin);
      let status = client.do_put(request).await.unwrap_err();
      assert_eq!(reason_of(&status), "PUT");
    });
  }

  /// A call still in its handler at the request timeout fails, and one that returned does not.
  #[tokio::test]
  async fn test_a_call_over_the_request_timeout_is_cancelled() {
    let server = ServerConfig {
      request_timeout_secs: 1,
      ..ServerConfig::default()
    };
    let (mut client, token) = serve_held(&server, HeldAction::new()).await;
    let held = tokio::time::timeout(Duration::from_secs(10), call_held(client.clone(), token));
    assert_eq!(held.await.unwrap(), tonic::Code::Cancelled);
    healthcheck(&mut client).await;
  }

  /// A DoPut message over tonic's default 4 MiB limit is accepted under a raised decoding limit.
  #[tokio::test]
  async fn test_message_under_a_raised_decoding_limit_is_accepted() {
    let server = ServerConfig {
      max_decoding_message_size_bytes: 16 * 1024 * 1024,
      ..ServerConfig::default()
    };
    put_one_message(&server, 5 * 1024 * 1024).await.unwrap();
  }

  /// A DoPut message over the decoding limit fails with RESOURCE_EXHAUSTED naming the limit.
  #[tokio::test]
  async fn test_message_over_the_decoding_limit_is_resource_exhausted() {
    let server = ServerConfig {
      max_decoding_message_size_bytes: 1024 * 1024,
      ..ServerConfig::default()
    };
    let status = put_one_message(&server, 2 * 1024 * 1024).await.unwrap_err();
    assert_eq!(status.code(), tonic::Code::ResourceExhausted, "{status}");
    assert!(status.message().contains("1048576"), "{status}");
    assert_eq!(reason_of(&status), "MESSAGE_TOO_LARGE");
  }

  /// An over-limit first DoExchange message fails with RESOURCE_EXHAUSTED naming the limit.
  #[tokio::test]
  async fn test_exchange_message_over_the_decoding_limit_is_resource_exhausted() {
    let server = ServerConfig {
      max_decoding_message_size_bytes: 1024 * 1024,
      ..ServerConfig::default()
    };
    let (mut client, token) = serve_authorized(&server).await;
    let first = arrow_flight::FlightData {
      flight_descriptor: Some(arrow_flight::FlightDescriptor::new_path(vec![
        "limits".to_string(),
      ])),
      data_body: bytes::Bytes::from(vec![7u8; 2 * 1024 * 1024]),
      ..arrow_flight::FlightData::default()
    };
    let mut request = tonic::Request::new(futures::stream::iter([first]));
    request
      .metadata_mut()
      .insert("authorization", format!("Bearer {token}").parse().unwrap());
    let status = match client.do_exchange(request).await {
      Ok(response) => {
        let mut stream = response.into_inner();
        loop {
          match stream.message().await {
            Ok(Some(_)) => {}
            Ok(None) => panic!("the exchange succeeded"),
            Err(status) => break status,
          }
        }
      }
      Err(status) => status,
    };
    assert_eq!(status.code(), tonic::Code::ResourceExhausted, "{status}");
    assert!(status.message().contains("1048576"), "{status}");
  }

  /// A response message over the encoding limit fails the call; with no limit it is sent.
  #[tokio::test]
  async fn test_response_over_the_encoding_limit_fails() {
    async fn list_actions(server: &ServerConfig) -> Result<usize, tonic::Status> {
      let (mut client, token) = serve_authorized(server).await;
      let mut request = tonic::Request::new(arrow_flight::Empty {});
      request
        .metadata_mut()
        .insert("authorization", format!("Bearer {token}").parse().unwrap());
      let mut stream = client.list_actions(request).await?.into_inner();
      let mut count = 0;
      while stream.message().await?.is_some() {
        count += 1;
      }
      Ok(count)
    }

    assert!(list_actions(&ServerConfig::default()).await.unwrap() > 0);
    let server = ServerConfig {
      max_encoding_message_size_bytes: 8,
      ..ServerConfig::default()
    };
    assert!(list_actions(&server).await.is_err());
  }

  /// Over one connection, a call past the per-connection request limit fails at once with
  /// RESOURCE_EXHAUSTED and is counted while the running call holds its slot, and the connection
  /// serves again after.
  #[test]
  fn test_calls_over_the_request_limit_are_shed() {
    use metrics_util::debugging::{DebugValue, DebuggingRecorder};

    let server = ServerConfig {
      max_concurrent_streams: 2,
      max_concurrent_requests_per_connection: 1,
      load_shed: true,
      ..ServerConfig::default()
    };
    // The server's tasks run on this thread, so the shed counter lands in its local recorder.
    let runtime = tokio::runtime::Builder::new_current_thread()
      .enable_all()
      .build()
      .unwrap();
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let action = HeldAction::new();
    metrics::with_local_recorder(&recorder, || {
      runtime.block_on(async {
        let (client, token) = serve_held(&server, action.clone()).await;

        let first = tokio::spawn(call_held(client.clone(), token.clone()));
        action.wait_entered(1).await;

        for _ in 0..3 {
          assert_eq!(
            call_held(client.clone(), token.clone()).await,
            tonic::Code::ResourceExhausted
          );
        }

        action.release.add_permits(2);
        assert_eq!(first.await.unwrap(), tonic::Code::Ok);
        assert_eq!(call_held(client, token).await, tonic::Code::Ok);
      });
    });
    assert_eq!(
      action
        .max_in_flight
        .load(std::sync::atomic::Ordering::SeqCst),
      1
    );

    let shed: Vec<(Option<String>, DebugValue)> = snapshotter
      .snapshot()
      .into_vec()
      .into_iter()
      .filter(|(key, ..)| key.key().name() == "sagitta_flight_rpc_shed_total")
      .map(|(key, _, _, value)| {
        let method = key
          .key()
          .labels()
          .find(|l| l.key() == "method")
          .map(|l| l.value().to_string());
        (method, value)
      })
      .collect();
    assert_eq!(
      shed,
      vec![(Some("do_action".to_string()), DebugValue::Counter(3))]
    );
  }

  /// Over one connection with load shedding off, a call past the request limit waits for the
  /// running call's slot rather than fail.
  #[tokio::test]
  async fn test_calls_over_the_request_limit_wait_without_load_shed() {
    use std::sync::atomic::Ordering;

    let server = ServerConfig {
      max_concurrent_streams: 2,
      max_concurrent_requests_per_connection: 1,
      load_shed: false,
      ..ServerConfig::default()
    };
    let action = HeldAction::new();
    let (client, token) = serve_held(&server, action.clone()).await;

    let first = tokio::spawn(call_held(client.clone(), token.clone()));
    action.wait_entered(1).await;
    let second = tokio::spawn(call_held(client, token));
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(*action.entered.borrow(), 1);
    assert!(!second.is_finished());

    action.release.add_permits(2);
    assert_eq!(first.await.unwrap(), tonic::Code::Ok);
    assert_eq!(second.await.unwrap(), tonic::Code::Ok);
    assert_eq!(action.max_in_flight.load(Ordering::SeqCst), 1);
  }

  /// Over one connection, calls past the stream limit wait for a stream rather than fail: every
  /// call succeeds, and no more than the limit run at once.
  #[tokio::test]
  async fn test_calls_over_the_stream_limit_wait() {
    use std::sync::atomic::Ordering;

    let server = ServerConfig {
      max_concurrent_streams: 2,
      max_concurrent_requests_per_connection: 10,
      load_shed: true,
      ..ServerConfig::default()
    };
    let action = HeldAction::new();
    let (client, token) = serve_held(&server, action.clone()).await;

    let calls: Vec<_> = (0..6)
      .map(|_| tokio::spawn(call_held(client.clone(), token.clone())))
      .collect();
    action.wait_entered(2).await;
    // The other calls are queued behind the stream limit, not refused: none has finished.
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(*action.entered.borrow(), 2);
    assert!(calls.iter().all(|call| !call.is_finished()));

    action.release.add_permits(6);
    for call in calls {
      assert_eq!(call.await.unwrap(), tonic::Code::Ok);
    }
    assert_eq!(*action.entered.borrow(), 6);
    assert_eq!(action.max_in_flight.load(Ordering::SeqCst), 2);
  }

  #[test]
  fn test_tls_reload_missing_cert_file() {
    let tls = toml::from_str(
      "cert_path = \"/nonexistent/cert.pem\"\nkey_path = \"/nonexistent/key.pem\"\n",
    )
    .unwrap();
    assert!(crate::tls_reload::ReloadingTls::load(&tls).is_err());
  }

  /// Serve with TLS, rewrite the cert and key files, and wait for the watcher to present the new
  /// leaf: the cert-manager renewal path with no restart.
  #[tokio::test]
  async fn test_served_certificate_follows_file_rewrite() {
    let dir = tempfile::tempdir().unwrap();
    let cert_path = dir.path().join("tls.crt");
    let key_path = dir.path().join("tls.key");
    write_self_signed(&cert_path, &key_path, "first");
    let config = Config::parse_toml(&format!(
      "[tls]\ncert_path = \"{}\"\nkey_path = \"{}\"\ncert_reload_interval_secs = 1\n",
      cert_path.display(),
      key_path.display()
    ))
    .unwrap();
    let addr = serve_config(config).await;
    let before = presented_cert(addr, &cert_path, "first").await;

    write_self_signed(&cert_path, &key_path, "second");
    let after = eventually(async || {
      try_presented_cert(addr, &cert_path, "second")
        .await
        .ok()
        .filter(|leaf| *leaf != before)
    })
    .await;
    assert!(
      after.is_some(),
      "the rewritten certificate was never served"
    );
  }

  /// Poll `attempt` until it returns a value, for at most about ten seconds.
  async fn eventually<T>(attempt: impl AsyncFn() -> Option<T>) -> Option<T> {
    for _ in 0..100 {
      if let Some(value) = attempt().await {
        return Some(value);
      }
      tokio::time::sleep(Duration::from_millis(100)).await;
    }
    None
  }

  /// Whether the server at `addr`, whose certificate `ca_pem` signed, serves a client presenting
  /// `identity`. Under TLS 1.3 a refused client certificate may only fail the first call.
  async fn accepts_client(
    addr: SocketAddr,
    ca_pem: &str,
    identity: Option<tonic::transport::Identity>,
  ) -> bool {
    use tonic::transport::{Certificate, ClientTlsConfig, Endpoint};

    let mut tls = ClientTlsConfig::new()
      .domain_name("localhost")
      .ca_certificate(Certificate::from_pem(ca_pem));
    if let Some(identity) = identity {
      tls = tls.identity(identity);
    }
    let endpoint = Endpoint::from_shared(format!("https://{addr}"))
      .unwrap()
      .tls_config(tls)
      .unwrap();
    let Ok(channel) = endpoint.connect().await else {
      return false;
    };
    arrow_flight::flight_service_client::FlightServiceClient::new(channel)
      .do_action(arrow_flight::Action {
        r#type: "healthcheck".to_string(),
        body: bytes::Bytes::new(),
      })
      .await
      .is_ok()
  }

  /// Rotate the client CA on disk: clients of the new CA are let in with no restart, and a bundle
  /// that does not parse changes nothing.
  #[tokio::test]
  async fn test_client_ca_follows_file_rewrite() {
    let (dir, other_dir) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let (pki, other) = (write_pki(dir.path()), write_pki(other_dir.path()));
    let config = Config::parse_toml(&format!(
      "[tls]\ncert_path = \"{}\"\nkey_path = \"{}\"\nca_path = \"{}\"\n\
       cert_reload_interval_secs = 1\n",
      pki.cert_path, pki.key_path, pki.ca_path
    ))
    .unwrap();
    let addr = serve_config(config).await;
    let accepts = async |pki_of: &TestPki| {
      accepts_client(addr, &pki.ca_pem, Some(pki_of.client_identity("c"))).await
    };
    assert!(accepts(&pki).await);
    assert!(!accepts(&other).await);

    std::fs::write(&pki.ca_path, &other.ca_pem).unwrap();
    let reloaded = eventually(async || accepts(&other).await.then_some(())).await;
    assert!(reloaded.is_some(), "the new CA was never trusted");
    assert!(!accepts(&pki).await);

    std::fs::write(&pki.ca_path, "half a bundle").unwrap();
    tokio::time::sleep(Duration::from_millis(2_200)).await;
    assert!(accepts(&other).await);

    std::fs::write(&pki.ca_path, format!("{}{}", pki.ca_pem, other.ca_pem)).unwrap();
    let reloaded = eventually(async || accepts(&pki).await.then_some(())).await;
    assert!(reloaded.is_some(), "the CA bundle was never trusted");
    assert!(accepts(&other).await);
  }

  /// mTLS lets in clients its CA signed and goes on doing so after each refusal. A client with no
  /// certificate is let in only when certificates are optional, and one from another CA never is.
  #[tokio::test]
  async fn test_mtls_refuses_a_foreign_client_and_keeps_serving() {
    let (dir, other_dir) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let (pki, other) = (write_pki(dir.path()), write_pki(other_dir.path()));
    for optional in [false, true] {
      let mut tls =
        crate::TlsConfig::new(&pki.cert_path, &pki.key_path).with_client_ca(&pki.ca_path);
      tls.client_auth_optional = optional;
      let addr = serve_config(Config::default().with_tls(tls)).await;
      let accepts = async |identity| accepts_client(addr, &pki.ca_pem, identity).await;

      assert!(accepts(Some(pki.client_identity("c"))).await);
      assert!(!accepts(Some(other.client_identity("c"))).await);
      assert!(accepts(Some(pki.client_identity("c"))).await);
      assert_eq!(accepts(None).await, optional);
      assert!(accepts(Some(pki.client_identity("c"))).await);
    }
  }

  /// A key that does not match the new certificate leaves the old one served until it is fixed.
  #[tokio::test]
  async fn test_a_mismatched_rewrite_is_not_served() {
    let dir = tempfile::tempdir().unwrap();
    let path = |name: &str| dir.path().join(name);
    let (cert_path, key_path) = (path("tls.crt"), path("tls.key"));
    write_self_signed(&cert_path, &key_path, "first");
    let mut tls = crate::TlsConfig::new(
      cert_path.display().to_string(),
      key_path.display().to_string(),
    );
    tls.cert_reload_interval_secs = 1;
    let addr = serve_config(Config::default().with_tls(tls)).await;
    let first_pem = path("first.crt");
    std::fs::copy(&cert_path, &first_pem).unwrap();
    let first = presented_cert(addr, &first_pem, "first").await;

    // The certificate alone is replaced, so it no longer matches the key on disk.
    write_self_signed(&path("second.crt"), &path("second.key"), "second");
    std::fs::copy(path("second.crt"), &cert_path).unwrap();
    tokio::time::sleep(Duration::from_millis(2_200)).await;
    assert_eq!(presented_cert(addr, &first_pem, "first").await, first);

    std::fs::copy(path("second.key"), &key_path).unwrap();
    let served = eventually(async || {
      try_presented_cert(addr, &cert_path, "second")
        .await
        .ok()
        .filter(|leaf| *leaf != first)
    })
    .await;
    assert!(served.is_some(), "the fixed certificate was never served");
  }

  /// With one connection allowed, a second gets nothing while the first is open, whether the
  /// listener holds it (plaintext) or drops it (TLS), and one is served once the first closes.
  #[tokio::test]
  async fn test_a_closed_connection_gives_its_slot_back() {
    use tonic::transport::{Certificate, ClientTlsConfig, Endpoint};

    let dir = tempfile::tempdir().unwrap();
    let pki = write_pki(dir.path());
    for tls in [false, true] {
      let mut config = Config::default();
      config.server.max_connections = 1;
      if tls {
        config = config.with_tls(crate::TlsConfig::new(&pki.cert_path, &pki.key_path));
      }
      let addr = serve_config(config).await;
      let scheme = if tls { "https" } else { "http" };
      let mut endpoint = Endpoint::from_shared(format!("{scheme}://{addr}"))
        .unwrap()
        .timeout(Duration::from_millis(500));
      if tls {
        let trust = ClientTlsConfig::new()
          .domain_name("localhost")
          .ca_certificate(Certificate::from_pem(&pki.ca_pem));
        endpoint = endpoint.tls_config(trust).unwrap();
      }
      // A client whose health check was answered, which keeps its connection open.
      let connect = async || {
        let connected = tokio::time::timeout(Duration::from_secs(2), endpoint.connect()).await;
        let channel = connected.ok()?.ok()?;
        let mut client = arrow_flight::flight_service_client::FlightServiceClient::new(channel);
        let action = arrow_flight::Action {
          r#type: "healthcheck".to_string(),
          body: bytes::Bytes::new(),
        };
        client.do_action(action).await.ok()?;
        Some(client)
      };

      let first = connect().await;
      assert!(first.is_some(), "tls {tls}: the first connection");
      assert!(connect().await.is_none(), "tls {tls}: over the limit");
      drop(first);
      assert!(
        eventually(connect).await.is_some(),
        "tls {tls}: the slot was never given back"
      );
    }
  }

  /// A CA plus a server identity for `localhost` and a client identity it signed.
  struct TestPki {
    ca_path: String,
    cert_path: String,
    key_path: String,
    ca_pem: String,
    client_cert_pem: String,
    client_key_pem: String,
    issuer: rcgen::Issuer<'static, rcgen::KeyPair>,
  }

  impl TestPki {
    /// A client identity the CA signed, with `cn` as its subject Common Name.
    fn client_identity(&self, cn: &str) -> tonic::transport::Identity {
      use rcgen::{CertificateParams, DnType, ExtendedKeyUsagePurpose, KeyPair};

      let mut params = CertificateParams::new(Vec::<String>::new()).unwrap();
      params.distinguished_name.push(DnType::CommonName, cn);
      params.extended_key_usages = vec![ExtendedKeyUsagePurpose::ClientAuth];
      let key = KeyPair::generate().unwrap();
      let cert = params.signed_by(&key, &self.issuer).unwrap();
      tonic::transport::Identity::from_pem(cert.pem(), key.serialize_pem())
    }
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
      issuer,
    }
  }

  /// The rows of what the metadata query `info` describes, as `client` reads them.
  async fn metadata_rows(
    client: &mut arrow_flight::sql::client::FlightSqlServiceClient<tonic::transport::Channel>,
    info: arrow_flight::FlightInfo,
  ) -> arrow_array::RecordBatch {
    use futures::TryStreamExt;

    let ticket = info.endpoint[0].ticket.clone().unwrap();
    let batches: Vec<_> = client
      .do_get(ticket)
      .await
      .unwrap()
      .try_collect()
      .await
      .unwrap();
    assert_eq!(batches.len(), 1);
    batches[0].clone()
  }

  /// An embedder names its own server and types, and the answers it leaves alone stay sagitta's.
  #[tokio::test]
  async fn an_embedder_describes_its_own_server() {
    use arrow_array::cast::AsArray;
    use arrow_flight::sql::client::FlightSqlServiceClient;
    use arrow_flight::sql::metadata::{XdbcTypeInfo, XdbcTypeInfoDataBuilder};
    use arrow_flight::sql::{CommandGetXdbcTypeInfo, SqlInfo, XdbcDataType};

    let mut types = XdbcTypeInfoDataBuilder::new();
    types.append(XdbcTypeInfo {
      type_name: "BIGINT".into(),
      sql_data_type: XdbcDataType::XdbcBigint,
      ..XdbcTypeInfo::default()
    });
    let password = crate::auth::random_password();
    let mut users = InMemoryUserStore::new();
    users.add_user("admin", &password, AccessLevel::FullAccess);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(
      Sagitta::builder()
        .user_store(Arc::new(users))
        .sql_info(|info| {
          info.append(SqlInfo::FlightSqlServerName, "warehouse");
          info.append(SqlInfo::FlightSqlServerVersion, "7.1.0");
          info.append(SqlInfo::FlightSqlServerReadOnly, true);
        })
        .xdbc_type_info(types.build().unwrap())
        .run(Some(listener), std::future::pending()),
    );
    let channel = tonic::transport::Endpoint::from_shared(format!("http://{addr}"))
      .unwrap()
      .connect()
      .await
      .unwrap();
    let mut client = FlightSqlServiceClient::new(channel);
    client.handshake("admin", &password).await.unwrap();

    let asked = vec![
      SqlInfo::FlightSqlServerName,
      SqlInfo::FlightSqlServerVersion,
      SqlInfo::FlightSqlServerReadOnly,
      SqlInfo::SqlTransactionsSupported,
      SqlInfo::FlightSqlServerTransaction,
    ];
    let info = client.get_sql_info(asked).await.unwrap();
    let rows = metadata_rows(&mut client, info).await;
    let values = rows.column(1).as_union();
    let codes = rows
      .column(0)
      .as_primitive::<arrow_array::types::UInt32Type>();
    let value = |info: SqlInfo| {
      let row = codes.values().iter().position(|code| *code == info as u32);
      values.value(row.expect("a value for the code"))
    };
    assert_eq!(
      value(SqlInfo::FlightSqlServerName)
        .as_string::<i32>()
        .value(0),
      "warehouse"
    );
    assert_eq!(
      value(SqlInfo::FlightSqlServerVersion)
        .as_string::<i32>()
        .value(0),
      "7.1.0"
    );
    assert!(
      value(SqlInfo::FlightSqlServerReadOnly)
        .as_boolean()
        .value(0)
    );
    assert!(
      !value(SqlInfo::SqlTransactionsSupported)
        .as_boolean()
        .value(0)
    );
    let transaction = value(SqlInfo::FlightSqlServerTransaction);
    assert_eq!(
      transaction
        .as_primitive::<arrow_array::types::Int32Type>()
        .value(0),
      0
    );

    let every_type = CommandGetXdbcTypeInfo { data_type: None };
    let info = client.get_xdbc_type_info(every_type).await.unwrap();
    let rows = metadata_rows(&mut client, info).await;
    assert_eq!(rows.num_rows(), 1);
    assert_eq!(rows.column(0).as_string::<i32>().value(0), "BIGINT");
  }

  /// Run `config` on an ephemeral port until the test ends.
  async fn serve_config(config: Config) -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(
      Sagitta::builder()
        .config(config)
        .run(Some(listener), std::future::pending()),
    );
    addr
  }

  /// Serve Flight over TLS (mTLS when `mtls`) on an ephemeral port.
  async fn serve_tls(pki: &TestPki, mtls: bool, handshake_timeout: Duration) -> SocketAddr {
    let ca = if mtls {
      format!("ca_path = \"{}\"", pki.ca_path)
    } else {
      String::new()
    };
    let config = Config::parse_toml(&format!(
      r#"
        [tls]
        cert_path = "{}"
        key_path = "{}"
        {ca}
        tls_handshake_timeout_ms = {}
      "#,
      pki.cert_path,
      pki.key_path,
      handshake_timeout.as_millis()
    ))
    .unwrap();
    serve_config(config).await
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

  /// Maps client certificates to users by subject Common Name and delegates tokens.
  struct CertUserStore {
    tokens: InMemoryUserStore,
    certificates: std::collections::HashMap<String, AccessLevel>,
  }

  impl UserStore for CertUserStore {
    fn authenticate(&self, username: &str, password: &str) -> Option<User> {
      self.tokens.authenticate(username, password)
    }
    fn user_for_token(&self, token: &AuthToken) -> Option<User> {
      self.tokens.user_for_token(token)
    }
    fn create_token(&self, user: &User) -> AuthToken {
      self.tokens.create_token(user)
    }
    fn user_for_certificate(&self, cert: &tonic::transport::CertificateDer<'_>) -> Option<User> {
      let cn = crate::client_cert_common_name(cert)?;
      let access = *self.certificates.get(&cn)?;
      Some(User::new(cn, access))
    }
  }

  /// A Flight client over mTLS that sends `authorization` as its header when set.
  struct MtlsClient {
    inner: arrow_flight::flight_service_client::FlightServiceClient<tonic::transport::Channel>,
    authorization: Option<tonic::metadata::AsciiMetadataValue>,
  }

  impl MtlsClient {
    fn request<T>(&self, message: T) -> tonic::Request<T> {
      let mut request = tonic::Request::new(message);
      if let Some(header) = &self.authorization {
        request
          .metadata_mut()
          .insert("authorization", header.clone());
      }
      request
    }
  }

  async fn mtls_list(client: &mut MtlsClient) -> Result<(), tonic::Status> {
    let request = client.request(arrow_flight::Criteria::default());
    client.inner.list_flights(request).await.map(|_| ())
  }

  async fn mtls_put(client: &mut MtlsClient) -> Result<(), tonic::Status> {
    use arrow_flight::FlightDescriptor;
    use arrow_flight::encode::FlightDataEncoderBuilder;
    use arrow_schema::{DataType, Field, Schema};
    use futures::TryStreamExt;

    let schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Int64, false)]));
    let batch = arrow_array::RecordBatch::try_new(
      schema.clone(),
      vec![Arc::new(arrow_array::Int64Array::from(vec![1]))],
    )
    .unwrap();
    let data: Vec<_> = FlightDataEncoderBuilder::new()
      .with_schema(schema)
      .with_flight_descriptor(Some(FlightDescriptor::new_path(vec![
        "mtls".to_string(),
        "t".to_string(),
      ])))
      .build(futures::stream::once(async move { Ok(batch) }))
      .try_collect()
      .await
      .unwrap();
    let request = client.request(futures::stream::iter(data));
    let response = client.inner.do_put(request).await?;
    response
      .into_inner()
      .try_collect::<Vec<_>>()
      .await
      .map(|_| ())
  }

  /// Over a real mTLS channel, a certificate-only client gets the access the user store assigns
  /// its certificate, an unknown certificate is refused, and a bearer token decides when present.
  #[tokio::test]
  async fn test_mtls_client_certificate_authenticates_through_user_store() {
    use tonic::transport::{Certificate, ClientTlsConfig, Endpoint};

    let dir = tempfile::tempdir().unwrap();
    let pki = write_pki(dir.path());
    let tokens = InMemoryUserStore::new();
    let writer_token = tokens
      .create_token(&User::new("token-writer", AccessLevel::FullAccess))
      .as_str()
      .to_string();
    let store = CertUserStore {
      tokens,
      certificates: [
        ("reader-device".to_string(), AccessLevel::ReadOnly),
        ("writer-device".to_string(), AccessLevel::FullAccess),
      ]
      .into(),
    };
    let config = Config::parse_toml(&format!(
      "[tls]\ncert_path = \"{}\"\nkey_path = \"{}\"\nca_path = \"{}\"\n",
      pki.cert_path, pki.key_path, pki.ca_path
    ))
    .unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(
      Sagitta::builder()
        .config(config)
        .user_store(Arc::new(store))
        .run(Some(listener), std::future::pending()),
    );

    let connect = async |cn: &str, token: Option<&str>| MtlsClient {
      inner: arrow_flight::flight_service_client::FlightServiceClient::new(
        Endpoint::from_shared(format!("https://{addr}"))
          .unwrap()
          .tls_config(
            ClientTlsConfig::new()
              .domain_name("localhost")
              .ca_certificate(Certificate::from_pem(&pki.ca_pem))
              .identity(pki.client_identity(cn)),
          )
          .unwrap()
          .connect()
          .await
          .unwrap(),
      ),
      authorization: token.map(|t| format!("Bearer {t}").parse().unwrap()),
    };

    // A read-only certificate reads but cannot write.
    let mut reader = connect("reader-device", None).await;
    mtls_list(&mut reader).await.unwrap();
    let refused = mtls_put(&mut reader).await.unwrap_err();
    assert_eq!(refused.code(), tonic::Code::PermissionDenied, "{refused}");

    // A full-access certificate writes.
    let mut writer = connect("writer-device", None).await;
    mtls_put(&mut writer).await.unwrap();

    // A certificate the store does not know is refused, never granted access.
    let mut stranger = connect("stranger-device", None).await;
    for status in [
      mtls_list(&mut stranger).await.unwrap_err(),
      mtls_put(&mut stranger).await.unwrap_err(),
    ] {
      assert_eq!(status.code(), tonic::Code::Unauthenticated, "{status}");
    }

    // A bearer token decides when present: it lifts a read-only certificate to write access, and
    // an invalid one is refused even beside a known certificate.
    let mut lifted = connect("reader-device", Some(&writer_token)).await;
    mtls_put(&mut lifted).await.unwrap();
    let mut bad_token = connect("writer-device", Some("not-a-token")).await;
    let status = mtls_list(&mut bad_token).await.unwrap_err();
    assert_eq!(status.code(), tonic::Code::Unauthenticated, "{status}");
    assert_eq!(status.message(), "invalid or expired token");

    // The scheme is read in any case, so a lowercase one still lifts the certificate's access.
    let mut lowercase = connect("reader-device", None).await;
    lowercase.authorization = Some(format!("bearer {writer_token}").parse().unwrap());
    mtls_put(&mut lowercase).await.unwrap();

    // A header that is not a valid `Bearer <token>` is refused, never answered by the certificate.
    let malformed = [
      format!("Basic {writer_token}"),
      format!("Bearer{writer_token}"),
      String::new(),
    ]
    .into_iter()
    .map(|header| header.parse().unwrap())
    .chain([tonic::metadata::AsciiMetadataValue::try_from(b"Bearer \xff".as_slice()).unwrap()]);
    for header in malformed {
      let mut client = connect("writer-device", None).await;
      client.authorization = Some(header);
      let status = mtls_list(&mut client).await.unwrap_err();
      assert_eq!(status.code(), tonic::Code::Unauthenticated, "{status}");
    }
  }

  /// Records the peer each handshake's `authenticate_from` receives.
  #[derive(Default)]
  struct PeerRecordingStore {
    inner: InMemoryUserStore,
    peers: std::sync::Mutex<Vec<Option<SocketAddr>>>,
  }

  impl UserStore for PeerRecordingStore {
    fn authenticate(&self, _: &str, _: &str) -> Option<User> {
      unreachable!("the handshake calls authenticate_from")
    }
    fn authenticate_from(
      &self,
      peer: Option<SocketAddr>,
      username: &str,
      password: &str,
    ) -> Option<User> {
      self.peers.lock().unwrap().push(peer);
      self.inner.authenticate(username, password)
    }
    fn user_for_token(&self, token: &AuthToken) -> Option<User> {
      self.inner.user_for_token(token)
    }
    fn create_token(&self, user: &User) -> AuthToken {
      self.inner.create_token(user)
    }
  }

  /// A Flight handshake over the wire hands the user store the caller's socket address, over
  /// plain TCP with and without a connection limit and over TLS.
  #[tokio::test]
  async fn test_handshake_passes_peer_address_to_user_store() {
    use prost::Message;

    let dir = tempfile::tempdir().unwrap();
    let pki = write_pki(dir.path());
    let password = crate::auth::random_password();
    for (tls, max_connections) in [(false, 0), (false, 4), (true, 0)] {
      let mut store = PeerRecordingStore::default();
      store
        .inner
        .add_user("admin", &password, AccessLevel::FullAccess);
      let store = Arc::new(store);
      let mut config = if tls {
        Config::parse_toml(&format!(
          "[tls]\ncert_path = \"{}\"\nkey_path = \"{}\"\n",
          pki.cert_path, pki.key_path
        ))
        .unwrap()
      } else {
        Config::default()
      };
      config.server.max_connections = max_connections;
      let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
      let addr = listener.local_addr().unwrap();
      let server = tokio::spawn(
        Sagitta::builder()
          .config(config)
          .user_store(Arc::clone(&store) as Arc<dyn UserStore>)
          .run(Some(listener), std::future::pending()),
      );

      let mut client = if tls {
        tls_flight_client(addr, &pki, false).await
      } else {
        flight_client(addr).await
      };
      let payload = arrow_flight::BasicAuth {
        username: "admin".to_string(),
        password: password.clone(),
      }
      .encode_to_vec();
      let request = arrow_flight::HandshakeRequest {
        protocol_version: 0,
        payload: payload.into(),
      };
      let mut responses = client
        .handshake(futures::stream::iter([request]))
        .await
        .unwrap()
        .into_inner();
      while responses.message().await.unwrap().is_some() {}

      let peers = store.peers.lock().unwrap().clone();
      let [Some(peer)] = peers.as_slice() else {
        panic!("tls={tls}: expected one handshake with a peer, got {peers:?}");
      };
      assert!(peer.ip().is_loopback(), "tls={tls}: {peer}");
      assert_ne!(
        peer.port(),
        addr.port(),
        "tls={tls}: got the server's own address"
      );
      assert_ne!(peer.port(), 0, "tls={tls}");
      server.abort();
    }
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
      healthcheck(&mut client).await;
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

  fn test_options(handshake_timeout: Duration, max_connections: usize) -> TlsListenerOptions {
    TlsListenerOptions {
      max_connections,
      max_pending_handshakes: 256,
      handshake_timeout,
      keepalive: Some(Duration::from_secs(60)),
    }
  }

  /// The socket options [`tune_accepted`] sets, read back from a socket.
  #[derive(Debug, PartialEq, Eq)]
  struct SocketOptions {
    nodelay: bool,
    keepalive: bool,
    keepalive_time: Duration,
    keepalive_interval: Duration,
    keepalive_retries: u32,
  }

  impl SocketOptions {
    fn of(stream: &TcpStream) -> Self {
      let socket = socket2::SockRef::from(stream);
      Self {
        nodelay: socket.tcp_nodelay().unwrap(),
        keepalive: socket.keepalive().unwrap(),
        keepalive_time: socket.tcp_keepalive_time().unwrap(),
        keepalive_interval: socket.tcp_keepalive_interval().unwrap(),
        keepalive_retries: socket.tcp_keepalive_retries().unwrap(),
      }
    }

    /// What [`tune_accepted`] sets for a keepalive idle time of `time`.
    fn tuned(time: Duration) -> Self {
      Self {
        nodelay: true,
        keepalive: true,
        keepalive_time: time,
        keepalive_interval: TCP_KEEPALIVE_INTERVAL,
        keepalive_retries: TCP_KEEPALIVE_RETRIES,
      }
    }
  }

  /// A listener on an ephemeral port with a self-signed `first` identity, whose accepted
  /// connections report their socket options and are then drained.
  struct TlsListener {
    addr: SocketAddr,
    cert_path: std::path::PathBuf,
    keepalive_rx: tokio::sync::mpsc::UnboundedReceiver<SocketOptions>,
    server: tokio::task::JoinHandle<()>,
    _dir: tempfile::TempDir,
  }

  async fn spawn_tls_listener<L: Accept>(
    wrap: impl FnOnce(TcpListener) -> L,
    options: TlsListenerOptions,
  ) -> TlsListener {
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
      tls_handshake_timeout_ms: 10_000,
      tls_max_pending_handshakes: 256,
    };
    let tls = crate::tls_reload::ReloadingTls::load(&tls).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let mut incoming = TlsIncoming::new(wrap(listener), tls, options);
    let (keepalive_tx, keepalive_rx) = tokio::sync::mpsc::unbounded_channel();
    let server = tokio::spawn(async move {
      while let Some(conn) = incoming.next().await {
        let Ok(mut stream) = conn else { continue };
        keepalive_tx
          .send(SocketOptions::of(&stream.get_ref().0.inner))
          .unwrap();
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
  /// and the listener keeps serving, with TCP keepalive and no Nagle on the accepted socket.
  #[tokio::test]
  async fn test_silent_connection_closed_after_handshake_timeout() {
    let mut listener = spawn_tls_listener(|l| l, test_options(Duration::from_millis(200), 0)).await;

    let mut silent = TcpStream::connect(listener.addr).await.unwrap();
    assert!(time_until_closed(&mut silent).await >= Duration::from_millis(150));

    presented_cert(listener.addr, &listener.cert_path, "first").await;
    assert_eq!(
      listener.keepalive_rx.recv().await.unwrap(),
      SocketOptions::tuned(Duration::from_secs(60))
    );
    listener.server.abort();
  }

  /// A malformed handshake is dropped at once, not held until the timeout, and the listener keeps
  /// serving.
  #[tokio::test]
  async fn test_malformed_handshake_is_dropped() {
    use tokio::io::AsyncWriteExt;

    let listener = spawn_tls_listener(|l| l, test_options(Duration::from_secs(60), 0)).await;

    let mut malformed = TcpStream::connect(listener.addr).await.unwrap();
    malformed
      .write_all(b"GET / HTTP/1.1\r\n\r\n")
      .await
      .unwrap();
    assert!(time_until_closed(&mut malformed).await < Duration::from_secs(5));

    presented_cert(listener.addr, &listener.cert_path, "first").await;
    listener.server.abort();
  }

  /// A connection closed before it sends a byte, as a TCP health check does, warns of nothing. One
  /// that sends something other than TLS does.
  #[tokio::test]
  async fn test_only_a_connection_that_sent_something_warns_of_a_failed_handshake() {
    use tokio::io::AsyncWriteExt;

    #[derive(Clone, Default)]
    struct Log(Arc<std::sync::Mutex<Vec<u8>>>);

    impl io::Write for Log {
      fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
      }
      fn flush(&mut self) -> io::Result<()> {
        Ok(())
      }
    }

    let log = Log::default();
    let writer = log.clone();
    let subscriber = tracing_subscriber::fmt()
      .with_max_level(tracing::Level::DEBUG)
      .with_writer(move || writer.clone())
      .with_ansi(false)
      .finish();
    let _guard = tracing::subscriber::set_default(subscriber);
    // As `record`: with one subscriber alive another test's thread can turn an event off here.
    let _second = tracing::dispatcher::Dispatch::new(tracing_subscriber::registry());
    let logged = |event: &'static str| {
      let log = log.clone();
      async move {
        let found = async {
          loop {
            let text = String::from_utf8(log.0.lock().unwrap().clone()).unwrap();
            if text.contains(event) {
              return text;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
          }
        };
        let found = tokio::time::timeout(Duration::from_secs(5), found).await;
        found.unwrap_or_else(|_| panic!("{event} was not logged"))
      }
    };

    let listener = spawn_tls_listener(|l| l, test_options(Duration::from_secs(60), 0)).await;
    drop(TcpStream::connect(listener.addr).await.unwrap());
    let text = logged("tls_connection_unused").await;
    assert!(!text.contains("WARN"), "{text}");

    let mut malformed = TcpStream::connect(listener.addr).await.unwrap();
    malformed.write_all(b"GET / HTTP/1.1\r\n").await.unwrap();
    let text = logged("tls_handshake_failed").await;
    assert!(text.contains("WARN"), "{text}");
    listener.server.abort();
  }

  /// A connection past `max_connections` is dropped, the pending handshake holding its permit.
  #[tokio::test]
  async fn test_connection_over_limit_is_dropped() {
    let listener = spawn_tls_listener(|l| l, test_options(Duration::from_secs(60), 1)).await;

    let _holding = TcpStream::connect(listener.addr).await.unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;
    let mut over = TcpStream::connect(listener.addr).await.unwrap();
    time_until_closed(&mut over).await;
    listener.server.abort();
  }

  /// At the pending-handshake cap the listener stops accepting rather than dropping: the next
  /// client waits in the backlog until a slot frees, then completes its handshake.
  #[tokio::test]
  async fn test_pending_handshake_cap_applies_backpressure() {
    let options = TlsListenerOptions {
      max_pending_handshakes: 1,
      ..test_options(Duration::from_millis(500), 0)
    };
    let listener = spawn_tls_listener(|l| l, options).await;

    let _silent = TcpStream::connect(listener.addr).await.unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;
    let started = std::time::Instant::now();
    presented_cert(listener.addr, &listener.cert_path, "first").await;
    assert!(started.elapsed() >= Duration::from_millis(300));
    listener.server.abort();
  }

  /// A listener that returns queued accept errors before accepting for real, and counts them.
  struct FlakyListener {
    inner: TcpListener,
    errors: Arc<std::sync::Mutex<Vec<io::ErrorKind>>>,
    returned: Arc<std::sync::atomic::AtomicUsize>,
  }

  impl Accept for FlakyListener {
    fn poll_accept(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<(TcpStream, SocketAddr)>> {
      if let Some(kind) = self.errors.lock().unwrap().pop() {
        self
          .returned
          .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        return Poll::Ready(Err(io::Error::from(kind)));
      }
      self.inner.poll_accept(cx)
    }
  }

  async fn spawn_flaky_listener(
    handshake_timeout: Duration,
  ) -> (
    TlsListener,
    Arc<std::sync::Mutex<Vec<io::ErrorKind>>>,
    Arc<std::sync::atomic::AtomicUsize>,
  ) {
    let errors = Arc::new(std::sync::Mutex::new(Vec::new()));
    let returned = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let (queued, counted) = (errors.clone(), returned.clone());
    let listener = spawn_tls_listener(
      move |inner| FlakyListener {
        inner,
        errors: queued,
        returned: counted,
      },
      test_options(handshake_timeout, 0),
    )
    .await;
    (listener, errors, returned)
  }

  /// A persistent accept error, such as running out of file descriptors, pauses accepting rather
  /// than spinning, pending handshakes still finish, and accepting resumes once it clears.
  #[tokio::test]
  async fn test_accept_error_backs_off() {
    use std::sync::atomic::Ordering;

    let (listener, errors, returned) = spawn_flaky_listener(Duration::from_millis(200)).await;

    let mut silent = TcpStream::connect(listener.addr).await.unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;
    errors
      .lock()
      .unwrap()
      .extend(std::iter::repeat_n(io::ErrorKind::Other, 1000));
    assert!(time_until_closed(&mut silent).await < Duration::from_secs(1));
    tokio::time::sleep(Duration::from_millis(500)).await;
    let spun = returned.load(Ordering::SeqCst);
    assert!(
      (1..=2).contains(&spun),
      "accept errors were retried {spun} times"
    );

    errors.lock().unwrap().clear();
    tokio::time::timeout(
      Duration::from_secs(5),
      presented_cert(listener.addr, &listener.cert_path, "first"),
    )
    .await
    .expect("accepting never resumed");
    listener.server.abort();
  }

  /// An accept error about one connection is skipped with no pause.
  #[tokio::test]
  async fn test_connection_accept_error_does_not_back_off() {
    use std::sync::atomic::Ordering;

    let (listener, errors, returned) = spawn_flaky_listener(Duration::from_secs(60)).await;
    errors.lock().unwrap().extend([
      io::ErrorKind::ConnectionAborted,
      io::ErrorKind::ConnectionReset,
      io::ErrorKind::ConnectionRefused,
    ]);
    tokio::time::timeout(
      Duration::from_millis(800),
      presented_cert(listener.addr, &listener.cert_path, "first"),
    )
    .await
    .expect("a per-connection accept error paused accepting");
    assert_eq!(returned.load(Ordering::SeqCst), 3);
    listener.server.abort();
  }

  /// The plaintext listener sets keepalive and no Nagle on each accepted socket, with and without
  /// a connection limit, and no keepalive when it is off.
  #[tokio::test]
  async fn test_plaintext_listener_tunes_accepted_sockets() {
    use futures::StreamExt;

    for max_connections in [0, 4] {
      for keepalive in [Some(Duration::from_secs(45)), None] {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let mut incoming = LimitedIncoming::new(listener, max_connections, keepalive);
        let _client = TcpStream::connect(addr).await.unwrap();
        let accepted = incoming.next().await.unwrap().unwrap();

        let options = SocketOptions::of(&accepted.inner);
        match keepalive {
          Some(time) => assert_eq!(options, SocketOptions::tuned(time)),
          None => {
            assert!(options.nodelay);
            assert!(!options.keepalive);
          }
        }
        assert_eq!(accepted._permit.is_some(), max_connections > 0);
      }
    }
  }

  /// Open an HTTP/2 connection to `addr` that settles SETTINGS but never answers a PING, and
  /// return how long the server took to close it, or `None` if it was still open after `wait`.
  async fn time_until_unanswered_pings_close(addr: SocketAddr, wait: Duration) -> Option<Duration> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    const SETTINGS: u8 = 0x4;
    const ACK: u8 = 0x1;

    let mut stream = TcpStream::connect(addr).await.unwrap();
    stream
      .write_all(b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n")
      .await
      .unwrap();
    stream
      .write_all(&[0, 0, 0, SETTINGS, 0, 0, 0, 0, 0])
      .await
      .unwrap();
    let started = std::time::Instant::now();
    let read_frames = async {
      loop {
        let mut header = [0u8; 9];
        if stream.read_exact(&mut header).await.is_err() {
          return started.elapsed();
        }
        let length =
          (usize::from(header[0]) << 16) | (usize::from(header[1]) << 8) | usize::from(header[2]);
        let mut payload = vec![0u8; length];
        if stream.read_exact(&mut payload).await.is_err() {
          return started.elapsed();
        }
        if header[3] == SETTINGS && header[4] & ACK == 0 {
          let _ = stream
            .write_all(&[0, 0, 0, SETTINGS, ACK, 0, 0, 0, 0])
            .await;
        }
      }
    };
    tokio::time::timeout(wait, read_frames).await.ok()
  }

  /// With HTTP/2 keepalive on, the server closes a connection whose client stops answering PINGs
  /// within the interval plus the timeout; with it off, the connection stays open.
  #[tokio::test]
  async fn test_unanswered_http2_pings_close_the_connection() {
    let mut config = Config::default();
    config.server.http2_keepalive_interval_secs = 1;
    config.server.http2_keepalive_timeout_secs = 1;
    let addr = serve_config(config).await;
    let closed_after = time_until_unanswered_pings_close(addr, Duration::from_secs(10))
      .await
      .expect("the server kept a connection that never answered a PING");
    assert!(closed_after >= Duration::from_secs(1), "{closed_after:?}");
    assert!(closed_after < Duration::from_secs(5), "{closed_after:?}");

    let mut config = Config::default();
    config.server.http2_keepalive_interval_secs = 0;
    let addr = serve_config(config).await;
    assert_eq!(
      time_until_unanswered_pings_close(addr, Duration::from_secs(3)).await,
      None,
      "the server closed a connection with HTTP/2 keepalive off"
    );
  }

  /// `Sagitta::run` without TLS serves Flight on the given listener, with and without a
  /// connection limit.
  #[tokio::test]
  async fn test_run_on_listener_without_tls() {
    for max_connections in [0, 4] {
      let mut config = Config::default();
      config.server.max_connections = max_connections;
      let addr = serve_config(config).await;
      let mut client = flight_client(addr).await;
      healthcheck(&mut client).await;
    }
  }

  /// `Sagitta::serve` refuses a configuration that cannot serve, before binding.
  #[tokio::test]
  async fn test_serve_rejects_zero_handshake_timeout() {
    let config = Config {
      tls: Some(crate::config::TlsConfig {
        cert_path: "unused.crt".to_string(),
        key_path: "unused.key".to_string(),
        ca_path: None,
        client_auth_optional: false,
        cert_reload_interval_secs: 0,
        tls_handshake_timeout_ms: 0,
        tls_max_pending_handshakes: 256,
      }),
      ..Config::default()
    };
    let error = Sagitta::builder().config(config).serve().await.unwrap_err();
    assert!(error.to_string().contains("tls_handshake_timeout_ms"));
  }

  /// With no listener given, `Sagitta::run` binds the configured address, with and without a
  /// connection limit.
  #[tokio::test]
  async fn test_run_binds_configured_address() {
    for max_connections in [0, 4] {
      let mut config = Config {
        listen_addr: "127.0.0.1:0".to_string(),
        ..Config::default()
      };
      config.server.max_connections = max_connections;
      Sagitta::builder()
        .config(config)
        .run(None, async {})
        .await
        .unwrap();
    }
  }

  /// A builder serving `held` to an admin whose token it returns, with `shutdown_timeout_secs`.
  fn held_builder(held: Arc<HeldAction>, shutdown_timeout_secs: u64) -> (Sagitta, AuthToken) {
    let password = crate::auth::random_password();
    let mut users = InMemoryUserStore::new();
    users.add_user("admin", &password, AccessLevel::FullAccess);
    let users = Arc::new(users);
    let token = users.create_token(&users.authenticate("admin", &password).unwrap());
    let mut config = Config::default();
    config.server.shutdown_timeout_secs = shutdown_timeout_secs;
    let builder = Sagitta::builder()
      .config(config)
      .user_store(users)
      .action(held);
    (builder, token)
  }

  /// An interceptor learns that an update's client disconnected, and hears nothing while it waits.
  #[tokio::test]
  async fn an_interceptor_learns_that_its_client_has_gone() {
    use arrow_flight::sql::client::FlightSqlServiceClient;

    use crate::{QueryInterception, SqlResult, StatementInterceptor};

    struct Waits {
      started: tokio::sync::Notify,
      gone: tokio::sync::Notify,
    }

    #[async_trait::async_trait]
    impl StatementInterceptor for Waits {
      async fn intercept_update(&self, _sql: &str) -> SqlResult<Option<i64>> {
        self.started.notify_one();
        crate::client_gone().await;
        self.gone.notify_one();
        Ok(Some(0))
      }

      async fn intercept_query(&self, _sql: &str) -> SqlResult<Option<QueryInterception>> {
        Ok(None)
      }
    }

    let waits = Arc::new(Waits {
      started: tokio::sync::Notify::new(),
      gone: tokio::sync::Notify::new(),
    });
    let password = crate::auth::random_password();
    let mut users = InMemoryUserStore::new();
    users.add_user("admin", &password, AccessLevel::FullAccess);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(
      Sagitta::builder()
        .user_store(Arc::new(users))
        .interceptor(waits.clone())
        .serve_with_listener(listener, std::future::pending()),
    );
    let channel = tonic::transport::Endpoint::from_shared(format!("http://{addr}"))
      .unwrap()
      .connect()
      .await
      .unwrap();
    let mut client = FlightSqlServiceClient::new(channel);
    client.handshake("admin", &password).await.unwrap();

    let update = tokio::spawn(async move {
      let sql = "DELETE FROM t".to_string();
      client.execute_update(sql, None).await.map(|_| ())
    });
    waits.started.notified().await;
    let early = tokio::time::timeout(Duration::from_millis(200), waits.gone.notified()).await;
    assert!(early.is_err(), "the client was still waiting");

    update.abort();
    tokio::time::timeout(Duration::from_secs(10), waits.gone.notified())
      .await
      .expect("the interceptor never learned that its client had gone");
  }

  /// `serve_with_shutdown` and `serve_with_listener`, which serves on the listener it is given,
  /// return soon after their signal completes, without waiting out the shutdown timeout, on the plain
  /// and the connection-limited listener.
  #[tokio::test]
  async fn test_serve_with_shutdown_returns_after_signal() {
    for max_connections in [0, 4] {
      let mut config = Config::default();
      config.server.max_connections = max_connections;
      let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
      let addr = listener.local_addr().unwrap();
      let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
      let server = tokio::spawn(Sagitta::builder().config(config).serve_with_listener(
        listener,
        async {
          let _ = stopped.await;
        },
      ));
      let mut client = flight_client(addr).await;
      healthcheck(&mut client).await;
      stop.send(()).unwrap();
      tokio::time::timeout(Duration::from_secs(10), server)
        .await
        .expect("serve outlived its drain")
        .unwrap()
        .unwrap();
    }

    let config = Config {
      listen_addr: "127.0.0.1:0".to_string(),
      ..Config::default()
    };
    tokio::time::timeout(
      Duration::from_secs(10),
      Sagitta::builder()
        .config(config)
        .serve_with_shutdown(async {}),
    )
    .await
    .expect("serve_with_shutdown waited out the shutdown timeout")
    .unwrap();
  }

  /// The `request_span` hook gets each call's own span and headers, with no token needed.
  #[tokio::test]
  async fn test_request_span_hook_sees_each_calls_span_and_headers() {
    // Two subscribers, so another test's thread can't turn the span off here; see `observe`.
    let _subscriber = tracing::subscriber::set_default(tracing_subscriber::registry());
    let _second = tracing::dispatcher::Dispatch::new(tracing_subscriber::registry());
    let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
    let hook = {
      let seen = Arc::clone(&seen);
      move |span: &tracing::Span, headers: &http::HeaderMap| {
        let name = span.metadata().map(tracing::Metadata::name);
        let parent = headers.get("traceparent").map(|h| h.as_bytes().to_vec());
        seen.lock().unwrap().push((span.id(), name, parent));
      }
    };
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(
      Sagitta::builder()
        .request_span(hook)
        .serve_with_listener(listener, std::future::pending()),
    );
    let mut client = flight_client(addr).await;

    healthcheck(&mut client).await;
    let parent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
    let mut request = tonic::Request::new(arrow_flight::Action {
      r#type: "healthcheck".to_string(),
      body: bytes::Bytes::new(),
    });
    request
      .metadata_mut()
      .insert("traceparent", parent.parse().unwrap());
    client.do_action(request).await.unwrap();

    let seen = seen.lock().unwrap();
    let [(first, name, None), (second, other_name, Some(header))] = seen.as_slice() else {
      panic!("{seen:?}");
    };
    assert_eq!(
      (*name, *other_name),
      (Some("flight_rpc"), Some("flight_rpc"))
    );
    assert!(first.is_some() && second.is_some(), "{seen:?}");
    assert_eq!(header, parent.as_bytes());
  }

  /// A call in flight when the signal fires finishes before `serve_with_shutdown` returns.
  #[tokio::test]
  async fn test_in_flight_call_completes_during_drain() {
    let held = HeldAction::new();
    let (builder, token) = held_builder(held.clone(), 30);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let server = tokio::spawn(builder.drain(Some(listener), async {
      let _ = stopped.await;
    }));
    let client = flight_client(addr).await;
    let call = tokio::spawn(call_held(client, token));
    held.wait_entered(1).await;

    stop.send(()).unwrap();
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(
      !server.is_finished(),
      "serve returned with a call in flight"
    );

    held.release.add_permits(1);
    assert_eq!(call.await.unwrap(), tonic::Code::Ok);
    tokio::time::timeout(Duration::from_secs(10), server)
      .await
      .expect("serve outlived its drain")
      .unwrap()
      .unwrap();
  }

  /// A drain that outlasts `shutdown_timeout_secs` is cut off at the timeout.
  #[tokio::test]
  async fn test_slow_drain_is_cut_off_at_the_timeout() {
    let held = HeldAction::new();
    let (builder, token) = held_builder(held.clone(), 1);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let server = tokio::spawn(builder.drain(Some(listener), async {
      let _ = stopped.await;
    }));
    let client = flight_client(addr).await;
    let _call = tokio::spawn(call_held(client, token));
    held.wait_entered(1).await;

    let fired = Instant::now();
    stop.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(10), server)
      .await
      .expect("serve ignored the shutdown timeout")
      .unwrap()
      .unwrap();
    assert!(
      fired.elapsed() >= Duration::from_millis(900),
      "{:?}",
      fired.elapsed()
    );
  }

  /// Send SIGTERM to this process.
  #[cfg(unix)]
  fn send_sigterm() {
    let status = std::process::Command::new("kill")
      .args(["-TERM", &std::process::id().to_string()])
      .status()
      .unwrap();
    assert!(status.success());
  }

  /// The default shutdown signal completes on SIGTERM.
  #[cfg(unix)]
  #[tokio::test]
  async fn test_shutdown_signal_completes_on_sigterm() {
    let signal = shutdown_signal().unwrap();
    send_sigterm();
    tokio::time::timeout(Duration::from_secs(10), signal)
      .await
      .expect("SIGTERM did not complete the shutdown signal");
  }

  /// `serve` shuts down on SIGTERM.
  #[cfg(unix)]
  #[tokio::test]
  async fn test_serve_shuts_down_on_sigterm() {
    // Install the SIGTERM handler before any signal is sent, so none can end the test process.
    drop(shutdown_signal().unwrap());
    let config = Config {
      listen_addr: "127.0.0.1:0".to_string(),
      ..Config::default()
    };
    let server = tokio::spawn(Sagitta::builder().config(config).serve());
    // serve installs its own handler once polled; repeat until a SIGTERM lands after that.
    let deadline = Instant::now() + Duration::from_secs(10);
    while !server.is_finished() {
      assert!(Instant::now() < deadline, "serve ignored SIGTERM");
      send_sigterm();
      tokio::time::sleep(Duration::from_millis(100)).await;
    }
    server.await.unwrap().unwrap();
  }

  /// Installing the test users logs a warning.
  #[tokio::test]
  async fn test_run_warns_when_installing_test_users() {
    #[derive(Clone, Default)]
    struct Capture(Arc<std::sync::Mutex<Vec<u8>>>);

    impl io::Write for Capture {
      fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
      }
      fn flush(&mut self) -> io::Result<()> {
        Ok(())
      }
    }

    let capture = Capture::default();
    let writer = capture.clone();
    let subscriber = tracing_subscriber::fmt()
      .with_writer(move || writer.clone())
      .with_ansi(false)
      .finish();
    let _guard = tracing::subscriber::set_default(subscriber);

    let config = Config {
      listen_addr: "127.0.0.1:0".to_string(),
      enable_test_users: true,
      ..Config::default()
    };
    Sagitta::builder()
      .config(config)
      .run(None, async {})
      .await
      .unwrap();

    let logs = String::from_utf8(capture.0.lock().unwrap().clone()).unwrap();
    assert!(logs.contains("WARN"), "{logs}");
    assert!(logs.contains("test_users_installed"), "{logs}");
    // The port it bound, not the 0 it was asked for.
    assert!(logs.contains("address=127.0.0.1:"), "{logs}");
    assert!(!logs.contains("address=127.0.0.1:0 "), "{logs}");
    assert!(logs.contains("admin,reader"), "{logs}");
  }

  /// What one run of a server recorded: its metrics and its debug log, as JSON lines.
  struct Recorded {
    metrics: Vec<(
      String,
      std::collections::BTreeMap<String, String>,
      metrics_util::debugging::DebugValue,
    )>,
    log: String,
  }

  impl Recorded {
    /// The label sets `name` was recorded with, each with its value.
    fn of(
      &self,
      name: &str,
    ) -> Vec<(
      &std::collections::BTreeMap<String, String>,
      &metrics_util::debugging::DebugValue,
    )> {
      self
        .metrics
        .iter()
        .filter(|(n, ..)| n == name)
        .map(|(_, labels, value)| (labels, value))
        .collect()
    }

    /// The `code` labels recorded for `method` under `name`.
    fn codes(&self, name: &str, method: &str) -> Vec<&str> {
      self
        .of(name)
        .into_iter()
        .filter(|(labels, _)| labels["method"] == method)
        .map(|(labels, _)| labels["code"].as_str())
        .collect()
    }

    /// The log events named `name`.
    fn events(&self, name: &str) -> Vec<&str> {
      let message = format!("\"message\":\"{name}\"");
      self.log.lines().filter(|l| l.contains(&message)).collect()
    }
  }

  /// A server over `store` with an admin and a reader, whose tokens `run` gets.
  struct ObservedServer {
    client: arrow_flight::flight_service_client::FlightServiceClient<tonic::transport::Channel>,
    admin: AuthToken,
    reader: AuthToken,
  }

  impl ObservedServer {
    fn request<T>(message: T, token: &AuthToken) -> tonic::Request<T> {
      let mut request = tonic::Request::new(message);
      let bearer = format!("Bearer {}", token.as_str()).parse().unwrap();
      request.metadata_mut().insert("authorization", bearer);
      request
    }
  }

  /// Serve `store` on this thread while `run` calls it, and return what was recorded.
  fn observe(store: Arc<dyn Store>, run: impl AsyncFnOnce(ObservedServer)) -> Recorded {
    #[derive(Clone, Default)]
    struct Capture(Arc<std::sync::Mutex<Vec<u8>>>);

    impl io::Write for Capture {
      fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
      }
      fn flush(&mut self) -> io::Result<()> {
        Ok(())
      }
    }

    let capture = Capture::default();
    let writer = capture.clone();
    let subscriber = tracing_subscriber::fmt()
      .json()
      .with_max_level(tracing::Level::DEBUG)
      .with_writer(move || writer.clone())
      .finish();
    let recorder = metrics_util::debugging::DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let runtime = tokio::runtime::Builder::new_current_thread()
      .enable_all()
      .build()
      .unwrap();
    metrics::with_local_recorder(&recorder, || {
      tracing::subscriber::with_default(subscriber, || {
        // With one subscriber alive, tracing asks only the thread that first reaches a span or
        // event whether to record it, for every thread. That may be another test's thread, which
        // has none and turns it off here too. With two alive it asks them all.
        let _second = tracing::dispatcher::Dispatch::new(tracing_subscriber::registry());
        runtime.block_on(async {
          let users = InMemoryUserStore::new();
          let admin = users.create_token(&User::new("admin", AccessLevel::FullAccess));
          let reader = users.create_token(&User::new("reader", AccessLevel::ReadOnly));
          let service = SagittaService::builder(store)
            .user_store(Arc::new(users))
            .build()
            .await
            .with_demo_rpcs(true);
          let server = ServerConfig::default();
          let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
          let addr = listener.local_addr().unwrap();
          let router = transport(&server).add_service(flight_service(service, &server, None));
          tokio::spawn(
            router.serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener)),
          );
          run(ObservedServer {
            client: flight_client(addr).await,
            admin,
            reader,
          })
          .await;
          // Let the server see the end of the last stream.
          tokio::time::sleep(Duration::from_millis(50)).await;
        });
      });
    });
    let metrics = snapshotter
      .snapshot()
      .into_vec()
      .into_iter()
      .map(|(key, _, _, value)| {
        let labels = key.key().labels();
        let labels = labels.map(|l| (l.key().to_string(), l.value().to_string()));
        (key.key().name().to_string(), labels.collect(), value)
      })
      .collect();
    let log = String::from_utf8(capture.0.lock().unwrap().clone()).unwrap();
    Recorded { metrics, log }
  }

  /// Another test's thread reaching an event first does not hide it from [`observe`].
  #[test]
  fn test_observe_sees_an_event_another_thread_reached_first() {
    fn reach() {
      tracing::info!("reached");
    }
    let observed = observe(Arc::new(MemoryStore::new()), async |_| {
      std::thread::spawn(reach).join().unwrap();
      reach();
    });
    assert_eq!(observed.events("reached").len(), 1, "{}", observed.log);
  }

  /// Every Flight RPC is counted and timed under its own name, refused before its handler or not.
  #[test]
  fn test_every_rpc_is_observed() {
    let observed = observe(Arc::new(MemoryStore::new()), async |server| {
      let mut client = server.client;
      let descriptor = || arrow_flight::FlightDescriptor::new_path(vec!["t".to_string()]);
      let data = || futures::stream::iter([arrow_flight::FlightData::default()]);
      let handshake = futures::stream::iter([arrow_flight::HandshakeRequest::default()]);
      assert!(client.handshake(handshake).await.is_err());
      assert!(
        client
          .list_flights(arrow_flight::Criteria::default())
          .await
          .is_err()
      );
      assert!(client.get_flight_info(descriptor()).await.is_err());
      assert!(client.poll_flight_info(descriptor()).await.is_err());
      assert!(client.get_schema(descriptor()).await.is_err());
      assert!(
        client
          .do_get(arrow_flight::Ticket::default())
          .await
          .is_err()
      );
      assert!(client.do_put(data()).await.is_err());
      assert!(client.do_exchange(data()).await.is_err());
      assert!(
        client
          .do_action(arrow_flight::Action::default())
          .await
          .is_err()
      );
      assert!(
        client
          .list_actions(arrow_flight::Empty::default())
          .await
          .is_err()
      );
    });
    let methods = [
      "handshake",
      "list_flights",
      "get_flight_info",
      "poll_flight_info",
      "get_schema",
      "do_get",
      "do_put",
      "do_exchange",
      "do_action",
      "list_actions",
    ];
    for method in methods {
      for name in [
        crate::FLIGHT_RPC_ERRORS_TOTAL,
        crate::FLIGHT_RPC_DURATION_SECONDS,
      ] {
        assert_eq!(
          observed.codes(name, method),
          ["Unauthenticated"],
          "{method}"
        );
      }
      let requests = observed.of(crate::FLIGHT_RPC_REQUESTS_TOTAL);
      let counted: Vec<_> = requests
        .iter()
        .filter(|(l, _)| l["method"] == method)
        .map(|(_, value)| *value)
        .collect();
      let once = metrics_util::debugging::DebugValue::Counter(1);
      assert_eq!(counted, [&once], "{method}");
    }
    assert_eq!(observed.events("rpc_refused").len(), methods.len());
  }

  #[test]
  fn test_read_only_exchange_is_counted_as_refused() {
    let observed = observe(Arc::new(MemoryStore::new()), async |server| {
      let mut client = server.client;
      let path = vec!["exchange".to_string(), "echo".to_string()];
      let first = arrow_flight::FlightData::new()
        .with_descriptor(arrow_flight::FlightDescriptor::new_path(path));
      let request = ObservedServer::request(futures::stream::iter([first]), &server.reader);
      assert!(client.do_exchange(request).await.is_err());
    });
    assert_eq!(
      observed.codes(crate::FLIGHT_RPC_ERRORS_TOTAL, "do_exchange"),
      ["PermissionDenied"]
    );
    let events = observed.events("rpc_refused");
    assert!(events[0].contains("\"user\":\"reader\""), "{events:?}");
    assert!(
      events[0].contains("\"peer_addr\":\"127.0.0.1:"),
      "{events:?}"
    );
  }

  /// A store whose table `t` streams one batch and then `end`.
  async fn store_ending_in(
    end: impl Fn() -> futures::stream::BoxStream<
      'static,
      datafusion::common::Result<arrow_array::RecordBatch>,
    > + Send
    + Sync
    + 'static,
  ) -> Arc<dyn Store> {
    use arrow_schema::{DataType, Field, Schema};
    use futures::StreamExt;

    let schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Int64, false)]));
    let batch = arrow_array::RecordBatch::try_new(
      schema.clone(),
      vec![Arc::new(arrow_array::Int64Array::from(vec![1]))],
    )
    .unwrap();
    let store = Arc::new(crate::hook_store::HookStore::default());
    let path = crate::DataPath::new(vec!["t".to_string()]);
    store
      .put(path, schema.clone(), vec![batch.clone()])
      .await
      .unwrap();
    store.stream_batches(move || {
      let first = futures::stream::iter([Ok(batch.clone())]);
      Box::pin(
        datafusion::physical_plan::stream::RecordBatchStreamAdapter::new(
          schema.clone(),
          first.chain(end()),
        ),
      )
    });
    store
  }

  fn ticket_for_t() -> arrow_flight::Ticket {
    use crate::ticket::{PathTicket, TicketKind, ticket};

    ticket(TicketKind::Path(PathTicket {
      segments: vec!["t".to_string()],
    }))
  }

  /// A DoGet counts how its stream ended and how long all of it took.
  #[test]
  fn test_a_stream_is_observed_to_its_end() {
    use futures::StreamExt;

    let store = futures::executor::block_on(store_ending_in(|| {
      futures::stream::once(async {
        tokio::time::sleep(Duration::from_millis(80)).await;
        let lost = crate::Error::Unavailable("store is unreachable".to_string());
        Err(datafusion::error::DataFusionError::External(Box::new(lost)))
      })
      .boxed()
    }));
    let observed = observe(store, async |server| {
      let mut client = server.client;
      let mut request = ObservedServer::request(ticket_for_t(), &server.admin);
      request
        .metadata_mut()
        .insert("x-request-id", "req-1".parse().unwrap());
      let response = client.do_get(request).await.unwrap();
      assert_eq!(
        response
          .metadata()
          .get("x-request-id")
          .unwrap()
          .to_str()
          .unwrap(),
        "req-1"
      );
      let messages: Vec<_> = response.into_inner().collect().await;
      let last = messages.into_iter().next_back().unwrap();
      assert_eq!(last.unwrap_err().code(), tonic::Code::Unavailable);
    });
    assert_eq!(
      observed.codes(crate::FLIGHT_RPC_ERRORS_TOTAL, "do_get"),
      ["Unavailable"]
    );
    let durations = observed.of(crate::FLIGHT_RPC_DURATION_SECONDS);
    let metrics_util::debugging::DebugValue::Histogram(seconds) = durations[0].1 else {
      panic!("{:?}", durations[0].1);
    };
    assert!(seconds[0].into_inner() >= 0.08, "{seconds:?}");

    let events = observed.events("rpc_failed");
    assert_eq!(events.len(), 1);
    for part in [
      "\"level\":\"WARN\"",
      "\"method\":\"do_get\"",
      "\"code\":\"Unavailable\"",
      "\"request_id\":\"req-1\"",
      "\"duration_ms\":",
      "store is unreachable",
    ] {
      assert!(events[0].contains(part), "{part}: {}", events[0]);
    }
  }

  #[test]
  fn test_a_dropped_stream_is_counted_as_cancelled() {
    use futures::StreamExt;

    let store = futures::executor::block_on(store_ending_in(|| futures::stream::pending().boxed()));
    let observed = observe(store, async |server| {
      let mut client = server.client;
      let request = ObservedServer::request(ticket_for_t(), &server.admin);
      let mut stream = client.do_get(request).await.unwrap().into_inner();
      assert!(stream.message().await.unwrap().is_some());
      drop(stream);
      // One more round trip, so the reset has arrived.
      healthcheck(&mut client).await;
    });
    assert_eq!(
      observed.codes(crate::FLIGHT_RPC_ERRORS_TOTAL, "do_get"),
      ["Cancelled"]
    );
  }

  /// A request without an id, or with one unsafe to log, gets a fresh one, which an internal
  /// error's message and log line name too; and nothing logged at info or above quotes SQL.
  #[test]
  fn test_request_ids_and_sql_text_in_logs() {
    use arrow_flight::sql::ProstMessageExt;
    use prost::Message;

    let store = Arc::new(crate::hook_store::HookStore::default());
    store.fail("contains", || {
      crate::Error::Internal("disk gone".to_string())
    });
    let observed = observe(store, async |server| {
      let mut client = server.client;
      for id in [None, Some("has spaces and \"quotes\"")] {
        let cmd = arrow_flight::sql::CommandStatementQuery {
          query: "SELECT * FROM t WHERE secret = 'hunter2'".to_string(),
          transaction_id: None,
        };
        let descriptor = arrow_flight::FlightDescriptor::new_cmd(cmd.as_any().encode_to_vec());
        let mut request = ObservedServer::request(descriptor, &server.admin);
        if let Some(id) = id {
          request
            .metadata_mut()
            .insert("x-request-id", id.parse().unwrap());
        }
        let status = client.get_flight_info(request).await.unwrap_err();
        assert_eq!(status.code(), tonic::Code::Internal);
        let echoed = status
          .metadata()
          .get("x-request-id")
          .unwrap()
          .to_str()
          .unwrap();
        assert_eq!(echoed.len(), 16, "{echoed}");
        assert!(status.message().contains(echoed), "{}", status.message());
      }
      healthcheck(&mut client).await;
    });
    assert_eq!(observed.events("rpc_failed").len(), 2);
    assert_eq!(observed.events("internal_error").len(), 2);
    let mut logged = observed.log.lines();
    let quoted = logged.find(|l| !l.contains("\"level\":\"DEBUG\"") && l.contains("hunter2"));
    assert_eq!(quoted, None);
    assert!(observed.events("healthcheck").is_empty());
  }

  /// A call's log lines carry the trace id of its `traceparent`, on the event and on its span, and
  /// none when the header is malformed.
  #[test]
  fn test_a_callers_trace_id_is_on_its_log_lines() {
    const TRACE: &str = "4bf92f3577b34da6a3ce929d0e0e4736";
    let zeros = "0".repeat(32);
    let good = [
      format!("00-{TRACE}-00f067aa0ba902b7-01"),
      format!("cc-{TRACE}-00f067aa0ba902b7-01-later"),
    ];
    let bad = [
      "nonsense".to_string(),
      format!("00-{TRACE}-00f067aa0ba902b7"),
      format!("00-{TRACE}-00f067aa0ba902b7-01-extra"),
      format!("ff-{TRACE}-00f067aa0ba902b7-01"),
      format!("00-{}-00f067aa0ba902b7-01", TRACE.to_uppercase()),
      format!("00-{zeros}-00f067aa0ba902b7-01"),
      format!("00-{TRACE}-0000000000000000-01"),
    ];
    let (good_count, bad_count) = (good.len(), bad.len());
    let observed = observe(Arc::new(MemoryStore::new()), async |server| {
      let mut client = server.client;
      for header in good.into_iter().chain(bad) {
        let path = arrow_flight::FlightDescriptor::new_path(vec!["absent".to_string()]);
        let mut request = ObservedServer::request(path, &server.admin);
        let header = header.parse().unwrap();
        request.metadata_mut().insert("traceparent", header);
        let status = client.get_flight_info(request).await.unwrap_err();
        assert_eq!(status.code(), tonic::Code::NotFound);
      }
    });
    let events = observed.events("rpc_refused");
    assert_eq!(events.len(), good_count + bad_count);
    let field = format!("\"trace_id\":\"{TRACE}\"");
    for (index, event) in events.iter().enumerate() {
      if index < good_count {
        let (fields, span) = event
          .split_once("\"span\":")
          .unwrap_or_else(|| panic!("no span: {event}"));
        assert!(fields.contains(&field) && span.contains(&field), "{event}");
      } else {
        assert!(!event.contains("trace_id"), "{event}");
      }
    }
  }

  /// An Argon2 hash of `password`.
  fn argon2_hash(password: &str) -> String {
    use argon2::password_hash::{PasswordHasher, SaltString, rand_core::OsRng};
    argon2::Argon2::default()
      .hash_password(password.as_bytes(), &SaltString::generate(&mut OsRng))
      .unwrap()
      .to_string()
  }

  #[test]
  fn test_test_fixtures_install_no_users() {
    let config = Config {
      enable_test_fixtures: true,
      ..Config::default()
    };
    let users = configured_users(&config).unwrap();
    assert_eq!(users.user_count(), 0);
    assert!(
      users
        .authenticate("admin", &crate::auth::random_password())
        .is_none()
    );
  }

  #[test]
  fn test_configured_users_sign_in_with_their_hashed_password() {
    let password = crate::auth::random_password();
    let toml = format!(
      "enable_test_fixtures = true\n[[users]]\nusername = \"ops\"\npassword_hash = \"{}\"\naccess = \"full_access\"\n[[users]]\nusername = \"viewer\"\npassword_hash = \"{}\"\n",
      argon2_hash(&password),
      argon2_hash(&password),
    );
    let config: Config = toml::from_str(&toml).unwrap();
    config.validate().unwrap();
    let typo = toml.replace("access = ", "acess = ");
    assert!(toml::from_str::<Config>(&typo).is_err());
    let users = configured_users(&config).unwrap();
    let ops = users.authenticate("ops", &password).unwrap();
    assert!(ops.can_write());
    assert!(!users.authenticate("viewer", &password).unwrap().can_write());
    assert!(
      users
        .authenticate("ops", &crate::auth::random_password())
        .is_none()
    );
    assert!(
      users
        .authenticate("admin", &crate::auth::random_password())
        .is_none()
    );
  }

  #[test]
  fn test_is_connection_error() {
    assert!(is_connection_error(&io::Error::from(
      io::ErrorKind::ConnectionAborted
    )));
    assert!(!is_connection_error(&io::Error::from_raw_os_error(24)));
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
