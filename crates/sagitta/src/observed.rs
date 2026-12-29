//! Metrics, a request id and one log event for every Flight RPC, from the HTTP layer: the one
//! place that sees a call refused before its handler, and a response stream's end.

use std::convert::Infallible;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Instant;

use bytes::Bytes;
use http_body::{Body as HttpBody, Frame, SizeHint};
use tonic::body::Body;
use tonic::codegen::{BoxFuture, Service, http};
use tonic::{Code, Status};
use tracing::{Instrument, Span, debug, field, info_span, warn};

use crate::rpc_metrics::{flight_method, record_rpc};

/// The header a caller names its request in, echoed on every response.
pub(crate) const REQUEST_ID_HEADER: &str = "x-request-id";

/// The longest request id taken from a caller; a longer one is replaced.
const MAX_REQUEST_ID_LEN: usize = 128;

tokio::task_local! {
  static REQUEST_ID: Arc<str>;
}

/// The id of the request the current task serves, or a fresh one outside a request.
pub(crate) fn current_request_id() -> Arc<str> {
  REQUEST_ID
    .try_with(Arc::clone)
    .unwrap_or_else(|_| generate_request_id())
}

/// `work` under the current request's id and span, to run in a task of its own.
pub(crate) fn carry_request<F: Future>(work: F) -> impl Future<Output = F::Output> {
  REQUEST_ID
    .scope(current_request_id(), work)
    .instrument(Span::current())
}

fn generate_request_id() -> Arc<str> {
  format!("{:016x}", rand::random::<u64>()).into()
}

/// The caller's request id when it is a short token, safe to log and to echo, else a fresh one.
fn request_id(headers: &http::HeaderMap) -> Arc<str> {
  let allowed = |b: u8| b.is_ascii_alphanumeric() || b"-_.:/+=".contains(&b);
  headers
    .get(REQUEST_ID_HEADER)
    .and_then(|id| id.to_str().ok())
    .filter(|id| !id.is_empty() && id.len() <= MAX_REQUEST_ID_LEN && id.bytes().all(allowed))
    .map_or_else(generate_request_id, Arc::from)
}

/// The trace id of the caller's W3C `traceparent` header, or `None` without a well-formed one.
fn trace_id(headers: &http::HeaderMap) -> Option<Arc<str>> {
  let hex = |part: &str, len: usize| {
    let digit = |b: u8| b.is_ascii_digit() || (b'a'..=b'f').contains(&b);
    part.len() == len && part.bytes().all(digit)
  };
  let id = |part: &str, len: usize| hex(part, len) && part.bytes().any(|b| b != b'0');
  let header = headers.get("traceparent")?.to_str().ok()?;
  let mut parts = header.split('-');
  let (version, trace, parent, flags) =
    (parts.next()?, parts.next()?, parts.next()?, parts.next()?);
  // A later version may add parts; this one has none.
  let complete = version != "00" || parts.next().is_none();
  let valid = hex(version, 2)
    && version != "ff"
    && id(trace, 32)
    && id(parent, 16)
    && hex(flags, 2)
    && complete;
  valid.then(|| Arc::from(trace))
}

/// What [`Sagitta::request_span`](crate::Sagitta::request_span) runs on each call's span.
pub(crate) type SpanHook = Arc<dyn Fn(&Span, &http::HeaderMap) + Send + Sync>;

/// A service whose every call is counted, timed and logged by how it ended.
#[derive(Clone)]
pub(crate) struct Observed<S> {
  inner: S,
  span_hook: Option<SpanHook>,
}

impl<S> Observed<S> {
  pub(crate) fn new(inner: S, span_hook: Option<SpanHook>) -> Self {
    Self { inner, span_hook }
  }
}

impl<S: tonic::server::NamedService> tonic::server::NamedService for Observed<S> {
  const NAME: &'static str = S::NAME;
}

impl<S> Service<http::Request<Body>> for Observed<S>
where
  S: Service<http::Request<Body>, Response = http::Response<Body>, Error = Infallible>,
  S::Future: Send + 'static,
{
  type Response = http::Response<Body>;
  type Error = Infallible;
  type Future = BoxFuture<Self::Response, Self::Error>;

  fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
    self.inner.poll_ready(cx)
  }

  fn call(&mut self, request: http::Request<Body>) -> Self::Future {
    let peer = crate::server::connection_key(&request).map(|(_, remote)| remote);
    let method = flight_method(request.uri().path());
    let headers = request.headers();
    let mut rpc = Rpc::start(method, request_id(headers), trace_id(headers), peer);
    if let Some(hook) = &self.span_hook {
      hook(&rpc.span, headers);
    }
    let id = rpc.request_id.clone();
    let response = REQUEST_ID
      .scope(id, self.inner.call(request))
      .instrument(rpc.span.clone());
    Box::pin(async move {
      let mut response = response.await?;
      if let Ok(id) = http::HeaderValue::from_str(&rpc.request_id) {
        response.headers_mut().insert(REQUEST_ID_HEADER, id);
      }
      // A call that fails before its first message answers with its status in the headers.
      if let Some(status) = Status::from_header_map(response.headers()) {
        rpc.finish(&status);
        return Ok(response);
      }
      Ok(response.map(|body| Body::new(ObservedBody { body, rpc })))
    })
  }
}

/// One call, finished when its status is known, or as cancelled when it is dropped before.
struct Rpc {
  method: &'static str,
  request_id: Arc<str>,
  trace_id: Option<Arc<str>>,
  span: Span,
  start: Instant,
  finished: bool,
}

impl Rpc {
  fn start(
    method: &'static str,
    request_id: Arc<str>,
    trace_id: Option<Arc<str>>,
    peer: Option<SocketAddr>,
  ) -> Self {
    let span = info_span!(
      "flight_rpc",
      method,
      request_id = %request_id,
      trace_id = trace_id.as_deref(),
      peer_addr = field::Empty,
      user = field::Empty
    );
    if let Some(peer) = peer {
      span.record("peer_addr", field::display(peer));
    }
    Self {
      method,
      request_id,
      trace_id,
      span,
      start: Instant::now(),
      finished: false,
    }
  }

  fn finish(&mut self, status: &Status) {
    if std::mem::replace(&mut self.finished, true) {
      return;
    }
    let elapsed = self.start.elapsed();
    let (code, duration_ms) = (code_name(status.code()), elapsed.as_millis());
    record_rpc(self.method, elapsed, code);
    let (method, request_id) = (self.method, &*self.request_id);
    let trace_id = self.trace_id.as_deref();
    let _span = self.span.enter();
    match status.code() {
      // These are the server's own words about a fault of its own.
      Code::Internal | Code::Unknown | Code::Unavailable | Code::DataLoss => {
        warn!(
          method,
          code,
          duration_ms,
          request_id,
          trace_id,
          error = status.message(),
          "rpc_failed"
        );
      }
      Code::Ok => debug!(
        method,
        code, duration_ms, request_id, trace_id, "rpc_completed"
      ),
      // A refusal's message may quote the caller's statement, so only the code is logged.
      _ => debug!(
        method,
        code, duration_ms, request_id, trace_id, "rpc_refused"
      ),
    }
  }
}

impl Drop for Rpc {
  fn drop(&mut self) {
    self.finish(&Status::cancelled("dropped before it completed"));
  }
}

/// A response body that finishes its [`Rpc`] with the status in its trailers.
struct ObservedBody {
  body: Body,
  rpc: Rpc,
}

impl HttpBody for ObservedBody {
  type Data = Bytes;
  type Error = Status;

  fn poll_frame(
    mut self: Pin<&mut Self>,
    cx: &mut Context<'_>,
  ) -> Poll<Option<Result<Frame<Bytes>, Status>>> {
    let this = &mut *self;
    let id = this.rpc.request_id.clone();
    let span = this.rpc.span.clone();
    let polled =
      span.in_scope(|| REQUEST_ID.sync_scope(id, || Pin::new(&mut this.body).poll_frame(cx)));
    match &polled {
      Poll::Ready(Some(Ok(frame))) => {
        if let Some(status) = frame.trailers_ref().and_then(Status::from_header_map) {
          this.rpc.finish(&status);
        }
      }
      Poll::Ready(Some(Err(status))) => this.rpc.finish(status),
      Poll::Ready(None) => this.rpc.finish(&Status::unknown("no status")),
      Poll::Pending => {}
    }
    polled
  }

  fn is_end_stream(&self) -> bool {
    self.body.is_end_stream()
  }

  fn size_hint(&self) -> SizeHint {
    self.body.size_hint()
  }
}

/// Name the caller the current RPC is served as on its log events.
pub(crate) fn record_user(username: &str) {
  Span::current().record("user", username);
}

/// A gRPC code's name, the `code` label on metrics and log events.
fn code_name(code: Code) -> &'static str {
  match code {
    Code::Ok => "Ok",
    Code::Cancelled => "Cancelled",
    Code::Unknown => "Unknown",
    Code::InvalidArgument => "InvalidArgument",
    Code::DeadlineExceeded => "DeadlineExceeded",
    Code::NotFound => "NotFound",
    Code::AlreadyExists => "AlreadyExists",
    Code::PermissionDenied => "PermissionDenied",
    Code::ResourceExhausted => "ResourceExhausted",
    Code::FailedPrecondition => "FailedPrecondition",
    Code::Aborted => "Aborted",
    Code::OutOfRange => "OutOfRange",
    Code::Unimplemented => "Unimplemented",
    Code::Internal => "Internal",
    Code::Unavailable => "Unavailable",
    Code::DataLoss => "DataLoss",
    Code::Unauthenticated => "Unauthenticated",
  }
}
