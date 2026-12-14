//! Per-RPC Flight metrics, emitted through the [`metrics`] facade.
//!
//! sagitta ships no recorder; these calls are no-ops until an embedder installs
//! a global `metrics` recorder (for example a Prometheus exporter), which then
//! collects them. See the "sagitta emits per-RPC metrics via the metrics
//! facade" decision.

use std::future::Future;
use std::time::Instant;

use metrics::{counter, histogram};

/// Record the outcome of a Flight RPC: a request count, a duration observation,
/// and, when `ok` is false, an error count — all labeled by `method`.
pub(crate) fn record_rpc(method: &'static str, start: Instant, ok: bool) {
  counter!("sagitta_flight_rpc_requests_total", "method" => method).increment(1);
  histogram!("sagitta_flight_rpc_duration_seconds", "method" => method)
    .record(start.elapsed().as_secs_f64());
  if !ok {
    counter!("sagitta_flight_rpc_errors_total", "method" => method).increment(1);
  }
}

/// Count a Handshake by how it ended, labeled by `outcome`.
pub(crate) fn record_handshake(outcome: &'static str) {
  counter!("sagitta_flight_rpc_handshakes_total", "outcome" => outcome).increment(1);
}

/// Count a call refused at once because its connection was at its request limit.
pub(crate) fn record_shed() {
  counter!("sagitta_rpc_shed_total").increment(1);
}

/// Time `fut` and record its outcome as a Flight RPC under `method`.
///
/// Lets a handler be instrumented where it is testable, rather than at the
/// stream-typed gRPC trait boundary.
pub(crate) async fn measure<T, E, F>(method: &'static str, fut: F) -> Result<T, E>
where
  F: Future<Output = Result<T, E>>,
{
  let start = Instant::now();
  let result = fut.await;
  record_rpc(method, start, result.is_ok());
  result
}

#[cfg(test)]
mod tests {
  use super::*;

  use metrics_util::debugging::DebuggingRecorder;

  #[test]
  fn record_rpc_emits_request_duration_and_error_metrics() {
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    metrics::with_local_recorder(&recorder, || {
      record_rpc("do_get", Instant::now(), true); // success
      record_rpc("do_put", Instant::now(), false); // failure
    });

    let names: Vec<String> = snapshotter
      .snapshot()
      .into_vec()
      .into_iter()
      .map(|(key, _unit, _desc, _value)| key.key().name().to_string())
      .collect();

    // Every RPC records a request count and a duration; only the failure also
    // records an error.
    assert_eq!(
      names
        .iter()
        .filter(|n| n.as_str() == "sagitta_flight_rpc_requests_total")
        .count(),
      2
    );
    assert_eq!(
      names
        .iter()
        .filter(|n| n.as_str() == "sagitta_flight_rpc_duration_seconds")
        .count(),
      2
    );
    assert_eq!(
      names
        .iter()
        .filter(|n| n.as_str() == "sagitta_flight_rpc_errors_total")
        .count(),
      1
    );
  }
}
