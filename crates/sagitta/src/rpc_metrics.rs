//! Per-RPC Flight metrics, emitted through the [`metrics`] facade.
//!
//! sagitta ships no recorder; these calls are no-ops until an embedder installs
//! a global `metrics` recorder (for example a Prometheus exporter), which then
//! collects them. See the "sagitta emits per-RPC metrics via the metrics
//! facade" decision.

use std::time::Duration;

use metrics::{Unit, counter, describe_counter, describe_gauge, describe_histogram, histogram};

/// Counter of Flight RPCs, by `method`.
pub const FLIGHT_RPC_REQUESTS_TOTAL: &str = "sagitta_flight_rpc_requests_total";

/// Histogram of how long each Flight RPC took, its whole response stream included, by `method`
/// and gRPC `code`.
pub const FLIGHT_RPC_DURATION_SECONDS: &str = "sagitta_flight_rpc_duration_seconds";

/// Counter of Flight RPCs that did not end in `Ok`, by `method` and gRPC `code`.
pub const FLIGHT_RPC_ERRORS_TOTAL: &str = "sagitta_flight_rpc_errors_total";

/// Counter of handshakes, by `outcome`.
pub const FLIGHT_RPC_HANDSHAKES_TOTAL: &str = "sagitta_flight_rpc_handshakes_total";

/// Counter of calls refused at once because their connection was at its request limit, by
/// `method`.
pub const FLIGHT_RPC_SHED_TOTAL: &str = "sagitta_flight_rpc_shed_total";

/// Give the installed `metrics` recorder each Flight metric's description and unit. Call it once,
/// after installing the recorder.
pub fn describe_metrics() {
  describe_counter!(
    FLIGHT_RPC_REQUESTS_TOTAL,
    Unit::Count,
    "Flight RPCs, by method"
  );
  describe_histogram!(
    FLIGHT_RPC_DURATION_SECONDS,
    Unit::Seconds,
    "Flight RPC duration to the end of the response stream, by method and gRPC code"
  );
  describe_counter!(
    FLIGHT_RPC_ERRORS_TOTAL,
    Unit::Count,
    "Flight RPCs that failed or were cancelled, by method and gRPC code"
  );
  describe_counter!(
    FLIGHT_RPC_HANDSHAKES_TOTAL,
    Unit::Count,
    "Flight handshakes, by outcome"
  );
  describe_counter!(
    FLIGHT_RPC_SHED_TOTAL,
    Unit::Count,
    "Flight RPCs refused at the per-connection request limit, by method"
  );
  for (name, description) in [
    (
      "sagitta_interception_cache_hits_total",
      "Intercepted queries whose DoGet streamed the held result",
    ),
    (
      "sagitta_interception_cache_misses_total",
      "Intercepted queries whose DoGet ran the interceptor again",
    ),
    (
      "sagitta_interception_cache_evictions_total",
      "Held interceptor results released early to make room",
    ),
    (
      "sagitta_interception_cache_expirations_total",
      "Held interceptor results released because no DoGet came in time",
    ),
    (
      "sagitta_interception_cache_oversize_total",
      "Interceptor results not held because they did not fit",
    ),
  ] {
    describe_counter!(name, Unit::Count, description);
  }
  describe_gauge!(
    "sagitta_interception_cache_bytes",
    Unit::Bytes,
    "Arrow memory held for intercepted queries"
  );
  describe_gauge!(
    "sagitta_interception_cache_entries",
    Unit::Count,
    "Results held for intercepted queries"
  );
}

/// Record a finished Flight RPC: a request count, a duration observation and, unless `code` is
/// `Ok`, an error count.
pub(crate) fn record_rpc(method: &'static str, elapsed: Duration, code: &'static str) {
  counter!(FLIGHT_RPC_REQUESTS_TOTAL, "method" => method).increment(1);
  histogram!(FLIGHT_RPC_DURATION_SECONDS, "method" => method, "code" => code)
    .record(elapsed.as_secs_f64());
  if code != "Ok" {
    counter!(FLIGHT_RPC_ERRORS_TOTAL, "method" => method, "code" => code).increment(1);
  }
}

/// Count a Handshake by how it ended, labeled by `outcome`.
pub(crate) fn record_handshake(outcome: &'static str) {
  counter!(FLIGHT_RPC_HANDSHAKES_TOTAL, "outcome" => outcome).increment(1);
}

/// Count a call refused at once because its connection was at its request limit, labeled by
/// `method`.
pub(crate) fn record_shed(method: &'static str) {
  counter!(FLIGHT_RPC_SHED_TOTAL, "method" => method).increment(1);
}

/// The `method` label for a Flight gRPC request path, such as `do_get` for
/// `/arrow.flight.protocol.FlightService/DoGet`; `unknown` for any other path, so the label set
/// stays fixed.
pub(crate) fn flight_method(path: &str) -> &'static str {
  match path.rsplit('/').next().unwrap_or_default() {
    "Handshake" => "handshake",
    "ListFlights" => "list_flights",
    "GetFlightInfo" => "get_flight_info",
    "PollFlightInfo" => "poll_flight_info",
    "GetSchema" => "get_schema",
    "DoGet" => "do_get",
    "DoPut" => "do_put",
    "DoExchange" => "do_exchange",
    "DoAction" => "do_action",
    "ListActions" => "list_actions",
    _ => "unknown",
  }
}

#[cfg(test)]
mod tests {
  use super::*;

  #[test]
  fn flight_method_names_a_fixed_label_set() {
    assert_eq!(
      flight_method("/arrow.flight.protocol.FlightService/DoGet"),
      "do_get"
    );
    assert_eq!(
      flight_method("/arrow.flight.protocol.FlightService/Handshake"),
      "handshake"
    );
    assert_eq!(
      flight_method("/arrow.flight.protocol.FlightService/Whatever"),
      "unknown"
    );
    assert_eq!(flight_method(""), "unknown");
  }

  use metrics_util::debugging::DebuggingRecorder;

  #[test]
  fn record_rpc_emits_request_duration_and_error_metrics() {
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    metrics::with_local_recorder(&recorder, || {
      record_rpc("do_get", Duration::ZERO, "Ok");
      record_rpc("do_put", Duration::ZERO, "Internal");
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

  #[test]
  fn describe_metrics_covers_every_metric() {
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    metrics::with_local_recorder(&recorder, || {
      describe_metrics();
      record_rpc("do_get", Duration::ZERO, "Internal");
      record_handshake("authenticated");
      record_shed("do_get");
    });
    let metrics = snapshotter.snapshot().into_vec();
    assert_eq!(metrics.len(), 5);
    for (key, unit, description, _) in metrics {
      let name = key.key().name();
      assert!(unit.is_some() && description.is_some(), "{name}");
    }
  }
}
