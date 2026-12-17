//! Error types for Sagitta.

use std::collections::HashMap;
use std::time::Duration;

use arrow_flight::error::FlightError;
use tonic::Status;
use tonic_types::{ErrorDetails, StatusExt};

/// Result type alias for Sagitta operations.
pub type Result<T> = std::result::Result<T, Error>;

/// Sagitta error types.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
  /// Dataset not found.
  #[error("dataset not found: {0}")]
  NotFound(String),

  /// What the call would create is already there.
  #[error("already exists: {0}")]
  AlreadyExists(String),

  /// Invalid request from client.
  #[error("invalid request: {0}")]
  InvalidRequest(String),

  /// Authentication failed.
  #[error("authentication failed: {0}")]
  Unauthenticated(String),

  /// Permission denied.
  #[error("permission denied: {0}")]
  PermissionDenied(String),

  /// Feature not implemented.
  #[error("not implemented: {0}")]
  Unimplemented(String),

  /// Transaction conflict or aborted operation.
  #[error("aborted: {0}")]
  Aborted(String),

  /// Internal server error.
  #[error("internal error: {0}")]
  Internal(String),

  /// Transient failure, client should retry.
  #[error("unavailable: {0}")]
  Unavailable(String),

  /// Operation timed out.
  #[error("deadline exceeded: {0}")]
  DeadlineExceeded(String),

  /// Client cancelled the operation.
  #[error("cancelled: {0}")]
  Cancelled(String),

  /// Rate limited or resource exhausted.
  #[error("resource exhausted: {0}")]
  ResourceExhausted(String),

  /// Arrow error.
  #[error("arrow error: {0}")]
  Arrow(#[from] Box<arrow_schema::ArrowError>),

  /// Arrow Flight error.
  #[error("flight error: {0}")]
  Flight(#[from] Box<FlightError>),

  /// An error with a reason a client can branch on; build it with [`Error::with_reason`].
  #[error("{error}")]
  WithReason {
    /// The error itself, which sets the gRPC code and message.
    error: Box<Error>,
    /// The reason sent with it.
    reason: Box<ErrorReason>,
  },
}

impl Error {
  /// This error, sent to the client with `reason` in its status details. A reason it already has is
  /// replaced.
  ///
  /// A [`StatementInterceptor`](crate::StatementInterceptor) returns one through
  /// [`SqlError::Store`](crate::SqlError::Store), which `?` and `into` build:
  ///
  /// ```
  /// use std::time::Duration;
  ///
  /// use sagitta::{Error, ErrorReason, SqlError};
  ///
  /// let busy = ErrorReason::new("SCAN_BUDGET_EXHAUSTED", "warehouse.example.com")
  ///   .with_retry_after(Duration::from_millis(200));
  /// let error: SqlError = Error::ResourceExhausted("too many scans".to_string())
  ///   .with_reason(busy)
  ///   .into();
  /// assert_eq!(error.to_string(), "resource exhausted: too many scans");
  /// ```
  #[must_use]
  pub fn with_reason(self, reason: ErrorReason) -> Self {
    let error = match self {
      Error::WithReason { error, .. } => error,
      error => Box::new(error),
    };
    Error::WithReason {
      error,
      reason: Box::new(reason),
    }
  }

  /// The error without its reason: what to match on to tell one kind from another.
  #[must_use]
  pub fn kind(&self) -> &Error {
    match self {
      Error::WithReason { error, .. } => error.kind(),
      error => error,
    }
  }

  /// The reason this error carries, if any.
  #[must_use]
  pub fn reason(&self) -> Option<&ErrorReason> {
    match self {
      Error::WithReason { reason, .. } => Some(reason),
      _ => None,
    }
  }
}

/// Why a call failed, in a form that stays the same when the message is reworded.
///
/// It reaches the client in the status details as a `google.rpc.ErrorInfo`, with a
/// `google.rpc.RetryInfo` when [`retry_after`](Self::retry_after) is set. Everything in it is sent,
/// even on an `INTERNAL` error whose message is withheld.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct ErrorReason {
  /// The cause, constant and unique within `domain`, such as `SCAN_BUDGET_EXHAUSTED`.
  pub reason: String,
  /// The service that defines `reason`, such as `warehouse.example.com`. sagitta's own is
  /// [`ERROR_DOMAIN`].
  pub domain: String,
  /// Details a client can read, by name.
  pub metadata: HashMap<String, String>,
  /// How long the client should wait before it tries again, if it should.
  pub retry_after: Option<Duration>,
}

impl ErrorReason {
  /// The reason `reason`, as `domain` defines it.
  pub fn new(reason: impl Into<String>, domain: impl Into<String>) -> Self {
    Self {
      reason: reason.into(),
      domain: domain.into(),
      metadata: HashMap::new(),
      retry_after: None,
    }
  }

  /// Add the detail `name` with `value`.
  #[must_use]
  pub fn with_metadata(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
    self.metadata.insert(name.into(), value.into());
    self
  }

  /// Ask the client to wait `delay` before it tries again.
  #[must_use]
  pub fn with_retry_after(mut self, delay: Duration) -> Self {
    self.retry_after = Some(delay);
    self
  }

  /// `status` with this reason as its details.
  pub(crate) fn attach(self, status: &Status) -> Status {
    let mut details = ErrorDetails::new();
    details.set_error_info(self.reason, self.domain, self.metadata);
    if self.retry_after.is_some() {
      details.set_retry_info(self.retry_after);
    }
    Status::with_error_details(status.code(), status.message(), details)
  }
}

/// The [`ErrorReason::domain`] of the reasons sagitta itself sends.
pub const ERROR_DOMAIN: &str = "sagitta";

impl From<arrow_schema::ArrowError> for Error {
  fn from(err: arrow_schema::ArrowError) -> Self {
    Error::Arrow(Box::new(err))
  }
}

impl From<FlightError> for Error {
  fn from(err: FlightError) -> Self {
    Error::Flight(Box::new(err))
  }
}

/// A limit of sagitta's own that a call went over, with the reason that names the limit.
pub(crate) fn limit_error(reason: &str, message: impl Into<String>) -> Error {
  Error::ResourceExhausted(message.into()).with_reason(ErrorReason::new(reason, ERROR_DOMAIN))
}

/// An `INTERNAL` status for a client: a generic message naming the request's id.
/// The detail, which may quote a statement or stored values, goes only to the
/// server log under the same id.
pub(crate) fn internal_status(detail: impl std::fmt::Display) -> Status {
  let request_id = crate::observed::current_request_id();
  tracing::error!(request_id = %request_id, error = %detail, "internal_error");
  Status::internal(format!("internal error (request id {request_id})"))
}

impl From<Error> for Status {
  fn from(err: Error) -> Self {
    match err {
      Error::NotFound(msg) => Status::not_found(msg),
      Error::AlreadyExists(msg) => Status::already_exists(msg),
      Error::InvalidRequest(msg) => Status::invalid_argument(msg),
      Error::Unauthenticated(msg) => Status::unauthenticated(msg),
      Error::PermissionDenied(msg) => Status::permission_denied(msg),
      Error::Unimplemented(msg) => Status::unimplemented(msg),
      Error::Aborted(msg) => Status::aborted(msg),
      Error::Internal(msg) => internal_status(msg),
      Error::Unavailable(msg) => Status::unavailable(msg),
      Error::DeadlineExceeded(msg) => Status::deadline_exceeded(msg),
      Error::Cancelled(msg) => Status::cancelled(msg),
      Error::ResourceExhausted(msg) => Status::resource_exhausted(msg),
      Error::Arrow(e) => internal_status(e),
      Error::Flight(e) => internal_status(e),
      Error::WithReason { error, reason } => reason.attach(&Status::from(*error)),
    }
  }
}

#[cfg(test)]
mod tests {
  use super::*;
  use tonic::Code;

  #[test]
  fn test_a_reason_reaches_the_status_and_leaves_its_code_and_message() {
    let reason = ErrorReason::new("SCAN_BUDGET_EXHAUSTED", "warehouse")
      .with_metadata("limit", "4")
      .with_retry_after(Duration::from_millis(200));
    let error = Error::ResourceExhausted("too many scans".to_string()).with_reason(reason.clone());
    assert_eq!(error.to_string(), "resource exhausted: too many scans");
    assert!(matches!(error.kind(), Error::ResourceExhausted(_)));
    assert_eq!(error.reason(), Some(&reason));

    let status = Status::from(error);
    assert_eq!(status.code(), Code::ResourceExhausted);
    assert_eq!(status.message(), "too many scans");
    let info = status.get_details_error_info().unwrap();
    assert_eq!(info.reason, "SCAN_BUDGET_EXHAUSTED");
    assert_eq!(info.domain, "warehouse");
    assert_eq!(info.metadata["limit"], "4");
    let retry = status.get_details_retry_info().unwrap();
    assert_eq!(retry.retry_delay, Some(Duration::from_millis(200)));
  }

  #[test]
  fn test_a_second_reason_replaces_the_first() {
    let error = Error::NotFound("t".to_string())
      .with_reason(ErrorReason::new("FIRST", "warehouse"))
      .with_reason(ErrorReason::new("SECOND", "warehouse"));
    assert!(matches!(error.kind(), Error::NotFound(_)));
    let status = Status::from(error);
    let info = status.get_details_error_info().unwrap();
    assert_eq!(info.reason, "SECOND");
    assert!(status.get_details_retry_info().is_none());
  }

  #[test]
  fn test_an_error_with_no_reason_sends_no_details() {
    let error = Error::NotFound("t".to_string());
    assert!(error.reason().is_none());
    assert!(Status::from(error).details().is_empty());
  }

  #[test]
  fn test_a_reason_on_an_internal_error_keeps_the_message_withheld() {
    let error =
      Error::Internal("disk 7".to_string()).with_reason(ErrorReason::new("FLUSH", "warehouse"));
    let status = Status::from(error);
    assert_eq!(status.code(), Code::Internal);
    assert!(!status.message().contains("disk 7"), "{status}");
    assert_eq!(status.get_details_error_info().unwrap().reason, "FLUSH");
  }

  #[test]
  fn test_not_found_maps_to_grpc_not_found() {
    let err = Error::NotFound("table".to_string());
    let status: Status = err.into();
    assert_eq!(status.code(), Code::NotFound);
  }

  #[test]
  fn test_already_exists_maps_to_grpc_already_exists() {
    let err = Error::AlreadyExists("schema s".to_string());
    let status: Status = err.into();
    assert_eq!(status.code(), Code::AlreadyExists);
  }

  #[test]
  fn test_invalid_request_maps_to_grpc_invalid_argument() {
    let err = Error::InvalidRequest("bad SQL".to_string());
    let status: Status = err.into();
    assert_eq!(status.code(), Code::InvalidArgument);
  }

  #[test]
  fn test_unauthenticated_maps_to_grpc_unauthenticated() {
    let err = Error::Unauthenticated("invalid credentials".to_string());
    let status: Status = err.into();
    assert_eq!(status.code(), Code::Unauthenticated);
  }

  #[test]
  fn test_permission_denied_maps_to_grpc_permission_denied() {
    let err = Error::PermissionDenied("read-only user".to_string());
    let status: Status = err.into();
    assert_eq!(status.code(), Code::PermissionDenied);
  }

  #[test]
  fn test_unimplemented_maps_to_grpc_unimplemented() {
    let err = Error::Unimplemented("feature X".to_string());
    let status: Status = err.into();
    assert_eq!(status.code(), Code::Unimplemented);
  }

  #[test]
  fn test_aborted_maps_to_grpc_aborted() {
    let err = Error::Aborted("transaction conflict".to_string());
    let status: Status = err.into();
    assert_eq!(status.code(), Code::Aborted);
  }

  #[test]
  fn test_internal_maps_to_grpc_internal() {
    let err = Error::Internal("server error".to_string());
    let status: Status = err.into();
    assert_eq!(status.code(), Code::Internal);
  }

  #[test]
  fn test_unavailable_maps_to_grpc_unavailable() {
    let err = Error::Unavailable("service restarting".to_string());
    let status: Status = err.into();
    assert_eq!(status.code(), Code::Unavailable);
  }

  #[test]
  fn test_deadline_exceeded_maps_to_grpc_deadline_exceeded() {
    let err = Error::DeadlineExceeded("query timeout".to_string());
    let status: Status = err.into();
    assert_eq!(status.code(), Code::DeadlineExceeded);
  }

  #[test]
  fn test_cancelled_maps_to_grpc_cancelled() {
    let err = Error::Cancelled("client cancelled".to_string());
    let status: Status = err.into();
    assert_eq!(status.code(), Code::Cancelled);
  }

  #[test]
  fn test_resource_exhausted_maps_to_grpc_resource_exhausted() {
    let err = Error::ResourceExhausted("rate limited".to_string());
    let status: Status = err.into();
    assert_eq!(status.code(), Code::ResourceExhausted);
  }
}
