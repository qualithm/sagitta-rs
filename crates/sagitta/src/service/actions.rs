//! `DoAction`: the built-in and custom actions, and sessions.

use std::collections::HashMap;
use std::sync::Arc;

use arrow_flight::{
  Action, ActionType, CancelFlightInfoRequest, CancelFlightInfoResult, CancelStatus, Empty,
  RenewFlightEndpointRequest,
  sql::{
    ActionClosePreparedStatementRequest, ActionCreatePreparedStatementRequest, Any, ProstMessageExt,
  },
};
use prost::Message;
use tonic::{Request, Response, Status};
use tracing::{debug, info, trace, warn};

use crate::User;
use crate::interceptor::InterceptContext;
use crate::service::auth::require_write;
use crate::service::{BoxedFlightStream, SagittaService};
use crate::session::{
  CLOSED, CloseSessionResult, GetSessionOptionsResult, INVALID_NAME, INVALID_VALUE, OptionValue,
  SessionOptionError, SessionOptionValue, SessionRef, SessionUpdate, SetSessionOptionsRequest,
  SetSessionOptionsResult, cleared_cookie,
};
use crate::sql::{SqlError, create_prepared_statement_result};

/// The action types sagitta answers itself, served or not, so none can be registered: the handler
/// would never run, and `ListActions` would list the name twice.
const BUILT_IN_ACTIONS: [&str; 14] = [
  "healthcheck",
  "echo",
  "error",
  "CreatePreparedStatement",
  "ClosePreparedStatement",
  "BeginTransaction",
  "EndTransaction",
  "BeginSavepoint",
  "EndSavepoint",
  "CancelFlightInfo",
  "RenewFlightEndpoint",
  "SetSessionOptions",
  "GetSessionOptions",
  "CloseSession",
];

/// Add `action` to `actions`.
///
/// # Panics
///
/// Panics when its type is a built-in action's or is in `actions` already.
pub(crate) fn add_action(actions: &mut Vec<Arc<dyn CustomAction>>, action: Arc<dyn CustomAction>) {
  let name = action.action_type();
  assert!(
    !BUILT_IN_ACTIONS.contains(&name),
    "custom action {name} has the name of a built-in action"
  );
  assert!(
    actions.iter().all(|a| a.action_type() != name),
    "custom action {name} is registered twice"
  );
  actions.push(action);
}

/// Custom action handler for extending the server with application-specific
/// DoAction RPCs.
///
/// # Lifecycle
///
/// 1. **Registration** — wrap the implementation in `Arc` and pass it to
///    [`SagittaServiceBuilder::action`](crate::SagittaServiceBuilder::action) or
///    [`SagittaService::register_action`].
///    Multiple actions can be chained:
///    ```no_run
///    # use std::sync::Arc;
///    # use sagitta::{CustomAction, MemoryStore, SagittaService};
///    struct Reindex;
///
///    impl CustomAction for Reindex {
///      fn action_type(&self) -> &str {
///        "reindex"
///      }
///
///      fn description(&self) -> &str {
///        "Rebuild the index."
///      }
///    }
///
///    # async fn build() {
///    let service = SagittaService::builder(Arc::new(MemoryStore::new()))
///      .action(Arc::new(Reindex))
///      .build()
///      .await;
///    # }
///    ```
/// 2. **Discovery** — the server exposes every registered action to
///    authenticated callers through the `ListActions` RPC. [`action_type`](CustomAction::action_type) becomes the
///    `ActionType.type` field and [`description`](CustomAction::description)
///    becomes its description.
/// 3. **Execution** — when a `DoAction` request arrives whose type string does
///    not match a built-in action, the server authenticates the caller, finds
///    the first registered handler with that type and awaits its
///    [`execute_with_context`](CustomAction::execute_with_context).
///
/// # Caller context and the write check
///
/// [`execute_with_context`](CustomAction::execute_with_context) receives an
/// [`InterceptContext`] naming the authenticated principal and whether it is
/// read-only, so a handler can make its own per-caller checks. An action that
/// changes state returns `true` from
/// [`requires_write`](CustomAction::requires_write); the server then refuses
/// read-only callers with `PERMISSION_DENIED` before the handler runs. Actions
/// default to `false`, so a read-only caller can run them.
///
/// The handler runs on the async runtime: offload blocking work with
/// `tokio::task::spawn_blocking`.
///
/// # Action type naming
///
/// Action types share a flat namespace with the built-in actions
/// (`healthcheck`, `echo`, `error`, `CreatePreparedStatement`,
/// `ClosePreparedStatement`, `BeginTransaction`, `EndTransaction`,
/// `BeginSavepoint`, `EndSavepoint`, `CancelFlightInfo`,
/// `RenewFlightEndpoint`, `SetSessionOptions`, `GetSessionOptions`,
/// `CloseSession`). Use a
/// distinctive, lowercase, snake_case name (e.g. `"reindex_table"`):
/// registering a built-in name or one already registered panics.
///
/// # Errors
///
/// [`execute_with_context`](CustomAction::execute_with_context) returns
/// `Result<Vec<Bytes>, Status>`. Return a [`tonic::Status`] with an
/// appropriate gRPC code on failure — the server forwards it directly to the
/// client. Use lowercase error messages with no trailing punctuation.
#[tonic::async_trait]
pub trait CustomAction: Send + Sync {
  /// Unique identifier for this action.
  ///
  /// Returned as the `ActionType.type` field in `ListActions` and matched
  /// against the incoming `DoAction` request type.
  fn action_type(&self) -> &str;

  /// Human-readable description returned in `ListActions` responses.
  fn description(&self) -> &str;

  /// Whether the action changes state, so read-only callers are refused it.
  ///
  /// Defaults to `false`.
  fn requires_write(&self) -> bool {
    false
  }

  /// Execute the action without the caller.
  ///
  /// The default [`execute_with_context`](CustomAction::execute_with_context)
  /// calls this method. The default implementation returns `UNIMPLEMENTED`.
  ///
  /// # Errors
  ///
  /// Returns [`tonic::Status`] on failure. The status code and message are
  /// forwarded to the client unchanged.
  #[deprecated(
    since = "0.6.0",
    note = "implement `execute_with_context`, which receives the caller and runs async"
  )]
  fn execute(&self, body: bytes::Bytes) -> Result<Vec<bytes::Bytes>, Status> {
    let _ = body;
    Err(Status::unimplemented(format!(
      "action {} has no handler",
      self.action_type()
    )))
  }

  /// Execute the action for the caller in `ctx`.
  ///
  /// `ctx` names the authenticated principal and whether it is read-only.
  /// `body` contains the raw bytes sent by the client in the `Action.body`
  /// field. Returns one or more result chunks that are streamed back as
  /// individual `FlightResult` messages. The default implementation ignores
  /// `ctx` and calls [`execute`](CustomAction::execute).
  ///
  /// # Errors
  ///
  /// Returns [`tonic::Status`] on failure. The status code and message are
  /// forwarded to the client unchanged.
  async fn execute_with_context(
    &self,
    ctx: &InterceptContext,
    body: bytes::Bytes,
  ) -> Result<Vec<bytes::Bytes>, Status> {
    let _ = ctx;
    #[allow(deprecated)]
    self.execute(body)
  }
}

impl SagittaService {
  /// What names the Flight session of `request`.
  pub(super) fn session_ref<T>(request: &Request<T>) -> SessionRef {
    SessionRef::new(request.metadata(), Self::extract_bearer_token(request))
  }

  /// [`Self::intercept_context`] for a call that may plan a statement, with the default schema
  /// `user` set for `session`.
  ///
  /// # Errors
  ///
  /// Returns `NOT_FOUND` when the request's cookie names a session `user` does not have, rather
  /// than read the tables of another schema.
  #[allow(clippy::result_large_err)]
  pub(super) fn statement_context(
    &self,
    user: &User,
    session: &SessionRef,
  ) -> Result<InterceptContext, Status> {
    let mut ctx = Self::intercept_context(user);
    ctx.default_schema = self.sessions.options(session, &ctx.principal)?.schema;
    Ok(ctx)
  }

  /// Set the options of the caller's session, each on its own: one that cannot be set is reported
  /// in the result and leaves the rest to apply.
  async fn set_session_options(
    &self,
    action: &Action,
    session: &SessionRef,
    ctx: &InterceptContext,
  ) -> Result<Response<BoxedFlightStream<arrow_flight::Result>>, Status> {
    let request = SetSessionOptionsRequest::decode(action.body.as_ref())
      .map_err(|_| Status::invalid_argument("SetSessionOptions body does not decode"))?;

    let mut update = SessionUpdate::default();
    let mut errors = HashMap::new();
    for (name, value) in request.session_options {
      let (option, known) = match (name.as_str(), &value.option_value) {
        ("catalog", Some(OptionValue::String(catalog))) => (
          &mut update.catalog,
          catalog == self.sql_engine.catalog_name(),
        ),
        ("schema", Some(OptionValue::String(schema))) => {
          let known = self.sql_engine.has_schema(ctx, schema).await?;
          (&mut update.schema, known)
        }
        ("catalog", value) => (&mut update.catalog, value.is_none()),
        ("schema", value) => (&mut update.schema, value.is_none()),
        _ => {
          let value = INVALID_NAME;
          errors.insert(name, SessionOptionError { value });
          continue;
        }
      };
      if !known {
        let value = INVALID_VALUE;
        errors.insert(name, SessionOptionError { value });
        continue;
      }
      *option = Some(match value.option_value {
        Some(OptionValue::String(value)) => Some(value),
        _ => None,
      });
    }
    debug!(refused = errors.len(), "session_options_set");

    let mut response = action_result(&SetSessionOptionsResult { errors });
    if update != SessionUpdate::default()
      && let Some(cookie) = self.sessions.update(session, &ctx.principal, update)
    {
      response.metadata_mut().insert(
        "set-cookie",
        cookie
          .parse()
          .map_err(|_| crate::error::internal_status("failed to create session cookie"))?,
      );
    }
    Ok(response)
  }

  /// The options the caller has set for its session: none once it is closed, or before it has one.
  fn session_options(
    &self,
    session: &SessionRef,
    ctx: &InterceptContext,
  ) -> GetSessionOptionsResult {
    let options = self
      .sessions
      .options(session, &ctx.principal)
      .unwrap_or_default();
    let set = [("catalog", options.catalog), ("schema", options.schema)];
    let session_options = set.into_iter().filter_map(|(name, value)| {
      let option_value = Some(OptionValue::String(value?));
      Some((name.to_string(), SessionOptionValue { option_value }))
    });
    GetSessionOptionsResult {
      session_options: session_options.collect(),
    }
  }

  /// Answer `DoAction`.
  pub(super) async fn do_action_impl(
    &self,
    request: Request<Action>,
  ) -> Result<Response<BoxedFlightStream<arrow_flight::Result>>, Status> {
    let session = Self::session_ref(&request);
    let ctx = match request.get_ref().r#type.as_str() {
      // healthcheck is intentionally unauthenticated for liveness/readiness probes
      "healthcheck" => InterceptContext::default(),
      "CreatePreparedStatement" => {
        self.statement_context(&self.authenticate_request(&request)?, &session)?
      }
      _ => Self::intercept_context(&self.authenticate_request(&request)?),
    };
    let action = request.into_inner();

    debug!(action_type = %action.r#type, body_len = action.body.len(), "do_action");

    match action.r#type.as_str() {
      "healthcheck" => {
        trace!("healthcheck");
        let result = arrow_flight::Result {
          body: bytes::Bytes::from(r#"{"status": "ok"}"#),
        };
        let stream = futures::stream::once(async { Ok(result) });
        Ok(Response::new(Box::pin(stream)))
      }
      "echo" if self.demo_rpcs => {
        info!(body_len = action.body.len(), "echo action");
        let result = arrow_flight::Result { body: action.body };
        let stream = futures::stream::once(async { Ok(result) });
        Ok(Response::new(Box::pin(stream)))
      }
      "error" if self.demo_rpcs => {
        info!("error action (intentional)");
        Err(Status::internal("intentional error for testing"))
      }
      "CreatePreparedStatement" => {
        debug!("CreatePreparedStatement action");

        let request: ActionCreatePreparedStatementRequest = unpack_action(&action)?;

        // Create the prepared statement
        let mut result = self
          .sql_engine
          .create_prepared_statement_with_context(&request, &ctx)
          .await?;
        result.dataset_schema = result.dataset_schema.map(|s| self.wire_schema(&s));

        // Encode the response
        let response = create_prepared_statement_result(&result)?;
        let response_any = Any::pack(&response)
          .map_err(|e| crate::error::internal_status(format!("failed to encode response: {e}")))?;

        info!(
            handle = %String::from_utf8_lossy(&result.handle),
            "prepared statement created"
        );

        let result = arrow_flight::Result {
          body: response_any.encode_to_vec().into(),
        };
        let stream = futures::stream::once(async { Ok(result) });
        Ok(Response::new(Box::pin(stream)))
      }
      "ClosePreparedStatement" => {
        debug!("ClosePreparedStatement action");

        let request: ActionClosePreparedStatementRequest = unpack_action(&action)?;

        // Close the prepared statement
        self
          .sql_engine
          .close_prepared_statement_with_context(&request, &ctx)?;

        info!(
            handle = %String::from_utf8_lossy(&request.prepared_statement_handle),
            "prepared statement closed"
        );

        // Return empty result per Flight SQL spec
        let stream = futures::stream::empty();
        Ok(Response::new(Box::pin(stream)))
      }
      "BeginTransaction" | "EndTransaction" | "BeginSavepoint" | "EndSavepoint" => {
        // Every statement commits on its own, so a transaction could not undo it.
        debug!(action_type = %action.r#type, "transaction_action_refused");
        Err(SqlError::TransactionsUnsupported.into())
      }
      "CancelFlightInfo" => {
        debug!("CancelFlightInfo action");

        // Decode the request
        let request = CancelFlightInfoRequest::decode(action.body.as_ref()).map_err(|e| {
          Status::invalid_argument(format!("failed to decode CancelFlightInfoRequest: {e}"))
        })?;

        // Log the cancellation request
        if let Some(ref flight_info) = request.info {
          let descriptor_str = flight_info
            .flight_descriptor
            .as_ref()
            .map(|d| format!("{:?}", d))
            .unwrap_or_else(|| "none".to_string());
          debug!(descriptor = %descriptor_str, "cancellation requested");
        }

        // For now, we don't have long-running queries to cancel,
        // so return NOT_CANCELLABLE for any request.
        // In a real implementation, we'd track running queries and cancel them.
        let result = CancelFlightInfoResult::new(CancelStatus::NotCancellable);

        info!("cancel request: operation not cancellable");

        let flight_result = arrow_flight::Result {
          body: result.encode_to_vec().into(),
        };
        let stream = futures::stream::once(async { Ok(flight_result) });
        Ok(Response::new(Box::pin(stream)))
      }
      "RenewFlightEndpoint" => {
        // A path ticket never expires and a statement's is not extended, so the endpoint stays as
        // it is.
        let request = RenewFlightEndpointRequest::decode(action.body.as_ref())
          .map_err(|_| Status::invalid_argument("RenewFlightEndpoint body does not decode"))?;
        let endpoint = request
          .endpoint
          .ok_or_else(|| Status::invalid_argument("RenewFlightEndpoint body has no endpoint"))?;
        Ok(action_result(&endpoint))
      }
      "SetSessionOptions" => self.set_session_options(&action, &session, &ctx).await,
      "GetSessionOptions" => Ok(action_result(&self.session_options(&session, &ctx))),
      "CloseSession" => {
        self.sessions.close(&session, &ctx.principal)?;
        let mut response = action_result(&CloseSessionResult { status: CLOSED });
        response
          .metadata_mut()
          .insert("set-cookie", cleared_cookie());
        Ok(response)
      }
      other => {
        // Check custom actions
        for action_handler in &self.custom_actions {
          if action_handler.action_type() == other {
            debug!(action_type = %other, "executing custom action");
            if action_handler.requires_write() {
              require_write(&ctx)?;
            }
            let results = action_handler
              .execute_with_context(&ctx, action.body)
              .await?;
            let flight_results: Vec<arrow_flight::Result> = results
              .into_iter()
              .map(|body| arrow_flight::Result { body })
              .collect();
            let stream = futures::stream::iter(flight_results.into_iter().map(Ok));
            return Ok(Response::new(Box::pin(stream)));
          }
        }

        warn!(action_type = %other, "unknown action type");
        Err(Status::unimplemented(format!(
          "unknown action type: {other}"
        )))
      }
    }
  }

  /// Answer `ListActions`.
  pub(super) async fn list_actions_impl(
    &self,
    request: Request<Empty>,
  ) -> Result<Response<BoxedFlightStream<ActionType>>, Status> {
    self.authenticate_request(&request)?;
    debug!("list_actions");

    let mut actions = vec![
      ActionType {
        r#type: "healthcheck".to_string(),
        description: "Check server health. Returns {\"status\": \"ok\"}.".to_string(),
      },
      ActionType {
        r#type: "CreatePreparedStatement".to_string(),
        description: "Create a prepared statement. Body: ActionCreatePreparedStatementRequest."
          .to_string(),
      },
      ActionType {
        r#type: "ClosePreparedStatement".to_string(),
        description: "Close a prepared statement. Body: ActionClosePreparedStatementRequest."
          .to_string(),
      },
      ActionType {
        r#type: "CancelFlightInfo".to_string(),
        description: "Cancel a running query. Body: CancelFlightInfoRequest.".to_string(),
      },
      ActionType {
        r#type: "RenewFlightEndpoint".to_string(),
        description: "Return the endpoint as it is. Body: RenewFlightEndpointRequest.".to_string(),
      },
      ActionType {
        r#type: "SetSessionOptions".to_string(),
        description: "Set the session's catalog or schema. Body: SetSessionOptionsRequest."
          .to_string(),
      },
      ActionType {
        r#type: "GetSessionOptions".to_string(),
        description: "Get the options set for the session. Body: GetSessionOptionsRequest."
          .to_string(),
      },
      ActionType {
        r#type: "CloseSession".to_string(),
        description: "Forget the session. Body: CloseSessionRequest.".to_string(),
      },
    ];
    if self.demo_rpcs {
      actions.push(ActionType {
        r#type: "echo".to_string(),
        description: "Echo back the request body.".to_string(),
      });
      actions.push(ActionType {
        r#type: "error".to_string(),
        description: "Return an INTERNAL error for testing.".to_string(),
      });
    }

    // Add custom actions
    for action in &self.custom_actions {
      actions.push(ActionType {
        r#type: action.action_type().to_string(),
        description: action.description().to_string(),
      });
    }

    info!(count = actions.len(), "returning available actions");

    let stream = futures::stream::iter(actions.into_iter().map(Ok));
    Ok(Response::new(Box::pin(stream)))
  }
}

/// The Flight SQL message `action` carries in its `Any` body.
///
/// # Errors
///
/// Returns `INVALID_ARGUMENT` naming the action when its body is not an `Any`, or holds another
/// message.
#[allow(clippy::result_large_err)]
fn unpack_action<M: ProstMessageExt>(action: &Action) -> Result<M, Status> {
  let message = Any::decode(action.body.as_ref())
    .map_err(|e| arrow_schema::ArrowError::from_external_error(Box::new(e)))
    .and_then(|any| any.unpack());
  let name = &action.r#type;
  match message {
    Ok(Some(message)) => Ok(message),
    Ok(None) => Err(Status::invalid_argument(format!(
      "{name} body holds another message"
    ))),
    Err(_) => Err(Status::invalid_argument(format!(
      "{name} body does not decode"
    ))),
  }
}

/// A DoAction response of the one result `message`.
fn action_result(message: &impl Message) -> Response<BoxedFlightStream<arrow_flight::Result>> {
  let result = arrow_flight::Result {
    body: message.encode_to_vec().into(),
  };
  Response::new(Box::pin(futures::stream::once(async { Ok(result) })))
}

#[cfg(test)]
mod tests {
  use super::*;
  use crate::service::testing::*;

  #[tokio::test]
  async fn test_list_actions_returns_all_actions() {
    use crate::MemoryStore;
    use futures::StreamExt;

    let (service, _, token) = service_with_auth(Arc::new(MemoryStore::new())).await;
    let service = service.with_demo_rpcs(true);

    let response = service
      .list_actions(token_request(Empty {}, &token))
      .await
      .unwrap();
    let actions: Vec<ActionType> = response
      .into_inner()
      .collect::<Vec<_>>()
      .await
      .into_iter()
      .map(|r| r.unwrap())
      .collect();

    assert_eq!(actions.len(), 10);

    let types: Vec<&str> = actions.iter().map(|a| a.r#type.as_str()).collect();
    assert!(types.contains(&"healthcheck"));
    assert!(types.contains(&"echo"));
    assert!(types.contains(&"error"));
    assert!(types.contains(&"CreatePreparedStatement"));
    assert!(types.contains(&"ClosePreparedStatement"));
    for refused in [
      "BeginTransaction",
      "EndTransaction",
      "BeginSavepoint",
      "EndSavepoint",
    ] {
      assert!(!types.contains(&refused), "{refused}");
    }
    for served in [
      "CancelFlightInfo",
      "RenewFlightEndpoint",
      "SetSessionOptions",
      "GetSessionOptions",
      "CloseSession",
    ] {
      assert!(types.contains(&served), "{served}");
    }
  }

  #[tokio::test]
  async fn test_list_actions_refuses_anonymous_and_bad_token() {
    let (service, _, _) = service_with_auth(Arc::new(crate::MemoryStore::new())).await;

    let anonymous = service
      .list_actions(Request::new(Empty {}))
      .await
      .err()
      .unwrap();
    assert_eq!(anonymous.code(), tonic::Code::Unauthenticated);

    let bad = service
      .list_actions(token_request(Empty {}, &crate::AuthToken::new("bad")))
      .await
      .err()
      .unwrap();
    assert_eq!(bad.code(), tonic::Code::Unauthenticated);
  }

  #[tokio::test]
  async fn test_do_action_healthcheck() {
    use crate::MemoryStore;
    use futures::StreamExt;

    let store = Arc::new(MemoryStore::new());
    let service = SagittaService::builder(store).build().await;

    let action = Action {
      r#type: "healthcheck".to_string(),
      body: bytes::Bytes::new(),
    };

    let response = service.do_action(Request::new(action)).await.unwrap();
    let results: Vec<arrow_flight::Result> = response
      .into_inner()
      .collect::<Vec<_>>()
      .await
      .into_iter()
      .map(|r| r.unwrap())
      .collect();

    assert_eq!(results.len(), 1);
    assert_eq!(results[0].body.as_ref(), b"{\"status\": \"ok\"}");
  }

  #[tokio::test]
  async fn test_do_action_echo() {
    use crate::MemoryStore;
    use futures::StreamExt;

    let store = Arc::new(MemoryStore::new());
    let (service, _, token) = service_with_auth(store).await;
    let service = service.with_demo_rpcs(true);

    let body = bytes::Bytes::from("hello world");

    let response = service
      .do_action(token_request(
        Action {
          r#type: "echo".to_string(),
          body: body.clone(),
        },
        &token,
      ))
      .await
      .unwrap();
    let results: Vec<arrow_flight::Result> = response
      .into_inner()
      .collect::<Vec<_>>()
      .await
      .into_iter()
      .map(|r| r.unwrap())
      .collect();

    assert_eq!(results.len(), 1);
    assert_eq!(results[0].body, body);
  }

  #[tokio::test]
  async fn test_do_action_error() {
    use crate::MemoryStore;

    let store = Arc::new(MemoryStore::new());
    let (service, _, token) = service_with_auth(store).await;
    let service = service.with_demo_rpcs(true);

    let result = service
      .do_action(token_request(
        Action {
          r#type: "error".to_string(),
          body: bytes::Bytes::new(),
        },
        &token,
      ))
      .await;
    match result {
      Ok(_) => panic!("expected error"),
      Err(status) => assert_eq!(status.code(), tonic::Code::Internal),
    }
  }

  /// A custom action that answers nothing, under the name it holds.
  struct NamedAction(&'static str);

  #[tonic::async_trait]
  impl CustomAction for NamedAction {
    fn action_type(&self) -> &str {
      self.0
    }

    fn description(&self) -> &str {
      "does nothing"
    }
  }

  #[tokio::test]
  async fn test_actions_sagitta_does_not_serve_are_unimplemented() {
    let store: Arc<dyn crate::Store> = Arc::new(crate::MemoryStore::new());
    let (service, _, token) = service_with_auth(store).await;
    for name in ["echo", "error", "nonsense"] {
      let action = Action {
        r#type: name.to_string(),
        body: bytes::Bytes::new(),
      };
      let refused = service.do_action(token_request(action, &token)).await;
      assert_eq!(refusal(refused).0, tonic::Code::Unimplemented, "{name}");
    }
  }

  #[test]
  fn test_an_action_name_is_registered_once_and_never_a_built_in() {
    let refused = |name: &'static str| {
      let mut actions: Vec<Arc<dyn CustomAction>> = vec![Arc::new(NamedAction("mine"))];
      let add = std::panic::AssertUnwindSafe(|| {
        add_action(&mut actions, Arc::new(NamedAction(name)));
      });
      std::panic::catch_unwind(add).is_err()
    };
    for name in BUILT_IN_ACTIONS {
      assert!(refused(name), "{name}");
    }
    assert!(refused("mine"));
    assert!(!refused("yours"));
  }

  #[tokio::test]
  async fn test_an_action_body_that_does_not_fit_is_the_callers_fault() {
    use arrow_flight::sql::CommandGetCatalogs;

    let store: Arc<dyn crate::Store> = Arc::new(crate::MemoryStore::new());
    let (service, _, token) = service_with_auth(store).await;
    let other = CommandGetCatalogs {}.as_any().encode_to_vec();
    for name in ["CreatePreparedStatement", "ClosePreparedStatement"] {
      for body in [b"not an any".to_vec(), other.clone()] {
        let action = Action {
          r#type: name.to_string(),
          body: body.into(),
        };
        let refused = service.do_action(token_request(action, &token)).await;
        let (code, message) = refusal(refused);
        assert_eq!(code, tonic::Code::InvalidArgument);
        assert!(message.contains(name), "{message}");
      }
    }
  }

  /// The session's options, by name.
  async fn get_options(
    service: &SagittaService,
    token: &crate::AuthToken,
    cookie: Option<&str>,
  ) -> Vec<(String, SessionOptionValue)> {
    let (result, _): (GetSessionOptionsResult, _) =
      session_action(service, "GetSessionOptions", Vec::new(), token, cookie)
        .await
        .unwrap();
    let mut options: Vec<_> = result.session_options.into_iter().collect();
    options.sort_by(|a, b| a.0.cmp(&b.0));
    options
  }

  #[tokio::test]
  async fn test_session_options_are_set_read_and_closed() {
    let (service, _, token) = service_with_schemas().await;
    assert!(get_options(&service, &token, None).await.is_empty());

    let options = [
      ("catalog", string_option(DEFAULT_CATALOG)),
      ("schema", string_option("metrics")),
    ];
    let (errors, cookie) = set_options(&service, &options, &token, None).await;
    assert!(errors.is_empty(), "{errors:?}");
    let cookie = cookie.as_deref();
    assert!(cookie.unwrap().starts_with("arrow_flight_session_id="));
    let expected = options.map(|(name, value)| (name.to_string(), value));
    assert_eq!(get_options(&service, &token, cookie).await, expected);

    // An option with no value clears it, and the session keeps its cookie.
    let clear = [("catalog", SessionOptionValue { option_value: None })];
    let (errors, renewed) = set_options(&service, &clear, &token, cookie).await;
    assert!(errors.is_empty(), "{errors:?}");
    assert_eq!(renewed, None);
    assert_eq!(get_options(&service, &token, cookie).await, expected[1..]);

    let (closed, cleared): (CloseSessionResult, _) =
      session_action(&service, "CloseSession", Vec::new(), &token, cookie)
        .await
        .unwrap();
    assert_eq!(closed.status, CLOSED);
    assert!(cleared.unwrap().ends_with("Max-Age=0"));
    assert!(get_options(&service, &token, cookie).await.is_empty());
    let again =
      session_action::<CloseSessionResult>(&service, "CloseSession", Vec::new(), &token, cookie)
        .await;
    assert_eq!(refusal(again).0, tonic::Code::NotFound);

    // The client still holds the cookie: its names could mean other tables now, so it is told.
    let stale = session_ids(&service, statement("SELECT id FROM t"), &token, cookie).await;
    assert_eq!(refusal(stale).0, tonic::Code::NotFound);
  }

  #[tokio::test]
  async fn test_a_session_option_that_cannot_be_set_is_reported_alone() {
    let (service, _, token) = service_with_schemas().await;
    let number = SessionOptionValue {
      option_value: Some(OptionValue::Int64(7)),
    };
    let refused = [
      ("timezone", string_option("UTC")),
      ("catalog", string_option("elsewhere")),
      ("schema", number),
    ];
    let (errors, cookie) = set_options(&service, &refused, &token, None).await;
    let expected = [
      ("timezone", INVALID_NAME),
      ("catalog", INVALID_VALUE),
      ("schema", INVALID_VALUE),
    ];
    let expected = expected.map(|(name, error)| (name.to_string(), error));
    assert_eq!(errors, HashMap::from(expected));
    assert_eq!(cookie, None);

    let mixed = [
      ("timezone", string_option("UTC")),
      ("schema", string_option("metrics")),
    ];
    let (errors, cookie) = set_options(&service, &mixed, &token, None).await;
    assert_eq!(
      errors,
      HashMap::from([("timezone".to_string(), INVALID_NAME)])
    );
    let options = get_options(&service, &token, cookie.as_deref()).await;
    assert_eq!(options, [("schema".to_string(), string_option("metrics"))]);

    let missing = [("schema", string_option("nowhere"))];
    let (errors, _) = set_options(&service, &missing, &token, cookie.as_deref()).await;
    assert_eq!(
      errors,
      HashMap::from([("schema".to_string(), INVALID_VALUE)])
    );
    assert_eq!(
      get_options(&service, &token, cookie.as_deref()).await,
      options
    );
  }

  #[tokio::test]
  async fn test_a_session_schema_resolves_names_for_that_session_only() {
    let (service, _, token) = service_with_schemas().await;
    let query = || statement("SELECT id FROM t");
    let metrics = [("schema", string_option("metrics"))];
    let (_, first) = set_options(&service, &metrics, &token, None).await;
    let first = first.as_deref();
    // A client that sends no cookie has its session by its token.
    assert_eq!(
      session_ids(&service, query(), &token, None).await.unwrap(),
      [2]
    );
    assert_eq!(
      session_ids(&service, query(), &token, first).await.unwrap(),
      [2]
    );
    // Once the cookie is sent back, the token alone names no session.
    assert_eq!(
      session_ids(&service, query(), &token, None).await.unwrap(),
      [1]
    );

    let other = [("schema", string_option("other"))];
    let (_, second) = set_options(&service, &other, &token, None).await;
    let second = second.as_deref();
    assert_eq!(
      session_ids(&service, query(), &token, second)
        .await
        .unwrap(),
      [3]
    );
    assert_eq!(
      session_ids(&service, query(), &token, first).await.unwrap(),
      [2]
    );
    // A qualified name means what it says.
    let qualified = statement("SELECT id FROM other.t");
    assert_eq!(
      session_ids(&service, qualified, &token, first)
        .await
        .unwrap(),
      [3]
    );
  }

  #[tokio::test]
  async fn test_a_session_schema_applies_to_writes_and_ddl() {
    let (service, store, token) = service_with_schemas().await;
    let user = service.user_store.user_for_token(&token).unwrap();
    let mut ctx = SagittaService::intercept_context(&user);
    ctx.default_schema = Some("metrics".to_string());
    for query in [
      "INSERT INTO t VALUES (20)",
      "UPDATE t SET id = 21 WHERE id = 20",
      "INSERT INTO t (id) VALUES (21), (22) ON CONFLICT (id) DO NOTHING",
      "MERGE INTO t USING other.t AS s ON t.id = s.id WHEN NOT MATCHED THEN INSERT (id) VALUES (s.id)",
      "DELETE FROM t WHERE id = 2",
      "CREATE TABLE made AS SELECT id FROM t",
      "ALTER TABLE made RENAME COLUMN id TO renamed",
      "CREATE VIEW v AS SELECT id FROM t WHERE id > 21",
    ] {
      let cmd = arrow_flight::sql::CommandStatementUpdate {
        query: query.to_string(),
        transaction_id: None,
      };
      let engine = &service.sql_engine;
      let written = engine.execute_statement_update_with_context(&cmd, &ctx);
      written.await.unwrap_or_else(|e| panic!("{query}: {e}"));
    }
    for (path, held) in [
      (vec!["metrics", "made"], true),
      (vec!["made"], false),
      (vec!["metrics", "v"], false),
    ] {
      let path = DataPath::from(path);
      assert_eq!(store.contains(&path).await.unwrap(), held, "{path}");
    }

    // With no session, names are in the default schema.
    for (query, expected) in [
      ("SELECT id FROM metrics.t ORDER BY id", vec![3, 21, 22]),
      (
        "SELECT renamed FROM metrics.made ORDER BY 1",
        vec![3, 21, 22],
      ),
      ("SELECT id FROM metrics.v", vec![22]),
      ("SELECT id FROM t", vec![1]),
      ("SELECT id FROM other.t", vec![3]),
    ] {
      let batches = sql_rows(&service, &token, query).await.unwrap();
      assert_eq!(ids(&batches), expected, "{query}");
    }
    let view = sql_rows(&service, &token, "SELECT id FROM v").await;
    assert_eq!(refusal(view).0, tonic::Code::NotFound);

    for query in ["DROP VIEW v", "DROP TABLE made"] {
      let cmd = arrow_flight::sql::CommandStatementUpdate {
        query: query.to_string(),
        transaction_id: None,
      };
      let engine = &service.sql_engine;
      let dropped = engine.execute_statement_update_with_context(&cmd, &ctx);
      dropped.await.unwrap_or_else(|e| panic!("{query}: {e}"));
    }
    let made = DataPath::from(vec!["metrics", "made"]);
    assert!(!store.contains(&made).await.unwrap());
  }

  #[tokio::test]
  async fn test_a_session_schema_is_checked_and_read_through_the_callers_store() {
    let (service, inner, _, bob, _) = scoped_service().await;
    let paths = inner.list(None).await.unwrap();
    assert!(paths.iter().any(|d| d.path.segments() == ["test", "open"]));

    let schema = [("schema", string_option("test"))];
    let (errors, cookie) = set_options(&service, &schema, &bob, None).await;
    assert!(errors.is_empty(), "{errors:?}");
    let count = statement("SELECT count(*) FROM \"open\"");
    let count = session_ids(&service, count, &bob, cookie.as_deref()).await;
    assert_eq!(count.unwrap().len(), 1);
  }

  #[tokio::test]
  async fn test_renew_flight_endpoint_returns_the_endpoint() {
    let store: Arc<dyn crate::Store> = Arc::new(crate::MemoryStore::new());
    let (service, _, token) = service_with_auth(store).await;
    let endpoint = FlightEndpoint::new()
      .with_ticket(path_ticket(&["test", "integers"]))
      .with_app_metadata("mine");
    let body = RenewFlightEndpointRequest::new(endpoint.clone()).encode_to_vec();
    let (renewed, _): (FlightEndpoint, _) =
      session_action(&service, "RenewFlightEndpoint", body, &token, None)
        .await
        .unwrap();
    assert_eq!(renewed, endpoint);
  }

  #[tokio::test]
  async fn test_a_session_action_body_that_does_not_fit_is_the_callers_fault() {
    let store: Arc<dyn crate::Store> = Arc::new(crate::MemoryStore::new());
    let (service, _, token) = service_with_auth(store).await;
    for (name, body) in [
      ("SetSessionOptions", b"nonsense".to_vec()),
      ("RenewFlightEndpoint", b"nonsense".to_vec()),
      ("RenewFlightEndpoint", Vec::new()),
    ] {
      let refused = session_action::<FlightEndpoint>(&service, name, body, &token, None).await;
      let (code, message) = refusal(refused);
      assert_eq!(code, tonic::Code::InvalidArgument);
      assert!(message.contains(name), "{message}");
    }
  }

  #[tokio::test]
  async fn test_list_actions_names_each_type_once() {
    let store: Arc<dyn crate::Store> = Arc::new(crate::MemoryStore::new());
    let (service, _, token) = service_with_auth(store).await;
    let service = service.register_action(Arc::new(NamedAction("mine")));
    let listed = service.list_actions(token_request(Empty {}, &token)).await;
    let listed: Vec<ActionType> = listed.unwrap().into_inner().try_collect().await.unwrap();
    let mut names: Vec<String> = listed.into_iter().map(|action| action.r#type).collect();
    assert!(names.iter().any(|name| name == "mine"));
    let count = names.len();
    names.sort();
    names.dedup();
    assert_eq!(names.len(), count);
  }

  #[tokio::test]
  async fn test_do_action_unknown_type() {
    use crate::MemoryStore;

    let store = Arc::new(MemoryStore::new());
    let (service, _, token) = service_with_auth(store).await;

    let result = service
      .do_action(token_request(
        Action {
          r#type: "unknown_action".to_string(),
          body: bytes::Bytes::new(),
        },
        &token,
      ))
      .await;
    match result {
      Ok(_) => panic!("expected error"),
      Err(status) => assert_eq!(status.code(), tonic::Code::Unimplemented),
    }
  }

  #[tokio::test]
  async fn test_do_action_cancel_flight_info() {
    use crate::MemoryStore;
    use arrow_schema::{DataType, Field, Schema};
    use futures::StreamExt;

    let store = Arc::new(MemoryStore::new());
    let (service, _, token) = service_with_auth(store).await;

    // Create a minimal FlightInfo to cancel
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    let flight_info = FlightInfo::new()
      .try_with_schema(&schema)
      .unwrap()
      .with_descriptor(FlightDescriptor::new_path(vec!["test".to_string()]));

    // Create the cancel request
    let request = CancelFlightInfoRequest::new(flight_info);

    let response = service
      .do_action(token_request(
        Action {
          r#type: "CancelFlightInfo".to_string(),
          body: request.encode_to_vec().into(),
        },
        &token,
      ))
      .await
      .unwrap();
    let results: Vec<arrow_flight::Result> = response
      .into_inner()
      .collect::<Vec<_>>()
      .await
      .into_iter()
      .map(|r| r.unwrap())
      .collect();

    assert_eq!(results.len(), 1);

    // Decode the result
    let result = CancelFlightInfoResult::decode(results[0].body.as_ref()).unwrap();
    // Since we don't have long-running operations, expect NOT_CANCELLABLE
    assert_eq!(result.status, CancelStatus::NotCancellable as i32);
  }

  #[tokio::test]
  async fn test_custom_action_registration() {
    use crate::MemoryStore;
    use futures::StreamExt;

    let (service, _, token) = service_with_auth(Arc::new(MemoryStore::new())).await;
    let service = service.register_action(Arc::new(UppercaseAction));

    // Verify custom action appears in list_actions
    let response = service
      .list_actions(token_request(Empty {}, &token))
      .await
      .unwrap();
    let actions: Vec<ActionType> = response
      .into_inner()
      .collect::<Vec<_>>()
      .await
      .into_iter()
      .map(|r| r.unwrap())
      .collect();

    let types: Vec<&str> = actions.iter().map(|a| a.r#type.as_str()).collect();
    assert!(types.contains(&"uppercase"));
  }

  #[tokio::test]
  async fn test_custom_action_execution() {
    use crate::MemoryStore;
    use futures::StreamExt;

    let store = Arc::new(MemoryStore::new());
    let (service, _, token) = service_with_auth(store).await;
    let service = service.register_action(Arc::new(UppercaseAction));

    let response = service
      .do_action(token_request(
        Action {
          r#type: "uppercase".to_string(),
          body: bytes::Bytes::from("hello world"),
        },
        &token,
      ))
      .await
      .unwrap();
    let results: Vec<arrow_flight::Result> = response
      .into_inner()
      .collect::<Vec<_>>()
      .await
      .into_iter()
      .map(|r| r.unwrap())
      .collect();

    assert_eq!(results.len(), 1);
    assert_eq!(results[0].body, bytes::Bytes::from("HELLO WORLD"));
  }

  async fn begin_savepoint(
    service: &SagittaService,
    transaction_id: &bytes::Bytes,
    token: &crate::AuthToken,
  ) -> Result<bytes::Bytes, Status> {
    let request = ActionBeginSavepointRequest {
      transaction_id: transaction_id.clone(),
      name: "sp".to_string(),
    };
    let body = run_action(service, "BeginSavepoint", request, token).await?;
    Ok(unpack::<ActionBeginSavepointResult>(body).savepoint_id)
  }

  #[tokio::test]
  async fn test_transaction_and_savepoint_actions_are_refused() {
    let (service, admin, _, reader) = service_with_principals(HandleLimits::default()).await;
    let id = bytes::Bytes::from("tx_00000000000000000000000000000000");

    for token in [&admin, &reader] {
      let refusals = [
        begin_transaction(&service, token).await.map(|_| ()),
        run_action(
          &service,
          "EndTransaction",
          ActionEndTransactionRequest {
            transaction_id: id.clone(),
            action: EndTransaction::Commit as i32,
          },
          token,
        )
        .await
        .map(|_| ()),
        begin_savepoint(&service, &id, token).await.map(|_| ()),
        run_action(
          &service,
          "EndSavepoint",
          ActionEndSavepointRequest {
            savepoint_id: id.clone(),
            action: 1,
          },
          token,
        )
        .await
        .map(|_| ()),
      ];
      for refusal in refusals {
        let status = refusal.unwrap_err();
        assert_eq!(status.code(), tonic::Code::Unimplemented);
        assert_eq!(status.message(), "transactions are not supported");
      }
    }
  }

  /// Custom action that changes state and reports its caller.
  struct WhoAmIAction;

  #[tonic::async_trait]
  impl CustomAction for WhoAmIAction {
    fn action_type(&self) -> &str {
      "whoami"
    }

    fn description(&self) -> &str {
      "Return the caller's principal."
    }

    fn requires_write(&self) -> bool {
      true
    }

    async fn execute_with_context(
      &self,
      ctx: &InterceptContext,
      _body: bytes::Bytes,
    ) -> Result<Vec<bytes::Bytes>, Status> {
      Ok(vec![bytes::Bytes::from(
        ctx.principal.clone().unwrap_or_default(),
      )])
    }
  }

  #[tokio::test]
  async fn test_custom_action_sees_the_caller_and_requires_write() {
    let (service, admin, _, reader) = service_with_principals(HandleLimits::default()).await;
    assert_eq!(WhoAmIAction.action_type(), "whoami");
    assert!(!WhoAmIAction.description().is_empty());
    let service = service.register_action(Arc::new(WhoAmIAction));
    let action = || Action {
      r#type: "whoami".to_string(),
      body: bytes::Bytes::new(),
    };

    let err = service
      .do_action(token_request(action(), &reader))
      .await
      .err()
      .unwrap();
    assert_eq!(err.code(), tonic::Code::PermissionDenied);

    let response = service
      .do_action(token_request(action(), &admin))
      .await
      .unwrap();
    let results: Vec<arrow_flight::Result> = response.into_inner().try_collect().await.unwrap();
    assert_eq!(results[0].body, bytes::Bytes::from("admin"));
  }

  /// Custom action that implements neither execute method.
  struct BareAction;

  impl CustomAction for BareAction {
    fn action_type(&self) -> &str {
      "bare"
    }

    fn description(&self) -> &str {
      "No handler."
    }
  }

  #[tokio::test]
  async fn test_custom_action_without_handler_is_unimplemented() {
    let (service, _, _, reader) = service_with_principals(HandleLimits::default()).await;
    assert!(!BareAction.description().is_empty());
    let service = service.register_action(Arc::new(BareAction));
    let action = Action {
      r#type: "bare".to_string(),
      body: bytes::Bytes::new(),
    };

    let err = service
      .do_action(token_request(action, &reader))
      .await
      .err()
      .unwrap();
    assert_eq!(err.code(), tonic::Code::Unimplemented);
  }

  #[tokio::test]
  async fn test_list_flights_refuses_non_utf8_criteria_and_list_actions_needs_auth() {
    let (service, _, _, bob, _) = scoped_service().await;
    let criteria = Criteria {
      expression: bytes::Bytes::from_static(&[0xff, 0xfe]),
    };
    let err = service
      .list_flights(token_request(criteria, &bob))
      .await
      .err()
      .unwrap();
    assert_eq!(err.code(), tonic::Code::InvalidArgument);
    let err = service
      .list_actions(Request::new(Empty {}))
      .await
      .err()
      .unwrap();
    assert_eq!(err.code(), tonic::Code::Unauthenticated);
  }
}
