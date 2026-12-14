//! Fuzz target: a raw gRPC `DoPut` request body bound as a prepared statement's parameters.
//!
//! Each input is decoded as gRPC-framed `FlightData` messages, as `do_put_ingest` sends them; the
//! first message's descriptor is replaced with a `CommandPreparedStatementQuery` for a statement
//! the target prepared, so every input reaches the parameter decoder.

#![no_main]

use std::sync::{Arc, OnceLock};

use arrow_flight::flight_service_server::FlightService;
use arrow_flight::sql::{
  ActionCreatePreparedStatementRequest, ActionCreatePreparedStatementResult, Any,
  CommandPreparedStatementQuery, ProstMessageExt,
};
use arrow_flight::{Action, FlightData, FlightDescriptor};
use bytes::{BufMut, Bytes, BytesMut};
use futures::StreamExt;
use http_body_util::Full;
use libfuzzer_sys::fuzz_target;
use prost::Message;
use sagitta::{AccessLevel, AuthToken, MemoryStore, SagittaService, User, UserStore};
use tonic::Request;
use tonic::codec::{Codec, Streaming};
use tonic::metadata::MetadataValue;
use tonic_prost::ProstCodec;

/// tonic's default limit on one decoded request message.
const MAX_MESSAGE_BYTES: usize = 4 * 1024 * 1024;

/// Grants write access to every token.
struct Writer;

impl UserStore for Writer {
  fn authenticate(&self, username: &str, _password: &str) -> Option<User> {
    Some(User {
      username: username.to_string(),
      access: AccessLevel::FullAccess,
    })
  }

  fn user_for_token(&self, _token: &AuthToken) -> Option<User> {
    Some(User {
      username: "fuzz".to_string(),
      access: AccessLevel::FullAccess,
    })
  }

  fn create_token(&self, _user: &User) -> AuthToken {
    AuthToken::new("fuzz")
  }
}

fn runtime() -> &'static tokio::runtime::Runtime {
  static RUNTIME: OnceLock<tokio::runtime::Runtime> = OnceLock::new();
  RUNTIME.get_or_init(|| {
    tokio::runtime::Builder::new_current_thread()
      .build()
      .expect("tokio runtime")
  })
}

/// libfuzzer-sys aborts on every panic, even one sagitta catches and refuses; the default hook
/// keeps caught panics benign while an uncaught one still ends the run.
fn default_panic_hook() {
  static HOOK: OnceLock<()> = OnceLock::new();
  HOOK.get_or_init(|| drop(std::panic::take_hook()));
}

fn authorized<T>(inner: T) -> Request<T> {
  let mut request = Request::new(inner);
  request
    .metadata_mut()
    .insert("authorization", MetadataValue::from_static("Bearer fuzz"));
  request
}

/// The gRPC-framed messages of an input, stopping at the first frame that is cut short or
/// doesn't decode.
fn frames(mut body: &[u8]) -> Vec<FlightData> {
  let mut messages = Vec::new();
  while body.len() >= 5 {
    let length = u32::from_be_bytes([body[1], body[2], body[3], body[4]]) as usize;
    let Some(frame) = body.get(5..5 + length) else {
      break;
    };
    let Ok(message) = FlightData::decode(frame) else {
      break;
    };
    messages.push(message);
    body = &body[5 + length..];
  }
  messages
}

fn framed(messages: &[FlightData]) -> Bytes {
  let mut body = BytesMut::new();
  for message in messages {
    let bytes = message.encode_to_vec();
    body.put_u8(0);
    body.put_u32(bytes.len() as u32);
    body.put_slice(&bytes);
  }
  body.freeze()
}

/// Prepare a statement with one parameter and return its handle.
async fn prepare(service: &SagittaService) -> Option<Bytes> {
  let request = ActionCreatePreparedStatementRequest {
    query: "SELECT $1".to_string(),
    transaction_id: None,
  };
  let action = Action {
    r#type: "CreatePreparedStatement".to_string(),
    body: request.as_any().encode_to_vec().into(),
  };
  let mut results = service.do_action(authorized(action)).await.ok()?.into_inner();
  let result = results.next().await?.ok()?;
  let any = Any::decode(result.body).ok()?;
  let prepared: ActionCreatePreparedStatementResult = any.unpack().ok()??;
  Some(prepared.prepared_statement_handle)
}

fuzz_target!(|data: &[u8]| {
  default_panic_hook();
  runtime().block_on(async {
    let service =
      SagittaService::with_user_store(Arc::new(MemoryStore::new()), Arc::new(Writer)).await;
    let Some(handle) = prepare(&service).await else {
      return;
    };
    let mut messages = frames(data);
    let Some(first) = messages.first_mut() else {
      return;
    };
    let command = CommandPreparedStatementQuery {
      prepared_statement_handle: handle,
    };
    first.flight_descriptor = Some(FlightDescriptor::new_cmd(command.as_any().encode_to_vec()));

    let mut codec = ProstCodec::<FlightData, FlightData>::default();
    let body = Full::new(framed(&messages));
    let stream = Streaming::new_request(codec.decoder(), body, None, Some(MAX_MESSAGE_BYTES));
    let _ = service.do_put(authorized(stream)).await;
  });
});
