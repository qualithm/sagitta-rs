//! Fuzz target: a raw gRPC `DoPut` request body through `SagittaService::do_put`.

#![no_main]

use std::sync::{Arc, OnceLock};

use bytes::Bytes;
use futures::TryStreamExt;
use http_body_util::Full;
use libfuzzer_sys::fuzz_target;
use sagitta::arrow_flight::decode::FlightRecordBatchStream;
use sagitta::arrow_flight::error::FlightError;
use sagitta::arrow_flight::flight_descriptor::DescriptorType;
use sagitta::arrow_flight::flight_service_server::FlightService;
use sagitta::arrow_flight::{FlightData, FlightDescriptor};
use sagitta::{
  AccessLevel, AuthToken, DataPath, MemoryStore, SagittaService, Store, User, UserStore,
};
use tonic::Request;
use tonic::codec::{Codec, Streaming};
use tonic::metadata::MetadataValue;
use tonic_prost::ProstCodec;

/// tonic's default limit on one decoded request message.
const MAX_MESSAGE_BYTES: usize = 4 * 1024 * 1024;

/// Grants write access to every token, so each input reaches the decoder.
struct Writer;

impl UserStore for Writer {
  fn authenticate(&self, username: &str, _password: &str) -> Option<User> {
    Some(User::new(username, AccessLevel::FullAccess))
  }

  fn user_for_token(&self, _token: &AuthToken) -> Option<User> {
    Some(User::new("fuzz", AccessLevel::FullAccess))
  }

  fn create_token(&self, _user: &User) -> AuthToken {
    AuthToken::new("fuzz")
  }
}

/// One runtime for the whole run; each input gets a fresh store and service.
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

/// The gRPC-framed `FlightData` messages in `data`, as a client sends them.
fn messages(data: &[u8]) -> Streaming<FlightData> {
  let mut codec = ProstCodec::<FlightData, FlightData>::default();
  let body = Full::new(Bytes::copy_from_slice(data));
  Streaming::new_request(codec.decoder(), body, None, Some(MAX_MESSAGE_BYTES))
}

/// An accepted put to a path stored every row it sent, under the schema it sent.
async fn assert_stored(data: &[u8], store: &MemoryStore) {
  let sent: Vec<FlightData> = messages(data)
    .try_collect()
    .await
    .expect("an accepted put has only whole messages");
  let descriptor = sent
    .first()
    .and_then(|first| first.flight_descriptor.clone());
  let Some(FlightDescriptor { r#type, path, .. }) = descriptor else {
    return;
  };
  if r#type != DescriptorType::Path as i32 {
    return;
  }
  let sent = futures::stream::iter(sent.into_iter().map(Ok::<_, FlightError>));
  let mut decoder = FlightRecordBatchStream::new_from_flight_data(sent);
  let mut rows = 0;
  while let Some(batch) = decoder.try_next().await.expect("an accepted put decodes") {
    rows += batch.num_rows();
  }
  let stored = store.get(&DataPath::new(path)).await;
  let stored = stored.expect("an accepted put is stored");
  assert_eq!(stored.total_records, Some(rows as u64));
  let schema = decoder.schema().expect("an accepted put has a schema");
  assert_eq!(stored.schema.fields(), schema.fields());
}

fuzz_target!(|data: &[u8]| {
  default_panic_hook();
  runtime().block_on(async {
    let store = Arc::new(MemoryStore::new());
    let service = SagittaService::with_user_store(store.clone(), Arc::new(Writer)).await;

    let stream = messages(data);
    let mut request = Request::new(stream);
    request
      .metadata_mut()
      .insert("authorization", MetadataValue::from_static("Bearer fuzz"));

    if service.do_put(request).await.is_ok() {
      assert_stored(data, &store).await;
    }
  });
});
