//! Limits on what incoming Arrow IPC messages decode and expand to.

use std::collections::HashMap;

use arrow_array::RecordBatch;
use arrow_flight::FlightData;
use arrow_flight::error::FlightError;
use arrow_ipc::{MessageHeader, root_as_message};
use arrow_schema::Schema;
use futures::{Stream, StreamExt};

use crate::expanded::{Measured, VALUE_BYTES, expanded_bytes};
use crate::stored::stored_gain;

/// tonic's default limit on one decoded request message.
const MAX_MESSAGE_BYTES: u64 = 4 * 1024 * 1024;

/// The most a single compressed IPC message may declare it decompresses to, in bytes, by default.
pub const DEFAULT_MAX_DECOMPRESSED_MESSAGE_BYTES: u64 = 64 * MAX_MESSAGE_BYTES;

/// Limits on the decoded size of the Arrow IPC a Flight stream sends.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IpcLimits {
  /// The most one compressed message may declare it decompresses to, and the most any batch's rows
  /// may take once each holds its own value, in bytes.
  pub max_decompressed_message_bytes: u64,
  /// The most one stream's messages may decode to in all, and their rows take once each holds its
  /// own value, in bytes. 0 sets no fixed limit: a stream may then take up to
  /// `max_decompressed_message_bytes`, and 64 times the bytes the client sent.
  pub max_decoded_stream_bytes: u64,
}

impl Default for IpcLimits {
  fn default() -> Self {
    Self {
      max_decompressed_message_bytes: DEFAULT_MAX_DECOMPRESSED_MESSAGE_BYTES,
      max_decoded_stream_bytes: 0,
    }
  }
}

/// Which of the [`IpcLimits`] a client's data went over.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Limit {
  Message,
  Stream,
}

impl Limit {
  pub(crate) fn name(self) -> &'static str {
    match self {
      Self::Message => "message",
      Self::Stream => "stream",
    }
  }

  /// The [`ErrorReason::reason`](crate::ErrorReason::reason) that names it to the client.
  pub(crate) fn reason(self) -> &'static str {
    match self {
      Self::Message => "MESSAGE_TOO_LARGE",
      Self::Stream => "STREAM_TOO_LARGE",
    }
  }
}

/// Why a client's data is refused when it goes over a limit, unlike data that is malformed.
#[derive(Debug, Clone, thiserror::Error)]
#[error("{message}")]
pub(crate) struct OverLimit {
  pub(crate) limit: Limit,
  /// The limit's value.
  pub(crate) bytes: u64,
  message: String,
}

impl OverLimit {
  fn error(limit: Limit, bytes: u64, message: String) -> FlightError {
    FlightError::ExternalError(Box::new(Self {
      limit,
      bytes,
      message,
    }))
  }
}

/// How many times its size on the wire a stream may take in memory, on top of one message's limit,
/// when no stream limit is set: what a column of bits takes as 8-byte numbers.
const STREAM_EXPANSION: u64 = 64;

/// The bytes `data` takes on the wire.
pub(crate) fn sent_bytes(data: &FlightData) -> u64 {
  let bytes = data.data_header.len().saturating_add(data.data_body.len());
  u64::try_from(bytes).unwrap_or(u64::MAX)
}

impl IpcLimits {
  /// The most a stream may take after `sent` bytes on the wire.
  fn stream_limit(&self, sent: u64) -> u64 {
    match self.max_decoded_stream_bytes {
      0 => sent
        .saturating_mul(STREAM_EXPANSION)
        .saturating_add(self.max_decompressed_message_bytes),
      budget => budget,
    }
  }

  /// Checks a decoded batch against both limits by its [`expanded_bytes`], given the stream's
  /// expanded bytes `before` it and the bytes `sent` so far, and returns the stream's with it.
  ///
  /// # Errors
  ///
  /// Returns a protocol error naming the limit passed.
  pub(crate) fn check_expanded(
    &self,
    batch: &RecordBatch,
    before: u64,
    sent: u64,
    measured: &mut Measured,
  ) -> Result<u64, FlightError> {
    let cap = self.max_decompressed_message_bytes;
    let Some(bytes) = expanded_bytes(batch, cap, measured) else {
      return Err(over_cap(cap));
    };
    let total = before.saturating_add(bytes);
    let budget = self.stream_limit(sent);
    if total > budget {
      let message =
        format!("ipc stream holds over {budget} bytes once every row has its own value");
      return Err(OverLimit::error(Limit::Stream, budget, message));
    }
    Ok(total)
  }

  /// Checks what storing `batches` in a table of `table`'s columns adds to them against both limits,
  /// given the bytes they `expanded` to and the bytes `received` for them.
  ///
  /// # Errors
  ///
  /// Returns a protocol error naming the limit passed.
  pub(crate) fn check_stored(
    &self,
    batches: &[RecordBatch],
    table: &Schema,
    expanded: u64,
    received: u64,
  ) -> Result<(), FlightError> {
    let cap = self.max_decompressed_message_bytes;
    let budget = self.stream_limit(received);
    let mut total = expanded;
    for batch in batches {
      let gained = stored_gain(batch, table, cap);
      if gained == u64::MAX {
        return Err(FlightError::ProtocolError(
          "ipc message has a column that is too large to convert to its type in the table, or \
           can't be: send it as that type"
            .to_string(),
        ));
      }
      total = total.saturating_add(gained);
      let (over, limit) = if gained > cap {
        (cap, Limit::Message)
      } else if total > budget {
        (budget, Limit::Stream)
      } else {
        continue;
      };
      let what = limit.name();
      let message = format!(
        "ipc {what} holds over {over} bytes once its rows are stored with the table's columns: send \
         fewer rows in each {what}"
      );
      return Err(OverLimit::error(limit, over, message));
    }
    Ok(())
  }
}

/// Length of the uncompressed-size prefix on each compressed body buffer.
const PREFIX_BYTES: usize = 8;

/// Refuses a compressed record or dictionary batch whose buffers declare more than `cap`
/// decompressed bytes in all, and returns the bytes the message decodes to: its declared
/// decompressed lengths when compressed, else its body.
///
/// The decoder allocates each buffer's declared length before decompressing it, so a crafted
/// prefix would otherwise abort the process. A compressed buffer outside the body is refused as
/// well; messages this can't parse are left to the decoder.
///
/// # Errors
///
/// Returns a protocol error naming the declared and allowed sizes.
pub(crate) fn check_decompressed_size(data: &FlightData, cap: u64) -> Result<u64, FlightError> {
  let body_bytes = u64::try_from(data.data_body.len()).unwrap_or(u64::MAX);
  let Ok(message) = root_as_message(&data.data_header) else {
    return Ok(body_bytes);
  };
  let batch = match message.header_type() {
    MessageHeader::RecordBatch => message.header_as_record_batch(),
    MessageHeader::DictionaryBatch => message
      .header_as_dictionary_batch()
      .and_then(|dictionary| dictionary.data()),
    _ => None,
  };
  let Some(batch) = batch else {
    return Ok(body_bytes);
  };
  if batch.compression().is_none() {
    return Ok(body_bytes);
  }
  let Some(buffers) = batch.buffers() else {
    return Ok(body_bytes);
  };

  let body = &data.data_body;
  let mut declared: u64 = 0;
  // Buffers stored uncompressed decode to their own size and count toward the stream only.
  let mut stored: u64 = 0;
  for buffer in buffers.iter() {
    if buffer.length() == 0 {
      continue;
    }
    // The decoder slices each buffer from the body unchecked, so one outside it is refused too.
    let buffer_bytes = usize::try_from(buffer.offset())
      .ok()
      .zip(usize::try_from(buffer.length()).ok())
      .filter(|&(_, length)| length >= PREFIX_BYTES)
      .and_then(|(start, length)| body.get(start..start.checked_add(length)?));
    let Some(buffer_bytes) = buffer_bytes else {
      return Err(FlightError::ProtocolError(
        "compressed ipc buffer lies outside the message body".to_string(),
      ));
    };
    let prefix = &buffer_bytes[..PREFIX_BYTES];
    let length = i64::from_le_bytes(prefix.try_into().expect("prefix is eight bytes"));
    // -1 marks a buffer stored uncompressed; any other negative length is malformed.
    if length == -1 {
      stored = stored.saturating_add((buffer_bytes.len() - PREFIX_BYTES) as u64);
      continue;
    }
    let length = u64::try_from(length).map_err(|_| {
      FlightError::ProtocolError("compressed ipc buffer declares a negative length".to_string())
    })?;
    declared = declared.saturating_add(length);
    if declared > cap {
      let message = format!("compressed ipc message declares over {cap} decompressed bytes");
      return Err(OverLimit::error(Limit::Message, cap, message));
    }
  }
  Ok(declared.saturating_add(stored))
}

/// Refuses a record or dictionary batch that declares more rows than `cap` could hold, in any column
/// or in all of them, before the decoder allocates for them. [`expanded_bytes`] counts the
/// decoded columns by type.
fn check_declared_rows(data: &FlightData, cap: u64) -> Result<(), FlightError> {
  let Ok(message) = root_as_message(&data.data_header) else {
    return Ok(());
  };
  let batch = match message.header_type() {
    MessageHeader::RecordBatch => message.header_as_record_batch(),
    MessageHeader::DictionaryBatch => message
      .header_as_dictionary_batch()
      .and_then(|dictionary| dictionary.data()),
    _ => None,
  };
  let Some(batch) = batch else {
    return Ok(());
  };
  let nodes = batch
    .nodes()
    .into_iter()
    .flatten()
    .map(|node| node.length());
  let mut total: u64 = 0;
  for rows in std::iter::once(batch.length()).chain(nodes) {
    let rows = u64::try_from(rows).unwrap_or(0);
    total = total.saturating_add(rows);
    if rows.saturating_mul(VALUE_BYTES) > cap || total > cap {
      return Err(over_cap(cap));
    }
  }
  Ok(())
}

fn over_cap(cap: u64) -> FlightError {
  let message = format!("ipc message holds over {cap} bytes once every row has its own value");
  OverLimit::error(Limit::Message, cap, message)
}

/// The dictionaries a stream has sent, by what each has decoded to.
///
/// The decoder adds a delta to its dictionary by copying both, which these sizes count.
#[derive(Default)]
struct Dictionaries(HashMap<i64, u64>);

impl Dictionaries {
  /// The bytes the decoder writes for `data`, which itself decodes to `decoded`.
  ///
  /// # Errors
  ///
  /// Returns a protocol error for a delta that takes its dictionary over `cap`, or one to a
  /// dictionary of nested values, whose copy the message's size doesn't bound.
  fn written(&mut self, data: &FlightData, decoded: u64, cap: u64) -> Result<u64, FlightError> {
    let dictionary = root_as_message(&data.data_header)
      .ok()
      .and_then(|message| message.header_as_dictionary_batch());
    let Some(dictionary) = dictionary else {
      return Ok(decoded);
    };
    let held = self.0.entry(dictionary.id()).or_default();
    if !dictionary.isDelta() {
      *held = decoded;
      return Ok(decoded);
    }
    let nodes = dictionary.data().and_then(|values| values.nodes());
    if nodes.is_some_and(|nodes| nodes.len() > 1) {
      return Err(FlightError::ProtocolError(
        "a delta to a dictionary of nested values is not supported".to_string(),
      ));
    }
    *held = held.saturating_add(decoded);
    if *held > cap {
      let message = format!("ipc dictionary holds over {cap} bytes");
      return Err(OverLimit::error(Limit::Message, cap, message));
    }
    Ok(*held)
  }
}

/// Applies [`check_decompressed_size`] to every message of a Flight stream before it is decoded,
/// and refuses the stream once its messages decode to more than [`IpcLimits::stream_limit`] in all.
pub(crate) fn guard_decompressed_size<S>(
  stream: S,
  limits: IpcLimits,
) -> impl Stream<Item = Result<FlightData, FlightError>> + Send
where
  S: Stream<Item = Result<FlightData, FlightError>> + Send,
{
  let (mut total, mut sent): (u64, u64) = (0, 0);
  let mut dictionaries = Dictionaries::default();
  stream.map(move |item| {
    let data = item?;
    let cap = limits.max_decompressed_message_bytes;
    let decoded = check_decompressed_size(&data, cap)?;
    check_declared_rows(&data, cap)?;
    let written = dictionaries.written(&data, decoded, cap)?;
    sent = sent.saturating_add(sent_bytes(&data));
    total = total.saturating_add(written);
    let budget = limits.stream_limit(sent);
    if total > budget {
      let message = format!("ipc stream decodes to over {budget} bytes");
      return Err(OverLimit::error(Limit::Stream, budget, message));
    }
    Ok(data)
  })
}

#[cfg(test)]
mod tests {
  use std::sync::Arc;

  use arrow_array::types::Int8Type;
  use arrow_array::{ArrayRef, DictionaryArray, Int8Array, Int64Array, RecordBatch, StructArray};
  use arrow_flight::encode::FlightDataEncoderBuilder;
  use arrow_ipc::CompressionType;
  use arrow_ipc::writer::{
    DictionaryHandling, DictionaryTracker, IpcDataGenerator, IpcWriteContext, IpcWriteOptions,
  };
  use arrow_schema::{DataType, Field, Schema};
  use futures::TryStreamExt;

  use super::*;

  async fn encode(compression: Option<CompressionType>) -> Vec<FlightData> {
    let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, false)]));
    let batch = RecordBatch::try_new(
      schema.clone(),
      vec![Arc::new(Int64Array::from_iter_values(0..1024))],
    )
    .unwrap();
    let options = IpcWriteOptions::default()
      .try_with_compression(compression)
      .unwrap();
    FlightDataEncoderBuilder::new()
      .with_options(options)
      .with_schema(schema)
      .build(futures::stream::iter([Ok(batch)]))
      .try_collect()
      .await
      .unwrap()
  }

  /// The record batch message and the offset of its first non-empty buffer's prefix.
  fn batch_and_prefix(messages: &[FlightData]) -> (FlightData, usize) {
    let data = messages.last().unwrap().clone();
    let offset = root_as_message(&data.data_header)
      .unwrap()
      .header_as_record_batch()
      .unwrap()
      .buffers()
      .unwrap()
      .iter()
      .find(|b| b.length() > 0)
      .unwrap()
      .offset() as usize;
    (data, offset)
  }

  fn with_prefix(mut data: FlightData, offset: usize, length: i64) -> FlightData {
    let mut body = data.data_body.to_vec();
    body[offset..offset + PREFIX_BYTES].copy_from_slice(&length.to_le_bytes());
    data.data_body = body.into();
    data
  }

  #[tokio::test]
  async fn passes_compressed_and_uncompressed_batches_within_the_cap() {
    for compression in [
      None,
      Some(CompressionType::LZ4_FRAME),
      Some(CompressionType::ZSTD),
    ] {
      for data in encode(compression).await {
        check_decompressed_size(&data, DEFAULT_MAX_DECOMPRESSED_MESSAGE_BYTES).unwrap();
      }
    }
  }

  #[tokio::test]
  async fn refuses_a_declared_length_over_the_cap() {
    let (data, offset) = batch_and_prefix(&encode(Some(CompressionType::LZ4_FRAME)).await);
    let crafted = with_prefix(data, offset, i64::MAX);
    let error =
      check_decompressed_size(&crafted, DEFAULT_MAX_DECOMPRESSED_MESSAGE_BYTES).unwrap_err();
    assert!(error.to_string().contains("decompressed bytes"), "{error}");
  }

  #[tokio::test]
  async fn refuses_a_negative_declared_length() {
    let (data, offset) = batch_and_prefix(&encode(Some(CompressionType::ZSTD)).await);
    let crafted = with_prefix(data, offset, -2);
    let error =
      check_decompressed_size(&crafted, DEFAULT_MAX_DECOMPRESSED_MESSAGE_BYTES).unwrap_err();
    assert!(error.to_string().contains("negative length"), "{error}");
  }

  #[tokio::test]
  async fn passes_a_buffer_marked_uncompressed() {
    let (data, offset) = batch_and_prefix(&encode(Some(CompressionType::LZ4_FRAME)).await);
    let marked = with_prefix(data, offset, -1);
    check_decompressed_size(&marked, DEFAULT_MAX_DECOMPRESSED_MESSAGE_BYTES).unwrap();
  }

  #[tokio::test]
  async fn leaves_unparseable_messages_to_the_decoder() {
    let garbage = FlightData {
      data_header: vec![0xff; 16].into(),
      ..Default::default()
    };
    check_decompressed_size(&garbage, 0).unwrap();
  }

  #[tokio::test]
  async fn refuses_a_compressed_buffer_outside_the_body() {
    let (mut data, _) = batch_and_prefix(&encode(Some(CompressionType::LZ4_FRAME)).await);
    data.data_body = bytes::Bytes::new();
    let error = check_decompressed_size(&data, DEFAULT_MAX_DECOMPRESSED_MESSAGE_BYTES).unwrap_err();
    assert!(
      error.to_string().contains("outside the message body"),
      "{error}"
    );
  }

  #[tokio::test]
  async fn checks_a_compressed_dictionary_batch() {
    use arrow_array::types::Int32Type;
    use arrow_array::{Array, DictionaryArray};

    let values: DictionaryArray<Int32Type> = (0..1024).map(|i| ["a", "b", "c"][i % 3]).collect();
    let schema = Arc::new(Schema::new(vec![Field::new(
      "d",
      values.data_type().clone(),
      false,
    )]));
    let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(values)]).unwrap();
    let options = IpcWriteOptions::default()
      .try_with_compression(Some(CompressionType::ZSTD))
      .unwrap();
    let messages: Vec<FlightData> = FlightDataEncoderBuilder::new()
      .with_options(options)
      .with_dictionary_handling(arrow_flight::encode::DictionaryHandling::Resend)
      .with_schema(schema)
      .build(futures::stream::iter([Ok(batch)]))
      .try_collect()
      .await
      .unwrap();
    let dictionary = messages
      .iter()
      .find(|data| {
        root_as_message(&data.data_header)
          .map(|m| m.header_type() == MessageHeader::DictionaryBatch)
          .unwrap_or(false)
      })
      .unwrap()
      .clone();
    check_decompressed_size(&dictionary, DEFAULT_MAX_DECOMPRESSED_MESSAGE_BYTES).unwrap();

    let offset = root_as_message(&dictionary.data_header)
      .unwrap()
      .header_as_dictionary_batch()
      .unwrap()
      .data()
      .unwrap()
      .buffers()
      .unwrap()
      .iter()
      .find(|b| b.length() > 0)
      .unwrap()
      .offset() as usize;
    let crafted = with_prefix(dictionary, offset, i64::MAX);
    assert!(check_decompressed_size(&crafted, DEFAULT_MAX_DECOMPRESSED_MESSAGE_BYTES).is_err());
  }

  fn budget(bytes: u64) -> IpcLimits {
    IpcLimits {
      max_decoded_stream_bytes: bytes,
      ..IpcLimits::default()
    }
  }

  async fn guard(
    messages: Vec<FlightData>,
    limits: IpcLimits,
  ) -> Vec<Result<FlightData, FlightError>> {
    guard_decompressed_size(futures::stream::iter(messages.into_iter().map(Ok)), limits)
      .collect()
      .await
  }

  #[tokio::test]
  async fn counts_a_message_s_decoded_bytes() {
    let plain = batch_and_prefix(&encode(None).await).0;
    assert_eq!(
      check_decompressed_size(&plain, DEFAULT_MAX_DECOMPRESSED_MESSAGE_BYTES).unwrap(),
      plain.data_body.len() as u64
    );
    let (compressed, offset) = batch_and_prefix(&encode(Some(CompressionType::LZ4_FRAME)).await);
    let declared = with_prefix(compressed.clone(), offset, 1 << 20);
    assert!(
      check_decompressed_size(&declared, DEFAULT_MAX_DECOMPRESSED_MESSAGE_BYTES).unwrap()
        >= 1 << 20
    );
    let stored = with_prefix(compressed, offset, -1);
    assert!(check_decompressed_size(&stored, DEFAULT_MAX_DECOMPRESSED_MESSAGE_BYTES).unwrap() > 0);
  }

  #[tokio::test]
  async fn refuses_a_stream_over_its_budget_across_many_messages() {
    let (data, offset) = batch_and_prefix(&encode(Some(CompressionType::LZ4_FRAME)).await);
    // Each message declares 1 MiB: well under the per-message cap, but five pass a 4 MiB budget.
    let message = with_prefix(data, offset, 1 << 20);
    let results = guard(vec![message; 5], budget(4 << 20)).await;
    assert!(results[..4].iter().all(Result::is_ok));
    let Err(FlightError::ExternalError(error)) = &results[4] else {
      panic!("the fifth message passed: {:?}", results[4]);
    };
    assert!(
      error
        .to_string()
        .contains("ipc stream decodes to over 4194304 bytes"),
      "{error}"
    );
  }

  #[tokio::test]
  async fn counts_uncompressed_messages_toward_the_budget() {
    let plain = batch_and_prefix(&encode(None).await).0;
    let size = plain.data_body.len() as u64;
    let results = guard(vec![plain; 3], budget(2 * size)).await;
    assert!(results[0].is_ok() && results[1].is_ok());
    assert!(results[2].is_err());
  }

  #[tokio::test]
  async fn a_zero_budget_sets_no_fixed_limit() {
    let (data, offset) = batch_and_prefix(&encode(Some(CompressionType::ZSTD)).await);
    let message = with_prefix(data, offset, 1 << 20);
    let results = guard(vec![message; 64], IpcLimits::default()).await;
    assert!(results.iter().all(Result::is_ok));
  }

  #[tokio::test]
  async fn honours_a_raised_message_cap() {
    let (data, offset) = batch_and_prefix(&encode(Some(CompressionType::LZ4_FRAME)).await);
    let large = with_prefix(
      data,
      offset,
      i64::try_from(2 * DEFAULT_MAX_DECOMPRESSED_MESSAGE_BYTES).unwrap(),
    );
    let raised = IpcLimits {
      max_decompressed_message_bytes: 4 * DEFAULT_MAX_DECOMPRESSED_MESSAGE_BYTES,
      ..IpcLimits::default()
    };
    assert!(guard(vec![large.clone()], IpcLimits::default()).await[0].is_err());
    assert!(guard(vec![large], raised).await[0].is_ok());
  }

  #[tokio::test]
  async fn guarded_stream_yields_the_refusal() {
    let (data, offset) = batch_and_prefix(&encode(Some(CompressionType::LZ4_FRAME)).await);
    let crafted = with_prefix(data, offset, i64::MAX);
    let results: Vec<_> =
      guard_decompressed_size(futures::stream::iter([Ok(crafted)]), IpcLimits::default())
        .collect()
        .await;
    assert!(matches!(results[0], Err(FlightError::ExternalError(_))));
  }

  /// With no stream limit set, a stream still can't take far more than what was sent.
  #[tokio::test]
  async fn a_zero_budget_follows_the_bytes_sent() {
    let (data, offset) = batch_and_prefix(&encode(Some(CompressionType::ZSTD)).await);
    let half = i64::try_from(DEFAULT_MAX_DECOMPRESSED_MESSAGE_BYTES / 2).unwrap();
    let results = guard(
      vec![with_prefix(data, offset, half); 4],
      IpcLimits::default(),
    )
    .await;
    assert!(results[0].is_ok());
    assert!(results[3].is_err());
  }

  /// The dictionary messages of a stream whose dictionary grows from each of `values` to the next,
  /// so every one but the first is a delta.
  fn growing_dictionary(values: Vec<ArrayRef>) -> Vec<FlightData> {
    let options = IpcWriteOptions::default().with_dictionary_handling(DictionaryHandling::Delta);
    let generator = IpcDataGenerator::default();
    let mut tracker = DictionaryTracker::new(false);
    let schema = Schema::new(vec![Field::new(
      "d",
      DataType::Dictionary(
        Box::new(DataType::Int8),
        Box::new(values[0].data_type().clone()),
      ),
      true,
    )]);
    let _ = generator.schema_to_bytes_with_dictionary_tracker(&schema, &mut tracker, &options);
    let schema = Arc::new(schema);
    let mut messages = Vec::new();
    for values in values {
      let column = DictionaryArray::<Int8Type>::new(Int8Array::from(vec![0]), values);
      let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(column)]).unwrap();
      let (dictionaries, _) = generator
        .encode(
          &batch,
          &mut tracker,
          &options,
          &mut IpcWriteContext::default(),
        )
        .unwrap();
      messages.extend(dictionaries.into_iter().map(FlightData::from));
    }
    let deltas = messages.iter().map(|data| {
      let message = root_as_message(&data.data_header).unwrap();
      message.header_as_dictionary_batch().unwrap().isDelta()
    });
    assert_eq!(deltas.filter(|delta| *delta).count(), messages.len() - 1);
    messages
  }

  #[tokio::test]
  async fn a_delta_counts_the_dictionary_it_copies() {
    let values = |blocks: i64| Arc::new(Int64Array::from_iter_values(0..1024 * blocks)) as ArrayRef;
    let messages = growing_dictionary(vec![values(1), values(2), values(3)]);
    let size = messages[0].data_body.len() as u64;
    assert_eq!(messages[2].data_body.len() as u64, size);
    // One, two and three blocks, since each delta copies what came before.
    assert!(guard(messages.clone(), budget(6 * size)).await[2].is_ok());
    assert!(guard(messages.clone(), budget(6 * size - 1)).await[2].is_err());

    let small = IpcLimits {
      max_decompressed_message_bytes: 2 * size,
      ..IpcLimits::default()
    };
    let results = guard(messages.clone(), small).await;
    assert!(results[1].is_ok());
    let error = results[2].as_ref().unwrap_err().to_string();
    assert!(error.contains("ipc dictionary holds over"), "{error}");

    // Sent whole again, the dictionary starts over.
    let (whole, delta) = (messages[0].clone(), messages[1].clone());
    let results = guard(vec![whole.clone(), delta.clone(), whole, delta], small).await;
    assert!(results.iter().all(Result::is_ok));
  }

  #[tokio::test]
  async fn refuses_a_delta_of_nested_values() {
    let values = |rows: i64| {
      let field = Arc::new(Field::new("v", DataType::Int64, true));
      let column: ArrayRef = Arc::new(Int64Array::from_iter_values(0..rows));
      Arc::new(StructArray::new(vec![field].into(), vec![column], None)) as ArrayRef
    };
    let results = guard(
      growing_dictionary(vec![values(1), values(2)]),
      IpcLimits::default(),
    )
    .await;
    assert!(results[0].is_ok());
    let error = results[1].as_ref().unwrap_err().to_string();
    assert!(error.contains("nested values is not supported"), "{error}");
  }

  /// A row count is refused before the decoder sees it, in a column or for a batch of none.
  #[tokio::test]
  async fn refuses_rows_no_batch_could_hold() {
    let message = |rows: usize, columns: usize| {
      let fields: Vec<_> = (0..columns)
        .map(|i| Field::new(format!("c{i}"), DataType::Null, true))
        .collect();
      let column: ArrayRef = Arc::new(arrow_array::NullArray::new(rows));
      let batch = RecordBatch::try_new_with_options(
        Arc::new(Schema::new(fields)),
        vec![column; columns],
        &arrow_array::RecordBatchOptions::new().with_row_count(Some(rows)),
      )
      .unwrap();
      let messages = arrow_flight::utils::batches_to_flight_data(&batch.schema(), [&batch]);
      messages.unwrap().remove(1)
    };
    for (rows, columns, fits) in [
      (1 << 25, 1, true),
      ((1 << 25) + 1, 1, false),
      (1 << 50, 0, false),
      (1 << 24, 14, true),
      (1 << 24, 17, false),
    ] {
      let result = guard(vec![message(rows, columns)], IpcLimits::default()).await;
      assert_eq!(result[0].is_ok(), fits, "{rows} rows of {columns}");
    }
  }
}
