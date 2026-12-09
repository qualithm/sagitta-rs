//! Pre-decode checks on incoming Arrow IPC messages.

use arrow_flight::FlightData;
use arrow_flight::error::FlightError;
use arrow_ipc::{MessageHeader, root_as_message};
use futures::{Stream, StreamExt};

/// tonic's default limit on one decoded request message.
const MAX_MESSAGE_BYTES: u64 = 4 * 1024 * 1024;

/// The most a single compressed IPC message may declare it decompresses to, in bytes, by default.
pub const DEFAULT_MAX_DECOMPRESSED_MESSAGE_BYTES: u64 = 64 * MAX_MESSAGE_BYTES;

/// Limits on the decoded size of the Arrow IPC a Flight stream sends.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IpcLimits {
  /// The most one compressed message may declare it decompresses to, in bytes.
  pub max_decompressed_message_bytes: u64,
  /// The most one stream's messages may decode to in all, in bytes (0 for no limit).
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
      return Err(FlightError::ProtocolError(format!(
        "compressed ipc message declares over {cap} decompressed bytes"
      )));
    }
  }
  Ok(declared.saturating_add(stored))
}

/// Applies [`check_decompressed_size`] to every message of a Flight stream before it is decoded,
/// and refuses the stream once its messages decode to more than the stream budget in all.
pub(crate) fn guard_decompressed_size<S>(
  stream: S,
  limits: IpcLimits,
) -> impl Stream<Item = Result<FlightData, FlightError>> + Send
where
  S: Stream<Item = Result<FlightData, FlightError>> + Send,
{
  let mut total: u64 = 0;
  stream.map(move |item| {
    let data = item?;
    let decoded = check_decompressed_size(&data, limits.max_decompressed_message_bytes)?;
    total = total.saturating_add(decoded);
    let budget = limits.max_decoded_stream_bytes;
    if budget > 0 && total > budget {
      return Err(FlightError::ProtocolError(format!(
        "ipc stream decodes to over {budget} bytes"
      )));
    }
    Ok(data)
  })
}

#[cfg(test)]
mod tests {
  use std::sync::Arc;

  use arrow_array::{Int64Array, RecordBatch};
  use arrow_flight::encode::FlightDataEncoderBuilder;
  use arrow_ipc::CompressionType;
  use arrow_ipc::writer::IpcWriteOptions;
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
    let Err(FlightError::ProtocolError(error)) = &results[4] else {
      panic!("the fifth message passed: {:?}", results[4]);
    };
    assert!(
      error.contains("ipc stream decodes to over 4194304 bytes"),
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
  async fn a_zero_budget_leaves_the_stream_unbounded() {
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
    assert!(matches!(results[0], Err(FlightError::ProtocolError(_))));
  }
}
