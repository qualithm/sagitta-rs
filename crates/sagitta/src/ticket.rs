//! The versioned envelope every `DoGet` ticket this server issues travels in.

use arrow_flight::Ticket;
use arrow_flight::sql::Any;
use bytes::Bytes;
use prost::Message;

use crate::sql::{SqlError, SqlResult};

/// `type_url` of the [`Any`] a ticket is wrapped in.
pub(crate) const TICKET_TYPE_URL: &str = "type.googleapis.com/sagitta.SagittaTicket";

/// Version of the envelope this server issues and accepts.
pub(crate) const TICKET_VERSION: u32 = 1;

/// A `DoGet` ticket: what to stream, under a version.
#[derive(Clone, PartialEq, Message)]
pub(crate) struct SagittaTicket {
  /// Envelope version; only [`TICKET_VERSION`] is accepted.
  #[prost(uint32, tag = "1")]
  pub version: u32,
  /// What the ticket streams.
  #[prost(oneof = "TicketKind", tags = "2, 3, 4, 5")]
  pub kind: Option<TicketKind>,
}

/// What a ticket streams.
#[derive(Clone, PartialEq, prost::Oneof)]
pub(crate) enum TicketKind {
  /// A statement query, by the opaque handle `GetFlightInfo` issued for it.
  #[prost(bytes = "bytes", tag = "2")]
  Statement(Bytes),
  /// A prepared statement query, by its handle.
  #[prost(bytes = "bytes", tag = "3")]
  Prepared(Bytes),
  /// A Flight SQL metadata command, as the `Any`-encoded command bytes.
  #[prost(bytes = "bytes", tag = "4")]
  MetadataCmd(Bytes),
  /// A dataset in the store.
  #[prost(message, tag = "5")]
  Path(PathTicket),
}

/// A dataset path, one string per segment.
#[derive(Clone, PartialEq, Message)]
pub(crate) struct PathTicket {
  /// Path segments.
  #[prost(string, repeated, tag = "1")]
  pub segments: Vec<String>,
}

/// Build the ticket that streams `kind`.
pub(crate) fn ticket(kind: TicketKind) -> Ticket {
  let envelope = SagittaTicket {
    version: TICKET_VERSION,
    kind: Some(kind),
  };
  let any = Any {
    type_url: TICKET_TYPE_URL.to_string(),
    value: envelope.encode_to_vec().into(),
  };
  Ticket::new(any.encode_to_vec())
}

/// Decode a ticket built by [`ticket`].
///
/// # Errors
///
/// Returns [`SqlError::InvalidCommand`] for bytes that are not a sagitta
/// ticket of a supported version.
pub(crate) fn decode_ticket(bytes: &[u8]) -> SqlResult<TicketKind> {
  let invalid = || SqlError::InvalidCommand("invalid ticket".to_string());
  let any = Any::decode(bytes).map_err(|_| invalid())?;
  if any.type_url != TICKET_TYPE_URL {
    return Err(invalid());
  }
  let envelope = SagittaTicket::decode(any.value).map_err(|_| invalid())?;
  if envelope.version != TICKET_VERSION {
    return Err(SqlError::InvalidCommand(format!(
      "unsupported ticket version: {}",
      envelope.version
    )));
  }
  envelope.kind.ok_or_else(invalid)
}

#[cfg(test)]
mod tests {
  use super::*;

  fn path(segments: &[&str]) -> TicketKind {
    TicketKind::Path(PathTicket {
      segments: segments.iter().map(|s| s.to_string()).collect(),
    })
  }

  #[test]
  fn test_round_trip_every_kind() {
    for kind in [
      TicketKind::Statement(Bytes::from_static(&[7; 16])),
      TicketKind::Prepared(Bytes::from_static(b"ps_0123")),
      TicketKind::MetadataCmd(Bytes::from_static(b"\x0a\x01x")),
      path(&["users"]),
      path(&["x", "hp"]),
    ] {
      let ticket = ticket(kind.clone());
      assert_eq!(decode_ticket(&ticket.ticket).unwrap(), kind);
    }
  }

  #[test]
  fn test_raw_paths_are_not_tickets() {
    for raw in ["users", "x/hp", "readings", ""] {
      assert!(decode_ticket(raw.as_bytes()).is_err(), "{raw}");
    }
  }

  #[test]
  fn test_foreign_type_url_is_refused() {
    let any = Any {
      type_url: "type.googleapis.com/arrow.flight.protocol.sql.TicketStatementQuery".to_string(),
      value: SagittaTicket {
        version: TICKET_VERSION,
        kind: Some(path(&["users"])),
      }
      .encode_to_vec()
      .into(),
    };
    assert!(decode_ticket(&any.encode_to_vec()).is_err());
  }

  #[test]
  fn test_other_version_is_refused() {
    let any = Any {
      type_url: TICKET_TYPE_URL.to_string(),
      value: SagittaTicket {
        version: TICKET_VERSION + 1,
        kind: Some(path(&["users"])),
      }
      .encode_to_vec()
      .into(),
    };
    let err = decode_ticket(&any.encode_to_vec()).unwrap_err();
    assert!(
      err.to_string().contains("unsupported ticket version"),
      "{err}"
    );
  }

  #[test]
  fn test_envelope_without_kind_is_refused() {
    let any = Any {
      type_url: TICKET_TYPE_URL.to_string(),
      value: SagittaTicket {
        version: TICKET_VERSION,
        kind: None,
      }
      .encode_to_vec()
      .into(),
    };
    assert!(decode_ticket(&any.encode_to_vec()).is_err());
  }

  #[test]
  fn test_non_ascii_and_truncated_bytes_are_refused_without_panic() {
    let valid = ticket(TicketKind::Statement(Bytes::from_static(&[7; 16])));
    for len in 0..valid.ticket.len() {
      assert!(decode_ticket(&valid.ticket[..len]).is_err(), "prefix {len}");
    }
    let samples: [Vec<u8>; 4] = [
      "é".repeat(16).into_bytes(),
      "abcdefghijklmnoé/users".as_bytes().to_vec(),
      vec![0xff; 40],
      vec![0x0a, 0xff, 0xfe, 0xc3, 0x28],
    ];
    for bytes in &samples {
      assert!(decode_ticket(bytes).is_err(), "{bytes:?}");
    }
  }
}
