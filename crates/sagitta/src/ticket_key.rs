//! The key replicas share so that each can redeem a statement ticket another issued.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use arrow_flight::{IpcMessage, SchemaAsIpc};
use arrow_ipc::writer::IpcWriteOptions;
use arrow_schema::{Schema, SchemaRef};
use bytes::Bytes;
use prost::Message;
use ring::aead::{AES_256_GCM, Aad, LessSafeKey, Nonce, UnboundKey};
use ring::hkdf::{HKDF_SHA256, Prk, Salt};

use crate::{Error, Result};

/// Fewest bytes of key material a [`TicketKey`] takes.
const MIN_KEY_LEN: usize = 32;

/// Longest sealed statement a handle carries, so a `FlightInfo` holding one stays well under a
/// client's message limit.
const MAX_SEALED_LEN: usize = 64 * 1024;

/// Separates the keys derived here from any other use of the same key material.
const LABEL: &[u8] = b"sagitta statement ticket v1";

/// A secret that every replica of one service shares, so a statement ticket one of them issues at
/// `GetFlightInfo` can be redeemed at `DoGet` on any other.
///
/// The ticket then carries the statement encrypted under this key, and still only the principal
/// that issued it can redeem it, for five minutes. Without a key a ticket can be redeemed only on
/// the server that issued it.
///
/// ```
/// use sagitta::TicketKey;
///
/// # fn read_secret() -> Vec<u8> { vec![7; 32] }
/// # fn main() -> sagitta::Result<()> {
/// // From your secret store; `openssl rand -base64 32` makes one.
/// let key = TicketKey::new(&read_secret())?;
/// # let _ = key;
/// # Ok(())
/// # }
/// ```
#[derive(Clone)]
pub struct TicketKey(Prk);

impl std::fmt::Debug for TicketKey {
  fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
    f.write_str("TicketKey(..)")
  }
}

/// What a sealed handle carries of its statement.
#[derive(Clone, PartialEq, Message)]
struct SealedStatement {
  #[prost(string, optional, tag = "1")]
  owner: Option<String>,
  #[prost(string, tag = "2")]
  query: String,
  #[prost(string, optional, tag = "3")]
  default_schema: Option<String>,
  /// The advertised result schema, as an Arrow IPC message.
  #[prost(bytes = "bytes", tag = "4")]
  schema: Bytes,
  /// Milliseconds since the Unix epoch.
  #[prost(uint64, tag = "5")]
  issued_at_ms: u64,
}

/// A statement as it was issued, wherever that was.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct IssuedStatement {
  pub owner: Option<String>,
  pub query: String,
  pub default_schema: Option<String>,
  pub schema: SchemaRef,
  pub issued_at: SystemTime,
}

impl IssuedStatement {
  /// Whether it was issued `ttl` ago or more. One issued ahead of this server's clock has not
  /// expired.
  pub(crate) fn is_expired(&self, ttl: Duration) -> bool {
    self.issued_at.elapsed().unwrap_or_default() >= ttl
  }
}

impl TicketKey {
  /// A key from `secret`, at least 32 bytes that cannot be guessed.
  ///
  /// # Errors
  ///
  /// Returns [`Error::InvalidRequest`] when `secret` is shorter than 32 bytes.
  pub fn new(secret: &[u8]) -> Result<Self> {
    if secret.len() < MIN_KEY_LEN {
      return Err(Error::InvalidRequest(format!(
        "a ticket key needs at least {MIN_KEY_LEN} bytes, got {}",
        secret.len()
      )));
    }
    Ok(Self(Salt::new(HKDF_SHA256, &[]).extract(secret)))
  }

  /// The key that seals the statement `id` names. An id is never issued twice, so each key seals
  /// one message and a fixed nonce is safe.
  fn cipher(&self, id: &[u8]) -> Option<LessSafeKey> {
    let info = [LABEL, id];
    let key = self.0.expand(&info, &AES_256_GCM).ok()?;
    Some(LessSafeKey::new(UnboundKey::from(key)))
  }

  /// `statement` sealed under `id`, or `None` when it is too large to travel in a ticket.
  pub(crate) fn seal(&self, id: &[u8], statement: &IssuedStatement) -> Option<Vec<u8>> {
    if statement.query.len() > MAX_SEALED_LEN {
      return None;
    }
    let IpcMessage(schema) = SchemaAsIpc::new(&statement.schema, &IpcWriteOptions::default())
      .try_into()
      .ok()?;
    let issued_at = statement.issued_at.duration_since(UNIX_EPOCH).ok()?;
    let mut sealed = SealedStatement {
      owner: statement.owner.clone(),
      query: statement.query.clone(),
      default_schema: statement.default_schema.clone(),
      schema,
      issued_at_ms: u64::try_from(issued_at.as_millis()).ok()?,
    }
    .encode_to_vec();
    if sealed.len() + AES_256_GCM.tag_len() > MAX_SEALED_LEN {
      return None;
    }
    self
      .cipher(id)?
      .seal_in_place_append_tag(nonce(), Aad::empty(), &mut sealed)
      .ok()?;
    Some(sealed)
  }

  /// The statement [`seal`](Self::seal) sealed under `id`, or `None` when `sealed` was not made by
  /// it with this key and id.
  pub(crate) fn open(&self, id: &[u8], sealed: &[u8]) -> Option<IssuedStatement> {
    if sealed.len() > MAX_SEALED_LEN {
      return None;
    }
    let mut buffer = sealed.to_vec();
    let opened = self
      .cipher(id)?
      .open_in_place(nonce(), Aad::empty(), &mut buffer)
      .ok()?;
    let statement = SealedStatement::decode(&*opened).ok()?;
    let schema = Schema::try_from(IpcMessage(statement.schema)).ok()?;
    Some(IssuedStatement {
      owner: statement.owner,
      query: statement.query,
      default_schema: statement.default_schema,
      schema: schema.into(),
      issued_at: UNIX_EPOCH.checked_add(Duration::from_millis(statement.issued_at_ms))?,
    })
  }
}

fn nonce() -> Nonce {
  Nonce::assume_unique_for_key([0; ring::aead::NONCE_LEN])
}

#[cfg(test)]
mod tests {
  use std::sync::Arc;

  use arrow_schema::{DataType, Field, TimeUnit};

  use super::*;

  const ID: &[u8] = &[7; 16];

  fn key(byte: u8) -> TicketKey {
    TicketKey::new(&[byte; 32]).unwrap()
  }

  fn statement(query: &str) -> IssuedStatement {
    let timestamp = DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()));
    let issued_at = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
    IssuedStatement {
      owner: Some("alice".to_string()),
      query: query.to_string(),
      default_schema: Some("sales".to_string()),
      schema: Arc::new(Schema::new(vec![
        Field::new("at", timestamp, false),
        Field::new("name", DataType::Utf8View, true),
      ])),
      issued_at: UNIX_EPOCH + Duration::from_millis(issued_at.as_millis() as u64),
    }
  }

  #[test]
  fn test_round_trip_under_the_same_key() {
    let issued = statement("SELECT secret FROM accounts");
    let sealed = key(1).seal(ID, &issued).unwrap();
    assert!(!sealed.windows(6).any(|w| w == b"secret" || w == b"SELECT"));
    assert_eq!(key(1).open(ID, &sealed), Some(issued.clone()));

    let anonymous = IssuedStatement {
      owner: None,
      default_schema: None,
      ..issued
    };
    let sealed = key(1).seal(ID, &anonymous).unwrap();
    assert_eq!(key(1).open(ID, &sealed), Some(anonymous));
  }

  #[test]
  fn test_another_key_id_or_a_changed_byte_does_not_open() {
    let sealed = key(1).seal(ID, &statement("SELECT 1")).unwrap();
    assert!(key(2).open(ID, &sealed).is_none());
    assert!(key(1).open(&[8; 16], &sealed).is_none());
    assert!(key(1).open(ID, b"").is_none());
    assert!(key(1).open(ID, &sealed[..sealed.len() - 1]).is_none());
    for i in 0..sealed.len() {
      let mut changed = sealed.clone();
      changed[i] ^= 1;
      assert!(key(1).open(ID, &changed).is_none(), "byte {i}");
    }
  }

  #[test]
  fn test_a_statement_too_large_for_a_ticket_is_not_sealed() {
    assert!(
      key(1)
        .seal(ID, &statement(&"x".repeat(MAX_SEALED_LEN + 1)))
        .is_none()
    );
    assert!(
      key(1)
        .seal(ID, &statement(&"x".repeat(MAX_SEALED_LEN - 1)))
        .is_none()
    );
    assert!(key(1).open(ID, &vec![0; MAX_SEALED_LEN + 1]).is_none());
  }

  #[test]
  fn test_expiry_is_by_age() {
    let mut issued = statement("SELECT 1");
    assert!(!issued.is_expired(Duration::from_secs(60)));
    issued.issued_at -= Duration::from_secs(61);
    assert!(issued.is_expired(Duration::from_secs(60)));
    // A server whose clock is behind the issuer's still redeems.
    issued.issued_at = SystemTime::now() + Duration::from_secs(30);
    assert!(!issued.is_expired(Duration::from_secs(60)));
  }

  #[test]
  fn test_a_short_key_is_refused_and_debug_hides_the_key() {
    let err = TicketKey::new(&[1; 31]).unwrap_err();
    assert!(err.to_string().contains("at least 32 bytes"), "{err}");
    assert_eq!(format!("{:?}", key(1)), "TicketKey(..)");
  }
}
