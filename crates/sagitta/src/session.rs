//! Flight sessions: what a client sets once for the statements it sends later.

use std::collections::HashMap;
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::Instant;

use prost::Message;
use tonic::Status;
use tonic::metadata::{Ascii, MetadataMap, MetadataValue};

use crate::AuthToken;
use crate::error::{ERROR_DOMAIN, ErrorReason};

/// The cookie that names a client's session, as `Flight.proto` suggests.
const SESSION_COOKIE: &str = "arrow_flight_session_id";

/// Tells the client to forget its session cookie.
const CLEARED_COOKIE: &str = "arrow_flight_session_id=; Max-Age=0";

/// Most sessions one principal holds; a new one past this drops its least recently used.
const MAX_SESSIONS_PER_PRINCIPAL: usize = 1024;

/// `SetSessionOptionsResult.ErrorValue.INVALID_NAME`.
pub(crate) const INVALID_NAME: i32 = 1;

/// `SetSessionOptionsResult.ErrorValue.INVALID_VALUE`.
pub(crate) const INVALID_VALUE: i32 = 2;

/// `CloseSessionResult.Status.CLOSED`.
pub(crate) const CLOSED: i32 = 1;

// The messages of `Flight.proto`, which arrow-flight does not generate.

/// A session option's value; one with no value clears the option.
#[derive(Clone, PartialEq, Message)]
pub(crate) struct SessionOptionValue {
  #[prost(oneof = "OptionValue", tags = "1, 2, 3, 4, 5")]
  pub(crate) option_value: Option<OptionValue>,
}

#[derive(Clone, PartialEq, prost::Oneof)]
pub(crate) enum OptionValue {
  #[prost(string, tag = "1")]
  String(String),
  #[prost(bool, tag = "2")]
  Bool(bool),
  #[prost(sfixed64, tag = "3")]
  Int64(i64),
  #[prost(double, tag = "4")]
  Double(f64),
  #[prost(message, tag = "5")]
  StringList(StringList),
}

#[derive(Clone, PartialEq, Message)]
pub(crate) struct StringList {
  #[prost(string, repeated, tag = "1")]
  pub(crate) values: Vec<String>,
}

#[derive(Clone, PartialEq, Message)]
pub(crate) struct SetSessionOptionsRequest {
  #[prost(map = "string, message", tag = "1")]
  pub(crate) session_options: HashMap<String, SessionOptionValue>,
}

/// The options that were not set, each with why.
#[derive(Clone, PartialEq, Message)]
pub(crate) struct SetSessionOptionsResult {
  #[prost(map = "string, message", tag = "1")]
  pub(crate) errors: HashMap<String, SessionOptionError>,
}

#[derive(Clone, PartialEq, Message)]
pub(crate) struct SessionOptionError {
  /// An `ErrorValue`, which is an int32 on the wire.
  #[prost(int32, tag = "1")]
  pub(crate) value: i32,
}

#[derive(Clone, PartialEq, Message)]
pub(crate) struct GetSessionOptionsResult {
  #[prost(map = "string, message", tag = "1")]
  pub(crate) session_options: HashMap<String, SessionOptionValue>,
}

#[derive(Clone, PartialEq, Message)]
pub(crate) struct CloseSessionResult {
  /// A `Status`, which is an int32 on the wire.
  #[prost(int32, tag = "1")]
  pub(crate) status: i32,
}

/// What names the session of a request: the cookie, or without one the bearer token.
pub(crate) struct SessionRef {
  cookie: Option<String>,
  token: Option<AuthToken>,
}

impl SessionRef {
  /// The session named by `metadata`, sent with `token`.
  pub(crate) fn new(metadata: &MetadataMap, token: Option<AuthToken>) -> Self {
    let cookie = metadata
      .get_all("cookie")
      .iter()
      .filter_map(|header| header.to_str().ok())
      .flat_map(|header| header.split(';'))
      .filter_map(|pair| pair.trim().split_once('='))
      .find(|(name, _)| *name == SESSION_COOKIE)
      .map(|(_, value)| value.trim_matches('"').to_string());
    Self { cookie, token }
  }
}

/// The options of one session.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct SessionOptions {
  pub(crate) catalog: Option<String>,
  pub(crate) schema: Option<String>,
}

/// The session options a request changes: each `None` when it leaves the option alone, and
/// `Some(None)` when it clears it.
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct SessionUpdate {
  pub(crate) catalog: Option<Option<String>>,
  pub(crate) schema: Option<Option<String>>,
}

impl SessionUpdate {
  fn apply(self, options: &mut SessionOptions) {
    if let Some(catalog) = self.catalog {
      options.catalog = catalog;
    }
    if let Some(schema) = self.schema {
      options.schema = schema;
    }
  }
}

/// A request's cookie names a session its caller does not have.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct UnknownSession;

impl From<UnknownSession> for Status {
  fn from(_: UnknownSession) -> Self {
    let status = Status::not_found("session not found; set its options again");
    ErrorReason::new("SESSION_NOT_FOUND", ERROR_DOMAIN).attach(&status)
  }
}

/// A session, which only the principal that created it can use.
struct Session {
  owner: Option<String>,
  options: SessionOptions,
  last_used: Instant,
}

#[derive(Default)]
struct State {
  sessions: HashMap<String, Session>,
  /// The session of each token whose client has not sent the session's cookie.
  by_token: HashMap<AuthToken, String>,
}

impl State {
  /// The id of `owner`'s session that `session` names, if it has one.
  ///
  /// A client that sends the cookie keeps its session to itself: its token alone stops naming it,
  /// so another connection with the same token does not share it.
  fn find(
    &mut self,
    session: &SessionRef,
    owner: &Option<String>,
  ) -> Result<Option<String>, UnknownSession> {
    let Some(id) = &session.cookie else {
      let id = session.token.as_ref().and_then(|t| self.by_token.get(t));
      return Ok(id.filter(|id| self.is_owned(id, owner)).cloned());
    };
    if !self.is_owned(id, owner) {
      return Err(UnknownSession);
    }
    if let Some(token) = &session.token
      && self.by_token.get(token) == Some(id)
    {
      self.by_token.remove(token);
    }
    Ok(Some(id.clone()))
  }

  fn is_owned(&self, id: &str, owner: &Option<String>) -> bool {
    self.sessions.get(id).is_some_and(|s| &s.owner == owner)
  }

  fn remove(&mut self, id: &str) {
    self.sessions.remove(id);
    self.by_token.retain(|_, named| named.as_str() != id);
  }

  /// Drop `owner`'s least recently used session when it holds as many as it may.
  fn make_room(&mut self, owner: &Option<String>) {
    let owned: Vec<(&String, Instant)> = self
      .sessions
      .iter()
      .filter(|(_, session)| &session.owner == owner)
      .map(|(id, session)| (id, session.last_used))
      .collect();
    if owned.len() < MAX_SESSIONS_PER_PRINCIPAL {
      return;
    }
    let oldest = owned.into_iter().min_by_key(|(_, last_used)| *last_used);
    if let Some(id) = oldest.map(|(id, _)| id.clone()) {
      self.remove(&id);
    }
  }
}

/// The sessions clients have open, in this process only.
#[derive(Default)]
pub(crate) struct Sessions {
  state: Mutex<State>,
}

impl Sessions {
  /// Lock the state, even after a panic elsewhere: each change to it is complete before the lock
  /// is dropped.
  fn lock(&self) -> MutexGuard<'_, State> {
    self.state.lock().unwrap_or_else(PoisonError::into_inner)
  }

  /// The options of `owner`'s session, or none set when it has no session.
  ///
  /// # Errors
  ///
  /// Returns [`UnknownSession`] when the cookie names a session `owner` does not have: it was
  /// closed, or the server restarted.
  pub(crate) fn options(
    &self,
    session: &SessionRef,
    owner: &Option<String>,
  ) -> Result<SessionOptions, UnknownSession> {
    let mut state = self.lock();
    let Some(id) = state.find(session, owner)? else {
      return Ok(SessionOptions::default());
    };
    let Some(found) = state.sessions.get_mut(&id) else {
      return Err(UnknownSession);
    };
    found.last_used = Instant::now();
    Ok(found.options.clone())
  }

  /// Change the options of `owner`'s session, or of a new one when its cookie names none. Returns
  /// the cookie to send for a new one.
  ///
  /// A client that sends no cookie gets a new session that starts with the options its token's
  /// session has, so two connections that share a token end up with one each.
  pub(crate) fn update(
    &self,
    session: &SessionRef,
    owner: &Option<String>,
    update: SessionUpdate,
  ) -> Option<String> {
    let mut state = self.lock();
    let found = state.find(session, owner).ok().flatten();
    let mut options = SessionOptions::default();
    if let Some(id) = found
      && let Some(current) = state.sessions.get_mut(&id)
    {
      if session.cookie.is_some() {
        update.apply(&mut current.options);
        current.last_used = Instant::now();
        return None;
      }
      options = current.options.clone();
    }
    update.apply(&mut options);
    state.make_room(owner);
    let id = format!("{:032x}", rand::random::<u128>());
    if session.cookie.is_none()
      && let Some(token) = &session.token
    {
      state.by_token.insert(token.clone(), id.clone());
    }
    let cookie = format!("{SESSION_COOKIE}={id}");
    let created = Session {
      owner: owner.clone(),
      options,
      last_used: Instant::now(),
    };
    state.sessions.insert(id, created);
    Some(cookie)
  }

  /// Forget `owner`'s session.
  ///
  /// # Errors
  ///
  /// Returns [`UnknownSession`] when it has none.
  pub(crate) fn close(
    &self,
    session: &SessionRef,
    owner: &Option<String>,
  ) -> Result<(), UnknownSession> {
    let mut state = self.lock();
    let id = state.find(session, owner)?.ok_or(UnknownSession)?;
    state.remove(&id);
    Ok(())
  }
}

/// The `set-cookie` value that makes a client forget its session.
pub(crate) fn cleared_cookie() -> MetadataValue<Ascii> {
  MetadataValue::from_static(CLEARED_COOKIE)
}

#[cfg(test)]
mod tests {
  use super::*;

  fn named(cookie: Option<&str>, token: Option<&str>) -> SessionRef {
    let mut metadata = MetadataMap::new();
    if let Some(cookie) = cookie {
      metadata.insert("cookie", cookie.parse().unwrap());
    }
    SessionRef::new(&metadata, token.map(AuthToken::new))
  }

  fn schema(name: &str) -> SessionUpdate {
    SessionUpdate {
      schema: Some(Some(name.to_string())),
      ..SessionUpdate::default()
    }
  }

  fn schema_of(sessions: &Sessions, session: &SessionRef, owner: &str) -> Option<String> {
    let options = sessions.options(session, &Some(owner.to_string()));
    options.unwrap().schema
  }

  #[test]
  fn the_session_cookie_is_found_among_others() {
    let mut metadata = MetadataMap::new();
    metadata.append("cookie", "a=1; lb=x".parse().unwrap());
    metadata.append(
      "cookie",
      "b=2; arrow_flight_session_id=\"77\"".parse().unwrap(),
    );
    let session = SessionRef::new(&metadata, None);
    assert_eq!(session.cookie.as_deref(), Some("77"));
    assert_eq!(named(Some("a=1; nonsense"), None).cookie, None);
  }

  #[test]
  fn connections_that_share_a_token_do_not_share_a_session() {
    let sessions = Sessions::default();
    let ada = Some("ada".to_string());
    let token = named(None, Some("t"));
    let first = sessions.update(&token, &ada, schema("one")).unwrap();
    assert_eq!(schema_of(&sessions, &token, "ada").as_deref(), Some("one"));

    // A second connection starts before the first has sent its cookie back.
    let second = sessions.update(&token, &ada, schema("two")).unwrap();
    let first = named(Some(&first), Some("t"));
    let second = named(Some(&second), Some("t"));
    assert_eq!(schema_of(&sessions, &first, "ada").as_deref(), Some("one"));
    assert_eq!(schema_of(&sessions, &second, "ada").as_deref(), Some("two"));
    assert_eq!(schema_of(&sessions, &token, "ada"), None);

    // Changing it with the cookie keeps the session.
    assert_eq!(sessions.update(&first, &ada, schema("three")), None);
    assert_eq!(
      schema_of(&sessions, &first, "ada").as_deref(),
      Some("three")
    );
    assert_eq!(schema_of(&sessions, &second, "ada").as_deref(), Some("two"));
  }

  #[test]
  fn a_client_without_cookies_builds_on_what_it_set() {
    let sessions = Sessions::default();
    let ada = Some("ada".to_string());
    let token = named(None, Some("t"));
    let catalog = SessionUpdate {
      catalog: Some(Some("main".to_string())),
      ..SessionUpdate::default()
    };
    sessions.update(&token, &ada, catalog);
    sessions.update(&token, &ada, schema("one"));
    let options = sessions.options(&token, &ada).unwrap();
    assert_eq!(options.catalog.as_deref(), Some("main"));
    assert_eq!(options.schema.as_deref(), Some("one"));

    let clear = SessionUpdate {
      schema: Some(None),
      ..SessionUpdate::default()
    };
    sessions.update(&token, &ada, clear);
    let options = sessions.options(&token, &ada).unwrap();
    assert_eq!(options.catalog.as_deref(), Some("main"));
    assert_eq!(options.schema, None);

    assert_eq!(sessions.close(&token, &ada), Ok(()));
    assert_eq!(sessions.close(&token, &ada), Err(UnknownSession));
    assert_eq!(
      sessions.options(&token, &ada),
      Ok(SessionOptions::default())
    );
  }

  #[test]
  fn a_session_is_unknown_to_another_principal_and_once_closed() {
    let sessions = Sessions::default();
    let (ada, bob) = (Some("ada".to_string()), Some("bob".to_string()));
    let cookie = sessions
      .update(&named(None, Some("t")), &ada, schema("one"))
      .unwrap();
    let session = named(Some(&cookie), Some("t"));
    assert_eq!(sessions.options(&session, &bob), Err(UnknownSession));
    assert_eq!(sessions.close(&session, &bob), Err(UnknownSession));

    assert_eq!(sessions.close(&session, &ada), Ok(()));
    assert_eq!(sessions.options(&session, &ada), Err(UnknownSession));
    let status = Status::from(UnknownSession);
    assert_eq!(status.code(), tonic::Code::NotFound);

    // Setting an option with the stale cookie starts a session with a cookie of its own.
    let renewed = sessions.update(&session, &ada, schema("two")).unwrap();
    assert_ne!(renewed, cookie);
    let renewed = named(Some(&renewed), Some("t"));
    assert_eq!(
      schema_of(&sessions, &renewed, "ada").as_deref(),
      Some("two")
    );
    assert_eq!(schema_of(&sessions, &named(None, Some("t")), "ada"), None);
  }

  #[test]
  fn a_principal_past_its_limit_loses_its_oldest_session_only() {
    let sessions = Sessions::default();
    let (ada, bob) = (Some("ada".to_string()), Some("bob".to_string()));
    let no_token = named(None, None);
    let bobs = sessions.update(&no_token, &bob, schema("b")).unwrap();
    let oldest = sessions
      .update(&named(None, Some("t")), &ada, schema("a"))
      .unwrap();
    for _ in 0..MAX_SESSIONS_PER_PRINCIPAL {
      sessions.update(&no_token, &ada, schema("a"));
    }
    let oldest = named(Some(&oldest), None);
    assert_eq!(sessions.options(&oldest, &ada), Err(UnknownSession));
    assert!(sessions.lock().by_token.is_empty());
    assert_eq!(
      sessions.lock().sessions.len(),
      MAX_SESSIONS_PER_PRINCIPAL + 1
    );
    assert!(sessions.options(&named(Some(&bobs), None), &bob).is_ok());
  }
}
