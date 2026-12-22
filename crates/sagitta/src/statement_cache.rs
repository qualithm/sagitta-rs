//! Short-lived store for client statements awaiting their `DoGet`.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, Weak};
use std::time::{Duration, Instant, SystemTime};

use arrow_schema::SchemaRef;
use bytes::Bytes;
use metrics::{counter, gauge};
use tracing::{debug, warn};

use crate::error::limit_error;
use crate::interceptor::{InterceptContext, QueryInterception};
use crate::sql::SqlResult;
use crate::ticket_key::{IssuedStatement, TicketKey};

/// Bytes in a statement handle: 128 bits from a CSPRNG.
const HANDLE_LEN: usize = 16;

/// Default time a statement can be redeemed after `GetFlightInfo`.
const DEFAULT_TTL: Duration = Duration::from_secs(5 * 60);

/// Default time an interceptor result is held for its caller.
pub const DEFAULT_INTERCEPTION_HELD_TTL: Duration = Duration::from_secs(15);

/// Default most interceptor results held at once.
pub const DEFAULT_INTERCEPTION_MAX_HELD: usize = 128;

/// Default most Arrow memory held across all interceptor results.
pub const DEFAULT_INTERCEPTION_MAX_HELD_BYTES: usize = 64 * 1024 * 1024;

/// One principal's share of the held-result limits: one part in this many.
const HELD_SHARES: usize = 4;

/// Shortest and longest wait between sweeps for expired entries.
const SWEEP_INTERVAL: (Duration, Duration) = (Duration::from_millis(10), Duration::from_secs(60));

/// Default most statements held for one principal.
const DEFAULT_MAX_STATEMENTS_PER_PRINCIPAL: usize = 1024;

/// Default most SQL text held for one principal.
const DEFAULT_MAX_QUERY_BYTES_PER_PRINCIPAL: usize = 16 * 1024 * 1024;

/// Default most statements held across all principals.
const DEFAULT_MAX_STATEMENTS: usize = 10_000;

/// Default most SQL text held across all principals.
const DEFAULT_MAX_QUERY_BYTES: usize = 256 * 1024 * 1024;

/// Limits on the interceptor results the SQL engine holds between a caller's
/// `GetFlightInfo` and its `DoGet`.
///
/// A result that is not held, or is released, makes `DoGet` consult the
/// interceptor again. A [`QueryInterception::Stream`] holds no Arrow memory
/// until it is redeemed, so only `held_ttl` and `max_held` bound it.
///
/// Each principal's share is a quarter of `max_held` and of `max_held_bytes`. One
/// may hold more while there is room; once a limit is reached, a principal past
/// its share loses its own oldest result first, and never pushes out the results
/// of one within its share.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct InterceptionLimits {
  /// How long a result is held for the caller that produced it.
  pub held_ttl: Duration,
  /// The most results held at once; one is released past this (0 holds none).
  pub max_held: usize,
  /// The most Arrow memory held across all results; some are released past
  /// this, and a result larger than this is not held.
  pub max_held_bytes: usize,
}

impl Default for InterceptionLimits {
  fn default() -> Self {
    Self {
      held_ttl: DEFAULT_INTERCEPTION_HELD_TTL,
      max_held: DEFAULT_INTERCEPTION_MAX_HELD,
      max_held_bytes: DEFAULT_INTERCEPTION_MAX_HELD_BYTES,
    }
  }
}

impl InterceptionLimits {
  /// Whether `count` results of `bytes` in all are more than one principal's share.
  fn over_share(&self, count: usize, bytes: usize) -> bool {
    count > self.max_held.div_ceil(HELD_SHARES) || bytes > self.max_held_bytes.div_ceil(HELD_SHARES)
  }
}

/// Limits on what a [`StatementCache`] holds.
#[derive(Debug, Clone, Copy)]
pub(crate) struct StatementCacheLimits {
  /// Time a statement can be redeemed after it is issued.
  pub ttl: Duration,
  /// Most statements held for one principal; its oldest is dropped past this.
  pub max_statements_per_principal: usize,
  /// Most SQL text held for one principal; its oldest is dropped past this,
  /// and a single statement larger than this is refused.
  pub max_query_bytes_per_principal: usize,
  /// Most statements held across all principals; a new one is refused past this.
  pub max_statements: usize,
  /// Most SQL text held across all principals; a new statement is refused past this.
  pub max_query_bytes: usize,
  /// Limits on held interceptor results.
  pub interception: InterceptionLimits,
}

impl Default for StatementCacheLimits {
  fn default() -> Self {
    Self {
      ttl: DEFAULT_TTL,
      max_statements_per_principal: DEFAULT_MAX_STATEMENTS_PER_PRINCIPAL,
      max_query_bytes_per_principal: DEFAULT_MAX_QUERY_BYTES_PER_PRINCIPAL,
      max_statements: DEFAULT_MAX_STATEMENTS,
      max_query_bytes: DEFAULT_MAX_QUERY_BYTES,
      interception: InterceptionLimits::default(),
    }
  }
}

/// An interceptor result held for the caller that produced it.
struct Held {
  ctx: InterceptContext,
  interception: QueryInterception,
  bytes: usize,
  inserted: Instant,
}

/// The one repeat a `GetFlightInfo` excuses: a `DoGet` that must run its query again takes it, and
/// so does one that sends the whole result, since the next is then a read of its own.
#[derive(Debug, Clone)]
pub(crate) struct Repeat(Arc<AtomicBool>);

impl Repeat {
  pub(crate) fn new() -> Self {
    Self(Arc::new(AtomicBool::new(true)))
  }

  /// Whether it was still there to take.
  pub(crate) fn take(&self) -> bool {
    self.0.swap(false, Ordering::Relaxed)
  }
}

/// A statement issued at `GetFlightInfo`.
struct Entry {
  owner: Option<String>,
  /// The caller's [`InterceptContext::default_schema`] when it was issued.
  default_schema: Option<String>,
  query: String,
  /// Whether an interceptor answered it, so `DoGet` needs its result.
  intercepted: bool,
  /// The result schema `GetFlightInfo` advertised.
  advertised: Option<SchemaRef>,
  repeat: Repeat,
  held: Option<Held>,
  inserted: Instant,
}

/// A statement as its ticket redeems it.
pub(crate) struct Redeemed {
  /// The redeeming caller, with the default schema the statement was issued under.
  pub ctx: InterceptContext,
  pub query: String,
  /// The result schema `GetFlightInfo` advertised.
  pub advertised: Option<SchemaRef>,
  /// `None` for a statement known only from its sealed handle: whether its rows were already sent
  /// is then unknown.
  pub repeat: Option<Repeat>,
  /// The interceptor result held for the caller.
  pub held: Option<QueryInterception>,
}

/// What one principal holds.
#[derive(Default)]
struct Usage {
  statements: usize,
  query_bytes: usize,
  held_count: usize,
  held_bytes: usize,
}

#[derive(Default)]
struct State {
  entries: HashMap<u128, Entry>,
  usage: HashMap<Option<String>, Usage>,
  query_bytes: usize,
  held_bytes: usize,
  held_count: usize,
}

impl State {
  fn remove(&mut self, id: u128) -> Option<Entry> {
    let mut entry = self.entries.remove(&id)?;
    self.drop_held(&mut entry);
    self.query_bytes -= entry.query.len();
    if let Some(usage) = self.usage.get_mut(&entry.owner) {
      usage.statements -= 1;
      usage.query_bytes -= entry.query.len();
      if usage.statements == 0 {
        self.usage.remove(&entry.owner);
      }
    }
    Some(entry)
  }

  /// Release `entry`'s held result from the byte tally and return it.
  fn drop_held(&mut self, entry: &mut Entry) -> Option<Held> {
    let held = entry.held.take()?;
    self.held_bytes -= held.bytes;
    self.held_count -= 1;
    if let Some(usage) = self.usage.get_mut(&entry.owner) {
      usage.held_bytes -= held.bytes;
      usage.held_count -= 1;
    }
    Some(held)
  }

  fn purge_expired(&mut self, now: Instant, limits: &StatementCacheLimits) {
    let expired: Vec<u128> = self
      .entries
      .iter()
      .filter(|(_, e)| now.duration_since(e.inserted) >= limits.ttl)
      .map(|(id, _)| *id)
      .collect();
    for id in expired {
      self.remove(id);
    }
    let stale: Vec<u128> = self
      .entries
      .iter()
      .filter(|(_, e)| {
        let held = e.held.as_ref();
        held.is_some_and(|h| now.duration_since(h.inserted) >= limits.interception.held_ttl)
      })
      .map(|(id, _)| *id)
      .collect();
    counter!("sagitta_interception_cache_expirations_total").increment(stale.len() as u64);
    for id in stale {
      self.release(id);
    }
  }

  /// Drop the oldest statement `owner` holds; `false` when it holds none.
  fn evict_oldest_of(&mut self, owner: &Option<String>) -> bool {
    let oldest = self
      .entries
      .iter()
      .filter(|(_, e)| &e.owner == owner)
      .min_by_key(|(_, e)| e.inserted)
      .map(|(id, _)| *id);
    oldest.is_some_and(|id| self.remove(id).is_some())
  }

  /// Release the interceptor result held with statement `id`, keeping the statement.
  fn release(&mut self, id: u128) {
    if let Some(mut entry) = self.entries.remove(&id) {
      self.drop_held(&mut entry);
      self.entries.insert(id, entry);
    }
  }

  /// The statement with the oldest held result among the owners `of` picks.
  fn oldest_held(&self, of: impl Fn(&Option<String>) -> bool) -> Option<u128> {
    self
      .entries
      .iter()
      .filter_map(|(id, e)| e.held.as_ref().map(|h| (id, &e.owner, h.inserted)))
      .filter(|(_, owner, _)| of(owner))
      .min_by_key(|(_, _, inserted)| *inserted)
      .map(|(id, ..)| *id)
  }

  /// Release held results until `owner` can hold one more of `bytes`: its own
  /// oldest when that takes it past its share, else the oldest of any principal
  /// past its share, else the oldest of all. `false` when it does not fit
  /// without releasing a result of a principal within its share.
  fn make_room(
    &mut self,
    owner: &Option<String>,
    bytes: usize,
    limits: &InterceptionLimits,
  ) -> bool {
    while self.held_count >= limits.max_held || self.held_bytes + bytes > limits.max_held_bytes {
      let over_share = |owner: &Option<String>, count: usize, bytes: usize| {
        self.usage.get(owner).map_or_else(
          || limits.over_share(count, bytes),
          |u| limits.over_share(u.held_count + count, u.held_bytes + bytes),
        )
      };
      let owner_over = over_share(owner, 1, bytes);
      let mut victim = None;
      if owner_over {
        victim = self.oldest_held(|o| o == owner);
      }
      if victim.is_none() {
        victim = self.oldest_held(|o| over_share(o, 0, 0));
      }
      if victim.is_none() && !owner_over {
        victim = self.oldest_held(|_| true);
      }
      let Some(victim) = victim else {
        return false;
      };
      self.release(victim);
      counter!("sagitta_interception_cache_evictions_total").increment(1);
    }
    true
  }

  /// Report what is held now.
  fn publish(&self) {
    gauge!("sagitta_interception_cache_bytes").set(self.held_bytes as f64);
    gauge!("sagitta_interception_cache_entries").set(self.held_count as f64);
  }
}

/// Lock `state`, even after a panic elsewhere: each change to it is complete
/// before the lock is dropped.
fn lock(state: &Mutex<State>) -> MutexGuard<'_, State> {
  state.lock().unwrap_or_else(|e| e.into_inner())
}

/// Drop what expires in `state` on a timer, so an idle server does not keep it
/// until the next statement. `None` outside a tokio runtime.
fn spawn_sweeper(
  state: &Arc<Mutex<State>>,
  limits: StatementCacheLimits,
) -> Option<tokio::task::JoinHandle<()>> {
  let runtime = tokio::runtime::Handle::try_current().ok()?;
  let state = Arc::downgrade(state);
  let (shortest, longest) = SWEEP_INTERVAL;
  let interval = (limits.interception.held_ttl.min(limits.ttl) / 4).clamp(shortest, longest);
  Some(runtime.spawn(async move {
    loop {
      tokio::time::sleep(interval).await;
      let Some(state) = state.upgrade() else {
        return;
      };
      let mut state = lock(&state);
      state.purge_expired(Instant::now(), &limits);
      state.publish();
    }
  }))
}

/// Decode a statement handle into its id.
fn handle_id(handle: &[u8]) -> Option<u128> {
  let bytes: [u8; HANDLE_LEN] = handle.try_into().ok()?;
  Some(u128::from_be_bytes(bytes))
}

/// Releases a held result once its stream has ended. Dropped without
/// [`run`](Self::run), as when the stream fails, it leaves the result held.
pub(crate) struct Completion {
  state: Weak<Mutex<State>>,
  id: u128,
  forget: bool,
}

impl Completion {
  pub(crate) fn run(self) {
    let Some(state) = self.state.upgrade() else {
      return;
    };
    let mut state = lock(&state);
    if self.forget {
      state.remove(self.id);
    } else {
      state.release(self.id);
    }
    state.publish();
  }
}

/// Holds the SQL of each statement issued at `GetFlightInfo` under an
/// unguessable handle, so tickets and logs carry the handle, never the SQL.
///
/// A statement can be redeemed until it expires, only by the principal that
/// issued it; to any other it is unknown. An interceptor result produced at
/// `GetFlightInfo` is held with it for the caller that produced it until it has
/// been streamed to the end; a result that misses (expired, released, streamed or
/// produced under another context) is produced again at `DoGet`.
///
/// Under a [`TicketKey`] a handle from [`issue`](Self::issue) also carries the
/// statement sealed, so a cache with the same key redeems one it does not hold.
pub(crate) struct StatementCache {
  state: Arc<Mutex<State>>,
  limits: StatementCacheLimits,
  key: Option<TicketKey>,
  sweeper: Option<tokio::task::JoinHandle<()>>,
}

impl Drop for StatementCache {
  fn drop(&mut self) {
    if let Some(sweeper) = &self.sweeper {
      sweeper.abort();
    }
  }
}

impl Default for StatementCache {
  fn default() -> Self {
    Self::new(StatementCacheLimits::default())
  }
}

impl StatementCache {
  /// Create a cache with `limits`, swept for expired entries in the background
  /// when called in a tokio runtime.
  pub(crate) fn new(limits: StatementCacheLimits) -> Self {
    let state = Arc::new(Mutex::new(State::default()));
    Self {
      sweeper: spawn_sweeper(&state, limits),
      state,
      limits,
      key: None,
    }
  }

  /// Seal issued statements under `key`, and redeem those sealed under it elsewhere.
  pub(crate) fn with_ticket_key(mut self, key: Option<TicketKey>) -> Self {
    self.key = key;
    self
  }

  /// The key statements are sealed under, if any.
  pub(crate) fn ticket_key(&self) -> Option<TicketKey> {
    self.key.clone()
  }

  /// Hold `query` as [`insert`](Self::insert) does, advertised with `schema`, and
  /// return the handle for its ticket.
  ///
  /// # Errors
  ///
  /// As [`insert`](Self::insert).
  pub(crate) fn issue(
    &self,
    ctx: &InterceptContext,
    query: &str,
    interception: Option<QueryInterception>,
    schema: SchemaRef,
  ) -> SqlResult<Bytes> {
    let id = self.insert(ctx, query, interception)?;
    self.advertise(&id, schema.clone());
    let Some(key) = &self.key else {
      return Ok(id);
    };
    let sealed = key.seal(
      &id,
      &IssuedStatement {
        owner: ctx.principal.clone(),
        query: query.to_string(),
        default_schema: ctx.default_schema.clone(),
        schema,
        issued_at: SystemTime::now(),
      },
    );
    Ok(match sealed {
      Some(sealed) => [&*id, &sealed].concat().into(),
      None => id,
    })
  }

  /// The statement an [`issue`](Self::issue)d `handle` names, for the caller in
  /// `ctx`: the one held here, with any interceptor result held for the caller,
  /// or else the one sealed in the handle. `None` when the handle was not issued
  /// under this cache's key, has expired or was issued to another principal.
  pub(crate) fn redeem_ticket(&self, handle: &[u8], ctx: &InterceptContext) -> Option<Redeemed> {
    let (id, sealed) = handle.split_at_checked(HANDLE_LEN)?;
    let sealed = match (sealed, &self.key) {
      ([], _) => None,
      (sealed, Some(key)) => Some(key.open(id, sealed)?),
      (_, None) => return None,
    };
    let issued_ctx = self.issued_context(id, ctx);
    let issued_as = self.issued_as(id);
    if let Some((query, held)) = self.redeem(id, &issued_ctx)
      && let Some((advertised, repeat)) = issued_as
    {
      return Some(Redeemed {
        ctx: issued_ctx,
        query,
        advertised,
        repeat: Some(repeat),
        held,
      });
    }
    let issued = sealed?;
    if issued.owner != ctx.principal || issued.is_expired(self.limits.ttl) {
      return None;
    }
    let mut ctx = ctx.clone();
    ctx.default_schema = issued.default_schema;
    Some(Redeemed {
      ctx,
      query: issued.query,
      advertised: Some(issued.schema),
      repeat: None,
      held: None,
    })
  }

  /// Hold `query` (and the interceptor result `ctx` produced for it, if any)
  /// and return the handle that redeems it.
  ///
  /// # Errors
  ///
  /// Returns [`Error::ResourceExhausted`](crate::Error::ResourceExhausted) when `query` alone exceeds the
  /// per-principal byte limit, or the cache is full across all principals.
  pub(crate) fn insert(
    &self,
    ctx: &InterceptContext,
    query: &str,
    interception: Option<QueryInterception>,
  ) -> SqlResult<Bytes> {
    if query.len() > self.limits.max_query_bytes_per_principal {
      let message = "statement exceeds the per-principal statement byte limit";
      return Err(limit_error("STATEMENT_TOO_LARGE", message).into());
    }
    let intercepted = interception.is_some();
    let interception = interception.map(QueryInterception::compacted);
    let now = Instant::now();
    let mut state = lock(&self.state);
    state.purge_expired(now, &self.limits);

    let owner = ctx.principal.clone();
    loop {
      let usage = state.usage.get(&owner);
      let full = usage.is_some_and(|u| {
        u.statements >= self.limits.max_statements_per_principal
          || u.query_bytes + query.len() > self.limits.max_query_bytes_per_principal
      });
      if !full || !state.evict_oldest_of(&owner) {
        break;
      }
    }
    if state.entries.len() >= self.limits.max_statements
      || state.query_bytes + query.len() > self.limits.max_query_bytes
    {
      warn!("statement_cache_full");
      return Err(limit_error("TOO_MANY_STATEMENTS", "too many statements awaiting DoGet").into());
    }

    let limits = &self.limits.interception;
    let held = interception.and_then(|interception| {
      let bytes = interception.held_bytes();
      if limits.max_held == 0
        || bytes > limits.max_held_bytes
        || !state.make_room(&owner, bytes, limits)
      {
        debug!(bytes, "interception_not_held");
        counter!("sagitta_interception_cache_oversize_total").increment(1);
        return None;
      }
      Some(Held {
        ctx: ctx.clone(),
        interception,
        bytes,
        inserted: now,
      })
    });

    let mut id = rand::random::<u128>();
    while state.entries.contains_key(&id) {
      id = rand::random::<u128>();
    }
    if let Some(held) = &held {
      state.held_bytes += held.bytes;
      state.held_count += 1;
    }
    state.query_bytes += query.len();
    let usage = state.usage.entry(owner.clone()).or_default();
    usage.statements += 1;
    usage.query_bytes += query.len();
    if let Some(held) = &held {
      usage.held_bytes += held.bytes;
      usage.held_count += 1;
    }
    state.entries.insert(
      id,
      Entry {
        owner,
        default_schema: ctx.default_schema.clone(),
        query: query.to_string(),
        intercepted,
        advertised: None,
        repeat: Repeat::new(),
        held,
        inserted: now,
      },
    );
    state.publish();
    Ok(Bytes::copy_from_slice(&id.to_be_bytes()))
  }

  /// Record the result schema advertised for the statement `handle` names.
  fn advertise(&self, handle: &[u8], schema: SchemaRef) {
    let mut state = lock(&self.state);
    if let Some(id) = handle_id(handle)
      && let Some(entry) = state.entries.get_mut(&id)
    {
      entry.advertised = Some(schema);
    }
  }

  /// The result schema advertised for the statement `handle` names, and its repeat.
  fn issued_as(&self, handle: &[u8]) -> Option<(Option<SchemaRef>, Repeat)> {
    let state = lock(&self.state);
    let entry = state.entries.get(&handle_id(handle)?)?;
    Some((entry.advertised.clone(), entry.repeat.clone()))
  }

  /// `ctx` with the default schema the statement `handle` names was issued under, so it reads the
  /// tables it was planned over whatever session redeems it.
  fn issued_context(&self, handle: &[u8], ctx: &InterceptContext) -> InterceptContext {
    let mut ctx = ctx.clone();
    let state = lock(&self.state);
    if let Some(entry) = handle_id(handle).and_then(|id| state.entries.get(&id)) {
      ctx.default_schema.clone_from(&entry.default_schema);
    }
    ctx
  }

  /// Release every result held for `owner`, after a write of its own: what was
  /// built before the write no longer shows what a query would return.
  pub(crate) fn release_held(&self, owner: &Option<String>) {
    let mut state = lock(&self.state);
    while let Some(id) = state.oldest_held(|o| o == owner) {
      state.release(id);
    }
    state.publish();
  }

  /// Forget the statement `handle` names, if any.
  pub(crate) fn discard(&self, handle: &[u8]) {
    if let Some(id) = handle_id(handle) {
      let mut state = lock(&self.state);
      state.remove(id);
      state.publish();
    }
  }

  /// The SQL `handle` names, and the interceptor result held for `ctx` with
  /// it. Built rows stay held, so a stream of them that breaks can be started
  /// again, until their [`completion`](Self::completion) or their TTL; a
  /// stream is taken. `None` when the handle is unknown, expired or was issued
  /// to another principal.
  pub(crate) fn redeem(
    &self,
    handle: &[u8],
    ctx: &InterceptContext,
  ) -> Option<(String, Option<QueryInterception>)> {
    let id = handle_id(handle)?;
    let now = Instant::now();
    let mut state = lock(&self.state);
    state.purge_expired(now, &self.limits);
    if state.entries.get(&id)?.owner != ctx.principal {
      return None;
    }
    let mut entry = state.entries.remove(&id)?;
    let held = match &entry.held {
      Some(held) if &held.ctx == ctx => match held.interception.replay() {
        Some(again) => Some(again),
        None => state.drop_held(&mut entry).map(|h| h.interception),
      },
      Some(_) => {
        warn!(principal = ?ctx.principal, "interception_handle_caller_mismatch");
        None
      }
      None => None,
    };
    if held.is_some() {
      counter!("sagitta_interception_cache_hits_total").increment(1);
    } else if entry.intercepted {
      counter!("sagitta_interception_cache_misses_total").increment(1);
    }
    let query = entry.query.clone();
    state.entries.insert(id, entry);
    state.publish();
    Some((query, held))
  }

  /// What to do once the result held for the statement `handle` names has been sent whole: release
  /// it, and forget the statement too when `forget` is set.
  pub(crate) fn completion(&self, handle: &[u8], forget: bool) -> Option<Completion> {
    let (id, _) = handle.split_at_checked(HANDLE_LEN)?;
    Some(Completion {
      state: Arc::downgrade(&self.state),
      id: handle_id(id)?,
      forget,
    })
  }

  /// The limits on what is held.
  pub(crate) fn limits(&self) -> StatementCacheLimits {
    self.limits
  }

  /// The limits on held interceptor results.
  #[cfg(test)]
  pub(crate) fn interception_limits(&self) -> InterceptionLimits {
    self.limits.interception
  }

  /// Number of statements currently held.
  #[cfg(test)]
  pub(crate) fn len(&self) -> usize {
    self.state.lock().unwrap().entries.len()
  }

  /// Number of interceptor results currently held.
  #[cfg(test)]
  pub(crate) fn held_len(&self) -> usize {
    let state = self.state.lock().unwrap();
    state.entries.values().filter(|e| e.held.is_some()).count()
  }
}

#[cfg(test)]
mod tests {
  use std::sync::Arc;

  use arrow_array::{Int64Array, RecordBatch};
  use arrow_schema::{DataType, Field, Schema};
  use datafusion::physical_plan::memory::MemoryStream;

  use super::*;

  fn interception(rows: i64) -> QueryInterception {
    let schema = Arc::new(Schema::new(vec![Field::new("n", DataType::Int64, false)]));
    let batch = RecordBatch::try_new(
      schema.clone(),
      vec![Arc::new(Int64Array::from_iter_values(0..rows))],
    )
    .unwrap();
    QueryInterception::Batches {
      schema,
      batches: vec![batch],
    }
  }

  /// The reason a client gets for `err`, which is a limit it went over.
  fn reason(err: crate::SqlError) -> String {
    use tonic_types::StatusExt;

    let status = tonic::Status::from(err);
    assert_eq!(status.code(), tonic::Code::ResourceExhausted, "{status}");
    status.get_details_error_info().unwrap().reason
  }

  fn user(name: &str) -> InterceptContext {
    InterceptContext {
      principal: Some(name.to_string()),
      read_only: false,
      ..InterceptContext::default()
    }
  }

  fn rows(held: Option<QueryInterception>) -> Option<usize> {
    held.map(|h| h.total_records() as usize)
  }

  #[test]
  fn test_handle_is_random_and_carries_no_sql() {
    let cache = StatementCache::default();
    let sql = "SELECT secret FROM accounts";
    let first = cache.insert(&user("alice"), sql, None).unwrap();
    let second = cache.insert(&user("alice"), sql, None).unwrap();
    assert_eq!(first.len(), HANDLE_LEN);
    assert_ne!(first, second);
    for handle in [&first, &second] {
      assert!(!handle.windows(6).any(|w| w == b"SELECT"));
      assert!(!String::from_utf8_lossy(handle).contains("secret"));
    }
    assert_eq!(cache.redeem(&first, &user("alice")).unwrap().0, sql);
  }

  #[test]
  fn test_unknown_or_malformed_handle_misses() {
    let cache = StatementCache::default();
    cache.insert(&user("alice"), "SELECT 1", None).unwrap();
    assert!(cache.redeem(b"SELECT 1", &user("alice")).is_none());
    assert!(cache.redeem(&[0; HANDLE_LEN], &user("alice")).is_none());
  }

  #[test]
  fn test_held_result_is_its_callers_until_streamed_whole() {
    let cache = StatementCache::default();
    let handle = cache
      .insert(&user("alice"), "SELECT 1", Some(interception(3)))
      .unwrap();

    // Another principal does not see the statement at all.
    assert!(cache.redeem(&handle, &user("mallory")).is_none());
    assert!(
      cache
        .redeem(&handle, &InterceptContext::default())
        .is_none()
    );
    // The same principal under another context gets the statement, not the result.
    let mut read_only = user("alice");
    read_only.read_only = true;
    assert!(cache.redeem(&handle, &read_only).unwrap().1.is_none());

    let alice = user("alice");
    // Its caller gets the result again until a stream of it ends.
    assert_eq!(rows(cache.redeem(&handle, &alice).unwrap().1), Some(3));
    drop(cache.completion(&handle, false));
    assert_eq!(rows(cache.redeem(&handle, &alice).unwrap().1), Some(3));
    cache.completion(&handle, false).unwrap().run();
    assert!(cache.redeem(&handle, &alice).unwrap().1.is_none());
    assert_eq!(cache.held_len(), 0);
    assert_eq!(cache.len(), 1);
  }

  #[test]
  fn test_completion_can_forget_the_statement() {
    let cache = StatementCache::default();
    let handle = cache
      .insert(&user("alice"), "SELECT 1", Some(interception(1)))
      .unwrap();
    assert_eq!(
      rows(cache.redeem(&handle, &user("alice")).unwrap().1),
      Some(1)
    );
    cache.completion(&handle, true).unwrap().run();
    assert!(cache.redeem(&handle, &user("alice")).is_none());
    assert_eq!(cache.len(), 0);
  }

  #[test]
  fn test_a_sealed_statement_expires() {
    let key = crate::TicketKey::new(&[3; 32]).unwrap();
    let schema = interception(1).schema();
    let issuer = StatementCache::default().with_ticket_key(Some(key.clone()));
    let handle = issuer
      .issue(&user("alice"), "SELECT 1", None, schema)
      .unwrap();
    let redeemed = |ttl| {
      let limits = StatementCacheLimits {
        ttl,
        ..StatementCacheLimits::default()
      };
      StatementCache::new(limits)
        .with_ticket_key(Some(key.clone()))
        .redeem_ticket(&handle, &user("alice"))
        .map(|r| r.query)
    };
    assert_eq!(redeemed(DEFAULT_TTL).as_deref(), Some("SELECT 1"));
    assert_eq!(redeemed(Duration::ZERO), None);
  }

  #[test]
  fn test_statements_expire() {
    let cache = StatementCache::new(StatementCacheLimits {
      ttl: Duration::ZERO,
      ..StatementCacheLimits::default()
    });
    let handle = cache.insert(&user("alice"), "SELECT 1", None).unwrap();
    assert!(cache.redeem(&handle, &user("alice")).is_none());
    assert_eq!(cache.len(), 0);
  }

  #[test]
  fn test_held_results_expire_before_their_statement() {
    let cache = StatementCache::new(StatementCacheLimits {
      interception: InterceptionLimits {
        held_ttl: Duration::ZERO,
        ..InterceptionLimits::default()
      },
      ..StatementCacheLimits::default()
    });
    let handle = cache
      .insert(&user("alice"), "SELECT 1", Some(interception(1)))
      .unwrap();
    let (query, held) = cache.redeem(&handle, &user("alice")).unwrap();
    assert_eq!(query, "SELECT 1");
    assert!(held.is_none());
  }

  #[test]
  fn test_statement_limit_evicts_the_principals_oldest() {
    let cache = StatementCache::new(StatementCacheLimits {
      max_statements_per_principal: 2,
      ..StatementCacheLimits::default()
    });
    let bob = cache.insert(&user("bob"), "q0", None).unwrap();
    let first = cache.insert(&user("a"), "q1", None).unwrap();
    let second = cache.insert(&user("a"), "q2", None).unwrap();
    let third = cache.insert(&user("a"), "q3", None).unwrap();
    assert_eq!(cache.len(), 3);
    assert!(cache.redeem(&first, &user("a")).is_none());
    assert!(cache.redeem(&second, &user("a")).is_some());
    assert!(cache.redeem(&third, &user("a")).is_some());
    assert!(cache.redeem(&bob, &user("bob")).is_some());
  }

  #[test]
  fn test_query_byte_limit_evicts_the_principals_oldest() {
    let cache = StatementCache::new(StatementCacheLimits {
      max_query_bytes_per_principal: 10,
      ..StatementCacheLimits::default()
    });
    let first = cache.insert(&user("a"), "SELECT", None).unwrap();
    let second = cache.insert(&user("a"), "SELECT", None).unwrap();
    assert!(cache.redeem(&first, &user("a")).is_none());
    assert!(cache.redeem(&second, &user("a")).is_some());
  }

  #[test]
  fn test_held_byte_limit() {
    let one = interception(1000);
    let size = one.held_bytes();
    let cache = StatementCache::new(StatementCacheLimits {
      interception: InterceptionLimits {
        max_held_bytes: size + size / 2,
        ..InterceptionLimits::default()
      },
      ..StatementCacheLimits::default()
    });

    // Too large on its own: the statement is held, the result is not.
    let big = cache
      .insert(&user("a"), "big", Some(interception(100_000)))
      .unwrap();
    assert!(cache.redeem(&big, &user("a")).unwrap().1.is_none());

    let first = cache.insert(&user("a"), "q1", Some(one)).unwrap();
    let second = cache
      .insert(&user("a"), "q2", Some(interception(1000)))
      .unwrap();
    assert_eq!(cache.held_len(), 1);
    assert!(cache.redeem(&first, &user("a")).unwrap().1.is_none());
    assert!(cache.redeem(&second, &user("a")).unwrap().1.is_some());
  }

  #[test]
  fn test_held_count_limit_releases_the_oldest() {
    let cache = StatementCache::new(StatementCacheLimits {
      interception: InterceptionLimits {
        max_held: 2,
        ..InterceptionLimits::default()
      },
      ..StatementCacheLimits::default()
    });
    let first = cache
      .insert(&user("a"), "q1", Some(interception(1)))
      .unwrap();
    let second = cache
      .insert(&user("a"), "q2", Some(interception(2)))
      .unwrap();
    let third = cache
      .insert(&user("a"), "q3", Some(interception(3)))
      .unwrap();
    assert_eq!(cache.held_len(), 2);
    assert!(cache.redeem(&first, &user("a")).unwrap().1.is_none());
    assert_eq!(rows(cache.redeem(&second, &user("a")).unwrap().1), Some(2));
    assert_eq!(rows(cache.redeem(&third, &user("a")).unwrap().1), Some(3));
  }

  fn held_cache(limits: InterceptionLimits) -> StatementCache {
    StatementCache::new(StatementCacheLimits {
      interception: limits,
      ..StatementCacheLimits::default()
    })
  }

  fn is_held(cache: &StatementCache, handle: &[u8], name: &str) -> bool {
    cache.redeem(handle, &user(name)).unwrap().1.is_some()
  }

  #[test]
  fn test_a_full_cache_evicts_the_principal_past_its_share() {
    // One result is each principal's share.
    let cache = held_cache(InterceptionLimits {
      max_held: 4,
      ..InterceptionLimits::default()
    });
    let insert = |name: &str| {
      cache
        .insert(&user(name), "q", Some(interception(1)))
        .unwrap()
    };
    let alice = insert("alice");
    let bob: Vec<_> = (0..4).map(|_| insert("bob")).collect();
    // Bob's fourth pushed out his own first; carol, within her share, pushes out his second.
    let carol = insert("carol");
    assert_eq!(cache.held_len(), 4);
    assert!(is_held(&cache, &alice, "alice"));
    assert!(is_held(&cache, &carol, "carol"));
    let held: Vec<bool> = bob.iter().map(|h| is_held(&cache, h, "bob")).collect();
    assert_eq!(held, [false, false, true, true]);
  }

  #[test]
  fn test_a_result_past_its_owners_share_never_evicts_one_within() {
    let size = interception(1000).held_bytes();
    let cache = held_cache(InterceptionLimits {
      max_held_bytes: size * 4,
      ..InterceptionLimits::default()
    });
    let alice = cache
      .insert(&user("alice"), "q", Some(interception(1000)))
      .unwrap();
    let bob = cache
      .insert(&user("bob"), "q", Some(interception(4000)))
      .unwrap();
    assert!(!is_held(&cache, &bob, "bob"));
    assert!(is_held(&cache, &alice, "alice"));
  }

  #[test]
  fn test_principals_within_their_shares_give_way_oldest_first() {
    let cache = held_cache(InterceptionLimits {
      max_held: 2,
      ..InterceptionLimits::default()
    });
    let handles: Vec<_> = ["a", "b", "c"]
      .map(|name| {
        let handle = cache.insert(&user(name), "q", Some(interception(1)));
        (name, handle.unwrap())
      })
      .into();
    let held: Vec<bool> = handles
      .iter()
      .map(|(name, handle)| is_held(&cache, handle, name))
      .collect();
    assert_eq!(held, [false, true, true]);
  }

  #[test]
  fn test_a_slice_is_charged_for_its_own_rows() {
    let QueryInterception::Batches { schema, batches } = interception(100_000) else {
      unreachable!()
    };
    let slice = |offset| batches[0].slice(offset, 10);
    let result = QueryInterception::Batches {
      schema: schema.clone(),
      batches: vec![slice(0), slice(50_000)],
    };
    assert!(result.held_bytes() >= 800_000);
    assert!(
      result.held_bytes() < 1_600_000,
      "a shared buffer counts once"
    );

    let cache = held_cache(InterceptionLimits::default());
    let handle = cache.insert(&user("a"), "q", Some(result)).unwrap();
    assert!(cache.state.lock().unwrap().held_bytes < 4_096);
    let held = cache.redeem(&handle, &user("a")).unwrap().1.unwrap();
    let QueryInterception::Batches { batches: held, .. } = held else {
      unreachable!()
    };
    assert_eq!(held, [slice(0), slice(50_000)]);

    // A batch whose rows fill its buffers is held as it is.
    let whole = QueryInterception::Batches { schema, batches };
    let bytes = whole.held_bytes();
    assert_eq!(whole.compacted().held_bytes(), bytes);
  }

  #[tokio::test]
  async fn test_expired_results_are_dropped_with_no_further_call() {
    let cache = StatementCache::new(StatementCacheLimits {
      interception: InterceptionLimits {
        held_ttl: Duration::from_millis(20),
        ..InterceptionLimits::default()
      },
      ..StatementCacheLimits::default()
    });
    cache
      .insert(&user("a"), "q", Some(interception(1000)))
      .unwrap();
    for _ in 0..100 {
      if cache.held_len() == 0 {
        break;
      }
      tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let state = cache.state.lock().unwrap();
    assert_eq!((state.held_count, state.held_bytes), (0, 0));
    assert_eq!(state.entries.len(), 1, "the statement outlives its result");
  }

  #[test]
  fn test_cache_metrics() {
    use metrics_util::debugging::{DebugValue, DebuggingRecorder};

    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let values = || -> HashMap<String, f64> {
      let metrics = snapshotter.snapshot().into_vec();
      metrics
        .into_iter()
        .map(|(key, _, _, value)| {
          let name = key
            .key()
            .name()
            .trim_start_matches("sagitta_interception_cache_");
          let value = match value {
            DebugValue::Counter(n) => n as f64,
            DebugValue::Gauge(n) => n.into_inner(),
            DebugValue::Histogram(_) => unreachable!(),
          };
          (name.to_string(), value)
        })
        .collect()
    };
    let size = interception(1000).held_bytes();
    metrics::with_local_recorder(&recorder, || {
      let cache = held_cache(InterceptionLimits {
        max_held: 1,
        max_held_bytes: size,
        ..InterceptionLimits::default()
      });
      let a = user("a");
      let insert = |rows| cache.insert(&a, "q", Some(interception(rows))).unwrap();
      let first = insert(1000);
      assert_eq!(values()["bytes"], size as f64);
      let second = insert(1000);
      assert_eq!(values()["evictions_total"], 1.0);
      assert!(cache.redeem(&first, &a).unwrap().1.is_none());
      assert!(cache.redeem(&second, &a).unwrap().1.is_some());
      cache.completion(&second, false).unwrap().run();
      let plain = cache.insert(&a, "q", None).unwrap();
      assert!(cache.redeem(&plain, &a).unwrap().1.is_none());
      let after = values();
      assert_eq!(
        after["misses_total"], 1.0,
        "only an intercepted query misses"
      );
      assert_eq!(after["hits_total"], 1.0);
      assert_eq!((after["bytes"], after["entries"]), (0.0, 0.0));
      insert(100_000);
      assert_eq!(values()["oversize_total"], 1.0);

      let expiring = held_cache(InterceptionLimits {
        held_ttl: Duration::ZERO,
        ..InterceptionLimits::default()
      });
      let handle = expiring.insert(&a, "q", Some(interception(1))).unwrap();
      assert!(expiring.redeem(&handle, &a).unwrap().1.is_none());
      assert_eq!(values()["expirations_total"], 1.0);
    });
  }

  #[test]
  fn test_release_held_drops_only_the_owners_results() {
    let cache = StatementCache::default();
    let mut handles = Vec::new();
    for name in ["a", "a", "b"] {
      let handle = cache.insert(&user(name), "q", Some(interception(1)));
      handles.push((name, handle.unwrap()));
    }
    cache.release_held(&user("a").principal);
    assert_eq!(cache.held_len(), 1);
    assert_eq!(cache.len(), 3);
    let (name, handle) = &handles[2];
    assert!(cache.redeem(handle, &user(name)).unwrap().1.is_some());
    cache.completion(handle, false).unwrap().run();
    let state = cache.state.lock().unwrap();
    assert_eq!((state.held_count, state.held_bytes), (0, 0));
  }

  #[test]
  fn test_zero_max_held_holds_nothing() {
    let cache = StatementCache::new(StatementCacheLimits {
      interception: InterceptionLimits {
        max_held: 0,
        ..InterceptionLimits::default()
      },
      ..StatementCacheLimits::default()
    });
    let handle = cache
      .insert(&user("a"), "q", Some(interception(1)))
      .unwrap();
    assert_eq!(cache.held_len(), 0);
    assert_eq!(cache.redeem(&handle, &user("a")).unwrap().0, "q");
  }

  #[test]
  fn test_stream_is_held_whatever_the_byte_limit() {
    let cache = StatementCache::new(StatementCacheLimits {
      interception: InterceptionLimits {
        max_held_bytes: 0,
        ..InterceptionLimits::default()
      },
      ..StatementCacheLimits::default()
    });
    let schema = Arc::new(Schema::new(vec![Field::new("n", DataType::Int64, false)]));
    let stream = QueryInterception::Stream(Box::pin(
      MemoryStream::try_new(vec![], schema, None).unwrap(),
    ));
    let handle = cache.insert(&user("a"), "q", Some(stream)).unwrap();
    let held = cache.redeem(&handle, &user("a")).unwrap().1;
    assert!(matches!(held, Some(QueryInterception::Stream(_))));
    // It can be read only once, so it is not held any longer.
    assert!(cache.redeem(&handle, &user("a")).unwrap().1.is_none());
    assert_eq!(cache.held_len(), 0);
  }

  #[test]
  fn test_held_results_expire_with_their_statement() {
    let cache = StatementCache::new(StatementCacheLimits {
      ttl: Duration::ZERO,
      ..StatementCacheLimits::default()
    });
    cache
      .insert(&user("a"), "q", Some(interception(1)))
      .unwrap();
    // The next insert purges the expired statement and its held result.
    cache.insert(&user("a"), "q2", None).unwrap();
    assert_eq!(cache.held_len(), 0);
    let state = cache.state.lock().unwrap();
    assert_eq!((state.held_count, state.held_bytes), (0, 0));
  }

  #[test]
  fn test_other_principal_cannot_redeem() {
    let cache = StatementCache::default();
    let handle = cache.insert(&user("alice"), "SELECT 1", None).unwrap();
    assert!(cache.redeem(&handle, &user("bob")).is_none());
    assert_eq!(cache.redeem(&handle, &user("alice")).unwrap().0, "SELECT 1");
  }

  #[test]
  fn test_oversized_statement_is_refused_without_evicting() {
    let cache = StatementCache::new(StatementCacheLimits {
      max_query_bytes_per_principal: 8,
      ..StatementCacheLimits::default()
    });
    let kept = cache.insert(&user("a"), "SELECT 1", None).unwrap();
    let err = cache.insert(&user("a"), "SELECT 12345", None).unwrap_err();
    assert_eq!(reason(err), "STATEMENT_TOO_LARGE");
    assert!(cache.redeem(&kept, &user("a")).is_some());
  }

  #[test]
  fn test_global_statement_limit_refuses_without_evicting_others() {
    let cache = StatementCache::new(StatementCacheLimits {
      max_statements: 2,
      ..StatementCacheLimits::default()
    });
    let a = cache.insert(&user("a"), "q1", None).unwrap();
    let b = cache.insert(&user("b"), "q2", None).unwrap();
    let err = cache.insert(&user("c"), "q3", None).unwrap_err();
    assert_eq!(reason(err), "TOO_MANY_STATEMENTS");
    assert!(cache.redeem(&a, &user("a")).is_some());
    assert!(cache.redeem(&b, &user("b")).is_some());

    // Freeing a slot lets a new statement in.
    cache.discard(&a);
    assert!(cache.insert(&user("c"), "q3", None).is_ok());
  }

  #[test]
  fn test_global_byte_limit_refuses_without_evicting_others() {
    let cache = StatementCache::new(StatementCacheLimits {
      max_query_bytes: 10,
      ..StatementCacheLimits::default()
    });
    let a = cache.insert(&user("a"), "SELECT", None).unwrap();
    let err = cache.insert(&user("b"), "SELECT", None).unwrap_err();
    assert_eq!(reason(err), "TOO_MANY_STATEMENTS");
    assert!(cache.redeem(&a, &user("a")).is_some());
    assert!(cache.insert(&user("b"), "SEL", None).is_ok());
  }

  #[test]
  fn test_discard_ignores_malformed_handles() {
    let cache = StatementCache::default();
    let handle = cache.insert(&user("a"), "q", None).unwrap();
    cache.discard(b"short");
    assert_eq!(cache.len(), 1);
    cache.discard(&handle);
    assert_eq!(cache.len(), 0);
  }

  #[test]
  fn test_handle_id_refuses_non_ascii_and_wrong_length_bytes() {
    assert!(handle_id("é".repeat(8).as_bytes()).is_some());
    assert_eq!(handle_id("abcdefghijklmnoé".as_bytes()), None);
    assert_eq!(handle_id(&[0xff; 17]), None);
    assert_eq!(handle_id(&[]), None);
  }
}
