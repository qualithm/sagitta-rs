# Sagitta

[![CI](https://github.com/qualithm/sagitta-rs/actions/workflows/ci.yaml/badge.svg)](https://github.com/qualithm/sagitta-rs/actions/workflows/ci.yaml)
[![codecov](https://codecov.io/gh/qualithm/sagitta-rs/graph/badge.svg)](https://codecov.io/gh/qualithm/sagitta-rs)
[![Crates.io](https://img.shields.io/crates/v/sagitta)](https://crates.io/crates/sagitta)
[![docs.rs](https://docs.rs/sagitta/badge.svg)](https://docs.rs/sagitta)

Rust framework for building analytical data services on Arrow Flight and DataFusion.

## Features

- **Arrow Flight & Flight SQL** — all RPC methods (Handshake, ListFlights, GetFlightInfo, GetSchema,
  DoGet, DoPut, DoExchange, DoAction, ListActions, PollFlightInfo), and the Flight SQL commands and
  actions [listed below](#flight-sql-coverage)
- **SQL via DataFusion** — DDL (CREATE/DROP/ALTER TABLE, CREATE/DROP VIEW, CREATE/DROP SCHEMA), DML
  (INSERT, UPDATE, DELETE, MERGE), queries (joins, subqueries, CTEs, window functions, aggregates),
  and prepared statements. Every statement commits on its own: transactions and savepoints are
  refused with `UNIMPLEMENTED`, and SqlInfo advertises no transaction support
- **Pluggable storage** — implement the `Store` trait for custom backends; ships with an in-memory
  store
- **Pluggable authentication** — implement `UserStore` for custom identity providers; ships with
  basic auth and bearer tokens. A request without a bearer token that presents an mTLS client
  certificate gets the user `UserStore::user_for_certificate` returns, or is refused; the default
  recognises no certificate, so `ca_path` alone only gates the transport. Handshake still needs
  credentials, so a client that always handshakes first cannot use certificate-only auth.
  Handshake checks credentials through `UserStore::authenticate_from`, which also receives the
  caller's socket address (`None` without one, such as over a Unix socket), so a store can key
  failure backoff on the peer; the default ignores it and calls `authenticate`. A store that
  overrides `UserStore::try_authenticate_from` can refuse a handshake with its own error, such as
  `RESOURCE_EXHAUSTED` while it sheds load, so the client backs off rather than treating it as bad
  credentials
- **Custom actions** — extend `DoAction`/`ListActions` with application-specific handlers via the
  `CustomAction` trait
- **TLS & mTLS** — optional transport security with configurable client certificate requirements
- **Configuration** — a TOML file read from the `SAGITTA_CONFIG` path or `./sagitta.toml`;
  unknown keys and invalid values are refused at load
- **Observability** — structured logging via `tracing`, health checks, graceful shutdown on
  SIGTERM or SIGINT, or on an embedder's own signal via `serve_with_shutdown`

## Installation

```toml
# Cargo.toml
[dependencies]
sagitta = "0.30"
```

See the [changelog](CHANGELOG.md) for what each version changed and how to move to it.

## Quick Start

```bash
cargo build --release

# Copy and edit configuration (or skip to use defaults)
cp sagitta.example.toml sagitta.toml

cargo run -p sagitta
```

The server listens on `0.0.0.0:50051` by default. Add a `[[users]]` entry to `sagitta.toml` to sign
in (see [Users](#users)); for local testing, `enable_test_users = true` with
`SAGITTA_TEST_ADMIN_PASSWORD` set installs a test admin instead.

## Usage

Add `sagitta` as a dependency and use `Sagitta` to build a custom server. `InMemoryUserStore` is
for development and tests only: it keeps plaintext passwords in memory. In production, implement
`UserStore` against your identity provider.

```rust,no_run
use std::sync::Arc;

use sagitta::{AccessLevel, Config, InMemoryUserStore, MemoryStore, Sagitta, UserStore};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let store = Arc::new(MemoryStore::new());

    let mut users = InMemoryUserStore::new();
    users.add_user("alice", "secret", AccessLevel::FullAccess);
    let user_store: Arc<dyn UserStore> = Arc::new(users);

    Sagitta::builder()
        .config(Config::default())
        .store(store)
        .user_store(user_store)
        .serve()
        .await
}
```

### Embedding

An embedder brings its own parts to `Sagitta::builder()`:

- **`Store`** holds the data. `Store::ingest_with_context` receives the caller with each path
  `DoPut`, and `Store::for_caller` returns the store a caller reads through
  (see [Per-caller stores](#per-caller-stores)). To test yours against the documented contract,
  enable the `testing` feature and call `sagitta::testing::check_store`.
- **`StatementInterceptor`** sees a Flight SQL statement before the engine runs it, ad hoc or
  prepared, and may refuse it, answer it or let it through.
- **`SessionExtension`** registers SQL functions and optimizer rules on the engine's session once,
  when the server is built.
- **`UserStore`**, `CustomAction` and `ExchangeHandler` cover sign-in, actions and `DoExchange`.

An interceptor does not see a call that carries no SQL statement: `ListFlights`, `GetFlightInfo`,
`GetSchema` and `DoGet` on a path, a path `DoPut`, `DoExchange`, the Flight SQL metadata commands
such as `GetTables`, and custom actions. Refuse those in the store `Store::for_caller` returns,
`Store::authorize_put` or the handler itself.

The metrics to watch are [listed below](#metrics), with their labels.

The default `cli` feature is for the `sagitta` binary. A crate that embeds the server can leave it
out, and sets up its own logging:

```toml
sagitta = { version = "0.33", default-features = false, features = ["tls-ring"] }
```

`tls-ring` and `tls-aws-lc` choose the crypto library TLS uses, `ring` or `aws-lc-rs`. A build needs
one, and only one, or rustls has no default. With `tls-aws-lc` the server also takes post-quantum key
exchange (`X25519MLKEM768`) from clients that offer it.

### Crates

| Crate     | Purpose                                    |
| --------- | ------------------------------------------ |
| `sagitta` | Arrow Flight SQL server library and binary |

### Configuration

See [sagitta.example.toml](sagitta.example.toml) for all options:

| Section      | Key                                     | Default         | Description                                                                        |
| ------------ | --------------------------------------- | --------------- | ---------------------------------------------------------------------------------- |
| _(root)_     | `listen_addr`                           | `0.0.0.0:50051` | Server listen address                                                              |
| _(root)_     | `catalog_name`                          | `default`       | Catalog name for SQL queries                                                       |
| _(root)_     | `default_schema`                        | `public`        | Default schema name                                                                |
| _(root)_     | `enable_test_fixtures`                  | `false`         | Load test datasets; installs no users                                              |
| _(root)_     | `enable_test_users`                     | `false`         | Install test users `admin`/`reader` (warns; see below); tests and local use only   |
| _(root)_     | `enable_demo_rpcs`                      | `false`         | Serve DoExchange `exchange/echo` and `exchange/store/...` and the `echo`/`error` actions |
| `[[users]]`  | `username`                              | —               | A user the server signs in (see below)                                             |
| `[[users]]`  | `password_hash`                         | —               | The user's Argon2 password hash, PHC string format                                 |
| `[[users]]`  | `access`                                | `read_only`     | `read_only` or `full_access`                                                       |
| `[logging]`  | `level`                                 | `info`          | Log level (trace/debug/info/warn/error)                                            |
| `[logging]`  | `format`                                | `pretty`        | Log format (`pretty` or `json`)                                                    |
| `[server]`   | `shutdown_timeout_secs`                 | `30`            | Longest wait for in-flight calls once shutdown starts (0 = no wait)                |
| `[server]`   | `tcp_keepalive_secs`                    | `60`            | Idle seconds before TCP keepalive probes start (0 to disable)                      |
| `[server]`   | `http2_keepalive_interval_secs`         | `30`            | Seconds between HTTP/2 PINGs to each client (0 to disable)                         |
| `[server]`   | `http2_keepalive_timeout_secs`          | `10`            | Seconds to wait for a PING answer before closing the connection                    |
| `[server]`   | `max_connections`                       | `0`             | Max concurrent connections (0 = unlimited); under TLS, counted from accept         |
| `[server]`   | `max_connection_age_secs`               | `300`           | Seconds before GOAWAY makes a client reconnect (0 to disable)                      |
| `[server]`   | `canonical_types`                       | `true`          | Send view columns as plain types, for clients without view support                 |
| `[server]`   | `max_decompressed_message_bytes`        | `268435456`     | Most one Arrow IPC message may decompress or expand to                             |
| `[server]`   | `max_decoded_stream_bytes`              | `0`             | Most a DoPut, DoExchange or parameter stream may expand to (0 = above + 64x sent)  |
| `[server]`   | `max_concurrent_authentications`        | CPU count       | Most handshakes checking passwords at once; the rest wait                          |
| `[server]`   | `max_authentication_wait_ms`            | `10000`         | Longest a handshake waits for that, then `RESOURCE_EXHAUSTED` (0 = no limit)       |
| `[server]`   | `max_concurrent_streams`                | `200`           | Most HTTP/2 streams per connection; the client holds further calls (0 = 1)         |
| `[server]`   | `max_concurrent_requests_per_connection` | `200`           | Calls per connection whose handler has not returned (0 = 1); keep ≥ `max_concurrent_streams` |
| `[server]`   | `load_shed`                             | `true`          | Refuse a call over that limit at once with `RESOURCE_EXHAUSTED` (not retried)      |
| `[server]`   | `http2_max_pending_accept_reset_streams` | `20`            | Most client-reset streams pending accept before the connection closes (0 = 1)      |
| `[server]`   | `http2_max_local_error_reset_streams`   | `1024`          | Most streams the server resets for errors before closing the connection (0 = 1)    |
| `[server]`   | `max_decoding_message_size_bytes`       | `4194304`       | Largest gRPC message accepted; an over-limit data message fails `RESOURCE_EXHAUSTED` |
| `[server]`   | `max_encoding_message_size_bytes`       | `0`             | Largest gRPC message sent (0 = no limit)                                           |
| `[server]`   | `http2_adaptive_window`                 | `true`          | Grow HTTP/2 windows to fit each connection; overrides the two sizes below          |
| `[server]`   | `http2_stream_window_bytes`             | `0`             | HTTP/2 window per stream (0 = 65535)                                               |
| `[server]`   | `http2_connection_window_bytes`         | `0`             | HTTP/2 window per connection (0 = 65535)                                           |
| `[server]`   | `request_timeout_secs`                  | `0`             | Seconds a call has to return its response (0 = no limit)                           |
| `[server]`   | `grpc_compression`                      | `none`          | Compress gRPC messages: `none`, `gzip` or `zstd`                                   |
| `[server]`   | `ipc_compression`                       | `none`          | Compress record batches in `DoGet`: `none`, `lz4` or `zstd`                        |
| `[server]`   | `query_memory_limit_bytes`              | `1073741824`    | Most memory queries hold at once before one spills or fails (0 = no limit)         |
| `[server]`   | `query_timeout_secs`                    | `0`             | Seconds a query may take, its result stream included (0 = no limit)                |
| `[server]`   | `max_concurrent_queries`                | `0`             | Most queries running at once; more wait (0 = no limit)                             |
| `[sessions]` | `max_prepared_statements_per_principal` | `128`           | Most prepared statements one principal may hold open (0 = unlimited)               |
| `[sessions]` | `handle_idle_timeout_ms`                | `900000`        | Milliseconds a prepared statement may sit unused (0 = never expire)                |
| `[store_options]` | _any_                              | —               | Options handed to the storage backend, which defines the keys                      |
| `[tls]`      | `cert_path`                             | —               | Server certificate path                                                            |
| `[tls]`      | `key_path`                              | —               | Server private key path                                                            |
| `[tls]`      | `ca_path`                               | —               | CA certificate for mTLS; gates the transport, identity comes from the `UserStore`  |
| `[tls]`      | `client_auth_optional`                  | `false`         | Allow missing client certs in mTLS                                                 |
| `[tls]`      | `cert_reload_interval_secs`             | `300`           | Certificate, key and client CA reload check interval (0 to disable)                |
| `[tls]`      | `tls_handshake_timeout_ms`              | `10000`         | Milliseconds a new connection has to finish its TLS handshake (must be > 0)        |
| `[tls]`      | `tls_max_pending_handshakes`            | `256`           | Most TLS handshakes in flight; at the cap accepting pauses (must be > 0)           |

### Environment variables

| Variable                       | Description                                                                     |
| ------------------------------ | ------------------------------------------------------------------------------- |
| `SAGITTA_CONFIG`               | Path to the TOML config file, which must exist when set (else `./sagitta.toml`) |
| `RUST_LOG`                     | Log filter; overrides `[logging] level`                                         |
| `SAGITTA_TEST_ADMIN_PASSWORD`  | Password of test user `admin` (full access) under `enable_test_users`           |
| `SAGITTA_TEST_READER_PASSWORD` | Password of test user `reader` (read-only) under `enable_test_users`            |
| `SAGITTA_TICKET_KEY`           | Secret replicas share to redeem each other's tickets (see [Replicas](#replicas)) |

A test user whose variable is unset or empty is not installed, and the server warns naming the
variable. Test users are for tests and local development only; no password is built in.

### Users

The standalone server signs in the users its `[[users]]` tables list, each with an Argon2 hash of
its password. Hash a password with the `argon2` CLI and a random salt:

```bash
printf '%s' "$PASSWORD" | argon2 "$(openssl rand -hex 16)" -id -e -t 2 -k 19456 -p 1
```

```toml
[[users]]
username = "ops"
password_hash = "$argon2id$v=19$m=19456,t=2,p=1$..."
access = "full_access"
```

These costs keep a sign-in cheap enough for a server that verifies passwords itself; raise them
only with a rate limit in front. A client signs in with the Flight handshake (HTTP Basic) and uses
the bearer token it returns. With
no `[[users]]` and no `enable_test_users`, every call but the health check is refused. An embedder
that passes its own `UserStore` to the builder skips both.

### Flight SQL coverage

| Served                                                                        | Refused with `UNIMPLEMENTED`              |
| ----------------------------------------------------------------------------- | ----------------------------------------- |
| Statement queries and updates                                                 | Substrait plans, `CommandStatementIngest` |
| Prepared statements, with bound parameters                                    | Transactions and savepoints               |
| Every metadata command, such as `GetTables` and `GetSqlInfo`                  |                                           |
| `SetSessionOptions`, `GetSessionOptions`, `CloseSession`                      |                                           |
| `RenewFlightEndpoint`, which returns the endpoint as it is                    |                                           |
| `CancelFlightInfo`, which answers `NOT_CANCELLABLE`: close the stream instead |                                           |

### Sessions

A client sets the `catalog` and `schema` its unqualified table names are in with `SetSessionOptions`,
as the Arrow JDBC driver does for the `catalog` in its URL and ADBC for
`adbc.connection.db_schema`. The server names the session in an `arrow_flight_session_id` cookie. A
client that sends no cookies keeps its session by its bearer token, which any other cookieless
client with that token then shares.

`catalog` takes only the server's own catalog, and `schema` only a schema `GetDbSchemas` lists to
the caller. An option that cannot be set is reported in the result, and the others still apply. A
ticket or prepared statement keeps the schema it was made under. A `StatementInterceptor` that
resolves names itself reads the schema from `InterceptContext::default_schema`.

Sessions live in one process until they are closed, so send a client's calls to one replica. A
statement whose cookie names a session the server does not have fails with `NOT_FOUND` rather than
read another schema's tables; call `SetSessionOptions` again for a new one.

### Replicas

A statement ticket names a query held by the server that issued it, so another replica answers its
`DoGet` with `NOT_FOUND`. Give every replica the same `TicketKey` and any of them can redeem it:

```rust
use sagitta::{Sagitta, TicketKey};

fn server(secret: &str) -> sagitta::Result<Sagitta> {
    Ok(Sagitta::builder().ticket_key(TicketKey::new(secret.as_bytes())?))
}
```

The standalone server reads it from `SAGITTA_TICKET_KEY`. Make one with `openssl rand -base64 32`
and keep it in your secret store. The ticket then carries the statement encrypted, and still only
the principal that issued it can redeem it, for five minutes. A replica that did not issue the
ticket asks the interceptor again, with `InterceptContext::reexecution` set. A statement over about
64 KiB is not carried, so its ticket stays with its issuer. Changing the key refuses the other
replicas' tickets issued before it.

Prepared statements and sessions stay in one process with or without a key.

### Listing datasets

`ListFlights` reads its criteria expression as a `/`-separated path prefix matched on whole
segments: `sales` lists `sales/orders` and `sales/eu/orders` but not `wholesales/orders`. Leading and
trailing slashes and whitespace are ignored, an empty expression lists every dataset, and one that is
not UTF-8 is refused with `INVALID_ARGUMENT`. `Store::list` receives the first segment, so a store
can narrow the listing itself.

### DoExchange

DoExchange dispatches on the first segment of the request's PATH descriptor to an `ExchangeHandler`
registered with `exchange_handler` on the builder. The handler receives the caller and the client's
message stream, and streams its replies back as it produces them. With no matching handler,
DoExchange returns `UNIMPLEMENTED`. The `exchange/echo` and `exchange/store/...` demo modes and the
`echo` and `error` actions run only with `enable_demo_rpcs = true`. Demo store mode writes through
`Store::ingest_with_context` with the caller, so it appends to an existing table rather than
replacing it.

### DoPut authorization

A PATH `DoPut` and the demo `exchange/store` mode call `Store::authorize_put` with the caller and
path before they read any record batch, so a store that checks per-table write permissions refuses a
write without decoding its stream. The default allows every write; `Store::ingest_with_context`
still runs with the batches. SQL writes are not covered: they run on the store `Store::for_caller`
returns.

### Per-caller stores

`Store::for_caller` returns the store a caller reads through. Path RPCs (`ListFlights`,
`GetFlightInfo`, `PollFlightInfo`, `GetSchema`, path `DoGet`), `DoExchange` store mode, the Flight
SQL `GetTables` and `GetDbSchemas` commands, and every SQL statement the engine plans use it: queries
(`information_schema` included), update statements, and prepared statements at creation and at each
execution. So a store that lists only the caller's tables hides the rest from `ListFlights`,
`GetTables` and `information_schema`, and a store that refuses a table refuses its `GetSchema`, its
`SELECT` and its prepared statements. `GetDbSchemas` also lists every schema `Store::list_schemas`
returns, so filter that too to hide explicitly created schemas. A refusal from listing or scanning
the returned store reaches the client with its status. A statement planned over a returned store
does not see views registered on the engine's own context, but keeps the UDFs and table functions a
`SessionExtension` registered, unchanged: a table function that captured the shared store still
reads it. Each such plan lists the returned store once (`Store::list` and `Store::list_schemas`), at
`GetFlightInfo` and again at `DoGet`. The default returns the shared store, and statements then plan
on the engine's context with no listing.

### Error Handling

Sagitta surfaces errors via `anyhow::Result` at the server level. Storage and auth errors implement
`std::error::Error` and are propagated through the Flight RPC status codes.

A client branches on the gRPC code, and where one code covers several causes, on the reason in the
status details (a `google.rpc.ErrorInfo`). sagitta's own reasons have the domain `sagitta`:

| Code                                    | Reason                                                                                        |
| --------------------------------------- | --------------------------------------------------------------------------------------------- |
| `INVALID_ARGUMENT`                      | `INVALID_STATEMENT`, `INVALID_COMMAND`                                                        |
| `NOT_FOUND`                             | `TABLE_NOT_FOUND`, `STATEMENT_NOT_FOUND`, `PREPARED_STATEMENT_NOT_FOUND`, `SESSION_NOT_FOUND` |
| `ALREADY_EXISTS`                        | `TABLE_ALREADY_EXISTS`                                                                        |
| `UNIMPLEMENTED`                         | `UNSUPPORTED_COMMAND`, `TRANSACTIONS_UNSUPPORTED`                                             |
| `FAILED_PRECONDITION`                   | `SCHEMA_CHANGED`                                                                              |
| `RESOURCE_EXHAUSTED`, so wait and retry | `TOO_MANY_REQUESTS`, `TOO_MANY_STATEMENTS`, `TOO_MANY_PREPARED_STATEMENTS`, `TOO_MANY_HANDSHAKES` |
| `RESOURCE_EXHAUSTED`, so ask for less   | `QUERY_MEMORY_LIMIT`, `STATEMENT_TOO_LARGE`, `MESSAGE_TOO_LARGE`, `PARAMETERS_TOO_LARGE`      |
| `INVALID_ARGUMENT`, so send less        | `MESSAGE_TOO_LARGE`, `STREAM_TOO_LARGE`                                                       |
| `DEADLINE_EXCEEDED`                     | `QUERY_TIMEOUT`                                                                               |

A write refused as too large says how large it may be in `limit_bytes`, counted once decoded. With
no `max_decoded_stream_bytes` set, a stream's limit grows with the bytes sent, so split a write in
halves rather than by that number. Stop at one row: a row or a dictionary over the limit is refused
however the write is split.

A store or interceptor sends its own with `Error::with_reason`, which takes a reason, a domain and,
for an error worth retrying, how long to wait:

```rust
use std::time::Duration;

use sagitta::{Error, ErrorReason};

fn busy() -> Error {
    let reason = ErrorReason::new("SCAN_BUDGET_EXHAUSTED", "warehouse.example.com")
        .with_retry_after(Duration::from_millis(200));
    Error::ResourceExhausted("too many scans".to_string()).with_reason(reason)
}
```

### Metrics

sagitta records metrics through the [`metrics`](https://docs.rs/metrics) facade. Install a recorder,
such as a Prometheus exporter, then call `sagitta::describe_metrics()` to give it their descriptions
and units. `Sagitta` records them for every RPC it serves, including one refused before its handler.

| Metric                                         | Type      | Labels           | Unit    | Records                                                            |
| ---------------------------------------------- | --------- | ---------------- | ------- | ------------------------------------------------------------------ |
| `sagitta_flight_rpc_requests_total`            | counter   | `method`         | calls   | Flight RPCs                                                        |
| `sagitta_flight_rpc_duration_seconds`          | histogram | `method`, `code` | seconds | Time to the end of the response stream                             |
| `sagitta_flight_rpc_errors_total`              | counter   | `method`, `code` | calls   | RPCs that did not end in `Ok`; a dropped stream counts `Cancelled` |
| `sagitta_flight_rpc_handshakes_total`          | counter   | `outcome`        | calls   | Handshakes                                                         |
| `sagitta_flight_rpc_shed_total`                | counter   | `method`         | calls   | Calls refused at the per-connection request limit                  |
| `sagitta_interception_cache_hits_total`        | counter   |                  | results | Intercepted queries whose `DoGet` streamed the held result         |
| `sagitta_interception_cache_misses_total`      | counter   |                  | results | Intercepted queries whose `DoGet` ran the interceptor again        |
| `sagitta_interception_cache_evictions_total`   | counter   |                  | results | Held results released early to make room                           |
| `sagitta_interception_cache_expirations_total` | counter   |                  | results | Held results released because no `DoGet` came in time              |
| `sagitta_interception_cache_oversize_total`    | counter   |                  | results | Results not held because they did not fit                          |
| `sagitta_interception_cache_bytes`             | gauge     |                  | bytes   | Arrow memory held for intercepted queries, in bytes                |
| `sagitta_interception_cache_entries`           | gauge     |                  | results | Results held for intercepted queries                               |

`method` is the RPC in snake case, such as `do_get`, and `code` the gRPC code's name, such as
`NotFound`.

### Request ids

Send `x-request-id` to name a request; without one sagitta makes one up. It comes back on every
response, is in the message of an `INTERNAL` error, and is on the server's log events for the call:
one `rpc_failed` at warn for a server fault, or one `rpc_refused` or `rpc_completed` at debug.

Send a W3C `traceparent` too, and its trace id is on those events and on the `flight_rpc` span as
`trace_id`. sagitta exports no spans itself: a server that does can join each `flight_rpc` span to the
caller's trace in `Sagitta::request_span`.

### What a result carries

`GetFlightInfo`, `GetSchema` and `CreatePreparedStatement` advertise exactly the schema `DoGet`
streams. A dictionary column travels as its plain value type and, unless `canonical_types` is off, a
view column as the type it views.

A query is planned at `GetFlightInfo` and read at `DoGet`, so it returns the rows as they are when
the ticket is redeemed. An interceptor may build its rows at `GetFlightInfo`; those are dropped once
the same caller's next write succeeds, so a caller always reads its own writes. If the table's schema
changed in between, `DoGet` fails with `FAILED_PRECONDITION`: call `GetFlightInfo` again.

## API Reference

Full API documentation is generated with `cargo doc`:

```bash
cargo doc --open
```

Or browse the published docs at [docs.rs/sagitta](https://docs.rs/sagitta).

## Examples

See the [`examples/`](crates/sagitta/examples/) directory for runnable examples:

| Example                                                        | Description                       |
| -------------------------------------------------------------- | --------------------------------- |
| [`custom_server.rs`](crates/sagitta/examples/custom_server.rs) | Custom server with custom actions |
| [`custom_store.rs`](crates/sagitta/examples/custom_store.rs)   | A `Store` of your own             |

```bash
ALICE_PASSWORD=<password> BOB_PASSWORD=<password> cargo run --example custom_server
```

## Development

### Prerequisites

- [Rust](https://rustup.rs/) (stable toolchain, 1.98+)

### Building

```bash
cargo build --workspace
```

### Running

```bash
cargo run -p sagitta
```

### Testing

```bash
cargo test --workspace
```

### Linting & Formatting

```bash
cargo fmt --all
cargo clippy --workspace --all-targets -- -D warnings
```

### Benchmarks

```bash
cargo bench --workspace
```

### Docker

```bash
docker compose -f docker/docker-compose.yaml up --build -d
docker compose -f docker/docker-compose.yaml logs -f
docker compose -f docker/docker-compose.yaml down
```

This builds `sagitta:dev` from source on Alpine, so its binary links musl. The published
`ghcr.io/qualithm/sagitta-rs` image is distroless and links glibc.

## Minimum Supported Rust Version

Rust 1.98+ (edition 2024).

## License

Apache-2.0
