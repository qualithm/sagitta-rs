# Changelog

Changes an embedder or operator can notice. Before 1.0 a minor version may break; each one that does
has a Migration section. Every release is on
[GitHub](https://github.com/qualithm/sagitta-rs/releases) with the pull requests it holds.

## Unreleased

### Added

- `Sagitta::request_span` runs a hook on each call's `flight_rpc` span and request headers, so a
  server that exports spans can join them to the caller's `traceparent`.

### Changed

- `Config::listen_addr` is a `SocketAddr`, and the certificate, key and CA paths of `TlsConfig` are
  `PathBuf`s, so a bad address fails where it is written. The config file takes the same text.
- `Config::from_file` takes any path.

### Removed

- `LoggingConfig` and `Config::logging`. The `sagitta` binary reads the `[logging]` table itself.
  The library accepts the table and ignores it: an embedder sets up its own logging.
- `Config::store_options`, which nothing read. A file that still has a `[store_options]` table is
  refused by name.

### Migration

- Pass `with_listen_addr` a `SocketAddr`, or a pair such as `([0, 0, 0, 0], 50051)`. Parse the
  address first if you hold it as text.
- Delete any `[store_options]` table. Build the store with its options and pass it to
  `Sagitta::builder().store(...)`.

## 0.33.0

### Added

- The `tls-aws-lc` feature runs TLS on `aws-lc-rs` in place of `ring`. The server then offers the
  hybrid post-quantum group X25519MLKEM768. Clients that offer only X25519 still connect.
  Use it with `default-features = false`, adding `cli` if you build the binary: with `tls-ring` on
  too, rustls has two providers and no default.

### Changed

- TLS on `ring` is now the `tls-ring` feature, on by default.

### Migration

- With `default-features = false`, add `features = ["tls-ring"]` or `["tls-aws-lc"]`. A build with
  neither stops with an error that says so.

## 0.32.0

### Security

- The default `Store::ingest` counts a client's batches toward
  `server.max_decompressed_message_bytes` and `server.max_decoded_stream_bytes` by the schema it
  appends them to.

### Added

- `Sagitta::sql_info` and `SagittaServiceBuilder::sql_info` change what `GetSqlInfo` reports, such as
  the server's name, version and whether it is read-only. Anything left alone keeps sagitta's answer.
- `Sagitta::xdbc_type_info` and `SagittaServiceBuilder::xdbc_type_info` replace the types
  `GetXdbcTypeInfo` lists.
- `Sagitta::serve_with_listener` serves on a listener the caller has bound, so a test on port 0 knows
  its port before the server starts.
- `client_gone` completes once the client of the update a `StatementInterceptor` is running has
  cancelled, timed out or disconnected. The server still runs every update it starts to its end; an
  interceptor that would rather stop can now tell.
- The `cli` feature, on by default, holds what only the `sagitta` binary needs: `clap`,
  `tracing-subscriber` and the check of `logging.level`. An embedder can leave it out with
  `default-features = false`.

### Changed

- sagitta asks for only the `tokio` and `datafusion` features it uses. `datafusion`'s `parquet` and
  `compression` are no longer among them.
- A TLS connection closed before it sends a byte, as a TCP health check does, is logged at `DEBUG` as
  `tls_connection_unused`, no longer at `WARN` as a failed handshake.
- `sagitta starting` is logged once the listener is bound, with the address it is bound to rather
  than the one configured, so a server started on port 0 says which port it got.

### Migration

- A crate that relied on sagitta to turn on a `tokio` or `datafusion` feature must ask for it on its
  own dependency: `parquet` to read Parquet files with `datafusion`, or `rt-multi-thread` for
  `#[tokio::main]`, for example.
- With `default-features = false` there is no `sagitta` binary, and `Config::validate` accepts any
  `logging.level`: check it where you set up logging.
- A store that overrides `Store::ingest` applies its own limits to any columns it adds to a client's
  batches.
- An alert or a log search that counts failed TLS handshakes no longer sees connections closed before
  their first byte.

## 0.31.2

### Security

- A batch sent to an existing dataset, by `DoPut` or the demo store exchange, is also counted by what
  storing it adds: the nulls of each nullable column it leaves out, and a cast to a wider type. That
  may not pass `server.max_decompressed_message_bytes`, and counts toward
  `server.max_decoded_stream_bytes`. A client that writes a few columns of a wide dataset may need to
  send fewer rows in each batch and each stream, or higher limits.
- `DoPut` now calls `Store::get_schema` before it hands the batches to the store, and fails when that
  fails for any reason but a missing dataset.

### Changed

- A `DoPut`, `DoExchange` or parameter stream refused by a decode limit says so with the reason
  `MESSAGE_TOO_LARGE` or `STREAM_TOO_LARGE`, and the limit as `limit_bytes`. The status is still
  `INVALID_ARGUMENT`, and the message no longer starts with "Protocol error". Send fewer rows in each
  batch for the first, or in each stream for the second.
- Each of these refusals is logged at `WARN`, with the dataset path, the limit, the bytes sent and the
  rows decoded.

## 0.31.1

### Security

- A decoded batch now counts as if each row held its own value, at 8 bytes or more a value: one over
  `server.max_decompressed_message_bytes` is refused, and each counts toward
  `server.max_decoded_stream_bytes`. This applies to batches sent to `DoPut`, parameter binding and
  the demo `DoExchange` modes. A handler registered with `exchange_handler` reads the client's
  messages itself.
- With `server.max_decoded_stream_bytes` at `0`, its default, a stream may take up to
  `server.max_decompressed_message_bytes` and 64 times the bytes sent. It had no limit.
- A delta dictionary counts the dictionary it adds to, and one of nested values is refused.
- The parameters of one call, and of all the bindings a caller holds, have a limit of 64 MiB. A
  statement's oldest bindings are dropped to make room; when the caller's other statements hold it,
  the call fails `RESOURCE_EXHAUSTED` with the reason `PARAMETERS_TOO_LARGE`. A prepared query's
  row count is checked before its rows are read.

Raise both limits for a client that sends batches of more than 256 MiB, or streams over yours,
counted this way.

## 0.31.0

### Added

- `sagitta::testing::check_store`, behind the `testing` feature, runs the documented `Store` contract
  against a store of your own and names each check that fails. `check_reads` runs the reading half
  against a dataset that is already there, for a store that takes no writes, and
  `check_atomic_create` checks a `Store::create_if_absent` that other processes race.

## 0.30.2

### Fixed

- A `DoGet` sent at the moment another finishes can no longer run with
  `InterceptContext::reexecution` set, which made an interceptor skip its audit record for that read.

## 0.30.1

### Fixed

- `InterceptContext::reexecution` is set for at most one `DoGet` after each `GetFlightInfo`, and for
  none once a `DoGet` has sent its result whole. It stayed set for every later `DoGet` of the same
  ticket or prepared statement, though each returns fresh rows, so an interceptor that skips its
  audit record on the flag missed those reads. It is never set for a ticket another server issued.
  A read that fails more than once, or is retried on another server, may now be recorded twice.

## 0.30.0

### Added

- `Store::version` and `Store::put_if_version`, for a store that more than one server writes to. A
  statement that reads a table and writes it back then fails with `ABORTED` when another write landed
  in between, rather than undoing it; run it again. A store that implements neither behaves as
  before.
- `Store::delete_where` and `Store::update_where`, which `DELETE ... WHERE` and `UPDATE` offer a store
  first, so it can change the matching rows without the engine rewriting the table. Both default to
  the rewrite.

### Changed

- `MemoryStore` implements all four, so `UPDATE` and `DELETE` keep the batches they do not touch.
- A statement that reads a table and writes it back fails with `ABORTED` when the table's columns
  changed after it was planned, on every store. It used to write the table back without a column
  added in between.

## 0.29.0

### Added

- `InterceptContext::reexecution`, set when `DoGet` asks an interceptor for a query `GetFlightInfo`
  already asked it for, so an interceptor that audits reads can record each once.

### Changed

- Rows an interceptor returned at `GetFlightInfo` stay held until a `DoGet` has produced the last of
  them, so one that fails part-way can be retried within `held_ttl` without running the interceptor
  again. They were released as soon as `DoGet` started. A small result is produced whole before it
  is sent, so losing the connection then still runs the interceptor again.

## 0.28.0

### Breaking

- `Dataset::total_records` and `Dataset::total_bytes` are `Option<u64>`, where they were `usize`,
  and `Dataset::new` leaves both `None`. A store that does not know a total no longer has to report
  0: a client gets Flight's `-1`, unknown, rather than what reads as an empty table.
- `DELETE` without a `WHERE` and `TRUNCATE` report `-1` affected rows when the store does not know
  its total.

### Changed

- `MemoryStore` keeps each dataset's totals as it is written, so listing no longer walks every
  batch.
- The `Store::list` docs say it must be cheap: planning a statement calls it.

### Migration

- Unwrap the two totals where you read them, or handle `None`. `with_total_records` and
  `with_total_bytes` take a `u64`; call them only for totals the store knows.
- A client that adds up affected rows skips a negative count.

## 0.27.0

### Added

- `TicketKey`, set with `ticket_key` on either builder or `SAGITTA_TICKET_KEY` for the standalone
  server. Replicas that share one redeem each other's statement tickets, which carry the statement
  encrypted. Without one a ticket is redeemed only where it was issued, as before.

## 0.26.0

### Breaking

- `ListFlights` matches its criteria as a path prefix on whole segments, where it matched any
  substring of the path: `test` lists `test/a` but no longer `contest/x` or `metrics/latest_test`.
  `Store::list` now receives the first segment of the criteria.
- `CREATE TABLE` refuses column `DEFAULT` values and `PRIMARY KEY` or `UNIQUE` constraints with
  `UnsupportedCommand`, where it accepted them and stored neither.

### Changed

- An `authorization` scheme is read in any case and with any spacing, and a request with two
  `authorization` values is refused.
- `MemoryStore` reports a poisoned lock as `Error::Internal`, not the retryable `Error::Aborted`,
  and the `Store` docs name the error each method returns.
- A statement query's `FlightInfo` echoes its command as the descriptor only up to 64 KiB, so a
  long query's answer stays under a client's decode limit.
- GetSqlInfo reports the Arrow version sagitta is built with, and adds identifier case, DDL support,
  null ordering, keywords, column aliasing and name length limits.
- `ALTER TABLE ... ADD COLUMN` gives a column the type `CREATE TABLE` gives the same declaration:
  `VARCHAR` and `TEXT` become `Utf8View` and `TIMESTAMP` becomes nanoseconds, where ALTER used
  `Utf8` and microseconds. It now also takes `DECIMAL`, `TIME` and `TIMESTAMP WITH TIME ZONE`.

### Fixed

- The published crate includes the licence text and leaves out the benches.

### Migration

- A client that relied on substring criteria lists with an empty expression and filters the paths
  itself.
- Drop `DEFAULT` values and key constraints from `CREATE TABLE`; they were never applied.

## 0.25.0

### Breaking

- A handshake waits at most `server.max_authentication_wait_ms` (default 10 s;
  `SagittaService::with_max_authentication_wait`) for an authentication slot, then is refused
  with `RESOURCE_EXHAUSTED` and the reason `TOO_MANY_HANDSHAKES`. A token refresh waits for the
  same slots, so it can be refused the same way.

### Added

- `UserStore::try_authenticate_from`, which a store overrides to refuse a handshake for a reason
  other than the credentials, such as `Error::ResourceExhausted` while it sheds load. The client
  gets that code and reason instead of `UNAUTHENTICATED`. The default calls `authenticate_from`.
- `sagitta_flight_rpc_handshakes_total` counts the outcomes `refused` and `busy`.

### Migration

- Set `server.max_authentication_wait_ms = 0`, or `with_max_authentication_wait(Duration::ZERO)`,
  to keep the unbounded wait. Otherwise retry a handshake refused with `TOO_MANY_HANDSHAKES`.
- A store that wraps another and forwards `authenticate_from` forwards `try_authenticate_from` too.

## 0.24.0

### Added

- `InterceptContext::schema_only`, set when `CreatePreparedStatement` asks a query only for its
  schema. A `StatementInterceptor` may then plan the query and return its schema with no rows
  instead of running it.

### Changed

- The context `CreatePreparedStatement` passes to an interceptor now has `schema_only` set, so an
  interceptor comparing whole contexts sees a different value there than at execution.

## 0.23.0

### Added

- `SetSessionOptions`, `GetSessionOptions` and `CloseSession`, so a JDBC or ADBC client can set the
  catalog and schema its unqualified table names are in. A `StatementInterceptor` that resolves
  names itself must read the schema from the new `InterceptContext::default_schema`.
- `RenewFlightEndpoint`, which returns the endpoint as it is.
- `Error::with_reason` and `ErrorReason`: a stable reason, and how long to wait before a retry, in
  the status details as `google.rpc.ErrorInfo` and `RetryInfo`. Match such an error's kind through
  `Error::kind`.
- sagitta's own errors carry a reason with the domain `sagitta` where one gRPC code covers several
  causes, such as `TABLE_NOT_FOUND`, and for each limit, such as `TOO_MANY_REQUESTS` or
  `QUERY_MEMORY_LIMIT`. The README lists them.
- A call's log events and `flight_rpc` span carry the `trace_id` of its W3C `traceparent` header.

### Changed

- A custom action named `SetSessionOptions`, `GetSessionOptions` or `CloseSession` panics at
  registration, as one with any other built-in name does.

## 0.22.1

### Changed

- Each dependency requirement names the oldest version sagitta is checked to build with, such as
  `tokio` 1.54.1 where it was 1. Run `cargo update` if your lockfile holds an older one.

## 0.22.0

### Breaking

- Queries hold at most 1 GiB in sorts, joins and aggregates, then spill to disk or fail with
  `RESOURCE_EXHAUSTED`. Set `server.query_memory_limit_bytes`, or 0 for no limit.

### Added

- `server.query_timeout_secs`, `server.max_concurrent_queries` and a `RuntimeEnv` of your own.

### Migration

- Size `server.query_memory_limit_bytes` to the host: leave room for rows being written and held
  results, which it does not count.

## 0.21.0

### Breaking

- `Dataset`, `User`, `AccessLevel`, `Error` and `QueryInterception` are non-exhaustive.
- String, binary and list view columns are sent as plain string, binary and list columns, which
  apache-arrow JS can read. Set `server.canonical_types = false` to keep views.
- Creating a schema that exists returns `Error::AlreadyExists`, not `Error::InvalidRequest`.
- `DROP SCHEMA` refuses a schema that holds tables or views unless it says `CASCADE`, and refuses the
  default schema. `INSERT OVERWRITE` replaces the table, and `REPLACE INTO` is refused; both used to
  append.
- A custom action named like a built-in one, or registered twice, panics at registration. An unknown
  action type returns `UNIMPLEMENTED`, not `INVALID_ARGUMENT`.
- `sagitta_flight_rpc_duration_seconds` and `sagitta_flight_rpc_errors_total` carry a `code` label,
  every RPC is counted, and a duration runs to the end of the response stream.

### Added

- `TlsConfig::new`, `Config::with_tls` and their like, `Dataset::new` and `QueryInterception::new`,
  and re-exports of `arrow_array`, `arrow_flight`, `arrow_schema` and `datafusion`.
- `Store::create_if_absent`, which the default `ingest` and `CREATE TABLE` use.
- `Store::filter_pushdown`, so a `LIMIT` reaches a scan whose store applies every filter exactly.
- An `x-request-id` on every response and log event, and `describe_metrics()`.
- `server.grpc_compression`, `server.ipc_compression`, `server.request_timeout_secs` and HTTP/2
  window settings. Windows now grow to fit the connection.
- Any statement the server runs can be prepared: CTEs, `VALUES`, `SHOW`, `EXPLAIN`, `MERGE` and DDL.

### Fixed

- Views survive `CREATE SCHEMA`, `DROP SCHEMA` and a refresh, and GetTables lists them.
- A table has one store path, however it is named, in reads, writes and metadata.
- `GetFlightInfo`, `GetSchema` and prepared statements advertise the schema `DoGet` streams, and a
  ticket whose result changed shape fails with `FAILED_PRECONDITION`.
- A scanned batch whose columns are in another order is matched by name; it gave wrong rows.
- A query still runs when its store cannot give statistics.
- A write finishes when its client cancels or times out.
- rustls finds one crypto provider, `ring`, so an embedder need not install one.

### Migration

- Build `Dataset` with `Dataset::new(path, schema)` and its `with_*` setters, and `User` with
  `User::new`. Add a wildcard arm to a `match` on `Error`, `AccessLevel` or `QueryInterception`.
- Take arrow and DataFusion types through `sagitta::arrow_schema` and `sagitta::datafusion`.
- Dashboards that sum errors by `method` still work; add `code` to tell refusals from faults.

## 0.20.0

### Breaking

- A store or interceptor error keeps its gRPC code on every SQL path, so a refusal is
  `PERMISSION_DENIED` where it was `INTERNAL` or `INVALID_ARGUMENT`.
- In queries, prepared statements, updates and `DoExchange`, a missing table is `NOT_FOUND` and any
  other statement that cannot be planned is `INVALID_ARGUMENT`. An error part-way through a `DoGet`
  stream keeps its code too, where it was `INTERNAL`.
- An interceptor's held result expires after 15 seconds, not 60, and one caller's results no longer
  push out another's.

### Added

- `SqlError::PermissionDenied`, `Unauthenticated`, `Unavailable` and `Cancelled`, each sent as the
  gRPC code of that name. `SqlError::Store` now converts from `Error`.
- `Store::scan_statistics`, which answers `COUNT(*)`, `MIN` and `MAX` without a scan.
- The client CA file reloads with the certificate.
- Metrics for held interceptor results.

### Fixed

- GetTypeInfo names types as SQL spells them, such as `BIGINT`.

### Migration

- A client that matched on `INTERNAL` or `INVALID_ARGUMENT` for a refusal matches on
  `PERMISSION_DENIED`.
- Call `DoGet` within 15 seconds of `GetFlightInfo`.

## 0.19.0

### Breaking

- `QueryInterception` is an enum: rows already built, or a stream read at `DoGet`.

### Migration

- Return `QueryInterception::Batches { schema, batches }` where you returned the struct.

## 0.18.0

### Added

- `Store::scan_stream`, which reads lazily and only the columns a query needs. `scan`,
  `scan_with_limit` and `scan_with_filters` are deprecated; their defaults still work.
- Every SQL and ingest write is matched to the table's schema, and one that would lose data is
  refused.

### Fixed

- Prepared statement parameters are bound as values, for each row and each handle.

## 0.17.0

### Added

- `serve_with_shutdown`, SIGTERM handling and a limit on the drain.
- gRPC message size limits.

### Fixed

- Writes to one table no longer overwrite each other.

## 0.16.0

### Breaking

- Transactions and savepoints return `UNIMPLEMENTED`. They were accepted before, and a rollback kept
  its writes.

### Migration

- Connect with autocommit on.

## 0.15.0

### Added

- `UserStore::authenticate_from`, with the caller's address.
- Limits on streams and requests per connection.
- SQL plans and metadata read through the caller's store (0.15.1 to 0.15.3).

## 0.14.0

### Added

- `Store::authorize_put`, asked before any batch is read.

## 0.13.0

### Breaking

- `DoExchange` goes to registered `ExchangeHandler`s. The demo modes need `enable_demo_rpcs`.
- Internal errors carry a request id instead of their detail, which is logged (0.13.1).

### Migration

- Set `enable_demo_rpcs = true` only where a test relies on the echo or store exchange.

## 0.12.0

### Added

- `Store::for_caller`, which gives each caller its own view of the data.

## 0.11.0

### Breaking

- A missing `SAGITTA_CONFIG` file, an unknown key or an invalid value stops the server.

### Added

- `UserStore::user_for_certificate`, for clients that sign in with a certificate.

### Migration

- Remove keys the server does not know from your file; the error names them.

## 0.10.0

### Breaking

- No users are installed unless you configure them, and the test users' passwords come from the
  environment.

### Migration

- Pass a `UserStore`, add `[[users]]` entries, or set `enable_test_users` for local testing.

## 0.8.0

### Breaking

- `DataPath` refuses segments such as `..` or ones holding a slash or control character.

### Migration

- Rename datasets whose names hold one, and build paths from outside with `DataPath::try_new`.

## 0.7.0

### Breaking

- Tickets use one versioned format.

### Migration

- Treat a ticket as opaque, and ask `GetFlightInfo` again for one issued before the upgrade.

## 0.6.0

### Breaking

- Prepared statements belong to the user who created them, and a custom action receives its caller.

### Migration

- Implement `CustomAction::execute_with_context` in place of `execute`.

## 0.5.0

### Added

- Limits on the bytes one message and one stream may decode to.

## 0.4.0

### Breaking

- arrow 60 and DataFusion 56.

### Migration

- Move your own arrow and DataFusion dependencies to the same versions.

## 0.3.1

### Fixed

- A compressed message that declares an oversized decompressed length is refused.

## 0.3.0

### Added

- `Store::ingest_with_context`, which `DoPut` calls with the caller.
- Interceptor results held from `GetFlightInfo` to `DoGet`.

### Migration

- A store that overrides `ingest` still works. Override `ingest_with_context` to check the caller.

## 0.2.0

### Breaking

- arrow 59 and DataFusion 55.

### Migration

- Move your own arrow and DataFusion dependencies to the same versions.
