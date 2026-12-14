# Fuzzing

Fuzz targets for the Flight decode paths, run with
[cargo-fuzz](https://github.com/rust-fuzz/cargo-fuzz). Each sends an input as a raw gRPC request
body, over a `MemoryStore`:

- `do_put_ingest`: `SagittaService::do_put` with the input's own descriptor.
- `do_put_parameters`: `do_put` with the first descriptor replaced by a prepared statement's, so the
  input is bound as parameters.
- `do_exchange`: `SagittaService::do_exchange`; the seeds pick echo and store mode.

The weekly audit job runs every target `cargo fuzz list` reports, with its seeds under
`fuzz/seeds/<target>/`.

## Prerequisites

A nightly toolchain and cargo-fuzz:

```bash
rustup toolchain install nightly
cargo install cargo-fuzz
```

## Run a target

From the repo root, fuzz with the checked-in seeds. New inputs go to `fuzz/corpus/`, so the seeds
stay unchanged:

```bash
cargo +nightly fuzz run do_put_ingest fuzz/corpus/do_put_ingest fuzz/seeds/do_put_ingest
```

## Reproduce a crash

A failing input lands in `fuzz/artifacts/do_put_ingest/`. Run the target on that file alone:

```bash
cargo +nightly fuzz run do_put_ingest fuzz/artifacts/do_put_ingest/<crash-file>
```

Shrink it before writing a regression test:

```bash
cargo +nightly fuzz tmin do_put_ingest fuzz/artifacts/do_put_ingest/<crash-file>
```
