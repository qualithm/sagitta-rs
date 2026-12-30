# Rust Code Guidelines

`cargo fmt` and `cargo clippy` enforce formatting, naming and most idioms. Fix what they flag; this
file covers what they can't.

## Layout

- Group `use` statements std → external crates → workspace crates → `crate::`, with a blank line
  between groups. Prefer `crate::` paths over `super::` and explicit imports over globs.
- `lib.rs` holds module exports, `config.rs` config structs and defaults, `error.rs` error types.
  Depend on workspace dependencies (`tokio = { workspace = true }`).
- Unit tests sit in the same file under `#[cfg(test)] mod tests`; integration tests in the crate's
  `tests/`; benchmarks use `criterion` in `benches/`. Use `tempfile` for temporary directories.

## Errors

- `thiserror` enums (`{Component}Error`) in libraries, `anyhow::Result` in binaries. Messages are
  lowercase with no trailing punctuation. Use `#[from]` and `?`; prefer `Result` over panics.
- Public APIs carry `///` docs, brief, with `# Errors` when returning `Result` and `# Panics` when
  they can panic. Module docs are one line (`//! HTTP client utilities.`). No architecture
  overviews, ASCII diagrams, feature lists or how-to guides in comments.

## Runtime

- Async runs on `tokio`.
- Log with `tracing` macros and structured fields (`info!(item_count = n, "items_processed")`); use
  `#[instrument]` with `skip(...)` for sensitive or large arguments. Never `println!` in production
  code.
- Config structs are `{Component}Config` with `///` on each field, units in names (`timeout_ms`),
  and a `Default` impl with production values.

## When code changes

A behavior change carries tests that cover its new lines (`dx coverage patch` checks them after the
coverage step); update benchmarks if performance changes, doc comments if the public API changes,
and drop dependencies nothing uses. Update the README and docs text the change makes wrong.

## Environment variables

In a repo with an `env-example`, adding or renaming an env var is a two-file change in one commit:
declare it there and classify it in `env-manifest.json` (a per-environment static, a `generate`
recipe, or an `obtain` pointer to where the value comes from). Run `dx env local` before committing;
it fails when a required key is missing or empty in `.env`, the one local env file.

## Generated files

dx writes `AGENTS.md`, `CLAUDE.md`, `.claude/`, `.github/actions/refresh-pr/`,
`.github/actions/report-scan-failure/`, `.github/images/`, and the workflows `audit.yaml`,
`ci.yaml`, `pr-citations.yaml`, `refresh-pr.yaml`, `release.yaml`, `sync-branches.yaml` and
`tag-on-release.yaml`: change the template in `qualithm/dx` and sync, never the copy here.

Required checks: `CI Required`, `PR Title`, `Decision Citations`.
