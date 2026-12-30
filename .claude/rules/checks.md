---
description: "Exact pre-commit commands for the rust-lib CI archetype, kept in sync with ci.yaml"
---

# Pre-commit Checks

This repo's `ci.yaml` is generated from `dx/ci-templates/rust-lib.yaml` via `dx ci sync` (check for
drift with `dx ci drift`). Run these before committing so CI passes on the first try:

```bash
bash .claude/checks/images.sh
python3 .claude/checks/ci-jobs.py --skip-ci-only build   # cargo fmt, clippy, doctests and cargo doc, on CI's pinned Rust
python3 .claude/checks/ci-jobs.py --skip-ci-only coverage
```

`ci-jobs.py` runs a CI job's own steps, on the Rust that `RUST_VERSION` in `ci.yaml` pins.
`dx brew pinned` installs it. To run one cargo command on it, use `cargo +<version>`.

The `ci-jobs.py --skip-ci-only coverage` step runs CI's Coverage job locally: the same tests and the
same 80% line-coverage gate, minus Codecov, so coverage is fixed in the same PR.

The gate counts production lines only: CI drops `#[cfg(test)]` code from the report first, then
requires 80% across the workspace and 75% in each crate.

CI runs coverage on every PR, whatever the target branch, and on push to `main`:

```bash
cargo llvm-cov nextest --workspace --lcov --output-path lcov.info   # the gate drops test code from this
```

The job runs each test in its own process and ends one still running after five minutes, naming it.
For a test that needs longer, raise its limit in the repo's `.config/nextest.toml`:

```toml
[[profile.default.overrides]]
filter = "test(name_of_the_slow_test)"
slow-timeout = { period = "60s", terminate-after = 15 }
```

A log statement's fields count as covered only when the test running it has turned logging on, since
no other test's logger reaches its process.

The `build` step also fails on `cargo doc` warnings, such as a broken intra-doc link, which
`cargo build` and clippy don't show.
