---
description: "Exact pre-commit commands for the rust-lib CI archetype, kept in sync with ci.yaml"
---

# Pre-commit Checks

This repo's `ci.yaml` is generated from `dx/ci-templates/rust-lib.yaml` via `dx ci sync` (check for
drift with `dx ci drift`). Run these before committing so CI passes on the first try:

```bash
bash .claude/checks/images.sh
cargo fmt --all -- --check
cargo check --workspace --all-targets
cargo clippy --workspace --all-targets -- -D warnings
python3 .claude/checks/ci-jobs.py --skip-ci-only coverage
```

The `ci-jobs.py --skip-ci-only coverage` step runs CI's Coverage job locally: the same tests and the
same 80% line-coverage gate, minus Codecov, so coverage is fixed in the same PR.

The gate counts production lines only: CI drops `#[cfg(test)]` code from the report first, then
requires 80% across the workspace and 75% in each crate.

CI runs coverage on every PR, whatever the target branch, and on push to `main`:

```bash
cargo llvm-cov --workspace --lcov --output-path lcov.info   # the gate drops test code from this
```

On PRs targeting `main`, CI additionally blocks on:

```bash
RUSTDOCFLAGS="-Dwarnings" cargo doc --workspace --no-deps   # doc warnings fail this
```

`cargo doc` warnings (broken intra-doc links, etc.) are easy to miss locally since
`cargo build`/`clippy` don't surface them — run it whenever public API docs change.
