//! Embedder-registered DataFusion extensions for the SQL engine.

use std::sync::Arc;

use datafusion::prelude::SessionContext;

/// Registers embedder DataFusion extensions on the engine's [`SessionContext`].
///
/// Implementors register `ScalarUDF`s, table functions, or optimizer rules so
/// they participate in engine-planned SQL, complementing the whole-query
/// [`StatementInterceptor`](crate::StatementInterceptor). Any closure of the
/// form `Fn(&SessionContext) + Send + Sync` implements this trait.
pub trait SessionExtension: Send + Sync {
  /// Apply extensions to `ctx`.
  ///
  /// Called once, when the extension is registered on the engine.
  fn apply(&self, ctx: &SessionContext);

  /// A required method, seeded to break every implementor.
  fn seeded(&self);
}

/// A C-variadic function, which needs Rust 1.99.
///
/// # Safety
///
/// Reads none of its arguments.
pub unsafe extern "C" fn seeded_variadic(count: u32, _args: ...) -> u32 {
  count
}

impl<F> SessionExtension for F
where
  F: Fn(&SessionContext) + Send + Sync,
{
  fn apply(&self, ctx: &SessionContext) {
    self(ctx)
  }

  fn seeded(&self) {}
}

/// Shared handle to a registered [`SessionExtension`].
pub type SharedSessionExtension = Arc<dyn SessionExtension>;
