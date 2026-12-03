//! Actor core for fraktor-ng-rs.

#![cfg_attr(not(feature = "std"), no_std)]
#![cfg_attr(not(test), deny(clippy::redundant_clone, clippy::unwrap_used))]

extern crate alloc;

#[cfg(feature = "std")]
pub mod adaptor;
pub mod kernel;

/// The hooks a `no_std` build leaves unused.
///
/// The adaptor's record of the execution permits a thread holds is a
/// thread local from the standard library, so a build without it has none.
/// The kernel reaches these hooks unconditionally; here they keep the same
/// shape and record nothing, which makes `Executor::lend` take the permit
/// every time, so a call back into the system from `receive` is still
/// refused (#689).
#[cfg(not(feature = "std"))]
mod adaptor {
  use crate::kernel::executor::GatedExecutor;

  /// Records one permit, which a `no_std` build never keeps.
  pub(crate) struct HeldPermit;

  impl HeldPermit {
    pub(crate) fn register(_gate: &GatedExecutor) -> Self {
      Self
    }
  }

  /// Returns whether this thread holds the permit of `gate`, which a
  /// `no_std` build never records.
  pub(crate) fn holds_permit(_gate: &GatedExecutor) -> bool {
    false
  }

  /// Returns whether this thread holds no permit, which a `no_std` build
  /// cannot tell, so a fatal delivery waits for the next call.
  pub(crate) fn holds_no_permit() -> bool {
    false
  }

  /// Runs the outermost call into a system. A `no_std` build cannot catch
  /// a panic, so it unwinds or aborts as the target decides.
  pub(crate) fn catch_outermost<R>(body: impl FnOnce() -> R) -> Result<R, core::convert::Infallible> {
    Ok(body())
  }

  /// Never called: a `no_std` build catches no panic to resume.
  pub(crate) fn resume_outermost(payload: core::convert::Infallible) -> ! {
    match payload {}
  }
}
