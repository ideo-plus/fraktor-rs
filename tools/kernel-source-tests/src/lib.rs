//! The kernel's source, built as a library of its own (#1021, #964, #931 S10).
//!
//! The root holds only what the kernel's source reads from its crate's root:
//! `alloc`, and `linkme`, which `library_extension!` names through `$crate`.
//! Its unit tests link the execution host of `kernel-test-host`, a
//! dev-dependency, so the product defines no test-only host.

#![no_std]
#![cfg_attr(not(test), deny(clippy::redundant_clone, clippy::unwrap_used))]

extern crate alloc;
#[cfg(test)]
extern crate std;

/// The directory of the bundle's source, so that `kernel.rs` and its child
/// modules under `kernel/` resolve as they do in the bundle. A `#[path]` on
/// the `kernel` module itself would look for the children beside `kernel.rs`.
#[path = "../../../crates/fraktor-actor/src"]
mod bundle_source {
  pub mod kernel;
}

pub use bundle_source::kernel;

#[doc(hidden)]
pub use linkme;
