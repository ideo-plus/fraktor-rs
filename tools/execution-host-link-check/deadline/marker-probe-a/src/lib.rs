// SPDX-License-Identifier: Apache-2.0

//! One of two crates with the same declaration as the marker that each
//! invocation of `define_execution_host!` defines, `static PROVIDER: u8 = 0;`.
//! The `marker_probe` binary compares the two addresses: equal addresses mean
//! the linker folded two identical statics into one (for example MSVC's
//! `/OPT:ICF`), and then two invocations' markers would compare equal.

static PROVIDER: u8 = 0;

/// The address of this crate's marker.
#[inline(never)]
#[must_use]
pub fn provider() -> &'static u8 {
  &PROVIDER
}
