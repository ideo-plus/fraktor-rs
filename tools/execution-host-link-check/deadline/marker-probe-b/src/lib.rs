// SPDX-License-Identifier: Apache-2.0

//! The other of the two marker probe crates; see `marker-probe-a`.

static PROVIDER: u8 = 0;

/// The address of this crate's marker.
#[inline(never)]
#[must_use]
pub fn provider() -> &'static u8 {
  &PROVIDER
}
