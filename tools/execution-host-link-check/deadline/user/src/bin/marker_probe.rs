// SPDX-License-Identifier: Apache-2.0

//! Prints whether two identical marker statics of two crates have the same
//! address after the link: `probe.markers=distinct` or `probe.markers=folded`.

fn main() {
  let a = std::hint::black_box(marker_probe_a::provider());
  let b = std::hint::black_box(marker_probe_b::provider());
  let markers = if core::ptr::eq(a, b) { "folded" } else { "distinct" };
  println!("probe.markers={markers}");
}
