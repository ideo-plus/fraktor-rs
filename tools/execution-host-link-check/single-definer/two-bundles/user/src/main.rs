// SPDX-License-Identifier: Apache-2.0

//! Uses both bundles, so that neither is an unused dependency.

use fraktor_actor::kernel::ActorSystem;

struct Own;

impl fraktor_actor::kernel::ShardBoundary for Own {}

fn main() {
  let _ = ActorSystem::new(Own).with_permit(|_| {});
  let _ = fraktor_actor_next::kernel::Envelope;
}
