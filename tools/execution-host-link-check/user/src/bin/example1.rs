// SPDX-License-Identifier: Apache-2.0

//! Example 1: a system on a boundary of its own. The binary names neither
//! adaptor-std nor the port.

#[path = "../observe.rs"]
mod observe;

use fraktor_actor::kernel::ActorSystem;

fn main() {
  observe::observe("own", &ActorSystem::new(observe::OwnBoundary));
}
