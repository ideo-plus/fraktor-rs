// SPDX-License-Identifier: Apache-2.0

//! Defines a host of its own beside the one the bundle links: the binary
//! must not link.

#[path = "../observe.rs"]
mod observe;

use fraktor_actor::kernel::ActorSystem;
use fraktor_actor_port::{ExecutionHost, PanicPayload};

struct OwnHost;

impl ExecutionHost for OwnHost {
  fn catch(&self, body: &mut dyn FnMut()) -> Result<(), PanicPayload> {
    body();
    Ok(())
  }

  fn resume(&self, payload: PanicPayload) -> ! {
    std::panic::resume_unwind(payload)
  }

  fn context_id(&self) -> Option<usize> {
    Some(7)
  }
}

fraktor_actor_port::define_execution_host!(OwnHost);

fn main() {
  observe::observe("own_host", &ActorSystem::new(observe::OwnBoundary));
}
