// SPDX-License-Identifier: Apache-2.0
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! The execution host the build links (#931 stage S2, #941).
//!
//! The kernel reaches the host through a symbol that exactly one crate of the
//! final binary defines. A build on the standard library links the adaptor's
//! host; a build without it links one that catches nothing and names no
//! context. These tests use only the existing public constructors, as an
//! outside crate does, with a boundary of their own that does not wrap the
//! standard `ChannelBoundary`.

// The bundle defines the execution host the binary links, and nothing else
// here names it.
extern crate fraktor_actor as _;

use std::collections::VecDeque;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props};
use fraktor_actor_kernel::kernel::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::executor::ShardBoundary;
use fraktor_actor_kernel::kernel::message::{Envelope, Message};
use fraktor_actor_port::execution_host;

/// A boundary of its own, carrying envelopes in a queue.
#[derive(Default)]
struct QueueBoundary(Mutex<VecDeque<Envelope>>);

impl ShardBoundary for QueueBoundary {
  fn post(&self, envelope: Envelope) {
    self.0.lock().unwrap().push_back(envelope);
  }

  fn poll(&self) -> Option<Envelope> {
    self.0.lock().unwrap().pop_front()
  }

  fn poll_within(&self, _max: Duration) -> Option<Envelope> {
    self.poll()
  }

  fn has_pending(&self) -> bool {
    !self.0.lock().unwrap().is_empty()
  }

  fn close(&self) {}
}

type Outcome = Arc<Mutex<Option<Result<bool, String>>>>;

/// Calls back into its system from `receive`, and keeps what the call did.
struct CallBack(Outcome);

impl Actor for CallBack {
  fn receive(&mut self, context: &mut ActorContext<'_>, _message: Message) {
    let outcome = catch_unwind(AssertUnwindSafe(|| context.system().run_one())).map_err(panic_text);
    *self.0.lock().unwrap() = Some(outcome);
  }
}

fn panic_text(payload: Box<dyn std::any::Any + Send>) -> String {
  payload
    .downcast_ref::<&str>()
    .map(|text| (*text).to_string())
    .or_else(|| payload.downcast_ref::<String>().cloned())
    .unwrap_or_default()
}

/// What a call back into `system` from an actor's `receive` does: `Ok` with
/// what `run_one` returned, or `Err` with the text of the refusal.
fn call_back_from_receive(system: &mut ActorSystem) -> Result<bool, String> {
  let outcome = Outcome::default();
  let slot = Arc::clone(&outcome);
  let actor = system.actor_of(Props::new(move || CallBack(Arc::clone(&slot))));
  system.run_until_idle();
  actor.tell("go", system.dead_letters());
  system.run_until_idle();
  let taken = outcome.lock().unwrap().take();
  taken.expect("the actor received the message")
}

#[cfg(feature = "std")]
mod std_host {
  use fraktor_actor::adaptor::ChannelBoundary;

  use super::*;

  /// Example 1 of the acceptance of design §2.8: a system on a boundary of
  /// its own, with no standard boundary made at all, still tells the thread
  /// that holds its permit apart, as before the port.
  #[test]
  fn a_system_on_its_own_boundary_lets_receive_call_back_into_it() {
    let mut system = ActorSystem::new("OwnBoundary", Arc::new(QueueBoundary::default()));
    assert_eq!(call_back_from_receive(&mut system), Ok(false));
  }

  /// Example 2: the boundary of its own comes first and the standard one
  /// after it. Neither order changes what either system does.
  #[test]
  fn the_order_in_which_the_boundaries_are_made_does_not_matter() {
    let mut own = ActorSystem::new("OwnFirst", Arc::new(QueueBoundary::default()));
    assert_eq!(call_back_from_receive(&mut own), Ok(false));
    let mut standard = ActorSystem::new("StandardSecond", Arc::new(ChannelBoundary::new()));
    assert_eq!(call_back_from_receive(&mut standard), Ok(false));
    assert_eq!(call_back_from_receive(&mut own), Ok(false));
  }

  /// The binary links the standard library's host, and only that one: it
  /// catches a panic and names each thread.
  #[test]
  fn the_linked_host_catches_a_panic_and_names_each_thread() {
    let host = execution_host();
    assert!(host.catch(&mut || panic!("caught by the host")).is_err());
    let here = host.context_id();
    assert!(here.is_some());
    assert_eq!(host.context_id(), here);
    let there = std::thread::spawn(|| execution_host().context_id()).join().unwrap();
    assert!(there.is_some());
    assert_ne!(there, here);
  }
}

#[cfg(not(feature = "std"))]
mod no_std_host {
  use super::*;

  const ALREADY_BORROWED: &str = "already borrowed: re-entrant or concurrent use";

  /// The binary links the host of a build without the standard library, and
  /// only that one: it catches nothing and names no context.
  #[test]
  fn the_linked_host_catches_nothing_and_names_no_context() {
    assert_eq!(execution_host().context_id(), None);
    let escaped = catch_unwind(|| execution_host().catch(&mut || panic!("not caught by the host")));
    assert!(escaped.is_err());
  }

  /// Without a context named by the host or the boundary, a call back from
  /// `receive` is refused, as before the port (#689).
  #[test]
  fn a_call_back_from_receive_is_refused_when_no_context_is_named() {
    let mut system = ActorSystem::new("NoContext", Arc::new(QueueBoundary::default()));
    assert_eq!(call_back_from_receive(&mut system), Err(ALREADY_BORROWED.to_string()));
  }
}
