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

//! #689: the execution context a boundary names
//! (`ShardBoundary::reentry_context_id`).
//!
//! The boundary names each host thread as one context, and the host's model
//! of an interrupt as another (`support/host.rs`). Without `std` the system
//! tells the contexts apart by that name; with `std` it ignores the name and
//! tells threads apart itself (#688), so the tests that need the name are
//! `no_std` only.

mod support {
  pub mod host;
}

use std::{
  panic::{catch_unwind, AssertUnwindSafe},
  sync::{
    atomic::{AtomicBool, Ordering},
    mpsc, Arc, Barrier, LazyLock,
  },
  thread,
};

use fraktor_actor_kernel::kernel::{
  actor::{ActorContext, Props},
  actor::actor_system::ActorSystem,
  actor::supervision::SupervisorStrategy,
};
#[cfg(not(feature = "std"))]
use no_std_reentry_verify::system;
use no_std_reentry_verify::{compat, on_receive, recorder, system_declaring, system_declaring_with_poll_hook, Log};
use support::host::{context, outcome, panic_text, HANG_LIMIT};
#[cfg(not(feature = "std"))]
use support::host::{in_interrupt, FIRST_IRQ};

/// Drives `system` with an actor that waits in `receive`, and returns what
/// a call from another thread made meanwhile.
fn call_from_another_thread_while_a_receive_waits(mut system: ActorSystem) -> String {
  let (verdict_sender, verdict) = mpsc::channel();
  thread::spawn(move || {
    let entered = Arc::new(Barrier::new(2));
    let release = Arc::new(Barrier::new(2));
    let weak = system.downgrade();
    let (in_receive, leave) = (entered.clone(), release.clone());
    let waiter = system.actor_of(on_receive(move |_context: &mut ActorContext<'_>| {
      in_receive.wait();
      leave.wait();
    }));
    system.run_until_idle();
    waiter.tell("wait", system.dead_letters());
    let caller = thread::spawn(move || {
      entered.wait();
      let seen = outcome(|| weak.run_one());
      release.wait();
      seen
    });
    system.run_until_idle();
    verdict_sender.send(caller.join().map_err(panic_text)).unwrap();
  });
  verdict.recv_timeout(HANG_LIMIT).expect("the call from another thread hung").expect("the caller panicked")
}

#[test]
fn same_context_reenters_from_receive() {
  let log = Log::default();
  let mut system = system_declaring("K689Same", context);
  let inner = system.actor_of(recorder("inner", &log));
  let outer_log = log.clone();
  let outer = system.actor_of(on_receive(move |context: &mut ActorContext<'_>| {
    inner.tell("go", context.self_ref());
    let seen = outcome(|| context.system().run_one());
    outer_log.push(format!("same context {seen}"));
  }));
  system.run_until_idle();
  outer.tell("go", system.dead_letters());
  system.run_until_idle();
  assert_eq!(log.entries(), ["inner got go", "same context returned true"]);
}

#[test]
fn another_context_is_refused_while_a_receive_runs() {
  assert_eq!(call_from_another_thread_while_a_receive_waits(system_declaring("K689Other", context)), "refused");
}

/// `no_std` only: with `std` the thread's own record lets it re-enter (#688).
#[cfg(not(feature = "std"))]
#[test]
fn without_a_declaration_the_reentry_is_refused() {
  let log = Log::default();
  let mut system = system("K689Undeclared");
  let outer_log = log.clone();
  let outer = system.actor_of(on_receive(move |context: &mut ActorContext<'_>| {
    let seen = outcome(|| context.system().run_one());
    outer_log.push(format!("undeclared {seen}"));
  }));
  system.run_until_idle();
  outer.tell("go", system.dead_letters());
  system.run_until_idle();
  assert_eq!(log.entries(), ["undeclared refused"]);
}

/// `no_std` only: `usize::MAX` names no context, so the call back is refused
/// as without a declaration, even though the record of a free permit holds
/// the same value.
#[cfg(not(feature = "std"))]
#[test]
fn usize_max_names_no_context() {
  let log = Log::default();
  let mut system = system_declaring("K689UsizeMax", || usize::MAX);
  let outer_log = log.clone();
  let outer = system.actor_of(on_receive(move |context: &mut ActorContext<'_>| {
    let seen = outcome(|| context.system().run_one());
    outer_log.push(format!("usize::MAX {seen}"));
  }));
  system.run_until_idle();
  outer.tell("go", system.dead_letters());
  system.run_until_idle();
  assert_eq!(log.entries(), ["usize::MAX refused"]);
}

/// `no_std` only: a `std` build tells threads apart, and the host's model
/// of an interrupt runs on the preempted thread.
#[cfg(not(feature = "std"))]
#[test]
fn an_interrupt_during_receive_is_refused_and_the_preempted_context_still_reenters() {
  let log = Log::default();
  let mut system = system_declaring("K689Interrupt", context);
  let mut other = system_declaring("K689OtherSystem", context);
  let other_weak = other.downgrade();
  let other_inner = other.actor_of(recorder("other system", &log));
  other.run_until_idle();
  let other_sender = other.dead_letters();
  let outer_log = log.clone();
  let outer = system.actor_of(on_receive(move |context: &mut ActorContext<'_>| {
    let weak = context.system();
    let from_interrupt = in_interrupt(FIRST_IRQ + 15, || outcome(|| weak.run_one()));
    outer_log.push(format!("interrupt on the held system {from_interrupt}"));
    other_inner.tell("go", other_sender.clone());
    let other_from_interrupt = in_interrupt(FIRST_IRQ + 15, || outcome(|| other_weak.run_one()));
    outer_log.push(format!("interrupt on another system {other_from_interrupt}"));
    let resumed = outcome(|| weak.run_one());
    outer_log.push(format!("preempted context {resumed}"));
  }));
  system.run_until_idle();
  outer.tell("go", system.dead_letters());
  system.run_until_idle();
  assert_eq!(
    log.entries(),
    [
      "interrupt on the held system refused",
      "other system got go",
      "interrupt on another system returned true",
      "preempted context returned false",
    ]
  );
}

/// A context whose earlier call returned does not keep the permit: its next
/// call takes it again, so another context is refused meanwhile.
#[test]
fn the_hold_ends_when_the_call_returns() {
  let mut system = system_declaring("K689Return", context);
  let outer = system.actor_of(on_receive(move |context: &mut ActorContext<'_>| {
    context.system().run_one();
  }));
  system.run_until_idle();
  outer.tell("go", system.dead_letters());
  system.run_until_idle();
  assert_eq!(call_from_another_thread_while_a_receive_waits(system), "refused");
}

static POLL_ARMED: AtomicBool = AtomicBool::new(false);
static POLL_ENTERED: LazyLock<Barrier> = LazyLock::new(|| Barrier::new(2));
static POLL_RELEASE: LazyLock<Barrier> = LazyLock::new(|| Barrier::new(2));

fn wait_in_poll_once() {
  if POLL_ARMED.swap(false, Ordering::AcqRel) {
    POLL_ENTERED.wait();
    POLL_RELEASE.wait();
  }
}

/// The same after the earlier call unwound out of `receive`. Without a
/// catcher the failure is fatal and the system stops. The context that
/// unwound calls again and waits while the system polls the boundary of the
/// stopping system, which it does holding the permit; another thread that
/// calls meanwhile is refused. A hold left over from the unwind would let
/// the second call run without the permit, and the other thread through.
#[test]
fn the_hold_ends_when_the_call_unwinds() {
  let mut system = system_declaring_with_poll_hook("K689Unwind", context, wait_in_poll_once);
  let weak = system.downgrade();
  let failing = system.actor_of(on_receive(move |context: &mut ActorContext<'_>| {
    context.system().run_one();
    panic!("receive failed after re-entering");
  }));
  system.run_until_idle();
  failing.tell("go", system.dead_letters());
  let unwound = catch_unwind(AssertUnwindSafe(|| system.run_until_idle())).map_err(panic_text);
  assert_eq!(unwound, Err("receive failed after re-entering".to_string()));
  let other_weak = weak.clone();
  let other = thread::spawn(move || {
    POLL_ENTERED.wait();
    let seen = outcome(|| other_weak.run_one());
    POLL_RELEASE.wait();
    seen
  });
  POLL_ARMED.store(true, Ordering::Release);
  let again = outcome(|| weak.run_until_idle());
  assert_eq!(again, "returned ()");
  assert_eq!(other.join().map_err(panic_text), Ok("refused".to_string()));
}

/// On `std` a boundary's declaration is ignored: a constant does not let
/// another thread through (D5 until #256).
#[cfg(feature = "std")]
#[test]
fn a_constant_declaration_does_not_lift_d5_on_std() {
  assert_eq!(call_from_another_thread_while_a_receive_waits(system_declaring("K689StdConstant", || 7)), "refused");
}

/// Without `std` a constant declares that one context alone drives the
/// system; another thread breaking that promise is let through.
#[cfg(not(feature = "std"))]
#[test]
fn a_constant_declaration_is_a_promise_of_one_context_without_std() {
  assert_eq!(
    call_from_another_thread_while_a_receive_waits(system_declaring("K689NoStdConstant", || 7)),
    "returned false"
  );
}

/// #688's spawn, stop and watch from `receive`
/// (`crates/fraktor-actor/tests/system_reentry_test.rs`) on the declared
/// context: they take effect before the `receive` returns.
#[test]
fn spawn_and_stop_from_receive_take_effect_before_the_receive_returns() {
  let log = Log::default();
  let mut system = system_declaring("K689SpawnStop", context);
  let sibling = system.actor_of(recorder("sibling", &log));
  let outer_log = log.clone();
  let outer = system.actor_of(on_receive(move |context: &mut ActorContext<'_>| {
    let system = context.system();
    let parent = context.self_ref();
    let strategy = SupervisorStrategy::default_strategy();
    let first = system.try_spawn_child(&parent, Props::empty(), Some("kid"), strategy.clone());
    let second = system.try_spawn_child(&parent, Props::empty(), Some("kid"), strategy);
    outer_log.push(format!("spawn {} then {}", first.is_ok(), second.is_err()));
    system.watch(&parent, &sibling);
    sibling.tell("before stop", parent.clone());
    system.stop(&sibling);
    system.run_until_idle();
    outer_log.push(format!("sibling stopped {}", system.is_actor_terminated(&sibling)));
  }));
  system.run_until_idle();
  outer.tell("go", system.dead_letters());
  system.run_until_idle();
  assert_eq!(log.entries(), ["spawn true then true", "sibling got before stop", "sibling stopped true"]);
}

/// #688's call through another system on the declared context: the second
/// system's `receive` drives the first system again, whose permit the same
/// context holds further out.
#[test]
fn reentry_through_another_system_reaches_the_first_system_again() {
  let log = Log::default();
  let mut first = system_declaring("K689First", context);
  let mut second = system_declaring("K689Second", context);
  let target = first.actor_of(recorder("target", &log));
  let first_weak = first.downgrade();
  let middle_log = log.clone();
  let middle = second.actor_of(on_receive(move |context: &mut ActorContext<'_>| {
    target.tell("from second", context.self_ref());
    let delivered = first_weak.run_one();
    middle_log.push(format!("second resumed after run_one {delivered}"));
  }));
  second.run_until_idle();
  let second_weak = second.downgrade();
  let outer_log = log.clone();
  let outer = first.actor_of(on_receive(move |context: &mut ActorContext<'_>| {
    middle.tell("go", context.self_ref());
    second_weak.run_until_idle();
    outer_log.push("first resumed");
  }));
  first.run_until_idle();
  outer.tell("go", first.dead_letters());
  first.run_until_idle();
  assert_eq!(log.entries(), ["target got from second", "second resumed after run_one true", "first resumed"]);
}

/// #688's end started from `receive` on the declared context: the system
/// ends once, after the `receive` returns, and its callback runs then.
#[test]
fn termination_started_from_receive_completes_once_after_the_receive_returns() {
  let log = Log::default();
  let mut system = system_declaring("K689Termination", context);
  let future = system.when_terminated();
  let callback_log = log.clone();
  let callback_future = future.clone();
  system
    .register_on_termination(move || {
      callback_log.push(format!("callback with future completed {}", callback_future.is_completed()));
    })
    .unwrap();
  let outer_log = log.clone();
  let outer_future = future.clone();
  let outer = system.actor_of(on_receive(move |context: &mut ActorContext<'_>| {
    let system = context.system();
    let user_guardian = system.resolve_actor_ref(&context.self_ref().path().parent());
    system.stop(&user_guardian);
    system.run_until_idle();
    outer_log.push(format!("receive returns with future completed {}", outer_future.is_completed()));
  }));
  system.run_until_idle();
  outer.tell("go", system.dead_letters());
  system.run_until_idle();
  assert_eq!(log.entries(), ["receive returns with future completed false", "callback with future completed false"]);
  assert!(future.is_completed());
}

/// Code written before the method still builds and keeps its meaning
/// (`src/compat.rs`).
#[test]
fn a_boundary_from_before_the_method_names_no_context() {
  let (own, traced, declared, _system) = compat::uses();
  assert_eq!((own, traced, declared), ("the boundary's own meaning", 42, None));
}
