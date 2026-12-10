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

//! #689: calling back into the system from `receive` on the same execution
//! context, with fraktor-actor built without `std`.
//!
//! Run with `cargo test --manifest-path tools/no-std-reentry-verify/Cargo.toml`
//! for the `no_std` build. `--features std` runs the same tests against the
//! `std` build, which reuses the permit on the same thread (#688) whatever
//! the boundary names. The boundary of the two calls back from `receive`
//! names the host thread as the caller's execution context, as a board's
//! adaptor names its own.

use std::any::Any;
mod support {
  pub mod host;
}

use std::{
  panic::{catch_unwind, AssertUnwindSafe},
  sync::{mpsc, Arc, Barrier},
  thread,
  time::Duration,
};

use fraktor_actor_kernel::kernel::actor::ActorContext;
use no_std_reentry_verify::{
  drive_outside_receive, on_receive, resolve_from_receive, run_one_from_receive, system, Log,
};
use support::host::context;

const ALREADY_BORROWED: &str = "already borrowed: re-entrant or concurrent use";
const HANG_LIMIT: Duration = Duration::from_secs(10);

fn panic_text(payload: Box<dyn Any + Send>) -> String {
  payload
    .downcast_ref::<&str>()
    .map(|text| (*text).to_string())
    .or_else(|| payload.downcast_ref::<String>().cloned())
    .unwrap_or_default()
}

/// Runs `scenario` and fails with the panic it raised, if any.
fn run_without_panic(scenario: impl FnOnce()) {
  if let Err(payload) = catch_unwind(AssertUnwindSafe(scenario)) {
    panic!("the scenario panicked: {}", panic_text(payload));
  }
}

#[test]
fn driving_the_system_outside_receive_delivers() {
  let log = Log::default();
  run_without_panic(|| drive_outside_receive(&log));
  assert_eq!(log.entries(), ["inner got go"]);
}

#[test]
fn run_one_from_receive_delivers_to_another_actor_before_the_receive_returns() {
  let log = Log::default();
  run_without_panic(|| run_one_from_receive(&log, context));
  assert_eq!(log.entries(), ["inner got go", "outer resumed after run_one true"]);
}

#[test]
fn resolve_actor_ref_from_receive_returns_the_actor_itself() {
  let log = Log::default();
  run_without_panic(|| resolve_from_receive(&log, context));
  assert_eq!(log.entries(), ["resolved itself true"]);
}

/// Another thread that drives the system while a `receive` runs is refused
/// at once, as decision D5 keeps until stage 5 (#256). A fix that lets any
/// call through while the permit is held breaks this.
#[test]
fn another_thread_driving_while_a_receive_runs_is_refused_early() {
  let (verdict_sender, verdict) = mpsc::channel();
  thread::spawn(move || {
    let entered = Arc::new(Barrier::new(2));
    let release = Arc::new(Barrier::new(2));
    let mut system = system("NoStdOtherThread");
    let weak = system.downgrade();
    let (in_receive, leave) = (entered.clone(), release.clone());
    let outer = system.actor_of(on_receive(move |_context: &mut ActorContext<'_>| {
      in_receive.wait();
      leave.wait();
    }));
    system.run_until_idle();
    outer.tell("go", system.dead_letters());
    let driver = thread::spawn(move || system.run_until_idle());
    entered.wait();
    let refused = catch_unwind(AssertUnwindSafe(|| weak.run_one())).map_err(panic_text);
    release.wait();
    let driver_result = driver.join().map_err(panic_text);
    verdict_sender.send((refused, driver_result)).unwrap();
  });
  let (refused, driver_result) = verdict.recv_timeout(HANG_LIMIT).expect("the other thread's call hung");
  match refused {
    | Err(text) => assert!(text.contains(ALREADY_BORROWED), "refused with an unexpected panic: {text}"),
    | Ok(delivered) => panic!("the other thread drove the system (run_one returned {delivered})"),
  }
  assert!(driver_result.is_ok(), "the driving thread panicked: {driver_result:?}");
}
