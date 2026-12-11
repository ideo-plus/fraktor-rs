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

//! #1513: replays the runs of `crates/fraktor-actor/specs/dispatcher_creation.qnt`
//! on a host that cannot block a caller (`initRacingHost`), through a
//! system's execution context on a boundary whose factory makes the
//! executor. Without `std` this crate's host names no execution context and
//! has no wait signal. The spec's callers `first` and `second` are threads
//! that submit a task; the factory holds each until the trace makes it
//! return or panic. Where each caller is and how many executors were shut
//! down are compared with the trace after every step. The kernel's own
//! replay (`dispatcher_creation_mbt_test.rs`) covers the host that can wait.
//!
//! With `std` the host is the standard library's, which blocks a caller, so
//! each run parts from the trace where `second` waits instead of racing:
//! the same replay shows that the host decides.

use std::{
  cell::Cell,
  panic::{catch_unwind, AssertUnwindSafe},
  sync::{
    atomic::{AtomicBool, AtomicUsize, Ordering},
    mpsc, Arc, Mutex,
  },
  thread::{self, JoinHandle},
  thread_local,
  time::{Duration, Instant},
};

use fraktor_actor_kernel::kernel::{
  actor::{actor_system::ActorSystem, scheduler::TaskExecutor},
  executor::ShardBoundary,
  message::Envelope,
};
use fraktor_actor_port::{DispatcherExecutor, DispatcherExecutorFactory, RejectedExecution};
// Links the host this crate defines.
use no_std_reentry_verify as _;
use serde::Deserialize;

/// Where a run first parts from the trace on a host that can block a caller.
const WAITING_HOST_PARTS_AT: &str = "after secondJoins";

const LIMIT: Duration = Duration::from_secs(10);
const SETTLE: Duration = Duration::from_secs(1);
const FACTORY_FAILED: &str = "the factory failed";
const REJECTED_TWICE: &str = "executeTask was rejected twice!";

/// Scales `duration` by `FRAKTOR_TEST_TIME_FACTOR`, as CI slows the runner's
/// clock down.
fn dilated(duration: Duration) -> Duration {
  let factor = std::env::var("FRAKTOR_TEST_TIME_FACTOR")
    .ok()
    .and_then(|text| text.trim().parse::<f64>().ok())
    .filter(|factor| factor.is_finite() && *factor > 0.0)
    .unwrap_or(1.0);
  duration.mul_f64(factor)
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct State {
  action: String,
  shutdowns: i64,
  first: String,
  second: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Traces {
  racing_callers_share_one_executor_test: Vec<State>,
  racer_installs_first_test: Vec<State>,
  racer_survives_reserver_panic_test: Vec<State>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct RefuseWithoutWaiting {
  refuse_without_waiting_strands_test: Vec<State>,
}

/// What the replay sees after a step.
#[derive(PartialEq, Debug)]
struct Seen {
  shutdowns: i64,
  first: &'static str,
  second: &'static str,
}

const IN_FACTORY: &str = "in factory";
const RUNNING: &str = "running";

fn caller_seen(caller: &str) -> &'static str {
  match caller {
    | "idle" => "idle",
    | "creating" | "racing" | "stale" => IN_FACTORY,
    | "waiting" => "waiting",
    | "got" => "got",
    | "refused" => "refused",
    | "panicked" => "panicked",
    | other => panic!("the trace has no caller state {other}"),
  }
}

impl State {
  fn expected(&self) -> Seen {
    Seen { shutdowns: self.shutdowns, first: caller_seen(&self.first), second: caller_seen(&self.second) }
  }
}

thread_local! {
  /// The caller of the trace the current thread plays.
  static CALLER: Cell<Option<usize>> = const { Cell::new(None) };
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Release {
  Make,
  Panic,
}

/// Runs each task on the caller's thread.
struct InlineExecutor {
  shutdowns: Arc<AtomicUsize>,
}

impl DispatcherExecutor for InlineExecutor {
  fn execute(&self, task: Box<dyn FnOnce() + Send>) -> Result<(), RejectedExecution> {
    task();
    Ok(())
  }

  fn shutdown(&self) {
    self.shutdowns.fetch_add(1, Ordering::SeqCst);
  }
}

/// Holds the call of each caller until the trace releases it.
struct HeldFactory {
  shutdowns: Arc<AtomicUsize>,
  releases: [Mutex<mpsc::Receiver<Release>>; 2],
  in_factory: [AtomicBool; 2],
}

impl DispatcherExecutorFactory for HeldFactory {
  fn create(&self, _name: &str) -> Box<dyn DispatcherExecutor> {
    if let Some(caller) = CALLER.with(Cell::get) {
      self.in_factory[caller].store(true, Ordering::SeqCst);
      let release = self.releases[caller].lock().unwrap().recv_timeout(dilated(LIMIT)).unwrap_or(Release::Make);
      self.in_factory[caller].store(false, Ordering::SeqCst);
      assert!(release == Release::Make, "{FACTORY_FAILED}");
    }
    Box::new(InlineExecutor { shutdowns: Arc::clone(&self.shutdowns) })
  }

  fn create_pinned(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    self.create(name)
  }
}

struct FactoryBoundary {
  factory: Arc<HeldFactory>,
}

impl ShardBoundary for FactoryBoundary {
  fn post(&self, _envelope: Envelope) {}

  fn poll(&self) -> Option<Envelope> {
    None
  }

  fn poll_within(&self, _max: Duration) -> Option<Envelope> {
    None
  }

  fn has_pending(&self) -> bool {
    false
  }

  fn close(&self) {}

  fn default_dispatcher_executor_factory(&self) -> Option<Arc<dyn DispatcherExecutorFactory>> {
    Some(Arc::clone(&self.factory) as Arc<dyn DispatcherExecutorFactory>)
  }
}

/// A system and the two callers of a run.
struct Rig {
  _system: ActorSystem,
  context: Arc<dyn TaskExecutor>,
  factory: Arc<HeldFactory>,
  releases: [mpsc::Sender<Release>; 2],
  threads: [Option<JoinHandle<&'static str>>; 2],
  outcomes: [&'static str; 2],
}

impl Rig {
  fn new() -> Self {
    let (first, first_release) = mpsc::channel();
    let (second, second_release) = mpsc::channel();
    let factory = Arc::new(HeldFactory {
      shutdowns: Arc::new(AtomicUsize::new(0)),
      releases: [Mutex::new(first_release), Mutex::new(second_release)],
      in_factory: [AtomicBool::new(false), AtomicBool::new(false)],
    });
    let system = ActorSystem::new("RacingHost", Arc::new(FactoryBoundary { factory: Arc::clone(&factory) }));
    let context = system.execution_context();
    Self {
      _system: system,
      context,
      factory,
      releases: [first, second],
      threads: [None, None],
      outcomes: ["idle", "idle"],
    }
  }

  /// `caller` submits a task on a thread of its own: it got the executor
  /// when the task ran, and was refused when the submission was rejected.
  fn submit(&mut self, caller: usize) {
    let context = Arc::clone(&self.context);
    self.outcomes[caller] = RUNNING;
    self.threads[caller] = Some(thread::spawn(move || {
      CALLER.with(|slot| slot.set(Some(caller)));
      let ran = Arc::new(AtomicBool::new(false));
      let flag = Arc::clone(&ran);
      let submitted = catch_unwind(AssertUnwindSafe(|| {
        context.execute(Box::new(move || flag.store(true, Ordering::SeqCst)));
      }));
      match submitted {
        | Ok(()) if ran.load(Ordering::SeqCst) => "got",
        | Ok(()) => "lost",
        | Err(payload) => {
          let text = payload
            .downcast_ref::<String>()
            .cloned()
            .or_else(|| payload.downcast_ref::<&str>().map(|text| (*text).to_string()))
            .unwrap_or_default();
          if text.contains(REJECTED_TWICE) {
            "refused"
          } else if text.contains(FACTORY_FAILED) {
            "panicked"
          } else {
            "other panic"
          }
        },
      }
    }));
  }

  fn seen_caller(&mut self, caller: usize) -> &'static str {
    if self.threads[caller].as_ref().is_some_and(JoinHandle::is_finished) {
      let thread = self.threads[caller].take().expect("a finished thread");
      self.outcomes[caller] = thread.join().expect("the caller reports its outcome");
    }
    if self.threads[caller].is_none() {
      self.outcomes[caller]
    } else if self.factory.in_factory[caller].load(Ordering::SeqCst) {
      IN_FACTORY
    } else {
      RUNNING
    }
  }

  fn see(&mut self) -> Seen {
    Seen {
      shutdowns: i64::try_from(self.factory.shutdowns.load(Ordering::SeqCst)).expect("a small count"),
      first: self.seen_caller(0),
      second: self.seen_caller(1),
    }
  }

  fn finish(self) {
    for release in &self.releases {
      release.send(Release::Make).unwrap_or_default();
    }
    for thread in self.threads.into_iter().flatten() {
      drop(thread.join());
    }
  }
}

/// Does each action of `states` on a fresh system, and returns the first
/// state it does not match, or `None`.
fn difference(states: &[State]) -> Option<String> {
  let mut rig = Rig::new();
  let mut found = None;
  for state in states {
    match state.action.as_str() {
      // Each caller's task is the inhabitant it holds.
      | "initRacingHost" | "initRefuseWithoutWaiting" | "arrive" => {},
      | "firstCreates" => rig.submit(0),
      | "secondCreates" | "secondJoins" => rig.submit(1),
      | "firstMakes" => rig.releases[0].send(Release::Make).expect("the first call listens"),
      | "secondMakes" => rig.releases[1].send(Release::Make).expect("the second call listens"),
      | "firstPanics" => rig.releases[0].send(Release::Panic).expect("the first call listens"),
      | "secondPanics" => rig.releases[1].send(Release::Panic).expect("the second call listens"),
      | other => panic!("the replay has no action {other}"),
    }
    let expected = state.expected();
    let deadline = Instant::now() + dilated(SETTLE);
    let seen = loop {
      let seen = rig.see();
      if seen == expected || Instant::now() >= deadline {
        break seen;
      }
      thread::sleep(dilated(Duration::from_millis(1)));
    };
    if seen != expected {
      found = Some(format!("after {}: the trace has {expected:?}, the system {seen:?}", state.action));
      break;
    }
  }
  rig.finish();
  found
}

#[test]
fn dispatcher_creation_racing_host_replays_on_the_execution_context() {
  let traces =
    itf::from_str::<Traces>(include_str!("../../../crates/fraktor-actor/tests/dispatcher_creation_traces.json"))
      .expect("decode the dispatcher creation traces");
  let runs = [
    ("racingCallersShareOneExecutorTest", traces.racing_callers_share_one_executor_test),
    ("racerInstallsFirstTest", traces.racer_installs_first_test),
    ("racerSurvivesReserverPanicTest", traces.racer_survives_reserver_panic_test),
  ];
  for (name, states) in runs {
    let difference = difference(&states);
    if cfg!(feature = "std") {
      assert!(
        difference.as_deref().is_some_and(|text| text.starts_with(WAITING_HOST_PARTS_AT)),
        "{name}: {difference:?}"
      );
    } else if let Some(difference) = difference {
      panic!("{name}: {difference}");
    }
  }
}

// Negative control: the host refuses the caller that cannot wait, as the
// dispatcher did before it raced. A host that can wait parts from it at the
// same step.
#[test]
fn dispatcher_creation_racing_host_replay_rejects_refusal() {
  let refuse = itf::from_str::<RefuseWithoutWaiting>(include_str!(
    "../../../crates/fraktor-actor/tests/dispatcher_creation_refuse_without_waiting_traces.json"
  ))
  .expect("decode the refuseWithoutWaiting traces");
  let difference = difference(&refuse.refuse_without_waiting_strands_test);
  assert!(difference.as_deref().is_some_and(|text| text.starts_with("after secondJoins")), "{difference:?}");
}
