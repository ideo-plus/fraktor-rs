// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! #1513: replays `crates/fraktor-actor/specs/dispatcher_lifecycle.qnt`
//! traces (written by scripts/quint_run_fixtures.py) on a real
//! [`LazyDispatcherExecutor`](super::super::LazyDispatcherExecutor) and the
//! system's revolving-wheel scheduler on a hand-driven clock. Each action of
//! a run is done on them, and the dispatcher's inhabitants, schedule,
//! executor, the executors shut down and whether an inhabitant found an
//! executor are compared with the trace after every step.
//!
//! The spec's two callers, `first` and `second`, are threads that ask the
//! dispatcher for its executor. The factory holds each of them until the
//! trace makes it return or panic, so a caller is seen in the factory,
//! registered as the waiter of the creation, or done with what it got. The
//! kernel's test host can block a caller, so the runs on a host that cannot
//! (`initRacingHost`) are replayed by tools/no-std-reentry-verify.

use alloc::{boxed::Box, format, string::String, vec::Vec};
use core::cell::Cell;
use core::time::Duration;
use std::sync::mpsc;
use std::thread::{self, JoinHandle};
use std::thread_local;
use std::time::Instant;

use fraktor_actor_kernel_domain::dispatch::ShutdownSchedule;
use portable_atomic::{AtomicBool, Ordering};
use serde::Deserialize;
use spin::Mutex;

use super::{dilated, Rig};
use crate::kernel::dispatch::PoolAttachment;
use crate::kernel::sync::Arc;

/// How long a caller stays in the factory at most, and how long a step may
/// take to settle.
const LIMIT: Duration = Duration::from_secs(10);
const SETTLE: Duration = Duration::from_secs(1);

#[derive(Deserialize, PartialEq, Debug)]
#[serde(rename_all = "camelCase")]
struct State {
  action: String,
  inhabitants: i64,
  schedule: i64,
  live: bool,
  timers: i64,
  scheduler_open: bool,
  shutdowns: i64,
  stranded: bool,
  first: String,
  second: String,
}

/// What the replay sees after a step.
#[derive(PartialEq, Debug)]
struct Seen {
  inhabitants: i64,
  schedule: i64,
  live: bool,
  timers: i64,
  scheduler_open: bool,
  shutdowns: i64,
  stranded: bool,
  first: &'static str,
  second: &'static str,
  /// A creation is reserved.
  reserved: bool,
}

const IN_FACTORY: &str = "in factory";
const WAITING: &str = "waiting";
const RUNNING: &str = "running";

/// Where a caller of the trace is, as the replay sees it: a call of the
/// factory, current or stale, racing or not, is in the factory.
fn caller_seen(caller: &str) -> &'static str {
  match caller {
    | "idle" => "idle",
    | "creating" | "racing" | "stale" => IN_FACTORY,
    | "waiting" => WAITING,
    | "got" => "got",
    | "refused" => "refused",
    | "panicked" => "panicked",
    | other => panic!("the trace has no caller state {other}"),
  }
}

impl State {
  fn expected(&self) -> Seen {
    Seen {
      inhabitants: self.inhabitants,
      schedule: self.schedule,
      live: self.live,
      timers: self.timers,
      scheduler_open: self.scheduler_open,
      shutdowns: self.shutdowns,
      stranded: self.stranded,
      first: caller_seen(&self.first),
      second: caller_seen(&self.second),
      reserved: self.first == "creating" || self.second == "creating",
    }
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

/// The two callers: their threads, how the factory ends for each, and
/// whether each is inside the factory.
struct Callers {
  threads: [Option<JoinHandle<bool>>; 2],
  outcomes: [&'static str; 2],
  releases: [mpsc::Sender<Release>; 2],
  in_factory: Arc<[AtomicBool; 2]>,
}

impl Callers {
  /// Makes the callers, each held in `rig`'s factory until released.
  fn new(rig: &Rig) -> Self {
    let (first, first_release) = mpsc::channel();
    let (second, second_release) = mpsc::channel();
    let receivers = Arc::new([Mutex::new(first_release), Mutex::new(second_release)]);
    let in_factory = Arc::new([AtomicBool::new(false), AtomicBool::new(false)]);
    let inside = Arc::clone(&in_factory);
    *rig.factory.gate.lock() = Some(Arc::new(move || {
      let Some(caller) = CALLER.with(Cell::get) else {
        return;
      };
      inside[caller].store(true, Ordering::SeqCst);
      let release = receivers[caller].lock().recv_timeout(dilated(LIMIT)).unwrap_or(Release::Make);
      inside[caller].store(false, Ordering::SeqCst);
      assert!(release == Release::Make, "the factory failed");
    }));
    Self { threads: [None, None], outcomes: ["idle", "idle"], releases: [first, second], in_factory }
  }

  /// `caller` asks the dispatcher for its executor on a thread of its own.
  fn ask(&mut self, rig: &Rig, caller: usize) {
    let dispatcher = Arc::clone(&rig.dispatcher);
    self.outcomes[caller] = RUNNING;
    self.threads[caller] = Some(thread::spawn(move || {
      CALLER.with(|slot| slot.set(Some(caller)));
      dispatcher.executor().is_some()
    }));
  }

  fn release(&self, caller: usize, release: Release) {
    self.releases[caller].send(release).expect("the caller's factory call listens");
  }

  /// Where `caller` is: done with what it got, in the factory, registered as
  /// the waiter, or between the two.
  fn seen(&mut self, caller: usize, waiters: usize) -> &'static str {
    if self.threads[caller].as_ref().is_some_and(JoinHandle::is_finished) {
      let thread = self.threads[caller].take().expect("a finished thread");
      self.outcomes[caller] = match thread.join() {
        | Ok(true) => "got",
        | Ok(false) => "refused",
        | Err(_) => "panicked",
      };
    }
    if self.threads[caller].is_none() {
      return self.outcomes[caller];
    }
    if self.in_factory[caller].load(Ordering::SeqCst) {
      IN_FACTORY
    } else if waiters > 0 {
      WAITING
    } else {
      RUNNING
    }
  }

  /// Lets every factory call return, and joins the callers that end within
  /// `SETTLE`. A caller the dispatcher never wakes is left behind.
  fn finish(self) {
    for release in &self.releases {
      release.send(Release::Make).unwrap_or_default();
    }
    let deadline = Instant::now() + dilated(SETTLE);
    for thread in self.threads.into_iter().flatten() {
      while !thread.is_finished() && Instant::now() < deadline {
        thread::sleep(dilated(Duration::from_millis(1)));
      }
      if thread.is_finished() {
        drop(thread.join());
      }
    }
  }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Traces {
  idle_shuts_down_after_timeout_test: Vec<State>,
  arrival_before_timeout_keeps_executor_test: Vec<State>,
  leaving_twice_reschedules_test: Vec<State>,
  work_after_shutdown_recreates_test: Vec<State>,
  task_after_terminate_shuts_down_test: Vec<State>,
  closing_runs_the_waiting_shutdown_test: Vec<State>,
  closing_while_rescheduled_shuts_down_test: Vec<State>,
  dropped_timer_shuts_down_test: Vec<State>,
  concurrent_caller_waits_for_creation_test: Vec<State>,
  waiter_creates_after_factory_panic_test: Vec<State>,
  last_leave_retires_creation_test: Vec<State>,
  stale_panic_leaves_creation_free_test: Vec<State>,
  new_creation_beside_stale_call_test: Vec<State>,
  terminate_retires_creation_test: Vec<State>,
}

impl Traces {
  fn runs(self) -> [(&'static str, Vec<State>); 14] {
    [
      ("idleShutsDownAfterTimeoutTest", self.idle_shuts_down_after_timeout_test),
      ("arrivalBeforeTimeoutKeepsExecutorTest", self.arrival_before_timeout_keeps_executor_test),
      ("leavingTwiceReschedulesTest", self.leaving_twice_reschedules_test),
      ("workAfterShutdownRecreatesTest", self.work_after_shutdown_recreates_test),
      ("taskAfterTerminateShutsDownTest", self.task_after_terminate_shuts_down_test),
      ("closingRunsTheWaitingShutdownTest", self.closing_runs_the_waiting_shutdown_test),
      ("closingWhileRescheduledShutsDownTest", self.closing_while_rescheduled_shuts_down_test),
      ("droppedTimerShutsDownTest", self.dropped_timer_shuts_down_test),
      ("concurrentCallerWaitsForCreationTest", self.concurrent_caller_waits_for_creation_test),
      ("waiterCreatesAfterFactoryPanicTest", self.waiter_creates_after_factory_panic_test),
      ("lastLeaveRetiresCreationTest", self.last_leave_retires_creation_test),
      ("stalePanicLeavesCreationFreeTest", self.stale_panic_leaves_creation_free_test),
      ("newCreationBesideStaleCallTest", self.new_creation_beside_stale_call_test),
      ("terminateRetiresCreationTest", self.terminate_retires_creation_test),
    ]
  }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct NoRecreate {
  no_recreate_strands_test: Vec<State>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct IgnoreInhabitants {
  ignore_inhabitants_shuts_busy_test: Vec<State>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ForgetSchedule {
  forget_schedule_keeps_idle_test: Vec<State>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ForgetWaiters {
  forget_waiters_strands_waiter_test: Vec<State>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct RacingCreate {
  racing_create_makes_two_test: Vec<State>,
}

fn schedule_code(schedule: ShutdownSchedule) -> i64 {
  match schedule {
    | ShutdownSchedule::Unscheduled => 0,
    | ShutdownSchedule::Scheduled => 1,
    | ShutdownSchedule::Rescheduled => 2,
  }
}

fn see(rig: &Rig, callers: &mut Callers, stranded: bool) -> Seen {
  let lifecycle = rig.dispatcher.lifecycle();
  let scheduler = rig.scheduler.as_deref();
  let waiters = rig.dispatcher.creation_waiters();
  Seen {
    inhabitants: i64::try_from(lifecycle.inhabitants()).expect("a small count"),
    schedule: schedule_code(lifecycle.schedule()),
    live: rig.dispatcher.current_executor().is_some(),
    timers: i64::from(scheduler.is_some_and(|scheduler| scheduler.time_until_next_tick().is_some())),
    scheduler_open: scheduler.is_some_and(|scheduler| !scheduler.is_closed()),
    shutdowns: i64::try_from(rig.factory.shutdowns()).expect("a small count"),
    stranded,
    first: callers.seen(0, waiters.unwrap_or(0)),
    second: callers.seen(1, waiters.unwrap_or(0)),
    reserved: waiters.is_some(),
  }
}

/// Does each action of `states` on a fresh dispatcher, and returns the first
/// state the dispatcher does not match, or `None`. A caller's thread moves on
/// its own, so a step may take until `SETTLE` to match.
fn difference(states: &[State]) -> Option<String> {
  let mut rig = Rig::new();
  let mut callers = Callers::new(&rig);
  let mut inhabitants: Vec<PoolAttachment> = Vec::new();
  let mut terminated = false;
  let mut stranded = false;
  let mut found = None;
  for state in states {
    match state.action.as_str() {
      | "initWaitingHost" | "initNoRecreate" | "initIgnoreInhabitants" | "initForgetSchedule"
      | "initForgetWaiters" | "initRacingCreate" => {},
      | "arrive" => inhabitants.push(PoolAttachment::shared(&rig.dispatcher)),
      | "use" if terminated => {
        if rig.dispatcher.execute(Box::new(|| {})).is_ok() {
          rig.factory.latest().run_all();
        } else {
          stranded = true;
        }
      },
      | "use" => stranded |= rig.dispatcher.executor().is_none(),
      | "leave" => drop(inhabitants.pop().expect("an inhabitant to leave")),
      | "fire" => rig.pass_timeout(),
      // The scheduler drops the action unrun when it goes away.
      | "dropTimer" => drop(rig.scheduler.take()),
      | "closeScheduler" => rig.close_scheduler(),
      | "terminate" => {
        rig.dispatcher.terminate();
        terminated = true;
      },
      | "firstCreates" | "firstJoins" => callers.ask(&rig, 0),
      | "secondCreates" | "secondJoins" => callers.ask(&rig, 1),
      | "firstMakes" => callers.release(0, Release::Make),
      | "secondMakes" => callers.release(1, Release::Make),
      | "firstPanics" => callers.release(0, Release::Panic),
      | "secondPanics" => callers.release(1, Release::Panic),
      | other => panic!("the replay has no action {other}"),
    }
    let expected = state.expected();
    let deadline = Instant::now() + dilated(SETTLE);
    let seen = loop {
      let seen = see(&rig, &mut callers, stranded);
      if seen == expected || Instant::now() >= deadline {
        break seen;
      }
      thread::sleep(dilated(Duration::from_millis(1)));
    };
    if seen != expected {
      found = Some(format!("after {}: the trace has {expected:?}, the dispatcher {seen:?}", state.action));
      break;
    }
  }
  callers.finish();
  found
}

#[test]
fn dispatcher_lifecycle_replays_on_the_dispatcher() {
  let traces =
    itf::from_str::<Traces>(include_str!("../../../../fraktor-actor/tests/dispatcher_lifecycle_traces.json"))
      .expect("decode the dispatcher lifecycle traces");
  for (name, states) in traces.runs() {
    if let Some(difference) = difference(&states) {
      panic!("{name}: {difference}");
    }
  }
}

// Negative controls: each broken mode of the spec, written by
// scripts/quint_run_fixtures.py, does what the real dispatcher does not.
#[test]
fn dispatcher_lifecycle_replay_rejects_each_broken_mode() {
  let no_recreate = itf::from_str::<NoRecreate>(include_str!(
    "../../../../fraktor-actor/tests/dispatcher_lifecycle_no_recreate_traces.json"
  ))
  .expect("decode the noRecreate traces");
  let ignore_inhabitants = itf::from_str::<IgnoreInhabitants>(include_str!(
    "../../../../fraktor-actor/tests/dispatcher_lifecycle_ignore_inhabitants_traces.json"
  ))
  .expect("decode the ignoreInhabitants traces");
  let forget_schedule = itf::from_str::<ForgetSchedule>(include_str!(
    "../../../../fraktor-actor/tests/dispatcher_lifecycle_forget_schedule_traces.json"
  ))
  .expect("decode the forgetSchedule traces");
  let forget_waiters = itf::from_str::<ForgetWaiters>(include_str!(
    "../../../../fraktor-actor/tests/dispatcher_lifecycle_forget_waiters_traces.json"
  ))
  .expect("decode the forgetWaiters traces");
  let racing_create = itf::from_str::<RacingCreate>(include_str!(
    "../../../../fraktor-actor/tests/dispatcher_lifecycle_racing_create_traces.json"
  ))
  .expect("decode the racingCreate traces");
  let mutants = [
    ("noRecreate", no_recreate.no_recreate_strands_test, "after use"),
    ("ignoreInhabitants", ignore_inhabitants.ignore_inhabitants_shuts_busy_test, "after fire"),
    ("forgetSchedule", forget_schedule.forget_schedule_keeps_idle_test, "after leave"),
    ("forgetWaiters", forget_waiters.forget_waiters_strands_waiter_test, "after firstPanics"),
    ("racingCreate", racing_create.racing_create_makes_two_test, "after secondJoins"),
  ];
  for (name, states, diverges_at) in mutants {
    let difference = difference(&states);
    assert!(difference.as_deref().is_some_and(|text| text.starts_with(diverges_at)), "{name}: {difference:?}");
  }
}
