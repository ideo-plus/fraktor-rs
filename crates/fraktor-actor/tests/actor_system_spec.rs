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

// Ported from Pekko v2.0.0 (SHA 9fbd2283b1cf701c90a1223bf621942c191db61f):
//   actor-tests/src/test/scala/org/apache/pekko/actor/ActorSystemSpec.scala
//
// Three of the original's twenty cases, the ones that rest on the failure
// and the stop of the user guardian (#335, design
// docs/design/issue-234-multithread-executor.md section 11.13.21, T1 to T3):
// "shut down when /user fails" (lines 331-337), "allow configuration of
// guardian supervisor strategy" (lines 353-374) and "shut down when /user
// escalates" (lines 376-392). The case "Scala's Using automatically
// terminates ActorSystem" is in `actor_system_scala213_plus_spec.rs`; the
// other cases are not ported yet.
//
// Four additional cases cover system termination callbacks (#480,
// `ActorSystemSpec.scala:215-289`, P1 to P4): "run termination callbacks in
// order", "awaitTermination after termination callbacks", "throw
// RejectedExecutionException when shutdown", and "throw
// RejectedExecutionException or run termination callback when shutting down".
//
// Case 8, "return isTerminated status correctly" (lines 253-264), was added,
// and cases 7, 10, 14 and 18 were brought back to the original's
// observations (#729, a child of #201; design
// docs/design/issue-201-actor-system-spec.md). Case 11, "reliably create
// waves of actors" (lines 291-296), was added once #753 made a stop and a
// start under a parent with many children independent of their number
// (design docs/design/issue-753-top-level-actor-waves.md).
//
// Differences from the original:
// - Each case builds its own system named `Stop`, as the original does, the
//   way `FraktorSpec` builds its system (design 11.13.21, decision 5): a
//   `ChannelBoundary`, which supplies the standard failure catcher, an
//   `EventSinkRegistry` for `EventFilter`, and the wait driver. The original's
//   `pekko.actor.guardian-supervisor-strategy` is the typed
//   `GuardianSupervisorStrategy` setup, which holds the function that
//   creates the strategy, as the original's configurator class does.
// - The original waits for `whenTerminated` (cases 7, 10, 14 and 18); the port
//   waits for `when_terminated()` with the same limit, or with
//   `TERMINATION_WAIT` where the original waits without one.
// - Case 7: the original's scheduler calls `terminate()` on another thread
//   200 ms later. A system is driven from one thread until stage 5 of #234
//   (#256), so the test calls `terminate()` itself and checks the order the
//   original checks: the callback has run before `whenTerminated` completes.
// - An `EventFilter` without `occurrences` does not count the events in the
//   original (`TestEventListener.scala:107-110`, `:199`); the port's default
//   is `usize::MAX`, which likewise leaves the count unchecked, and its
//   `intercept_any` keeps the mute-only form. `EventFilter[Exception]("hello")` is
//   `EventFilter::typed(core::any::type_name::<&str>()).with_message("hello")`: the
//   port publishes a literal panic with the `&str` payload type name.
// - The original's `ActorSystemSpec$Strategy` escalates every failure; the
//   port returns `Directive::Escalate` directly (#398, #395), so `/user` fails
//   with the child's cause ("hello") without publishing the child's failure a
//   second time.
// - "shut down when /user escalates" also checks that the top-level actor
//   ran `post_stop`, which the original does not check.
// - Case 11: the original's `Waves` calls `context.system.actorOf`; the port
//   creates the top-level actor through the system handle with `/user` as
//   the parent, which #688 made callable from `receive` on the same thread.
//   The asks wait 20 seconds and the test 25 seconds in all, as in the
//   original. A failed wait also reports how long the waves took and how
//   many `Terminator`s were created and stopped, which the original does not
//   count.

use std::collections::HashSet;
use std::io::Write;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor::kernel::actor::{Actor, ActorContext, Kill, Props, Terminated};
use fraktor_actor::kernel::actor_path::ActorPath;
use fraktor_actor::kernel::actor_ref::ActorRef;
use fraktor_actor::kernel::actor_system::{ActorSystem, RejectedExecutionException};
use fraktor_actor::kernel::message::Message;
use fraktor_actor::kernel::setup::ActorSystemSetup;
use fraktor_actor::kernel::supervision::{Directive, GuardianSupervisorStrategy, SupervisorStrategy};
use fraktor_actor::kernel::timeout::Timeout;
use fraktor_testkit::event_filter::{EventFilter, EventSinkRegistry};
use fraktor_testkit::test_kit::{TestKit, TestProbe};

const SYSTEM_NAME: &str = "Stop";

// Measurement for #813, not to be merged: the phase timings of case 11,
// written straight to stderr so that the test harness does not capture them.
static CASE11_START: OnceLock<Instant> = OnceLock::new();

fn mark(label: &str, n: usize) {
  let elapsed = CASE11_START.get().map(Instant::elapsed).unwrap_or_default();
  let _ = writeln!(std::io::stderr(), "[case11] {:>9.3}s {label} {n}", elapsed.as_secs_f64());
}

/// The limit the port puts on a wait the original makes with
/// `Duration.Inf`: a test that would hang fails instead.
const TERMINATION_WAIT: Duration = Duration::from_secs(10);

/// The system of a case, built as `FraktorSpec` builds its own. The
/// `ChannelBoundary` supplies the standard failure catcher, so a panic is a
/// failure the executor decides.
fn kit(setup: ActorSystemSetup) -> TestKit {
  let system = ActorSystem::with_setup(SYSTEM_NAME, Arc::new(ChannelBoundary::new()), setup);
  system.set_event_sink(Arc::new(EventSinkRegistry::new()));
  fraktor_actor::adaptor::attach_wait_driver(&system);
  TestKit::new(system)
}

fn user_path() -> ActorPath {
  ActorPath::from_string(&format!("pekko://{SYSTEM_NAME}")).expect("the root path parses").with_child("user")
}

/// The original's anonymous actor that throws `Exception("hello")` on
/// "die". It counts its `post_stop`.
struct Dying {
  stopped: Arc<AtomicUsize>,
}

impl Actor for Dying {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) {
    if message.downcast_ref::<&'static str>() == Some(&"die") {
      panic!("hello");
    }
  }

  fn post_stop(&mut self) {
    self.stopped.fetch_add(1, Ordering::SeqCst);
  }
}

fn dying(stopped: &Arc<AtomicUsize>) -> Props {
  let stopped = Arc::clone(stopped);
  Props::new(move || Dying { stopped: Arc::clone(&stopped) })
}

/// The original's `ActorSystemSpec$Strategy`: a one-for-one strategy that
/// escalates every failure.
fn escalating_strategy() -> SupervisorStrategy {
  SupervisorStrategy::default_strategy().with_decider(|_, _| Directive::Escalate)
}

// Original: "shut down when /user fails"
#[test]
fn shuts_down_when_user_fails() {
  let mut kit = kit(ActorSystemSetup::empty());
  let user = kit.system().actor_selection(&user_path());
  let sender = kit.system().dead_letters();

  EventFilter::typed("ActorKilledException").intercept_any(kit.system_mut(), move || user.tell(Kill, sender));

  // Original: `Await.ready(system.whenTerminated, Duration.Inf)`.
  assert!(
    kit.system().when_terminated().try_await_result(TERMINATION_WAIT).is_ok(),
    "the system did not end after /user failed"
  );
}

// Original: "allow configuration of guardian supervisor strategy"
#[test]
fn allows_configuration_of_the_guardian_supervisor_strategy() {
  let setup =
    ActorSystemSetup::empty().with_setup(GuardianSupervisorStrategy::new(SupervisorStrategy::stopping_strategy));
  let mut kit = kit(setup);
  let stopped = Arc::new(AtomicUsize::new(0));
  let a = kit.system_mut().actor_of(dying(&stopped));
  let mut probe = TestProbe::new(kit.system_mut());
  probe.watch(&a);

  let target = a.clone();
  let sender = kit.system().dead_letters();
  EventFilter::typed(core::any::type_name::<&str>())
    .with_message("hello")
    .with_occurrences(1)
    .intercept(kit.system_mut(), move || target.tell("die", sender));

  let terminated: Terminated = probe.expect_msg_type();
  assert_eq!(terminated.target(), &a);
  assert!(terminated.existence_confirmed());
  assert!(!terminated.address_terminated());
  assert!(!kit.system().is_terminated(), "the system ended after a top-level actor was stopped");
  kit.system_mut().terminate();
}

// Original: "shut down when /user escalates"
#[test]
fn shuts_down_when_user_escalates() {
  let setup = ActorSystemSetup::empty().with_setup(GuardianSupervisorStrategy::new(escalating_strategy));
  let mut kit = kit(setup);
  let stopped = Arc::new(AtomicUsize::new(0));
  let a = kit.system_mut().actor_of(dying(&stopped));
  let sender = kit.system().dead_letters();

  EventFilter::typed(core::any::type_name::<&str>())
    .with_message("hello")
    .with_occurrences(1)
    .intercept(kit.system_mut(), move || a.tell("die", sender));

  // Original: `Await.ready(system.whenTerminated, Duration.Inf)`.
  assert!(
    kit.system().when_terminated().try_await_result(TERMINATION_WAIT).is_ok(),
    "the system did not end after /user escalated"
  );
  assert_eq!(stopped.load(Ordering::SeqCst), 1, "the top-level actor did not run post_stop once");
}

// Original: "run termination callbacks in order" (ActorSystemSpec.scala:215-235, R1/P1)
#[test]
fn runs_termination_callbacks_in_order() {
  let mut system = ActorSystem::new("TerminationCallbacksOrder", Arc::new(ChannelBoundary::new()));
  let order = Arc::new(Mutex::new(Vec::new()));

  for index in 1..=10 {
    let order = Arc::clone(&order);
    system
      .register_on_termination(move || {
        order.lock().expect("order lock").push(index);
      })
      .expect("live system accepts termination callback");
  }

  system.terminate();

  assert_eq!(*order.lock().expect("order lock"), vec![10, 9, 8, 7, 6, 5, 4, 3, 2, 1]);
}

// Original: "awaitTermination after termination callbacks" (ActorSystemSpec.scala:237-251, R2/P2)
#[test]
fn completes_termination_after_termination_callbacks() {
  let mut system = ActorSystem::new("TerminationCallbacksAwait", Arc::new(ChannelBoundary::new()));
  let when_terminated = system.when_terminated();
  let callback_was_run = Arc::new(AtomicBool::new(false));
  let completed_during_callback = Arc::new(AtomicBool::new(true));
  let flag = Arc::clone(&callback_was_run);
  let seen = Arc::clone(&completed_during_callback);
  let future = when_terminated.clone();

  system
    .register_on_termination(move || {
      seen.store(future.is_completed(), Ordering::SeqCst);
      flag.store(true, Ordering::SeqCst);
    })
    .expect("live system accepts termination callback");

  assert!(!callback_was_run.load(Ordering::SeqCst));
  system.terminate();

  // Original: `Await.ready(system2.whenTerminated, 5.seconds)`.
  assert!(when_terminated.try_await_result(Duration::from_secs(5)).is_ok(), "the system did not end in time");
  assert!(callback_was_run.load(Ordering::SeqCst), "whenTerminated completed before the callback ran");
  assert!(
    !completed_during_callback.load(Ordering::SeqCst),
    "whenTerminated was already complete while the callback ran"
  );
}

// Original: "throw RejectedExecutionException when shutdown" (ActorSystemSpec.scala:266-273, R3/P3)
#[test]
fn rejects_termination_callback_when_already_terminated() {
  let mut system = ActorSystem::new("TerminationCallbacksShutdown", Arc::new(ChannelBoundary::new()));
  system.terminate();

  let ran = Arc::new(AtomicBool::new(false));
  let flag = Arc::clone(&ran);
  let result: Result<(), RejectedExecutionException> = system.register_on_termination(move || {
    flag.store(true, Ordering::SeqCst);
  });

  let error = result.expect_err("terminated system must reject registration");
  let _: &dyn core::error::Error = &error;
  assert_eq!(error.to_string(), "ActorSystem already terminated.");
  assert!(!ran.load(Ordering::SeqCst), "rejected callback must not run");
}

// Original: "throw RejectedExecutionException or run termination callback when shutting down"
// (ActorSystemSpec.scala:275-289, R4/P4)
//
// As in the original, the callback is registered right after `terminate()`:
// it is either rejected or run, and either way exactly once.
#[test]
fn runs_or_rejects_termination_callback_when_shutting_down() {
  let mut system = ActorSystem::new("RejectedExecution-2", Arc::new(ChannelBoundary::new()));
  let count = Arc::new(AtomicUsize::new(0));

  system.terminate();
  let ran = Arc::clone(&count);
  match system.register_on_termination(move || {
    ran.fetch_add(1, Ordering::SeqCst);
  }) {
    | Ok(()) => {},
    | Err(error) => {
      assert_eq!(error.to_string(), "ActorSystem already terminated.");
      count.fetch_add(1, Ordering::SeqCst);
    },
  }

  // Original: `Await.ready(system2.whenTerminated, 10.seconds)`.
  assert!(system.when_terminated().try_await_result(Duration::from_secs(10)).is_ok(), "the system did not end in time");
  assert_eq!(count.load(Ordering::SeqCst), 1, "callback must either run once or be rejected once");
}

// Original: "return isTerminated status correctly" (ActorSystemSpec.scala:253-264)
//
// The same observation is in `when_terminated_test.rs`; the node keeps one
// file, so the case is here as well. `theSameInstanceAs` is the equality of
// the two `Terminated` values.
#[test]
fn returns_is_terminated_status_correctly() {
  let mut system = ActorSystem::new("IsTerminatedStatus", Arc::new(ChannelBoundary::new()));
  let root = ActorPath::from_string("pekko://IsTerminatedStatus").expect("the root path parses");
  let wt = system.when_terminated();
  assert!(!wt.is_completed(), "the end must not be complete while the system runs");

  let f = system.terminate();
  let terminated = wt.result().expect("the system has terminated").expect("a normal end");
  assert!(system.when_terminated().is_completed());
  assert_eq!(terminated.target().path(), root);
  assert!(terminated.address_terminated());
  assert!(terminated.existence_confirmed());
  let from_terminate = f.result().expect("terminate answers the same end").expect("a normal end");
  assert_eq!(terminated, from_terminate);
}

/// The original's `ActorSystemSpec.Terminator`: stops itself on "run".
/// The port also counts its stop, for the report of a failed wait.
struct Terminator {
  stopped: Arc<AtomicUsize>,
}

impl Actor for Terminator {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) {
    if message == "run" {
      let me = context.self_ref();
      context.stop(&me);
    }
  }

  fn post_stop(&mut self) {
    let n = self.stopped.fetch_add(1, Ordering::SeqCst) + 1;
    if n.is_multiple_of(10_000) {
      mark("stopped", n);
    }
  }
}

/// How many `Terminator`s the waves have created and how many have stopped.
#[derive(Clone, Default)]
struct WaveCounts {
  created: Arc<AtomicUsize>,
  stopped: Arc<AtomicUsize>,
}

/// The original's `ActorSystemSpec.Waves`. On a number `n` it creates `n`
/// top-level `Terminator`s from inside `receive`, watches them, and answers
/// "done" to the asker once every one of them has stopped.
///
/// The original calls `context.system.actorOf`; the port creates the
/// top-level actor through the system handle with `/user` as the parent,
/// which #688 made callable from `receive` on the same thread.
struct Waves {
  master: Option<ActorRef>,
  terminators: HashSet<ActorRef>,
  counts: WaveCounts,
}

impl Actor for Waves {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) {
    if let Some(&count) = message.downcast_ref::<i32>() {
      self.master = Some(context.sender());
      mark("wave receive begins, created so far", self.counts.created.load(Ordering::SeqCst));
      let system = context.system();
      let user = system.resolve_actor_ref(&context.self_ref().path().parent());
      let mut spent = [Duration::ZERO; 4];
      for _ in 0..count {
        let stopped = Arc::clone(&self.counts.stopped);
        let at = Instant::now();
        let man = system.spawn_child(
          &user,
          Props::new(move || Terminator { stopped: Arc::clone(&stopped) }),
          None,
          SupervisorStrategy::default_strategy(),
        );
        spent[0] += at.elapsed();
        let n = self.counts.created.fetch_add(1, Ordering::SeqCst) + 1;
        if n.is_multiple_of(10_000) {
          mark("created", n);
        }
        let at = Instant::now();
        context.watch(&man);
        spent[1] += at.elapsed();
        let at = Instant::now();
        man.tell("run", context.self_ref());
        spent[2] += at.elapsed();
        let at = Instant::now();
        self.terminators.insert(man);
        spent[3] += at.elapsed();
      }
      let _ = writeln!(
        std::io::stderr(),
        "[case11] wave loop: spawn_child {:?}, watch {:?}, tell {:?}, insert {:?}",
        spent[0],
        spent[1],
        spent[2],
        spent[3]
      );
      mark("wave receive ends, created so far", self.counts.created.load(Ordering::SeqCst));
    } else if let Some(terminated) = message.downcast_ref::<Terminated>() {
      let removed = self.terminators.remove(terminated.target());
      if removed && self.terminators.len().is_multiple_of(10_000) {
        mark("a wave's Terminated left", self.terminators.len());
      }
      if removed && self.terminators.is_empty() {
        mark("wave answers done, stopped so far", self.counts.stopped.load(Ordering::SeqCst));
        if let Some(master) = &self.master {
          master.tell("done", context.self_ref());
        }
        let me = context.self_ref();
        context.stop(&me);
      }
    }
  }

  fn pre_restart(
    &mut self,
    context: &mut ActorContext<'_>,
    reason: &(dyn core::any::Any + Send),
    message: Option<&Message>,
  ) {
    if let Some(master) = &self.master {
      let cause = reason
        .downcast_ref::<&'static str>()
        .map(|text| (*text).to_string())
        .or_else(|| reason.downcast_ref::<String>().cloned())
        .unwrap_or_else(|| "<panic>".to_string());
      master.tell(format!("failed with {cause} while processing {message:?}"), context.self_ref());
    }
    let me = context.self_ref();
    context.stop(&me);
  }
}

// Original: "reliably create waves of actors" (ActorSystemSpec.scala:291-296)
//
// Three waves of 50000 top-level actors each, as in the original. The asks
// expire after 20 seconds and the test waits 25 seconds in all, as the
// original's `timeout.duration + 5.seconds` does.
#[test]
fn reliably_creates_waves_of_actors() {
  let mut kit = kit(ActorSystemSetup::empty());
  let timeout = Timeout::new(Duration::from_secs(20));
  let counts = WaveCounts::default();
  let started = Instant::now();
  let _ = CASE11_START.set(started);
  fraktor_actor::probe813::reset();
  mark("start", 0);
  let waves: Vec<_> = (0..3)
    .map(|_| {
      let counts = counts.clone();
      let props = Props::new(move || Waves { master: None, terminators: HashSet::new(), counts: counts.clone() });
      kit.system_mut().actor_of(props).ask_with_timeout(50_000_i32, timeout)
    })
    .collect();

  // One deadline for all three answers, as the original awaits the sequence once.
  let deadline = started + timeout.duration() + Duration::from_secs(5);
  let answers: Vec<Message> = waves
    .iter()
    .enumerate()
    .map(|(index, wave)| {
      let left = deadline.saturating_duration_since(Instant::now());
      let answer = wave.try_await_result(left);
      mark("ask answered or failed, wave", index);
      answer.unwrap_or_else(|error| {
        let _ = write!(std::io::stderr(), "{}", fraktor_actor::probe813::report());
        panic!(
          "wave {index} did not answer in time after {:?}: {error:?} ({} Terminators created, {} stopped)",
          started.elapsed(),
          counts.created.load(Ordering::SeqCst),
          counts.stopped.load(Ordering::SeqCst),
        )
      })
    })
    .collect();
  assert!(answers.iter().all(|answer| *answer == "done"), "every wave must answer done: {answers:?}");
  let _ = write!(std::io::stderr(), "{}", fraktor_actor::probe813::report());
  kit.system_mut().terminate();
  mark("terminate returned", 0);
}
