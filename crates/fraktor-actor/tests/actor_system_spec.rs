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
// Differences from the original:
// - Each case builds its own system named `Stop`, as the original does, the
//   way `FraktorSpec` builds its system (design 11.13.21, decision 5): a
//   `ChannelBoundary`, which supplies the standard failure catcher, an
//   `EventSinkRegistry` for `EventFilter`, and the wait driver. The original's
//   `pekko.actor.guardian-supervisor-strategy` is the typed
//   `GuardianSupervisorStrategy` setup, which holds the function that
//   creates the strategy, as the original's configurator class does.
// - The original waits for `whenTerminated`; the port has no such value and
//   reads `is_terminated()` after the filter has driven the system.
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

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor::kernel::actor::{Actor, ActorContext, Kill, PoisonPill, Props, Terminated};
use fraktor_actor::kernel::actor_path::ActorPath;
use fraktor_actor::kernel::actor_system::{ActorSystem, RejectedExecutionException};
use fraktor_actor::kernel::message::Message;
use fraktor_actor::kernel::setup::ActorSystemSetup;
use fraktor_actor::kernel::supervision::{Directive, GuardianSupervisorStrategy, SupervisorStrategy};
use fraktor_testkit::event_filter::{EventFilter, EventSinkRegistry};
use fraktor_testkit::test_kit::{TestKit, TestProbe};

const SYSTEM_NAME: &str = "Stop";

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

  assert!(kit.system().is_terminated(), "the system did not end after /user failed");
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

  assert!(kit.system().is_terminated(), "the system did not end after /user escalated");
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
  let callback_was_run = Arc::new(AtomicBool::new(false));
  let flag = Arc::clone(&callback_was_run);

  system
    .register_on_termination(move || {
      std::thread::sleep(Duration::from_millis(20));
      flag.store(true, Ordering::SeqCst);
    })
    .expect("live system accepts termination callback");

  assert!(!callback_was_run.load(Ordering::SeqCst));
  system.terminate();

  assert!(callback_was_run.load(Ordering::SeqCst), "termination callback must finish before terminate returns");
  assert!(system.is_terminated(), "system must report terminated after terminate returns");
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
#[test]
fn runs_or_rejects_termination_callback_when_shutting_down() {
  let mut system = ActorSystem::new("TerminationCallbacksShuttingDown", Arc::new(ChannelBoundary::new()));
  let stopped = Arc::new(AtomicUsize::new(0));
  let _child = system.actor_of(dying(&stopped));
  system.run_until_idle();

  let user = system.dead_letters().path().parent().with_child("user");
  system.actor_selection(&user).tell(PoisonPill, system.dead_letters());
  assert!(system.run_one(), "the user guardian takes PoisonPill");

  let count = Arc::new(AtomicUsize::new(0));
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

  system.terminate();

  assert_eq!(count.load(Ordering::SeqCst), 1, "callback must either run once or be rejected once");
}
