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
// Differences from the original:
// - Each case builds its own system named `Stop`, as the original does, the
//   way `FraktorSpec` builds its system (design 11.13.21, decision 5): a
//   `ChannelBoundary`, `UnwindCatcher`, an `EventSinkRegistry` for
//   `EventFilter`, and the wait driver. The original's
//   `pekko.actor.guardian-supervisor-strategy` is the typed
//   `GuardianSupervisorStrategy` setup, which holds the function that
//   creates the strategy, as the original's configurator class does.
// - The original waits for `whenTerminated`; the port has no such value and
//   reads `is_terminated()` after the filter has driven the system.
// - An `EventFilter` without `occurrences` does not count the events in the
//   original (`TestEventListener.scala:107-110`, `:199`); the port writes it
//   as `intercept_any`. `EventFilter[Exception]("hello")` is
//   `EventFilter::typed("RuntimeException").with_message("hello")`: the port
//   publishes a panic with the cause name `RuntimeException`.
// - The original's `ActorSystemSpec$Strategy` escalates every failure; the
//   port has no `Escalate` directive and writes it as a decider that panics
//   (design 11.13.4). Its message is "hello", the message the original's
//   `/user` fails with when it rethrows the child's cause.
// - "shut down when /user escalates" also checks that the top-level actor
//   ran `post_stop`, which the original does not check.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use fraktor_actor::adaptor::{ChannelBoundary, UnwindCatcher};
use fraktor_actor::kernel::actor::{Actor, ActorContext, Props, Terminated};
use fraktor_actor::kernel::actor_path::ActorPath;
use fraktor_actor::kernel::actor_system::ActorSystem;
use fraktor_actor::kernel::message::Message;
use fraktor_actor::kernel::setup::ActorSystemSetup;
use fraktor_actor::kernel::supervision::{GuardianSupervisorStrategy, SupervisorStrategy};
use fraktor_testkit::event_filter::{EventFilter, EventSinkRegistry};
use fraktor_testkit::test_kit::{TestKit, TestProbe};

const SYSTEM_NAME: &str = "Stop";

/// Pekko's `Kill`.
///
/// On main the port's `Kill` is the string "Kill"; after #336 it is the
/// public `Kill` type and this string is an ordinary message.
const KILL: &str = "Kill";

/// The system of a case, built as `FraktorSpec` builds its own. After #336
/// `ActorSystem::with_setup` installs `UnwindCatcher` by default and builds
/// the same system.
fn kit(setup: ActorSystemSetup) -> TestKit {
  let system = ActorSystem::with_setup_and_failure_catcher(
    SYSTEM_NAME,
    Arc::new(ChannelBoundary::new()),
    setup,
    Arc::new(UnwindCatcher),
  );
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
  SupervisorStrategy::default_strategy().with_decider(|_, _| panic!("hello"))
}

// Original: "shut down when /user fails"
#[test]
fn shuts_down_when_user_fails() {
  let mut kit = kit(ActorSystemSetup::empty());
  let user = kit.system().actor_selection(&user_path());
  let sender = kit.system().dead_letters();

  EventFilter::typed("ActorKilledException").intercept_any(kit.system_mut(), move || user.tell(KILL, sender));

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
  EventFilter::typed("RuntimeException")
    .with_message("hello")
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

  EventFilter::typed("RuntimeException")
    .with_message("hello")
    .intercept_any(kit.system_mut(), move || a.tell("die", sender));

  assert!(kit.system().is_terminated(), "the system did not end after /user escalated");
  assert_eq!(stopped.load(Ordering::SeqCst), 1, "the top-level actor did not run post_stop once");
}
