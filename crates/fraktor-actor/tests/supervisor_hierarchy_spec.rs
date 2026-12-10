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
//   actor-tests/src/test/scala/org/apache/pekko/actor/SupervisorHierarchySpec.scala

use core::sync::atomic::{AtomicUsize, Ordering};
use core::time::Duration;

use std::sync::Arc;
use std::thread;
use std::time::Instant;

use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::supervision::{
  Directive, FailureCause, FailureKind, RestartLimit, RestartWindow, SupervisorStrategy,
};
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Kill, Props, Terminated};
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_testkit::event_filter::EventFilter;
use fraktor_testkit::fraktorspec::FraktorSpec;
use fraktor_testkit::test_kit::TestLatch;

const SYSTEM_NAME: &str = "SupervisorHierarchySpec";
const LATCH_TIMEOUT: Duration = Duration::from_secs(2);

fn one_for_one(decider: impl Fn(&ActorRef, &FailureCause) -> Directive + Send + Sync + 'static) -> SupervisorStrategy {
  SupervisorStrategy::one_for_one_with_window(RestartLimit::unlimited(), RestartWindow::Unbounded).with_decider(decider)
}

// Supervisor.scala:20-26 and SupervisorHierarchySpec.scala:51-60 share the
// same spawning behaviour. CountDownActor also counts its postRestart calls.
struct SpawningSupervisor {
  strategy: SupervisorStrategy,
  restart_latch: Option<TestLatch>,
  next_child: u32,
}

impl Actor for SpawningSupervisor {
  fn receive(
    &mut self,
    context: &mut ActorContext<'_>,
    message: Message,
  ) -> core::result::Result<(), fraktor_actor_kernel::kernel::actor::supervision::ActorError> {
    let Some(props) = message.downcast_ref::<Props>() else {
      return Ok(());
    };
    let name = format!("child-{}", self.next_child);
    self.next_child += 1;
    let child = context.actor_of(props.clone(), &name).expect("spawn child");
    context.sender().tell(child, context.self_ref());
    Ok(())
  }

  fn supervisor_strategy(&self) -> SupervisorStrategy {
    self.strategy.clone()
  }

  // Keep the existing children so the runtime can restart them with this actor.
  fn pre_restart(
    &mut self,
    _context: &mut ActorContext<'_>,
    _reason: &fraktor_actor_kernel::kernel::actor::supervision::FailureCause,
    _message: Option<&Message>,
  ) -> core::result::Result<(), fraktor_actor_kernel::kernel::actor::supervision::ActorError> {
    Ok(())
  }

  fn post_restart(
    &mut self,
    _context: &mut ActorContext<'_>,
    _reason: &FailureCause,
  ) -> core::result::Result<(), fraktor_actor_kernel::kernel::actor::supervision::ActorError> {
    if let Some(latch) = &self.restart_latch {
      latch.count_down();
    };
    Ok(())
  }
}

fn spawning_supervisor_props(strategy: SupervisorStrategy, restart_latch: Option<TestLatch>) -> Props {
  Props::new(move || SpawningSupervisor {
    strategy: strategy.clone(),
    restart_latch: restart_latch.clone(),
    next_child: 0,
  })
}

fn ask_child(spec: &FraktorSpec, parent: &ActorRef, props: Props) -> ActorRef {
  let timeout = spec.test_kit_settings().default_timeout().duration();
  let reply = parent.ask(props).await_result(timeout);
  reply.downcast_ref::<ActorRef>().cloned().expect("child ActorRef in reply to Props")
}

// SupervisorHierarchySpec.scala:769-790
// "restart manager and workers in AllForOne"
#[test]
fn restart_manager_and_workers_in_all_for_one() {
  let mut spec = FraktorSpec::new(SYSTEM_NAME);
  let restarted = TestLatch::new(4, spec.test_kit_settings());
  let boss = spec.system_mut().actor_of(spawning_supervisor_props(one_for_one(|_, _| Directive::Restart), None));

  // The empty exception list escalates every failure (FaultHandling.scala:259-260).
  let manager_strategy =
    SupervisorStrategy::all_for_one_with_window(RestartLimit::unlimited(), RestartWindow::Unbounded)
      .with_decider(|_, _| Directive::Escalate);
  let manager = ask_child(&spec, &boss, spawning_supervisor_props(manager_strategy, Some(restarted.clone())));
  let worker_props = spawning_supervisor_props(SupervisorStrategy::default_strategy(), Some(restarted.clone()));
  let worker_one = ask_child(&spec, &manager, worker_props.clone());
  ask_child(&spec, &manager, worker_props.clone());
  ask_child(&spec, &manager, worker_props);

  spec.filter_events(&[EventFilter::typed("ActorKilledException")], |spec| {
    worker_one.tell(Kill, spec.test_actor());
    restarted.ready(spec.system(), LATCH_TIMEOUT);
  });
  spec.terminate();
}

struct PermanentFailureBoss {
  restarted: TestLatch,
  terminated: TestLatch,
  crasher: Option<ActorRef>,
}

impl Actor for PermanentFailureBoss {
  fn pre_start(
    &mut self,
    context: &mut ActorContext<'_>,
  ) -> core::result::Result<(), fraktor_actor_kernel::kernel::actor::supervision::ActorError> {
    let props = spawning_supervisor_props(SupervisorStrategy::default_strategy(), Some(self.restarted.clone()));
    let crasher = context.actor_of(props, "crasher").expect("spawn crasher");
    self.crasher = Some(context.watch(&crasher));
    Ok(())
  }

  fn receive(
    &mut self,
    context: &mut ActorContext<'_>,
    message: Message,
  ) -> core::result::Result<(), fraktor_actor_kernel::kernel::actor::supervision::ActorError> {
    if message == "killCrasher" {
      self.crasher.as_ref().expect("crasher from pre_start").tell(Kill, context.self_ref());
    } else if message.downcast_ref::<Terminated>().is_some() {
      self.terminated.count_down();
    };
    Ok(())
  }

  fn supervisor_strategy(&self) -> SupervisorStrategy {
    SupervisorStrategy::one_for_one_with_window(RestartLimit::new(1), RestartWindow::Within(Duration::from_secs(5)))
      .with_decider(|_, _| Directive::Restart)
  }
}

// SupervisorHierarchySpec.scala:792-815
// "send notification to supervisor when permanent failure"
#[test]
fn send_notification_to_supervisor_when_permanent_failure() {
  let mut spec = FraktorSpec::new(SYSTEM_NAME);
  let restarted = TestLatch::new(1, spec.test_kit_settings());
  let terminated = TestLatch::new(1, spec.test_kit_settings());
  let boss = spec.system_mut().actor_of(Props::new({
    let restarted = restarted.clone();
    let terminated = terminated.clone();
    move || PermanentFailureBoss { restarted: restarted.clone(), terminated: terminated.clone(), crasher: None }
  }));

  spec.filter_events(&[EventFilter::typed("ActorKilledException")], |spec| {
    let sender = spec.test_actor();
    boss.tell("killCrasher", sender.clone());
    boss.tell("killCrasher", sender);
    restarted.ready(spec.system(), LATCH_TIMEOUT);
    terminated.ready(spec.system(), LATCH_TIMEOUT);
  });
  spec.terminate();
}

// SupervisorHierarchySpec.scala:63-70
#[derive(Default)]
struct Resumer {
  next_child: u32,
}

impl Actor for Resumer {
  fn receive(
    &mut self,
    context: &mut ActorContext<'_>,
    message: Message,
  ) -> core::result::Result<(), fraktor_actor_kernel::kernel::actor::supervision::ActorError> {
    match message.downcast_ref::<&str>().copied() {
      | Some("spawn") => {
        let name = format!("child-{}", self.next_child);
        self.next_child += 1;
        let child = context.actor_of(Props::new(Resumer::default), &name).expect("spawn resumer child");
        context.sender().tell(child, context.self_ref());
      },
      | Some("fail") => panic!("expected"),
      | Some("ping") => context.sender().tell("pong", context.self_ref()),
      | _ => {},
    };
    Ok(())
  }

  fn supervisor_strategy(&self) -> SupervisorStrategy {
    one_for_one(|_, _| Directive::Resume)
  }
}

// SupervisorHierarchySpec.scala:817-832
// "resume children after Resume"
#[test]
fn resume_children_after_resume() {
  let mut spec = FraktorSpec::new(SYSTEM_NAME);
  let sender = spec.test_actor();
  let boss = spec.system_mut().actor_of_named(Props::new(Resumer::default), "resumer").expect("spawn resumer");

  boss.tell("spawn", sender.clone());
  let middle: ActorRef = spec.expect_msg_type();
  middle.tell("spawn", sender.clone());
  let worker: ActorRef = spec.expect_msg_type();
  worker.tell("ping", sender.clone());
  spec.expect_msg(&"pong");

  let warning = EventFilter::warning().with_message("expected").with_occurrences(1);
  spec.intercept(&warning, |_| middle.tell("fail", sender.clone()));

  middle.tell("ping", sender.clone());
  spec.expect_msg(&"pong");
  worker.tell("ping", sender);
  spec.expect_msg(&"pong");
  spec.terminate();
}

#[derive(Default)]
struct CreationCounts {
  attempts: AtomicUsize,
  successful_starts: AtomicUsize,
  post_restarts: AtomicUsize,
}

struct WorkingChild;

impl Actor for WorkingChild {
  fn receive(
    &mut self,
    _context: &mut ActorContext<'_>,
    _message: Message,
  ) -> core::result::Result<(), fraktor_actor_kernel::kernel::actor::supervision::ActorError> {
    Ok(())
  }
}

struct FailChild {
  attempt: usize,
  counts: Arc<CreationCounts>,
}

impl Actor for FailChild {
  fn pre_start(
    &mut self,
    context: &mut ActorContext<'_>,
  ) -> core::result::Result<(), fraktor_actor_kernel::kernel::actor::supervision::ActorError> {
    // Props has no context (#487). Run the rest of the constructor in pre_start,
    // where a panic still reports an initialization failure.
    if self.attempt <= 6 && self.attempt.is_multiple_of(3) {
      context.actor_of(Props::new(|| WorkingChild), "workingChild").expect("reuse the workingChild name");
    }
    assert!(self.attempt >= 6, "OH NO!");
    self.counts.successful_starts.fetch_add(1, Ordering::SeqCst);
    Ok(())
  }

  fn post_restart(
    &mut self,
    _context: &mut ActorContext<'_>,
    _reason: &FailureCause,
  ) -> core::result::Result<(), fraktor_actor_kernel::kernel::actor::supervision::ActorError> {
    self.counts.post_restarts.fetch_add(1, Ordering::SeqCst);
    Ok(())
  }

  fn receive(
    &mut self,
    context: &mut ActorContext<'_>,
    message: Message,
  ) -> core::result::Result<(), fraktor_actor_kernel::kernel::actor::supervision::ActorError> {
    context.sender().tell(message, context.self_ref());
    Ok(())
  }
}

struct FailResumer {
  counts: Arc<CreationCounts>,
  child: Option<ActorRef>,
}

impl Actor for FailResumer {
  fn pre_start(
    &mut self,
    context: &mut ActorContext<'_>,
  ) -> core::result::Result<(), fraktor_actor_kernel::kernel::actor::supervision::ActorError> {
    let counts = Arc::clone(&self.counts);
    let props = Props::new(move || FailChild {
      attempt: counts.attempts.fetch_add(1, Ordering::SeqCst) + 1,
      counts: Arc::clone(&counts),
    });
    self.child = Some(context.actor_of(props, "failChild").expect("spawn failChild"));
    Ok(())
  }

  fn receive(
    &mut self,
    context: &mut ActorContext<'_>,
    message: Message,
  ) -> core::result::Result<(), fraktor_actor_kernel::kernel::actor::supervision::ActorError> {
    self.child.as_ref().expect("failChild from pre_start").forward(message, context);
    Ok(())
  }

  fn supervisor_strategy(&self) -> SupervisorStrategy {
    let counts = Arc::clone(&self.counts);
    one_for_one(move |_, failure| match failure.kind() {
      | FailureKind::Initialization if counts.attempts.load(Ordering::SeqCst).is_multiple_of(2) => Directive::Resume,
      | FailureKind::Initialization => Directive::Restart,
      | _ => Directive::Escalate,
    })
  }
}

// SupervisorHierarchySpec.scala:863-914
// "handle failure in creation when supervision strategy returns Resume and Restart"
#[test]
fn handle_failure_in_creation_when_strategy_returns_resume_and_restart() {
  let mut spec = FraktorSpec::new(SYSTEM_NAME);
  let counts = Arc::new(CreationCounts::default());

  let filters = [
    EventFilter::typed("ActorInitializationException"),
    EventFilter::error().start("changing Recreate into Create"),
    EventFilter::error().start("changing Resume into Create"),
  ];
  spec.filter_events(&filters, |spec| {
    let props = Props::new({
      let counts = Arc::clone(&counts);
      move || FailResumer { counts: Arc::clone(&counts), child: None }
    });
    let fail_resumer = spec.system_mut().actor_of_named(props, "failResumer").expect("spawn failResumer");
    fail_resumer.tell("blahonga", spec.test_actor());
    spec.expect_msg(&"blahonga");
  });

  assert_eq!(counts.attempts.load(Ordering::SeqCst), 6);
  assert_eq!(counts.successful_starts.load(Ordering::SeqCst), 1);
  assert_eq!(counts.post_restarts.load(Ordering::SeqCst), 0);
  spec.terminate();
}

// SupervisorHierarchySpec.scala:834-861
// "suspend children while failing"
#[test]
#[ignore = "https://github.com/ideo-plus/fraktor-rs/issues/713"]
fn suspend_children_while_failing() {
  let mut spec = FraktorSpec::new(SYSTEM_NAME);
  let latch = TestLatch::new(1, spec.test_kit_settings());
  let sender = spec.test_actor();
  let slow_resumer_props = Props::new({
    let latch = latch.clone();
    move || SlowResumer { latch: latch.clone(), next_child: 0 }
  });
  let slow_resumer = spec.system_mut().actor_of_named(slow_resumer_props, "slowResumer").expect("spawn slowResumer");

  slow_resumer.tell("spawn", sender.clone());
  let boss: ActorRef = spec.expect_msg_type();
  boss.tell("spawn", sender.clone());
  let middle: ActorRef = spec.expect_msg_type();
  middle.tell("spawn", sender.clone());
  let worker: ActorRef = spec.expect_msg_type();
  worker.tell("ping", sender.clone());
  spec.expect_msg(&"pong");

  let warning = EventFilter::warning().with_message("expected").with_occurrences(1);
  spec.intercept(&warning, |spec| {
    boss.tell("fail", sender.clone());
    // The original then waits until the worker's mailbox is suspended
    // (`awaitCond(...mailbox.isSuspended)`); observing that waits for #713.
    worker.tell("ping", sender.clone());
    spec.test_kit_mut().expect_no_message(Duration::from_secs(2));
    latch.count_down();
  });
  spec.expect_msg(&"pong");
  spec.terminate();
}

struct SlowResumer {
  latch: TestLatch,
  next_child: u32,
}

impl Actor for SlowResumer {
  fn receive(
    &mut self,
    context: &mut ActorContext<'_>,
    message: Message,
  ) -> core::result::Result<(), fraktor_actor_kernel::kernel::actor::supervision::ActorError> {
    if message == "spawn" {
      let name = format!("child-{}", self.next_child);
      self.next_child += 1;
      let child = context.actor_of(Props::new(Resumer::default), &name).expect("spawn resumer");
      context.sender().tell(child, context.self_ref());
    };
    Ok(())
  }

  fn supervisor_strategy(&self) -> SupervisorStrategy {
    let latch = self.latch.clone();
    one_for_one(move |_, _| {
      // Original: `Await.ready(latch, 4.seconds.dilated); SupervisorStrategy.Resume`.
      let deadline = Instant::now() + Duration::from_secs(4);
      while !latch.is_open() && Instant::now() < deadline {
        thread::sleep(Duration::from_millis(10));
      }
      // `Await.ready` throws `TimeoutException` when the latch stays closed.
      assert!(latch.is_open(), "the latch did not open within 4 seconds");
      Directive::Resume
    })
  }
}
