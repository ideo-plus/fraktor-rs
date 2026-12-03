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

// #709: the children an ordinary parent's child-terminated hook receives.
//
// Mirrors Pekko v2.0.0 `dungeon/FaultHandling.scala:327-351`: the hook gets
// `children`, which is every `ChildRestartStats` the parent still holds
// (`dungeon/ChildrenContainer.scala:134-135`, `:197-198`). A child leaves that
// list only when the parent handles its termination
// (`removeChildAndGetStateChange`, `FaultHandling.scala:328`). Whether the
// child is running a message, or has already stopped and its notice is still
// queued, does not matter. Design: docs/design/issue-709-child-terminated-siblings.md.

use std::sync::{Arc, Mutex};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor::kernel::actor::{Actor, ActorContext, Props};
use fraktor_actor::kernel::actor_ref::ActorRef;
use fraktor_actor::kernel::actor_system::ActorSystem;
use fraktor_actor::kernel::message::Message;
use fraktor_actor::kernel::supervision::SupervisorStrategy;

/// One hook call: the name of the child that terminated, and the names of
/// the children the hook was given, in the order it was given them.
type HookCall = (String, Vec<String>);
type HookLog = Arc<Mutex<Vec<HookCall>>>;
type Children = Arc<Mutex<Vec<ActorRef>>>;

fn calls(log: &HookLog) -> Vec<HookCall> {
  log.lock().unwrap().clone()
}

fn recording_strategy(log: &HookLog) -> SupervisorStrategy {
  let log = Arc::clone(log);
  SupervisorStrategy::default_strategy().with_child_terminated(move |_context, child, siblings| {
    let names = siblings.iter().map(|sibling| sibling.path().name().to_string()).collect();
    log.lock().unwrap().push((child.path().name().to_string(), names));
  })
}

/// Stops `target` and drives the system from inside its `receive`, so its
/// cell is out of its mailbox while the parent handles `target`'s end.
struct StopAndDrive {
  target: ActorRef,
}

impl Actor for StopAndDrive {
  fn receive(&mut self, context: &mut ActorContext<'_>, _message: Message) {
    let system = context.system();
    system.stop(&self.target);
    system.run_until_idle();
  }
}

/// A parent that starts the children `start` names, publishes their handles
/// through `children`, and runs `strategy`'s hook when one of them ends.
struct Parent {
  strategy: SupervisorStrategy,
  children: Children,
  start: fn(&mut ActorContext<'_>) -> Vec<ActorRef>,
}

impl Actor for Parent {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) {
    let started = (self.start)(context);
    *self.children.lock().unwrap() = started;
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) {}

  fn supervisor_strategy(&self) -> SupervisorStrategy {
    self.strategy.clone()
  }
}

fn parent_props(log: &HookLog, children: &Children, start: fn(&mut ActorContext<'_>) -> Vec<ActorRef>) -> Props {
  let strategy = recording_strategy(log);
  let children = Arc::clone(children);
  Props::new(move || Parent { strategy: strategy.clone(), children: Arc::clone(&children), start })
}

fn start_driver_and_target(context: &mut ActorContext<'_>) -> Vec<ActorRef> {
  let target = context.actor_of(Props::empty(), "b").expect("the parent starts b");
  let stopped = target.clone();
  let driver = context.actor_of(Props::new(move || StopAndDrive { target: stopped.clone() }), "a").expect("a starts");
  vec![driver, target]
}

fn start_two_idle_children(context: &mut ActorContext<'_>) -> Vec<ActorRef> {
  let first = context.actor_of(Props::empty(), "a").expect("the parent starts a");
  let second = context.actor_of(Props::empty(), "b").expect("the parent starts b");
  vec![first, second]
}

// The reported case. `a` is running its `receive` when the nested run has
// the parent handle `b`'s end, so `a`'s cell is out of its mailbox. Pekko
// still counts `a` among the parent's children.
#[test]
fn the_hook_lists_a_sibling_that_is_running_its_receive() {
  let mut system = ActorSystem::new("ChildTerminatedRunningSibling", Arc::new(ChannelBoundary::new()));
  let log: HookLog = HookLog::default();
  let children: Children = Children::default();
  system.actor_of(parent_props(&log, &children, start_driver_and_target));
  system.run_until_idle();
  let driver = children.lock().unwrap()[0].clone();

  driver.tell("go", system.dead_letters());
  system.run_until_idle();

  assert_eq!(calls(&log), [("b".to_string(), vec!["a".to_string()])]);
}

// Two children stop before the parent handles either notice. When the
// parent handles the first, the second has closed its mailbox, but it is
// still in the parent's children until its own notice is handled.
#[test]
fn the_hook_lists_a_stopped_sibling_whose_notice_is_still_queued() {
  let mut system = ActorSystem::new("ChildTerminatedQueuedSibling", Arc::new(ChannelBoundary::new()));
  let log: HookLog = HookLog::default();
  let children: Children = Children::default();
  system.actor_of(parent_props(&log, &children, start_two_idle_children));
  system.run_until_idle();
  let started = children.lock().unwrap().clone();

  system.stop(&started[0]);
  system.stop(&started[1]);
  system.run_until_idle();

  assert!(system.is_actor_terminated(&started[0]));
  assert!(system.is_actor_terminated(&started[1]));
  assert_eq!(calls(&log), [("a".to_string(), vec!["b".to_string()]), ("b".to_string(), Vec::new())]);
}
