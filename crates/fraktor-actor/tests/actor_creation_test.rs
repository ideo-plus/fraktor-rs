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
//   actor-tests/src/test/java/org/apache/pekko/actor/ActorCreationTest.java
//
// Five of the seven `@Test` methods are ported here. The other two
// (`testWrongAnonymousInPlaceCreator` and `testWrongAbstractActorClass`) guard
// JVM reflection invariants that `Props::new`'s `'static + Send + Sync` and
// concrete `A: Actor` bounds enforce at compile time.

use std::sync::{Arc, Mutex};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props};
use fraktor_actor_kernel::kernel::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::message::Message;

struct RecordingActor {
  label: &'static str,
  value: i32,
  log: Arc<Mutex<Vec<(&'static str, i32)>>>,
}

impl Actor for RecordingActor {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) {}

  fn pre_start(&mut self, _context: &mut ActorContext<'_>) {
    self.log.lock().expect("log lock").push((self.label, self.value));
  }
}

struct NonStaticCreator {
  log: Arc<Mutex<Vec<(&'static str, i32)>>>,
}

impl NonStaticCreator {
  fn create(&self) -> RecordingActor {
    RecordingActor { label: "NonStaticCreator", value: 0, log: Arc::clone(&self.log) }
  }
}

struct TestActor {
  magic_number: i32,
  log: Arc<Mutex<Vec<(&'static str, i32)>>>,
}

impl TestActor {
  fn props_using_lambda(magic_number: i32, log: Arc<Mutex<Vec<(&'static str, i32)>>>) -> Props {
    Props::new(move || Self { magic_number, log: Arc::clone(&log) })
  }
}

impl Actor for TestActor {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) {}

  fn pre_start(&mut self, _context: &mut ActorContext<'_>) {
    self.log.lock().expect("log lock").push(("TestActor", self.magic_number));
  }
}

struct TestActor2Creator {
  magic_number: i32,
  log: Arc<Mutex<Vec<(&'static str, i32)>>>,
}

impl TestActor2Creator {
  fn create(&self) -> TestActor2 {
    TestActor2 { magic_number: self.magic_number, log: Arc::clone(&self.log) }
  }
}

struct TestActor2 {
  magic_number: i32,
  log: Arc<Mutex<Vec<(&'static str, i32)>>>,
}

impl TestActor2 {
  fn props_using_creator(magic_number: i32, log: Arc<Mutex<Vec<(&'static str, i32)>>>) -> Props {
    let creator = TestActor2Creator { magic_number, log };
    Props::new(move || creator.create())
  }

  fn props_using_creator_without_class(magic_number: i32, log: Arc<Mutex<Vec<(&'static str, i32)>>>) -> Props {
    let creator = TestActor2Creator { magic_number, log };
    Props::new(move || creator.create())
  }
}

impl Actor for TestActor2 {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) {}

  fn pre_start(&mut self, _context: &mut ActorContext<'_>) {
    self.log.lock().expect("log lock").push(("TestActor2", self.magic_number));
  }
}

struct ReproducerCreator {
  create_flag: bool,
  log: Arc<Mutex<Vec<(&'static str, i32)>>>,
}

impl ReproducerCreator {
  fn create(&self) -> Issue20537Reproducer {
    Issue20537Reproducer { create_flag: self.create_flag, log: Arc::clone(&self.log) }
  }
}

struct Issue20537Reproducer {
  create_flag: bool,
  log: Arc<Mutex<Vec<(&'static str, i32)>>>,
}

impl Actor for Issue20537Reproducer {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) {}

  fn pre_start(&mut self, _context: &mut ActorContext<'_>) {
    self.log.lock().expect("log lock").push(("Issue20537Reproducer", i32::from(self.create_flag)));
  }
}

fn new_system() -> ActorSystem {
  ActorSystem::new("ActorCreationTest", Arc::new(ChannelBoundary::new()))
}

// "testRightTopLevelNonStaticCreator" (lines 197-202)
#[test]
fn test_right_top_level_non_static_creator() {
  let log = Arc::new(Mutex::new(Vec::new()));
  let non_static = NonStaticCreator { log: Arc::clone(&log) };
  let props = Props::new(move || non_static.create());

  let mut system = new_system();
  let _actor = system.actor_of(props);
  system.run_until_idle();

  assert_eq!(*log.lock().expect("log lock"), vec![("NonStaticCreator", 0)]);
  system.terminate();
}

// "testRightPropsUsingLambda" (lines 222-226)
#[test]
fn test_right_props_using_lambda() {
  let log = Arc::new(Mutex::new(Vec::new()));
  let props = TestActor::props_using_lambda(17, Arc::clone(&log));

  let mut system = new_system();
  let _actor = system.actor_of(props);
  system.run_until_idle();

  assert_eq!(*log.lock().expect("log lock"), vec![("TestActor", 17)]);
  system.terminate();
}

// "testRightPropsUsingCreator" (lines 228-232)
#[test]
fn test_right_props_using_creator() {
  let log = Arc::new(Mutex::new(Vec::new()));
  let props = TestActor2::props_using_creator(17, Arc::clone(&log));

  let mut system = new_system();
  let _actor = system.actor_of(props);
  system.run_until_idle();

  assert_eq!(*log.lock().expect("log lock"), vec![("TestActor2", 17)]);
  system.terminate();
}

// "testPropsUsingCreatorWithoutClass" (lines 234-238)
#[test]
fn test_props_using_creator_without_class() {
  let log = Arc::new(Mutex::new(Vec::new()));
  let props = TestActor2::props_using_creator_without_class(17, Arc::clone(&log));

  let mut system = new_system();
  let _actor = system.actor_of(props);
  system.run_until_idle();

  assert_eq!(*log.lock().expect("log lock"), vec![("TestActor2", 17)]);
  system.terminate();
}

// "testIssue20537Reproducer" (lines 240-254)
#[test]
fn test_issue_20537_reproducer() {
  let log = Arc::new(Mutex::new(Vec::new()));
  let creator = Arc::new(ReproducerCreator { create_flag: false, log: Arc::clone(&log) });
  let first_creator = Arc::clone(&creator);
  let first_props = Props::new(move || first_creator.create());

  let mut props_list = Vec::with_capacity(4);
  for _ in 0..4 {
    let each_creator = Arc::clone(&creator);
    props_list.push(Props::new(move || each_creator.create()));
  }

  let mut system = new_system();
  let _first = system.actor_of(first_props);
  for each in props_list {
    let _actor = system.actor_of(each);
  }
  system.run_until_idle();

  assert_eq!(*log.lock().expect("log lock"), vec![("Issue20537Reproducer", 0); 5]);
  system.terminate();
}
