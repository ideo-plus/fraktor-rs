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

// Ported from Pekko (Apache Pekko, actor-tests):
//   actor-tests/src/test/scala/org/apache/pekko/actor/ActorSelectionSpec.scala
//   (Pekko v2.0.0)
// The case map is docs/goals/issue-1269-selection-death-watch-specs.md. Nine of
// the twenty-eight cases are ported. The others need selection API the port
// does not have yet:
//   - a selection from a string path, and `ActorContext.actorSelection` (#1305)
//   - `ActorSelection(anchorRef, path)` from any anchor (#1306)
//   - `hashCode`, the original's `toString`, and `toSerializationFormat` (#1307)
//   - `ActorSelection.forward` (#1308)
//
// The port selects with `ActorSystem::actor_selection(&ActorPath)`, which is
// the original's `actorSelection(path: ActorPath)`. Where the original selects
// with an absolute string such as "/user/missing" and the case is not about
// the string, the port builds the same path, as the original's
// `actorSelection(String)` anchors an absolute path at the root guardian just
// as `actorSelection(ActorPath)` does. The original's `Node` answers only the
// queries the ported cases send.

use core::time::Duration;
use std::time::Instant;

use fraktor_actor_kernel::kernel::actor::{
  Actor, ActorContext, ActorIdentity, ActorNotFound, ActorSelection, DeadLetter, Identify, PoisonPill, Props,
  Terminated,
};
use fraktor_actor_kernel::kernel::actor_path::ActorPath;
use fraktor_actor_kernel::kernel::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::timeout::Timeout;
use fraktor_testkit::fraktorspec::FraktorSpec;
use fraktor_testkit::test_kit::TestProbe;

const SPEC_SYSTEM_NAME: &str = "ActorSelectionSpec";

// Original: `final case class Create(child: String)`.
#[derive(Clone, Debug)]
struct Create(String);

// Original: `final case class GetSender(to: ActorRef) extends Query`.
#[derive(Clone, Debug)]
struct GetSender(ActorRef);

// Original: `class Node extends Actor`.
struct Node;

fn node_props() -> Props {
  Props::new(|| Node)
}

impl Actor for Node {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) {
    let sender = context.sender();
    if let Some(Create(name)) = message.downcast_ref::<Create>() {
      let child = context.actor_of(node_props(), name).expect("the child name is free");
      context.tell(&sender, child);
      return;
    }
    if let Some(GetSender(to)) = message.downcast_ref::<GetSender>() {
      context.tell(to, sender);
      return;
    }
    context.tell(&sender, message);
  }
}

// The original's spec body: `c1`, `c2`, `c21` and `idProbe`.
struct Fixture {
  spec: FraktorSpec,
  c1: ActorRef,
  c2: ActorRef,
  c21: ActorRef,
  id_probe: TestProbe,
}

impl Fixture {
  fn new() -> Self {
    let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
    let c1 = spec.system_mut().actor_of_named(node_props(), "c1").expect("c1 is free");
    let c2 = spec.system_mut().actor_of_named(node_props(), "c2").expect("c2 is free");
    let c21 = ask_create(&spec, &c2, "c21");
    let id_probe = TestProbe::new(spec.system_mut());
    Self { spec, c1, c2, c21, id_probe }
  }

  fn timeout(&self) -> Duration {
    self.spec.test_kit_settings().default_timeout().duration()
  }

  fn dilated(&self, duration: Duration) -> Duration {
    self.spec.test_kit_settings().dilated(duration)
  }

  // Original: `system / name`, the path below the user guardian.
  fn user_path(&self) -> ActorPath {
    self.root_path().with_child("user")
  }

  fn root_path(&self) -> ActorPath {
    self.spec.system().dead_letters().path().parent()
  }

  fn selection(&self, path: &ActorPath) -> ActorSelection {
    self.spec.system().actor_selection(path)
  }

  // Original: `def identify(selection: ActorSelection): Option[ActorRef]`. The
  // selection answers the same through `Identify`, `?` and `resolveOne`.
  fn identify(&mut self, selection: &ActorSelection) -> Option<ActorRef> {
    selection.tell(Identify::new(selection.clone()), self.id_probe.ref_handle());
    let identity = self.id_probe.expect_msg_type::<ActorIdentity>();
    assert_eq!(identity.correlation_id().downcast_ref::<ActorSelection>(), Some(selection));
    let result = identity.actor_ref().cloned();

    let asked = selection.ask(Identify::new(selection.clone())).await_result(self.timeout());
    let asked = asked.downcast_ref::<ActorIdentity>().expect("the answer is an ActorIdentity");
    assert_eq!(asked.actor_ref().cloned(), result);
    assert_eq!(asked.correlation_id().downcast_ref::<ActorSelection>(), Some(selection));

    let resolved = selection.resolve_one(Timeout::new(self.timeout())).try_await_result(self.timeout()).ok();
    assert_eq!(resolved, result);

    result
  }

  fn identify_path(&mut self, path: &ActorPath) -> Option<ActorRef> {
    let selection = self.selection(path);
    self.identify(&selection)
  }
}

fn ask_create(spec: &FraktorSpec, parent: &ActorRef, name: &str) -> ActorRef {
  let timeout = spec.test_kit_settings().default_timeout().duration();
  let reply = parent.ask(Create(name.to_string())).await_result(timeout);
  reply.downcast_ref::<ActorRef>().cloned().expect("the node answers with the child")
}

// --- "An ActorSystem must" ---

// "select actors by their path"
#[test]
fn an_actor_system_selects_actors_by_their_path() {
  let mut f = Fixture::new();
  let (c1, c2, c21) = (f.c1.clone(), f.c2.clone(), f.c21.clone());
  assert_eq!(f.identify_path(&c1.path()), Some(c1.clone()));
  assert_eq!(f.identify_path(&c2.path()), Some(c2.clone()));
  assert_eq!(f.identify_path(&c21.path()), Some(c21.clone()));
  let user = f.user_path();
  assert_eq!(f.identify_path(&user.with_child("c1")), Some(c1));
  assert_eq!(f.identify_path(&user.with_child("c2")), Some(c2));
  assert_eq!(f.identify_path(&user.with_child("c2").with_child("c21")), Some(c21.clone()));
  // Original: `system.child("c2").child("c21")`, `system / Seq("c2", "c21")` and
  // `system.descendant(Seq("c2", "c21").asJava)`, which all build this path.
  let descendant = ["c2", "c21"].iter().fold(user, |path, name| path.with_child(name));
  assert_eq!(f.identify_path(&descendant), Some(c21));
  f.spec.terminate();
}

// "take actor incarnation into account when comparing actor references"
#[test]
fn an_actor_system_takes_actor_incarnation_into_account_when_comparing_actor_references() {
  let mut f = Fixture::new();
  let name = "abcdefg";
  let a1 = f.spec.system_mut().actor_of_named(node_props(), name).expect("the name is free");
  f.spec.test_kit_mut().watch(&a1);
  a1.tell(PoisonPill, f.spec.system().dead_letters());
  assert_eq!(f.spec.expect_msg_type::<Terminated>().target(), &a1);

  // Not equal because it is terminated.
  assert_eq!(f.identify_path(&a1.path()), None);

  // Wait till the path is freed.
  let deadline = Instant::now() + f.timeout();
  while f.spec.system().resolve_actor_ref(&a1.path()) == a1 {
    assert!(Instant::now() < deadline, "the path of {a1} is not freed");
    f.spec.system_mut().run_until_idle();
  }

  let a2 = f.spec.system_mut().actor_of_named(node_props(), name).expect("the name is free again");
  assert_eq!(a2.path(), a1.path());
  assert_eq!(a2.path().to_string(), a1.path().to_string());
  assert_ne!(a2, a1);
  assert_ne!(a2.to_string(), a1.to_string());

  f.spec.test_kit_mut().watch(&a2);
  a2.tell(PoisonPill, f.spec.system().dead_letters());
  assert_eq!(f.spec.expect_msg_type::<Terminated>().target(), &a2);
  f.spec.terminate();
}

// --- "An ActorSelection must" ---

// "send messages to actor path"
#[test]
fn an_actor_selection_sends_messages_to_actor_path() {
  let mut f = Fixture::new();
  let path = f.user_path().with_child("c2").with_child("c21");
  // The original sends without an implicit sender, so the sender is
  // `deadLetters`.
  let dead_letters = f.spec.system().dead_letters();
  f.selection(&path).tell(GetSender(f.spec.test_actor()), dead_letters.clone());
  assert_eq!(f.spec.expect_msg_type::<ActorRef>(), dead_letters);
  let last_sender = f.spec.test_kit_mut().last_message().expect("a message arrived").sender().clone();
  assert_eq!(last_sender, f.c21);
  f.spec.terminate();
}

// "resolve one actor with explicit timeout"
#[test]
fn an_actor_selection_resolves_one_actor_with_explicit_timeout() {
  let mut f = Fixture::new();
  let s = f.selection(&f.user_path().with_child("c2"));
  let resolved = s.resolve_one(Timeout::new(f.dilated(Duration::from_secs(1)))).try_await_result(f.timeout());
  assert_eq!(resolved.ok(), Some(f.c2.clone()));
  f.spec.terminate();
}

// "resolve one actor with implicit timeout"
#[test]
fn an_actor_selection_resolves_one_actor_with_implicit_timeout() {
  let mut f = Fixture::new();
  let s = f.selection(&f.user_path().with_child("c2"));
  // The original's implicit timeout comes from `DefaultTimeout`.
  let resolved = s.resolve_one(f.spec.test_kit_settings().default_timeout()).try_await_result(f.timeout());
  assert_eq!(resolved.ok(), Some(f.c2.clone()));
  f.spec.terminate();
}

// "resolve non-existing with Failure"
#[test]
fn an_actor_selection_resolves_non_existing_with_failure() {
  let mut f = Fixture::new();
  let s = f.selection(&f.user_path().with_child("none"));
  let resolved = s.resolve_one(Timeout::new(f.dilated(Duration::from_secs(1)))).try_await_result(f.timeout());
  let _not_found: ActorNotFound = resolved.expect_err("resolving a missing actor fails with ActorNotFound");
  f.spec.terminate();
}

// "send ActorSelection targeted to missing actor to deadLetters"
#[test]
fn an_actor_selection_sends_selection_targeted_to_missing_actor_to_dead_letters() {
  let mut f = Fixture::new();
  let mut p = TestProbe::new(f.spec.system_mut());
  f.spec
    .system()
    .event_stream()
    .subscribe(Some(p.ref_handle()), EventClass::of::<DeadLetter>())
    .expect("the probe subscribes");
  let test_actor = f.spec.test_actor();
  // Original: `system.actorSelection("/user/missing")`.
  f.selection(&f.user_path().with_child("missing")).tell("boom", test_actor.clone());
  let d = p.expect_msg_type::<DeadLetter>();
  assert_eq!(d.message().downcast_ref::<&'static str>(), Some(&"boom"));
  assert_eq!(d.sender(), &test_actor);
  assert_eq!(d.recipient().path().to_string_without_address(), "/user/missing");
  f.spec.terminate();
}

// "deliver a wildcard selection promptly even when the pattern would make a regex backtrack"
#[test]
fn an_actor_selection_delivers_a_wildcard_selection_promptly_even_when_the_pattern_would_make_a_regex_backtrack() {
  let mut f = Fixture::new();
  let top = f.spec.system_mut().actor_of_named(node_props(), "backtrack").expect("the name is free");
  // A 36 character child name, the length at which the old regex matching took
  // tens of seconds for a 26 character pattern.
  let child_name = "a".repeat(36);
  ask_create(&f.spec, &top, &child_name);

  let mut probe = TestProbe::new(f.spec.system_mut());
  // It cannot match: the name has no 'b'.
  let pattern = format!("{}*b", "*a".repeat(12));
  let started = Instant::now();
  // Original: `system.actorSelection(s"/user/backtrack/$pattern")`.
  f.selection(&f.user_path().with_child("backtrack").with_child(&pattern))
    .tell(Identify::new(4_i32), probe.ref_handle());
  let identity = probe.expect_msg_type::<ActorIdentity>();
  assert_eq!(identity.correlation_id().downcast_ref::<i32>(), Some(&4));
  assert_eq!(identity.actor_ref(), None);
  assert!(started.elapsed() < f.dilated(Duration::from_secs(3)), "took {:?}", started.elapsed());
  f.spec.terminate();
}

fn expect_identity(probe: &mut TestProbe, id: i32) -> Option<ActorRef> {
  let identity = probe.expect_msg_type::<ActorIdentity>();
  assert_eq!(identity.correlation_id().downcast_ref::<i32>(), Some(&id));
  identity.actor_ref().cloned()
}

// "identify actors with wildcard selection correctly"
#[test]
fn an_actor_selection_identifies_actors_with_wildcard_selection_correctly() {
  let mut f = Fixture::new();
  let top = f.spec.system_mut().actor_of_named(node_props(), "a").expect("the name is free");
  let b1 = ask_create(&f.spec, &top, "b1");
  let b2 = ask_create(&f.spec, &top, "b2");
  let c = ask_create(&f.spec, &b2, "c");
  let d = ask_create(&f.spec, &c, "d");

  let no_message = f.spec.test_kit_settings().expect_no_message_default_timeout();
  let mut probe = TestProbe::new(f.spec.system_mut());
  let a = f.user_path().with_child("a");
  let select = |path: &ActorPath, id: i32, probe: &TestProbe, f: &Fixture| {
    f.selection(path).tell(Identify::new(id), probe.ref_handle());
  };

  select(&a.with_child("*"), 1, &probe, &f);
  let first_two: Vec<Option<ActorRef>> = (0..2).map(|_| expect_identity(&mut probe, 1)).collect();
  let expected = [Some(b1.clone()), Some(b2.clone())];
  assert!(
    first_two.len() == expected.len() && expected.iter().all(|identity| first_two.contains(identity)),
    "expected {expected:?} in any order, got {first_two:?}"
  );
  probe.expect_no_message(no_message);

  select(&a.with_child("b1").with_child("*"), 2, &probe, &f);
  assert_eq!(expect_identity(&mut probe, 2), None);

  select(&a.with_child("*").with_child("c"), 3, &probe, &f);
  assert_eq!(expect_identity(&mut probe, 3), Some(c.clone()));
  probe.expect_no_message(no_message);

  select(&a.with_child("b2").with_child("*").with_child("d"), 4, &probe, &f);
  assert_eq!(expect_identity(&mut probe, 4), Some(d.clone()));
  probe.expect_no_message(no_message);

  select(&a.with_child("*").with_child("*").with_child("d"), 5, &probe, &f);
  assert_eq!(expect_identity(&mut probe, 5), Some(d.clone()));
  probe.expect_no_message(no_message);

  select(&a.with_child("*").with_child("c").with_child("*"), 6, &probe, &f);
  assert_eq!(expect_identity(&mut probe, 6), Some(d));
  probe.expect_no_message(no_message);

  select(&a.with_child("b2").with_child("*").with_child("d").with_child("e"), 7, &probe, &f);
  assert_eq!(expect_identity(&mut probe, 7), None);
  probe.expect_no_message(no_message);

  select(&a.with_child("*").with_child("c").with_child("d").with_child("e"), 8, &probe, &f);
  probe.expect_no_message(no_message);
  f.spec.terminate();
}
