// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Regression tests of the public adapter (#1882) beyond `AdapterSpec`.
//!
//! - A typed parent started through the adapter keeps stopping its typed
//!   children after the kernel has restarted it, as Pekko tells a typed
//!   child by the class of its actor, which a restart does not change
//!   (`ActorAdapter.scala:244-265`).
//! - A typed actor started through the adapter stops itself when its
//!   behavior fails, without failing to its classic parent, as
//!   `rethrowTypedFailure = false` makes it (`ActorAdapter.scala:172-176`).

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef as ClassicActorRef;
use fraktor_actor_kernel::kernel::actor::supervision::{ActorError, Directive, SupervisorStrategy};
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext as ClassicActorContext, Props as ClassicProps};
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_typed::actor_ref::ActorRef;
use fraktor_actor_typed::adapter::{
  ClassicActorContextOps, ClassicActorRefOps, ClassicActorSystemOps, TypedActorRefOps,
};
use fraktor_actor_typed::behavior::{Behavior, Behaviors};
use fraktor_actor_typed::props::Props;
use fraktor_testkit::fraktorspec::FraktorSpec;
use fraktor_testkit_typed::TestException;

#[derive(Clone, Copy, Debug)]
enum ChildMsg {
  Fail,
}

fn failing_child() -> Behavior<ChildMsg> {
  Behaviors::try_receive_message(|ChildMsg::Fail| Err(ActorError::from(TestException::new("child fails"))))
}

#[derive(Clone, Copy, Debug)]
enum ParentMsg {
  SpawnChild,
}

fn parent(child: Arc<Mutex<Option<ActorRef<ChildMsg>>>>) -> Behavior<ParentMsg> {
  Behaviors::receive(move |context, ParentMsg::SpawnChild| {
    *child.lock().unwrap() = Some(context.spawn_anonymous(failing_child()));
    Behaviors::same()
  })
}

fn is_terminated<T>(reference: &ActorRef<T>) -> bool {
  reference.to_classic().is_some_and(|classic| classic.is_terminated())
}

#[test]
fn an_adapted_parent_stops_its_typed_child_after_the_parent_was_restarted() {
  let mut spec = FraktorSpec::new("AdapterRestartedParent");
  let child = Arc::new(Mutex::new(None));
  let parent_ref = spec.system_mut().spawn_anonymous(parent(Arc::clone(&child)), &Props::empty());
  parent_ref.tell(ParentMsg::SpawnChild);
  spec.system_mut().run_until_idle();
  // A message the parent cannot read fails it; the user guardian restarts it.
  parent_ref.to_classic().expect("the parent runs in a kernel system").to_typed::<u32>().tell(7);
  spec.system_mut().run_until_idle();
  assert!(!is_terminated(&parent_ref), "the user guardian restarts the parent");
  let child = child.lock().unwrap().clone().expect("the parent started its child");
  assert!(!is_terminated(&child), "the restart leaves the child alive");
  child.tell(ChildMsg::Fail);
  spec.system_mut().run_until_idle();
  assert!(is_terminated(&child), "the restarted typed parent stops its failing typed child");
  spec.terminate();
}

/// A classic parent that starts a typed child through the adapter and
/// records whether its own decider was consulted.
struct ClassicParent {
  consulted: Arc<AtomicBool>,
  child: Arc<Mutex<Option<ActorRef<ChildMsg>>>>,
  named: bool,
}

impl Actor for ClassicParent {
  fn receive(&mut self, context: &mut ClassicActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.downcast_ref::<&'static str>() == Some(&"spawn") {
      let child = if self.named {
        context.spawn(failing_child(), "typed", &Props::empty()).expect("the name is free")
      } else {
        context.spawn_anonymous(failing_child(), &Props::empty())
      };
      *self.child.lock().unwrap() = Some(child);
    }
    Ok(())
  }

  fn supervisor_strategy(&self) -> SupervisorStrategy {
    let consulted = Arc::clone(&self.consulted);
    SupervisorStrategy::default_strategy().with_decider(move |_child: &ClassicActorRef, _cause| {
      consulted.store(true, Ordering::SeqCst);
      Directive::Restart
    })
  }
}

fn typed_child_of_classic_parent_stops_itself(named: bool) {
  let mut spec = FraktorSpec::new("AdapterNoRethrow");
  let consulted = Arc::new(AtomicBool::new(false));
  let child = Arc::new(Mutex::new(None));
  let props = {
    let consulted = Arc::clone(&consulted);
    let child = Arc::clone(&child);
    ClassicProps::new(move || ClassicParent { consulted: Arc::clone(&consulted), child: Arc::clone(&child), named })
  };
  let parent = spec.system_mut().actor_of(props);
  parent.tell("spawn", parent.no_sender());
  spec.system_mut().run_until_idle();
  let child = child.lock().unwrap().clone().expect("the parent started its child");
  child.tell(ChildMsg::Fail);
  spec.system_mut().run_until_idle();
  assert!(is_terminated(&child), "the failing typed child stops itself");
  assert!(!consulted.load(Ordering::SeqCst), "the typed child does not fail to its classic parent");
  spec.terminate();
}

#[test]
fn an_anonymous_adapted_typed_child_stops_itself_without_failing_to_its_classic_parent() {
  typed_child_of_classic_parent_stops_itself(false);
}

#[test]
fn a_named_adapted_typed_child_stops_itself_without_failing_to_its_classic_parent() {
  typed_child_of_classic_parent_stops_itself(true);
}
