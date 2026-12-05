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

//! Unit tests for the queue of the test actor.

use core::time::Duration;
use std::sync::Arc;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::DeadLetter;
use fraktor_actor_kernel::kernel::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::message::Message;

use super::TestActor;
use crate::test_kit::TestProbe;

fn dead_letter_listener(system: &mut ActorSystem) -> TestProbe {
  let listener = TestProbe::with_name(system, "listener");
  system
    .event_stream()
    .subscribe(Some(listener.ref_handle()), EventClass::of::<DeadLetter>())
    .expect("subscribe to DeadLetter");
  listener
}

fn expect_one_dead_letter(listener: &mut TestProbe, recipient: &ActorRef) {
  let letter = listener.expect_msg_type::<DeadLetter>();
  assert!(*letter.message() == "put back", "the dead letter carries {:?}", letter.message());
  assert_eq!(*letter.recipient(), *recipient);
  listener.expect_no_message(Duration::from_millis(100));
}

#[test]
fn a_message_taken_before_the_stop_and_put_back_after_it_goes_to_dead_letters() {
  let mut system = ActorSystem::new("TestActorTest", Arc::new(ChannelBoundary::new()));
  let mut listener = dead_letter_listener(&mut system);
  let recipient = listener.ref_handle();
  let actor = TestActor::new();
  actor.receive(&recipient, Message::new("put back"));
  let taken = actor.take_next().expect("the queued message");
  actor.post_stop(&recipient, system.dead_letters());
  actor.put_back(taken);

  expect_one_dead_letter(&mut listener, &recipient);
}

#[test]
fn a_message_taken_after_the_stop_and_put_back_does_not_go_to_dead_letters_again() {
  let mut system = ActorSystem::new("TestActorTest", Arc::new(ChannelBoundary::new()));
  let mut listener = dead_letter_listener(&mut system);
  let recipient = listener.ref_handle();
  let actor = TestActor::new();
  actor.receive(&recipient, Message::new("put back"));
  actor.post_stop(&recipient, system.dead_letters());
  let taken = actor.take_next().expect("the queued message");
  actor.put_back(taken);

  expect_one_dead_letter(&mut listener, &recipient);
}
