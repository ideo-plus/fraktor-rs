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

use std::sync::Arc;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::DeadLetter;
use fraktor_actor_kernel::kernel::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::message::Message;

use super::TestActor;
use crate::test_kit::ReceivedMessage;
use crate::test_kit::TestProbe;

#[test]
fn a_message_put_back_after_the_probe_stopped_goes_to_dead_letters() {
  let mut system = ActorSystem::new("TestActorTest", Arc::new(ChannelBoundary::new()));
  let mut listener = TestProbe::with_name(&mut system, "listener");
  system
    .event_stream()
    .subscribe(Some(listener.ref_handle()), EventClass::of::<DeadLetter>())
    .expect("subscribe to DeadLetter");
  let recipient = listener.ref_handle();
  let actor = TestActor::new();
  actor.post_stop(&recipient, system.dead_letters());
  actor.put_back(ReceivedMessage::new(Message::new("put back"), recipient.clone()));

  let letter = listener.expect_msg_type::<DeadLetter>();
  assert!(*letter.message() == "put back", "the dead letter carries {:?}", letter.message());
  assert_eq!(*letter.recipient(), recipient);
}
