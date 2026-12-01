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
// Licensed under the Apache License, version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

use core::time::Duration;
use std::sync::{Arc, Mutex};

use crate::adaptor::ChannelBoundary;
use crate::kernel::actor::AnyDeadLetter;
use crate::kernel::actor::DeadLetter;
use crate::kernel::actor::DeadLetterLogLimit;
use crate::kernel::actor::DeadLetterSettings;
use crate::kernel::actor::Dropped;
use crate::kernel::actor::Logging::{Info, LogEvent, LogLevel};
use crate::kernel::actor_ref::{ActorRef, ActorRefKind};
use crate::kernel::actor_system::ActorSystem;
use crate::kernel::dispatch::SystemMessage;
use crate::kernel::event::{DeadLetterListener, EventClass};
use crate::kernel::executor::NoOpBoundary;
use crate::kernel::message::Message;

fn dead_letters_handle() -> ActorRef {
  ActorRef::new(
    0,
    0,
    std::sync::Arc::new(crate::kernel::actor_path::ActorPath::from_root(
      crate::kernel::actor_path::RootActorPath::new(crate::kernel::address::Address::new("pekko", "Listener")),
    )),
    std::sync::Arc::new(ChannelBoundary::new()),
  )
}

fn target() -> ActorRef {
  ActorRef::new(
    1,
    0,
    std::sync::Arc::new(crate::kernel::actor_path::ActorPath::from_root(
      crate::kernel::actor_path::RootActorPath::new(crate::kernel::address::Address::new("pekko", "Listener")),
    )),
    std::sync::Arc::new(ChannelBoundary::new()),
  )
}

fn never_suppressed(_: &Message) -> bool {
  false
}

// A `DeadLetter` carrying `Create` is logged under its kind, not
// `SystemMessage`: the line names `...system_message::Create`.
#[test]
fn a_system_message_dead_letter_is_logged_under_its_kind() {
  let dead_letters = dead_letters_handle();
  let target = target();
  let mut listener =
    DeadLetterListener::new(DeadLetterSettings::new(DeadLetterLogLimit::Unlimited, None), dead_letters.clone());
  let dead = DeadLetter::from_message(Message::new(SystemMessage::Create), target.clone(), target.clone());

  let line = listener.on_event(&AnyDeadLetter::DeadLetter(&dead), Duration::ZERO, &never_suppressed);
  let line = line.expect("the listener logs an unlimited dead letter");
  assert!(
    line.contains("[fraktor_actor::kernel::dispatch::system_message::Create]"),
    "the line names the kind of the system message, not the enum: {line}"
  );
}

// A `DeadLetter` carrying `Resume` is logged under its kind too, since the
// commander decided a `Resume` for a closed mailbox is a plain dead letter
// (design section 6, decision 6).
#[test]
fn a_resume_dead_letter_is_logged_under_its_kind() {
  let dead_letters = dead_letters_handle();
  let target = target();
  let mut listener =
    DeadLetterListener::new(DeadLetterSettings::new(DeadLetterLogLimit::Unlimited, None), dead_letters.clone());
  let dead =
    DeadLetter::from_message(Message::new(SystemMessage::Resume { cause: None }), target.clone(), target.clone());

  let line = listener.on_event(&AnyDeadLetter::DeadLetter(&dead), Duration::ZERO, &never_suppressed);
  let line = line.expect("the listener logs an unlimited dead letter");
  assert!(
    line.contains("[fraktor_actor::kernel::dispatch::system_message::Resume]"),
    "the line names the kind of the system message, not the enum: {line}"
  );
}

// A `SuppressedDeadLetter` is never logged, whether it carries a suppressed
// kind (`Terminate`) or would name a kind (`ChildTerminated`). The listener
// keeps a suppressed report out of the log, as Pekko's `DeadLetterListener`
// does not subscribe to the suppressed channel.
#[test]
fn a_suppressed_system_message_is_not_logged() {
  use crate::kernel::actor::SuppressedDeadLetter;

  let dead_letters = dead_letters_handle();
  let target = target();
  let mut listener =
    DeadLetterListener::new(DeadLetterSettings::new(DeadLetterLogLimit::Unlimited, None), dead_letters.clone());
  let suppressed =
    SuppressedDeadLetter::from_message(Message::new(SystemMessage::Terminate), target.clone(), dead_letters.clone());

  let line = listener.on_event(&AnyDeadLetter::Suppressed(&suppressed), Duration::ZERO, &never_suppressed);
  assert!(line.is_none(), "a suppressed report is not logged: {line:?}");
}

#[test]
fn default_listener_logs_the_system_message_kind_and_recipient_class() {
  let mut system = ActorSystem::new("DeadLetterLogClasses", Arc::new(ChannelBoundary::new()));
  let seen = Arc::new(Mutex::new(Vec::new()));
  let logs = seen.clone();
  let probe = system.function_ref("info", move |_: &ActorRef, message: Message| {
    logs.lock().unwrap().push(message.downcast_ref::<Info>().unwrap().clone());
  });
  let stream = system.event_stream();
  assert!(stream.subscribe(Some(probe), EventClass::of::<Info>()).unwrap());

  let sender = system.dead_letters();
  let root = sender.path().parent();
  let classes = [
    (ActorRefKind::DeadLetters, -1),
    (ActorRefKind::TopLevel, -2),
    (ActorRefKind::Child, -3),
    (ActorRefKind::RootGuardian, -4),
    (ActorRefKind::RouterHead, -5),
    #[cfg(feature = "test-support")]
    (ActorRefKind::TestActor, -6),
    (ActorRefKind::Unclassified, 0),
  ];
  for (index, (kind, class)) in classes.into_iter().enumerate() {
    let path = root.with_child(&format!("recipient-{index}"));
    let recipient =
      ActorRef::new(100 + index as u64, 0, Arc::new(path.clone()), Arc::new(NoOpBoundary)).with_kind(kind);
    let inner = Dropped::new(SystemMessage::Create, "sample", sender.clone(), sender.clone());
    stream.publish(DeadLetter::new(inner, sender.clone(), recipient));
    // The listener is a mailbox actor, so its publication runs when the
    // system is driven, not on the publishing stack.
    system.run_until_idle();

    let mut logs = seen.lock().unwrap();
    assert_eq!(logs.len(), 1, "{kind:?}");
    let info = logs.pop().unwrap();
    assert_eq!(info.level(), LogLevel::Info, "{kind:?}");
    assert_eq!(info.log_source(), path.to_string(), "{kind:?}");
    assert_eq!(info.log_class(), class, "{kind:?}");
    assert!(info.mdc().is_empty(), "{kind:?}");
    assert_eq!(info.marker(), None, "{kind:?}");
    assert_eq!(info.marker_name(), Some("pekkoDeadLetter"), "{kind:?}");
    assert_eq!(
      info.marker_property("pekkoMessageClass"),
      Some("fraktor_actor::kernel::dispatch::system_message::Create"),
      "{kind:?}"
    );
    assert_eq!(info.marker_property("unknown"), None, "{kind:?}");
  }
}
