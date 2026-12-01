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

use fraktor_actor::kernel::actor::Logging::{Info, LogClass, LogEvent, LogLevel, LogMarker, LogMarkerAdapter};
use fraktor_actor::kernel::actor::{DeadLetter, Dropped, Props};
use fraktor_actor::kernel::event::EventClass;
use fraktor_testkit::fraktorspec::FraktorSpec;

const MESSAGE_CLASS: &str = "pekkoMessageClass";

fn subscribe_to_info(spec: &FraktorSpec) {
  assert!(spec.system().event_stream().subscribe(Some(spec.test_actor()), EventClass::of::<Info>()).unwrap());
}

#[track_caller]
fn assert_dead_letter_info(info: &Info, source: &str, log_class: i32, message_class: &str) {
  assert_eq!(info.level(), LogLevel::Info);
  assert_eq!(info.log_source(), source);
  assert_eq!(info.log_class(), log_class);
  assert!(info.mdc().is_empty());
  assert_eq!(info.marker(), None);
  assert_eq!(info.marker_name(), Some("pekkoDeadLetter"));
  assert_eq!(info.marker_property(MESSAGE_CLASS), Some(message_class));
  assert_eq!(info.marker_property("unknown"), None);
}

#[test]
fn default_listener_logs_dead_letters_from_delivery() {
  let mut spec = FraktorSpec::new("DeadLetterLogDelivery");
  subscribe_to_info(&spec);
  let recipient = spec.system().dead_letters();
  let sender = spec.system_mut().actor_of(Props::empty());
  recipient.tell(42_i32, sender);
  let info: Info = spec.expect_msg_type();
  assert_dead_letter_info(&info, &recipient.path().to_string(), -1, "i32");
  spec.terminate();
}

#[test]
fn default_listener_uses_the_leaf_type_and_outer_recipient_of_nested_notifications() {
  let mut spec = FraktorSpec::new("DeadLetterLogNested");
  subscribe_to_info(&spec);
  let stream = spec.system().event_stream();
  let inner_recipient = spec.system().dead_letters();
  let sender = spec.system().resolve_actor_ref(&inner_recipient.path().parent());
  let top_level = spec.system_mut().actor_of(Props::empty());
  let missing = spec.system().resolve_actor_ref(&top_level.path().with_child("missing"));

  for (recipient, class) in [(top_level.clone(), -2), (missing, 0)] {
    let dropped = Dropped::new(42_i32, "sample", sender.clone(), inner_recipient.clone());
    let inner = DeadLetter::new(dropped, sender.clone(), inner_recipient.clone());
    stream.publish(DeadLetter::new(inner, sender.clone(), recipient.clone()));
    let info: Info = spec.expect_msg_type();
    assert_dead_letter_info(&info, &recipient.path().to_string(), class, "i32");
  }

  stream.publish(DeadLetter::new(42_u64, sender, top_level.clone()));
  let info: Info = spec.expect_msg_type();
  assert_dead_letter_info(&info, &top_level.path().to_string(), -2, "u64");
  spec.terminate();
}

#[test]
fn ordinary_and_security_info_keep_their_marker_contract() {
  let mut spec = FraktorSpec::new("DeadLetterLogMarkerControls");
  subscribe_to_info(&spec);
  let stream = spec.system().event_stream();

  stream.publish(Info::new("ordinary".to_string(), 17, "sample"));
  let ordinary: Info = spec.expect_msg_type();
  assert_eq!(ordinary.log_class(), 17);
  assert!(ordinary.mdc().is_empty());
  assert_eq!(ordinary.marker(), None);
  assert_eq!(ordinary.marker_name(), None);
  assert_eq!(ordinary.marker_property(MESSAGE_CLASS), None);

  LogMarkerAdapter::new(stream, "security", LogClass::new(23)).info(LogMarker::Security, "sample");
  let security: Info = spec.expect_msg_type();
  assert_eq!(security.log_class(), 23);
  assert!(security.mdc().is_empty());
  assert_eq!(security.marker(), Some(LogMarker::Security));
  assert_eq!(security.marker_name(), Some("SECURITY"));
  assert_eq!(security.marker_property(MESSAGE_CLASS), None);
  spec.terminate();
}
