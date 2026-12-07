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

// The stop and `Kill` of a test actor, as Pekko's mailbox-backed `TestActor`
// behaves (#1213):
// - `TestKit.scala:144-149` (`TestActor.postStop`) + `FaultHandling.scala:247-269`
//   (`finishTerminate`): when a test actor stops with unread messages in its queue, `postStop`
//   sends each queued message as a `DeadLetter` *before* `finishTerminate` notifies watchers with
//   `Terminated`.
// - `ActorCell.scala:587-599` (`Kill` -> `ActorKilledException`) + `FaultHandling.scala:218-220,
//   404-422`: sending `Kill` to a test actor logs an `Error` ("Kill") on the event stream before
//   stopping.

use std::time::Duration;

use fraktor_actor_kernel::kernel::{
  actor::{
    logging::{Error, LogEvent},
    DeadLetter, Kill, PoisonPill, Terminated,
  },
  event::EventClass,
};
use fraktor_testkit::{fraktorspec::FraktorSpec, test_kit::TestProbe};

#[test]
fn test_actor_stop_sends_queued_dead_letters_before_terminated() {
  let mut spec = FraktorSpec::new("TestActorDeadLetterOrder");
  let mut observer = TestProbe::new(spec.system_mut());
  let target = TestProbe::new(spec.system_mut());
  let target_ref = target.ref_handle();

  spec.system().event_stream().subscribe(Some(observer.ref_handle()), EventClass::of::<DeadLetter>());
  observer.watch(&target_ref);

  target_ref.tell("leftover", spec.system().dead_letters());
  target_ref.tell(PoisonPill, spec.system().dead_letters());

  let first = observer.fish_for_message(Duration::from_secs(3), |_| true);
  let second = observer.fish_for_message(Duration::from_secs(3), |_| true);

  assert!(
    first.downcast_ref::<DeadLetter>().is_some(),
    "expected DeadLetter before Terminated (TestKit.scala:144-149, FaultHandling.scala:247-269), got first={}",
    first.payload_type_name(),
  );
  let terminated = second.downcast_ref::<Terminated>().expect("second notification must be Terminated");
  assert_eq!(terminated.target(), &target_ref);

  spec.terminate();
}

#[test]
fn test_actor_kill_logs_error_event_before_stopping() {
  let mut spec = FraktorSpec::new("TestActorKillErrorLog");
  let mut error_probe = TestProbe::new(spec.system_mut());
  let target = TestProbe::new(spec.system_mut());
  let target_ref = target.ref_handle();

  spec.system().event_stream().subscribe(Some(error_probe.ref_handle()), EventClass::of::<Error>());
  let mut watcher = TestProbe::new(spec.system_mut());
  watcher.watch(&target_ref);

  target_ref.tell(Kill, spec.system().dead_letters());
  let terminated = watcher.expect_msg_terminated_within(Duration::from_secs(3));
  assert_eq!(terminated.target(), &target_ref);

  let event = error_probe.fish_for_message(Duration::from_millis(500), |msg| msg.downcast_ref::<Error>().is_some());
  let error = event.downcast_ref::<Error>().expect("received event must be Error");
  assert_eq!(error.message(), "Kill");
  assert_eq!(error.log_source(), target_ref.path().to_string());

  spec.terminate();
}
