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

//! Unit tests for [`MailboxStatusWord`](super::MailboxStatusWord).

use crate::mailbox::MailboxStatusWord;

#[test]
fn open_word_transitions_to_closed_once_and_never_reopens() {
  let open = MailboxStatusWord::new();
  assert!(!open.is_closed());
  assert!(open.should_process_message());

  let (closed, transitioned) = open.become_closed();
  assert!(transitioned);
  assert!(closed.is_closed());
  assert!(!closed.should_process_message());
  assert!(!closed.can_be_scheduled(true, true));

  let (still_closed, transitioned_again) = closed.become_closed();
  assert!(!transitioned_again);
  assert!(still_closed.is_closed());

  let (scheduled_closed, won) = closed.set_as_scheduled();
  assert!(!won);
  assert!(scheduled_closed.is_closed());

  let idle_closed = scheduled_closed.set_as_idle();
  assert!(idle_closed.is_closed());

  let (resumed_closed, resumed) = closed.resume();
  assert!(!resumed);
  assert!(resumed_closed.is_closed());
}

#[test]
fn suspend_and_resume_preserve_flags_and_stop_at_zero() {
  let open = MailboxStatusWord::new().raise_system_flag();
  let (s1, became_suspended) = open.try_suspend().expect("suspend does not overflow");
  assert!(became_suspended);
  assert!(s1.is_suspended());
  assert_eq!(s1.suspend_count(), 1);
  assert!(s1.has_system_messages());
  assert!(!s1.should_process_message());
  assert!(!s1.can_be_scheduled(true, false));
  assert!(s1.can_be_scheduled(false, true));

  let (s2, became_suspended_again) = s1.try_suspend().expect("second suspend does not overflow");
  assert!(!became_suspended_again);
  assert_eq!(s2.suspend_count(), 2);

  let (r1, unsuspended_1) = s2.resume();
  assert!(!unsuspended_1);
  assert_eq!(r1.suspend_count(), 1);

  let (r2, unsuspended_2) = r1.resume();
  assert!(unsuspended_2);
  assert_eq!(r2.suspend_count(), 0);
  assert!(r2.has_system_messages());
  assert!(r2.should_process_message());

  let (r3, unsuspended_3) = r2.resume();
  assert!(unsuspended_3);
  assert_eq!(r3.raw(), r2.raw());
}
