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

//! The count of announced senders, and what a closed status says to them.

use portable_atomic::Ordering;

use super::SenderAdmissions;
use crate::kernel::dispatch::MailboxStatus;

impl SenderAdmissions {
  /// Returns how many announced senders have not retired, for a replay that
  /// compares the count with its model (`mailbox_send_admission_mbt_test.rs`).
  pub(crate) fn announced(&self) -> usize {
    self.0.load(Ordering::SeqCst)
  }
}

#[test]
fn a_close_waits_only_while_a_sender_is_announced() {
  let admissions = SenderAdmissions::new();
  assert!(admissions.all_retired());
  admissions.announce();
  admissions.announce();
  assert_eq!(admissions.announced(), 2);
  assert!(!admissions.all_retired(), "a close waits for an announced sender");
  admissions.retire();
  admissions.retire();
  assert!(admissions.all_retired());
  admissions.await_retired();
}

#[test]
fn a_sender_is_admitted_only_while_the_mailbox_is_open() {
  let status = MailboxStatus::new();
  assert!(SenderAdmissions::admits(&status));
  assert!(status.become_closed());
  assert!(!SenderAdmissions::admits(&status), "a closed mailbox turns an announced sender away");
}
