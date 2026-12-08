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

//! Unit tests for [`NormalOfferRoute`](super::NormalOfferRoute).

use crate::mailbox::{MailboxStatusWord, NormalOfferRoute};

#[test]
fn open_bounded_queue_accepts_below_capacity_and_overflows_at_capacity() {
  let open = MailboxStatusWord::new();
  assert!(matches!(NormalOfferRoute::decide_bounded(open, 0, 2), NormalOfferRoute::Accept));
  assert!(matches!(NormalOfferRoute::decide_bounded(open, 1, 2), NormalOfferRoute::Accept));
  assert!(matches!(
    NormalOfferRoute::decide_bounded(open, 2, 2),
    NormalOfferRoute::DeadLetterOverflow { on_sender: true }
  ));
}

#[test]
fn closed_mailbox_refuses_on_sender_even_with_room() {
  let (closed, _) = MailboxStatusWord::new().become_closed();
  assert!(matches!(
    NormalOfferRoute::decide_bounded(closed, 0, 2),
    NormalOfferRoute::DeadLetterClosed { on_sender: true }
  ));
  assert!(matches!(
    NormalOfferRoute::decide_bounded(closed, 2, 2),
    NormalOfferRoute::DeadLetterClosed { on_sender: true }
  ));
}
