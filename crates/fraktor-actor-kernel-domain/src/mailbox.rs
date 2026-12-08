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

//! Pure status-word transitions and refused-envelope routing tables for a
//! mailbox.

mod closed_system_message_kind;
mod closed_system_route;
mod mailbox_status_word;
mod normal_offer_route;

pub use closed_system_message_kind::ClosedSystemMessageKind;
pub use closed_system_route::ClosedSystemRoute;
pub use mailbox_status_word::MailboxStatusWord;
pub use normal_offer_route::NormalOfferRoute;
