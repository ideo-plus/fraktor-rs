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

//! Pure state-transition judgments for ask and pipe-to patterns.

mod ask_completion_action;
mod ask_lifecycle;
mod ask_outcome_kind;
mod ask_pipe_delivery;

pub use ask_completion_action::AskCompletionAction;
pub use ask_lifecycle::AskLifecycle;
pub use ask_outcome_kind::AskOutcomeKind;
pub use ask_pipe_delivery::AskPipeDelivery;
