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

//! The layer that runs typed behaviors as actors of the kernel.
//!
//! Mirrors Pekko's `org.apache.pekko.actor.typed.internal.adapter`: a typed
//! actor is a kernel actor that interprets its behavior, its context wraps
//! the kernel's context, and its reference wraps the kernel's reference.

mod actor_adapter;
mod actor_context_adapter;
mod carried_message;
mod classic_ref;
mod erased_classic_ref;
mod lent_message;

pub(crate) use actor_adapter::ActorAdapter;
pub(crate) use actor_context_adapter::ActorContextAdapter;
pub(crate) use carried_message::CarriedMessage;
pub(crate) use classic_ref::ClassicRef;
pub(crate) use erased_classic_ref::ErasedClassicRef;
pub(crate) use lent_message::LentMessage;
