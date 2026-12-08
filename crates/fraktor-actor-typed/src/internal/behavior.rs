// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2014-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Internal behavior implementations for typed actors.
//!
//! Mirrors Pekko's `org.apache.pekko.actor.typed.internal.BehaviorImpl`
//! and `InterceptorImpl`.

mod interceptor_behavior;
mod receive_behavior;

pub(crate) use interceptor_behavior::InterceptorBehavior;
pub(crate) use receive_behavior::ReceiveBehavior;
