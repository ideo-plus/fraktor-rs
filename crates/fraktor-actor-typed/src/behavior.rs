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

//! Behaviors, the signals they receive, and their interception.

mod behavior_interceptor;
mod behavior_value;
mod behaviors;
mod child_failed;
mod extensible_behavior;
mod failure_cause;
mod interceptor_behavior;
mod pre_start_target;
mod receive_behavior;
mod receive_target;
mod signal;
mod signal_target;
mod terminated;

pub use behavior_interceptor::BehaviorInterceptor;
pub use behavior_value::Behavior;
pub use behaviors::Behaviors;
pub use child_failed::ChildFailed;
pub use extensible_behavior::ExtensibleBehavior;
pub use failure_cause::FailureCause;
pub(crate) use interceptor_behavior::InterceptorBehavior;
pub use pre_start_target::PreStartTarget;
pub(crate) use receive_behavior::ReceiveBehavior;
pub use receive_target::ReceiveTarget;
pub use signal::Signal;
pub use signal_target::SignalTarget;
pub use terminated::Terminated;
