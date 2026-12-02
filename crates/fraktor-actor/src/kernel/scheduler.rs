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

//! Platform-independent scheduling contracts and cancellation primitives.

mod already_cancelled;
mod atomic_cancellable;
mod cancellable;
mod fn_scheduler_task;
mod inline_task_executor;
mod not_cancellable;
#[allow(dead_code)] // Consumed by LightArrayRevolverScheduler in Slice B.
mod round_up;
mod schedule_error;
mod scheduler_task;
mod scheduler_trait;
mod task_executor;
#[allow(dead_code)] // Consumed by LightArrayRevolverScheduler in Slice B.
mod task_holder;

pub use already_cancelled::AlreadyCancelled;
pub use atomic_cancellable::AtomicCancellable;
pub use cancellable::Cancellable;
pub use fn_scheduler_task::FnSchedulerTask;
pub use inline_task_executor::InlineTaskExecutor;
pub(crate) use not_cancellable::NotCancellable;
#[allow(unused_imports)] // Consumed by LightArrayRevolverScheduler in Slice B.
pub(crate) use round_up::round_up;
pub use schedule_error::ScheduleError;
pub use scheduler_task::SchedulerTask;
pub use scheduler_trait::Scheduler;
pub use task_executor::TaskExecutor;
#[allow(unused_imports)] // Consumed by LightArrayRevolverScheduler in Slice B.
pub(crate) use task_holder::TaskHolder;
