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

//! Work performed by a fixed-delay or fixed-rate reservation.

use fraktor_actor_port::supervision::{FailureCatcher, RunOutcome};

use super::atomic_cancellable::AtomicCancellable;
use super::cancellable::Cancellable;
use super::scheduler_task::SchedulerTask;
use super::task_executor::TaskExecutor;
use crate::kernel::actor_ref::ActorRef;
use crate::kernel::message::Message;
use crate::kernel::sync::Arc;

#[derive(Clone)]
pub(super) enum RepeatingWork {
  Task(Arc<dyn SchedulerTask>),
  Send { receiver: ActorRef, message: Message, sender: ActorRef },
}

impl RepeatingWork {
  fn execute(&self) {
    match self {
      | Self::Task(task) => task.run(),
      | Self::Send { receiver, message, sender } => receiver.send_message(message.clone(), sender.clone()),
    }
  }

  pub(super) fn run(
    &self,
    catcher: Option<&dyn FailureCatcher>,
    executor: &dyn TaskExecutor,
    handle: &AtomicCancellable,
  ) -> bool {
    if let Some(catcher) = catcher {
      if let RunOutcome::Failed { message, .. } = catcher.run(&mut || self.execute()) {
        executor.report_failure(&message);
        return false;
      }
    } else {
      self.execute();
    }

    if matches!(self, Self::Send { receiver, .. } if receiver.mailbox_is_closed()) {
      handle.cancel();
    }
    true
  }

  pub(super) fn cancelled(&self) {
    if let Self::Task(task) = self {
      task.cancelled();
    }
  }

  pub(super) fn runs_on_close(&self) -> bool {
    matches!(self, Self::Task(task) if task.runs_on_close())
  }
}
