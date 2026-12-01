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

use alloc::string::{String, ToString};
use alloc::vec::Vec;
use core::time::Duration;
use spin::Mutex;

use crate::adaptor::ChannelBoundary;
use crate::kernel::actor_system::ActorSystem;
use crate::kernel::message::Message;
use crate::kernel::scheduler::{
  Cancellable, InlineTaskExecutor, ScheduleError, Scheduler, SchedulerTask, TaskExecutor, TaskHolder,
};
use crate::kernel::sync::Arc;

struct RecordingScheduler {
  scheduled: Mutex<Vec<Arc<TaskHolder>>>,
}

impl RecordingScheduler {
  fn new() -> Self {
    Self { scheduled: Mutex::new(Vec::new()) }
  }

  fn recorded(&self) -> Vec<Arc<TaskHolder>> {
    self.scheduled.lock().clone()
  }
}

impl Scheduler for RecordingScheduler {
  fn schedule_once(
    &self,
    _delay: Duration,
    task: Arc<dyn SchedulerTask>,
    executor: Arc<dyn TaskExecutor>,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError> {
    let holder = Arc::new(TaskHolder::new(task, 1, executor));
    self.scheduled.lock().push(Arc::clone(&holder));
    Ok(holder)
  }

  fn schedule_with_fixed_delay(
    &self,
    _initial_delay: Duration,
    _delay: Duration,
    task: Arc<dyn SchedulerTask>,
    executor: Arc<dyn TaskExecutor>,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError> {
    let holder = Arc::new(TaskHolder::new(task, 1, executor));
    self.scheduled.lock().push(Arc::clone(&holder));
    Ok(holder)
  }

  fn schedule_at_fixed_rate(
    &self,
    _initial_delay: Duration,
    _interval: Duration,
    task: Arc<dyn SchedulerTask>,
    executor: Arc<dyn TaskExecutor>,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError> {
    let holder = Arc::new(TaskHolder::new(task, 1, executor));
    self.scheduled.lock().push(Arc::clone(&holder));
    Ok(holder)
  }

  fn max_frequency(&self) -> f64 {
    100.0
  }
}

#[test]
fn schedule_error_formats_variants_without_losing_message() {
  let invalid = ScheduleError::InvalidPeriod(String::from("interval must be positive"));
  let too_long = ScheduleError::DelayTooLong(String::from("delay exceeds max"));
  let shut_down = ScheduleError::SchedulerShutDown(String::from("cannot enqueue after timer shutdown"));

  assert_eq!(invalid.to_string(), "interval must be positive");
  assert_eq!(too_long.to_string(), "delay exceeds max");
  assert_eq!(shut_down.to_string(), "cannot enqueue after timer shutdown");
  assert_ne!(invalid, too_long);
  assert_ne!(too_long, shut_down);
}

#[test]
fn default_message_helpers_delegate_to_core_methods_and_wire_cancellation() {
  let system = ActorSystem::new("SchedulerTraitUnit", Arc::new(ChannelBoundary::new()));
  let scheduler = RecordingScheduler::new();
  let executor: Arc<dyn TaskExecutor> = Arc::new(InlineTaskExecutor::new());
  let receiver = system.dead_letters();
  let sender = system.dead_letters();

  let once = scheduler
    .schedule_once_message(
      Duration::from_millis(10),
      receiver.clone(),
      Message::new("once"),
      sender.clone(),
      Arc::clone(&executor),
    )
    .expect("schedule_once_message");
  let fixed_delay = scheduler
    .schedule_with_fixed_delay_message(
      Duration::from_millis(10),
      Duration::from_millis(20),
      receiver.clone(),
      Message::new("delay"),
      sender.clone(),
      Arc::clone(&executor),
    )
    .expect("schedule_with_fixed_delay_message");
  let fixed_rate = scheduler
    .schedule_at_fixed_rate_message(
      Duration::from_millis(10),
      Duration::from_millis(20),
      receiver,
      Message::new("rate"),
      sender,
      executor,
    )
    .expect("schedule_at_fixed_rate_message");

  let recorded = scheduler.recorded();
  assert_eq!(recorded.len(), 3);

  assert!(once.cancel());
  assert!(recorded[0].is_cancelled());

  assert!(fixed_delay.cancel());
  assert!(recorded[1].is_cancelled());

  assert!(fixed_rate.cancel());
  assert!(recorded[2].is_cancelled());
  assert!((scheduler.max_frequency() - 100.0).abs() < f64::EPSILON);
}
