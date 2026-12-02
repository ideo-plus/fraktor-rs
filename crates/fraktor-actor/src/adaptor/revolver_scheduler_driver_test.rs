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

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc;
use std::time::Duration;

use super::RevolverSchedulerDriver;
use crate::adaptor::SystemClock;
use crate::kernel::actor::SchedulerSettings;
use crate::kernel::scheduler::{
  FnSchedulerTask, InlineTaskExecutor, LightArrayRevolverScheduler, Scheduler, TaskExecutor,
};
use crate::kernel::sync::Arc;
use crate::kernel::Clock;

#[test]
fn driver_executes_scheduled_task_and_close_is_idempotent() {
  let clock: Arc<dyn Clock> = Arc::new(SystemClock::new());
  let scheduler = Arc::new(LightArrayRevolverScheduler::new(SchedulerSettings::new(Duration::from_millis(5)), clock));
  let driver = RevolverSchedulerDriver::start(Arc::clone(&scheduler));

  let (tx, rx) = mpsc::channel();
  let exec: Arc<dyn TaskExecutor> = Arc::new(InlineTaskExecutor::new());
  scheduler
    .schedule_once(
      Duration::from_millis(15),
      Arc::new(FnSchedulerTask::new(move || {
        let _ = tx.send(7u32);
      })),
      exec,
    )
    .expect("schedule_once");

  assert_eq!(rx.recv_timeout(Duration::from_secs(2)), Ok(7));
  driver.close();
  driver.close();
  assert!(scheduler.is_closed());
}

#[test]
fn driver_drop_closes_scheduler_and_runs_task_run_on_close() {
  let clock: Arc<dyn Clock> = Arc::new(SystemClock::new());
  let scheduler = Arc::new(LightArrayRevolverScheduler::new(SchedulerSettings::new(Duration::from_secs(10)), clock));
  let runs = Arc::new(AtomicUsize::new(0));
  let runs_clone = Arc::clone(&runs);
  let exec: Arc<dyn TaskExecutor> = Arc::new(InlineTaskExecutor::new());

  {
    let _driver = RevolverSchedulerDriver::start(Arc::clone(&scheduler));
    scheduler
      .schedule_once(
        Duration::from_secs(60),
        Arc::new(FnSchedulerTask::run_on_close(move || {
          runs_clone.fetch_add(1, Ordering::AcqRel);
        })),
        exec,
      )
      .expect("schedule run_on_close");
  }

  assert!(scheduler.is_closed());
  assert_eq!(runs.load(Ordering::Acquire), 1);
}
