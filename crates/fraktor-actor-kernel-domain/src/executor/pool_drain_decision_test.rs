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

use super::PoolDrainDecision;

#[test]
fn non_empty_queue_always_drains_queued() {
  assert_eq!(PoolDrainDecision::decide(false, 0, 0, false), PoolDrainDecision::DrainQueued);
  assert_eq!(PoolDrainDecision::decide(false, 2, 0, true), PoolDrainDecision::DrainQueued);
  assert_eq!(PoolDrainDecision::decide(false, 0, 1, false), PoolDrainDecision::DrainQueued);
  assert_eq!(PoolDrainDecision::decide(false, 3, 2, true), PoolDrainDecision::DrainQueued);
}

#[test]
fn empty_queue_with_in_flight_workers_or_deferred_completions_waits() {
  assert_eq!(PoolDrainDecision::decide(true, 1, 0, false), PoolDrainDecision::WaitForWorkers);
  assert_eq!(PoolDrainDecision::decide(true, 0, 1, false), PoolDrainDecision::WaitForWorkers);
  assert_eq!(PoolDrainDecision::decide(true, 2, 1, true), PoolDrainDecision::WaitForWorkers);
}

#[test]
fn worker_completed_since_drive_forces_redrive() {
  assert_eq!(PoolDrainDecision::decide(true, 0, 0, true), PoolDrainDecision::Redrive);
}

#[test]
fn idle_only_when_queue_empty_no_in_flight_and_no_stale_epoch() {
  assert_eq!(PoolDrainDecision::decide(true, 0, 0, false), PoolDrainDecision::Idle);
}
