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

//! Unit tests for the clock of tokio.

use core::time::Duration;

use fraktor_actor_port::Clock;
use tokio::runtime::Builder;

use super::TokioClock;

#[test]
fn a_paused_clock_moves_only_as_far_as_the_test_advances_it() {
  let runtime = Builder::new_current_thread().enable_time().start_paused(true).build().expect("the runtime builds");

  runtime.block_on(async {
    let clock = TokioClock::new();
    assert_eq!(clock.monotonic(), Duration::ZERO, "a paused clock does not move by itself");

    tokio::time::advance(Duration::from_secs(5)).await;
    assert_eq!(clock.monotonic(), Duration::from_secs(5));
  });
}
