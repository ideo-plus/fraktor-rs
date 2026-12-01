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

use core::time::Duration;

use crate::kernel::scheduler::round_up;

#[test]
fn round_up_satisfies_invariant_across_boundary_delays() {
  let tick = Duration::from_millis(10);
  let cases = [
    (Duration::ZERO, Duration::ZERO),
    (Duration::from_nanos(1), Duration::from_millis(10)),
    (Duration::from_millis(5), Duration::from_millis(10)),
    (Duration::from_millis(9), Duration::from_millis(10)),
    (Duration::from_millis(10), Duration::from_millis(10)),
    (Duration::from_millis(11), Duration::from_millis(20)),
    (Duration::from_millis(19), Duration::from_millis(20)),
    (Duration::from_millis(20), Duration::from_millis(20)),
    (Duration::from_millis(25), Duration::from_millis(30)),
  ];

  for (delay, expected) in cases {
    let rounded = round_up(delay, tick);
    assert_eq!(rounded, expected, "delay={delay:?}");
    if delay.is_zero() {
      assert!(rounded.is_zero());
    } else {
      assert!(rounded >= delay);
      assert_eq!(rounded.as_nanos() % tick.as_nanos(), 0);
      assert!(rounded.as_nanos() - delay.as_nanos() < tick.as_nanos());
    }
  }
}

#[test]
fn round_up_saturates_without_panicking_near_duration_max() {
  let tick = Duration::from_millis(10);
  let rounded = round_up(Duration::MAX, tick);
  assert_eq!(rounded, Duration::MAX);
}
