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

pub(super) const LOCAL_RUN_LIMIT: u8 = 3;

pub(super) fn should_wake(work_visible: bool, parked: usize, searching: usize) -> bool {
  work_visible && parked != 0 && searching == 0
}

pub(super) fn poll_shared_first(streak: u8, budget: u8) -> bool {
  streak >= budget
}
