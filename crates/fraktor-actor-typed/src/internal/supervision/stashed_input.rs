// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Stashed messages and signals held while a supervised actor restarts.

use crate::behavior::Signal;

/// An input buffered by `RestartSupervisor` while waiting for children to stop
/// or for a backoff delay to elapse.
pub(crate) enum StashedInput<T: 'static> {
  /// A user message to replay once the actor restarts.
  Message(T),
  /// A non-lifecycle signal (`Terminated` / `ChildFailed` of an unrelated actor).
  Signal(Signal),
}
