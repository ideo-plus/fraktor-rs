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

//! A stage's registration on a [`TerminationSignal`] (`TerminationSignal.Listener`,
//! `KillSwitch.scala:168-172`).

use super::TerminationSignal;
use crate::kernel::sync::Arc;

/// Removes a stage's callback from its signal when the stage stops (`unregister`).
pub(crate) struct TerminationListener {
  signal: Arc<TerminationSignal>,
  id: u64,
}

impl TerminationListener {
  pub(crate) const fn new(signal: Arc<TerminationSignal>, id: u64) -> Self {
    Self { signal, id }
  }

  /// Stops waiting for the result (`postStop`, `KillSwitch.scala:311-314`).
  pub(crate) fn unregister(self) {
    self.signal.unregister(self.id);
  }
}
