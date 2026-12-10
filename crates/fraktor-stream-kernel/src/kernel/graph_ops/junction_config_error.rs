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

//! Configuration errors of junction stages (`Graph.scala` `require` checks).

use core::{error::Error, fmt};

use fraktor_stream_kernel_domain::graph_ops::InterleaveConfigError;

/// Reason a junction stage rejects its configuration (Pekko's `IllegalArgumentException`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JunctionConfigError {
  /// The stage needs at least one port.
  NoPorts,
  /// `nonEagerCancelOutputs` requires `eagerCancel = true` (`Graph.scala:640-643`).
  NonEagerOutputsRequireEagerCancel,
  /// A `nonEagerCancelOutputs` index is not an output index (`Graph.scala:644-646`).
  NonEagerOutputOutOfRange(usize),
  /// Every priority must be positive (`Graph.scala:326`).
  NonPositivePriority,
  /// `segmentSize` must be positive (`Graph.scala:471`).
  ZeroSegmentSize,
}

impl From<InterleaveConfigError> for JunctionConfigError {
  fn from(error: InterleaveConfigError) -> Self {
    match error {
      | InterleaveConfigError::NoInputPorts => Self::NoPorts,
      | InterleaveConfigError::ZeroSegmentSize => Self::ZeroSegmentSize,
    }
  }
}

impl fmt::Display for JunctionConfigError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      | Self::NoPorts => f.write_str("a junction must have one or more ports"),
      | Self::NonEagerOutputsRequireEagerCancel => f.write_str(
        "nonEagerCancelOutputs requires eagerCancel=true; with eagerCancel=false all outputs already behave non-eagerly",
      ),
      | Self::NonEagerOutputOutOfRange(index) => {
        write!(f, "nonEagerCancelOutputs index [{index}] must be an output index")
      },
      | Self::NonPositivePriority => f.write_str("priorities should be positive integers"),
      | Self::ZeroSegmentSize => f.write_str("segmentSize must be > 0"),
    }
  }
}

impl Error for JunctionConfigError {}
