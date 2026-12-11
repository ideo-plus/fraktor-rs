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

//! Pure judgments of router pools and routing logic.

mod consistent_hash_ring;
mod optimal_resizer_action;
mod optimal_resizer_policy;
mod resizer_bounds;
mod tail_chopping_schedule;
mod tail_chopping_step;
mod underutilization_snapshot;

pub use consistent_hash_ring::ConsistentHashRing;
pub use optimal_resizer_action::OptimalResizerAction;
pub use optimal_resizer_policy::OptimalResizerPolicy;
pub use resizer_bounds::ResizerBounds;
pub use tail_chopping_schedule::TailChoppingSchedule;
pub use tail_chopping_step::TailChoppingStep;
pub use underutilization_snapshot::UnderutilizationSnapshot;
