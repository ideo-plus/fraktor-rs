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

//! The settings and reasons of the coordinated shutdown of an actor system.

mod cluster_downing_reason;
mod cluster_join_unsuccessful_reason;
mod coordinated_shutdown_config;
mod coordinated_shutdown_settings;
mod coordinated_shutdown_settings_error;
mod reason;
mod shutdown_phase;
mod shutdown_phase_config;
mod shutdown_reason_override;

pub use cluster_downing_reason::ClusterDowningReason;
pub use cluster_join_unsuccessful_reason::ClusterJoinUnsuccessfulReason;
pub use coordinated_shutdown_config::CoordinatedShutdownConfig;
pub use coordinated_shutdown_settings::CoordinatedShutdownSettings;
pub use coordinated_shutdown_settings_error::CoordinatedShutdownSettingsError;
pub use reason::Reason;
pub use shutdown_phase::ShutdownPhase;
pub use shutdown_phase_config::ShutdownPhaseConfig;
pub use shutdown_reason_override::ShutdownReasonOverride;
