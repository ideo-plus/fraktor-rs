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

//! Stage handler traits and logic container (`GraphStage.scala`, unified `Result<_, StreamError>`
//! contract).

mod cancellation_strategy;
mod deferred_cancel;
mod in_handler;
mod out_handler;
mod stage_context;
mod stage_logic;

pub use cancellation_strategy::CancellationStrategy;
pub use in_handler::InHandler;
pub use out_handler::OutHandler;
pub use stage_context::StageContext;
pub use stage_logic::StageLogic;
