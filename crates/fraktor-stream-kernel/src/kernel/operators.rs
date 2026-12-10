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

//! Linear operators and sinks of stream stage 4 (`impl/fusing/Ops.scala`, `DoOnCancel.scala`,
//! `DoOnFirst.scala`, `Sink.scala`).

mod completion_callback;
mod do_on_cancel_stage;
mod do_on_first_stage;
mod flow_stage;
mod foreach_sink;
mod map_error_stage;
mod map_stage;
mod on_complete_sink;
mod on_error_complete_stage;
mod pull_upstream_out_handler;
mod recover_source;
mod recover_stage;
mod recover_with_stage;
mod sink_stage;
mod wire_tap_stage;

pub use do_on_cancel_stage::DoOnCancelStage;
pub use do_on_first_stage::DoOnFirstStage;
pub use flow_stage::FlowStage;
pub use foreach_sink::ForeachSink;
pub use map_error_stage::MapErrorStage;
pub use map_stage::MapStage;
pub use on_complete_sink::OnCompleteSink;
pub use on_error_complete_stage::OnErrorCompleteStage;
use pull_upstream_out_handler::PullUpstreamOutHandler;
pub use recover_source::RecoverSource;
pub use recover_stage::RecoverStage;
pub use recover_with_stage::RecoverWithStage;
pub use sink_stage::SinkStage;
pub use wire_tap_stage::WireTapStage;
