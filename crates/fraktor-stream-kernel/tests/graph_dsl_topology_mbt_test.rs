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

//! 1:1 replay of `specs/graph_dsl_topology.qnt` on the real `GraphDsl` builder (#1891).
//!
//! The spec's ports `in0`/`in1` are the inlets of a two-input `Merge` and `out0`/`out1` the
//! outlets of a two-output `Broadcast`; port 1 of each, the merge outlet, and the broadcast inlet
//! are exposed by the resulting shape. Automatic allocation wires a fresh source to the merge.

extern crate fraktor_actor;

use std::{collections::BTreeMap, panic};

use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  error::StreamError,
  graph_ops::{Broadcast, GraphDsl, GraphStage, Merge, Outlet, UniformFanInShape, UniformFanOutShape},
  stage::{OutHandler, StageContext, StageLogic},
};
use fraktor_stream_kernel_domain::graph_ops::{GraphBuildStatus, GraphWiringError};
use serde::Deserialize;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct TraceRow {
  action: String,
  in0_wired: bool,
  in1_wired: bool,
  out0_wired: bool,
  out1_wired: bool,
  build_status: u8,
  port_ops_attr_rejected: bool,
}

struct IdleSource;

impl OutHandler for IdleSource {
  fn on_pull(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }
}

struct SourceStage;

impl GraphStage for SourceStage {
  type Shape = Outlet<i32>;

  fn inlet_count(&self) -> usize {
    0
  }

  fn outlet_count(&self) -> usize {
    1
  }

  fn shape(&self, stage: usize) -> Self::Shape {
    Outlet::new(stage, 0)
  }

  fn create_logic(self, _in_connections: Vec<usize>, out_connections: Vec<usize>) -> StageLogic {
    let mut logic = StageLogic::new(Vec::new(), out_connections);
    logic.set_out_handler(0, Box::new(IdleSource));
    logic
  }
}

#[derive(Clone, Copy)]
struct Wiring {
  in0: bool,
  in1: bool,
  out0: bool,
  out1: bool,
}

struct Topology {
  builder: Option<GraphDsl>,
  merge: UniformFanInShape<i32>,
  bcast: UniformFanOutShape<i32>,
  wiring: Wiring,
  status: GraphBuildStatus,
  port_ops_attr_rejected: bool,
  last_wiring: Option<Result<(), GraphWiringError>>,
}

impl Topology {
  fn new() -> Self {
    let mut b = GraphDsl::new();
    let merge = b.add(Merge::<i32>::new(2, false).unwrap());
    let bcast = b.add(Broadcast::<i32>::new(2, false).unwrap());
    b.expose_inlet(merge.in_port(1));
    b.expose_outlet(bcast.out(1));
    b.expose_outlet(merge.outlet());
    b.expose_inlet(bcast.inlet());
    let mut topology = Self {
      builder: Some(b),
      merge,
      bcast,
      wiring: Wiring { in0: false, in1: false, out0: false, out1: false },
      status: GraphBuildStatus::Building,
      port_ops_attr_rejected: false,
      last_wiring: None,
    };
    topology.observe();
    topology
  }

  fn builder(&mut self) -> &mut GraphDsl {
    self.builder.as_mut().expect("builder not finalized")
  }

  fn observe(&mut self) {
    if let Some(b) = &self.builder {
      self.wiring = Wiring {
        in0: b.is_inlet_wired(self.merge.in_port(0)),
        in1: b.is_inlet_wired(self.merge.in_port(1)),
        out0: b.is_outlet_wired(self.bcast.out(0)),
        out1: b.is_outlet_wired(self.bcast.out(1)),
      };
      self.status = b.status();
    }
  }

  fn apply(&mut self, action: &str) {
    match action {
      | "connectEdge00" | "connectDuplicateRejected" | "bugDoubleWireAccepted" => {
        let (from, to) = (self.bcast.out(0), self.merge.in_port(0));
        self.last_wiring = Some(self.builder().connect(from, to));
      },
      | "connectAutoFanIn" | "connectAutoExhaustedRejected" | "bugAutoAllocReusesWiredPort" => {
        let source = self.builder().add(SourceStage);
        let merge = UniformFanInShape::new(self.merge.inlets().to_vec(), self.merge.outlet());
        self.last_wiring = Some(self.builder().connect_to_fan_in(source, &merge).map(|_| ()));
      },
      | "rejectPortOpsAttributes" => {
        let outlet = self.bcast.out(1);
        let rejected = self.builder().from(outlet).with_attributes(Attributes::none()).err();
        self.port_ops_attr_rejected |= rejected == Some(GraphWiringError::PortOpsAttributes);
      },
      | "finalizeGraph" | "bugAllowUnwiredInternalPort" => {
        self.observe();
        let built = self.builder.take().expect("builder not finalized").build_partial();
        self.status = if built.is_ok() { GraphBuildStatus::Built } else { GraphBuildStatus::Rejected };
      },
      | "idle" => {},
      | other => panic!("unexpected Quint action: {other}"),
    }
    self.observe();
  }
}

fn status_code(status: GraphBuildStatus) -> u8 {
  match status {
    | GraphBuildStatus::Building => 0,
    | GraphBuildStatus::Built => 1,
    | GraphBuildStatus::Rejected => 2,
  }
}

fn replay_run(run_name: &str, rows: &[TraceRow]) {
  let mut topology = Topology::new();
  for (idx, row) in rows.iter().enumerate() {
    if idx > 0 {
      topology.apply(&row.action);
    }
    let step = format!("{run_name} step {idx} ({})", row.action);
    assert_eq!(topology.wiring.in0, row.in0_wired, "{step}: in0Wired");
    assert_eq!(topology.wiring.in1, row.in1_wired, "{step}: in1Wired");
    assert_eq!(topology.wiring.out0, row.out0_wired, "{step}: out0Wired");
    assert_eq!(topology.wiring.out1, row.out1_wired, "{step}: out1Wired");
    assert_eq!(status_code(topology.status), row.build_status, "{step}: buildStatus");
    assert_eq!(topology.port_ops_attr_rejected, row.port_ops_attr_rejected, "{step}: portOpsAttrRejected");
  }
}

fn traces(json: &str) -> BTreeMap<String, Vec<TraceRow>> {
  let traces: BTreeMap<String, Vec<TraceRow>> = serde_json::from_str(json).expect("decode graph_dsl_topology traces");
  assert!(!traces.is_empty());
  traces
}

#[test]
fn graph_dsl_topology_runs_replay() {
  for (run_name, rows) in &traces(include_str!("graph_dsl_topology_traces.json")) {
    replay_run(run_name, rows);
  }
}

#[test]
fn graph_dsl_topology_rejects_broken_modes() {
  for fixture in [
    include_str!("graph_dsl_topology_bug_runs_traces.json"),
    include_str!("graph_dsl_topology_duplicate_accepted_traces.json"),
  ] {
    for (run_name, rows) in &traces(fixture) {
      assert!(
        panic::catch_unwind(|| replay_run(run_name, rows)).is_err(),
        "{run_name}: the real GraphDsl must reject the broken trace"
      );
    }
  }
}
