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

//! 1:1 MBT replay of `crates/fraktor-stream-kernel/specs/async_island_boundary.qnt`
//! driving `IslandTracking`, `ActorGraphInterpreter`, `GraphInterpreterShell`,
//! `StreamMaterializer::shutdown`, `DetacherLogic`, and `SendBox` (#1888).

use core::cell::Cell;

use fraktor_stream_kernel::kernel::{
  boundary::SendBox,
  error::AbruptTerminationError,
  fusing::{ActorGraphInterpreter, DetacherLogic, GraphInterpreterShell},
  materializer::StreamMaterializer,
  shape::{InletId, OutletId},
  traversal::{IslandTracking, Traversal},
};
use fraktor_stream_kernel_domain::traversal::WireLocality;

#[test]
fn async_island_boundary_runs_replay() {
  // Witness 1 (SCN-SAI-001): islandNestingAndWiringLocalityTest
  let mut tracking = IslandTracking::new();
  assert_eq!(tracking.wire_in().unwrap(), 0);
  tracking.enter_island(1);
  assert_eq!(tracking.wire_in().unwrap(), 0);
  assert_eq!(tracking.wire_out(1).unwrap(), WireLocality::SameIslandFused);
  assert_eq!(tracking.wire_out(0).unwrap(), WireLocality::CrossIslandBoundary);
  let _exited = tracking.exit_island().unwrap();
  // Parent's next local slot must be 1 (not 2!), because child consumed 1 global slot.
  assert_eq!(tracking.wire_in().unwrap(), 1);
  assert_eq!(tracking.local_slot_count(0), 2);
  assert_eq!(tracking.local_slot_count(1), 1);

  // Witness 2 (SCN-SAI-002): subfusedShellShortCircuitAndBatchTest
  let mut actor = ActorGraphInterpreter::new("default-disp", 2, GraphInterpreterShell::new(1, "init"));
  actor.register_shell(GraphInterpreterShell::new(2, "subfused"));
  assert_eq!(actor.active_shell_count(), 1);
  assert_eq!(actor.new_shell_count(), 1);
  assert!(actor.finish_shell_registration());
  assert_eq!(actor.active_shell_count(), 2);
  assert_eq!(actor.new_shell_count(), 0);

  // Short-circuit SyncProcessingLimit=2: 2 steps hit limit, 3rd..5th queue with resumePending.
  actor.enqueue_short_circuit(10);
  actor.enqueue_short_circuit(11);
  assert_eq!(actor.current_limit(), 0);
  actor.enqueue_short_circuit(12);
  actor.enqueue_short_circuit(13);
  actor.enqueue_short_circuit(14);
  assert!(actor.is_resume_pending());
  assert_eq!(actor.short_circuit_len(), 3);
  actor.handle_resume();
  assert!(actor.is_resume_pending(), "remaining queued item must re-arm resume_pending");
  assert_eq!(actor.short_circuit_len(), 1);
  actor.handle_resume();
  assert!(!actor.is_resume_pending());
  assert_eq!(actor.short_circuit_len(), 0);
  assert_eq!(actor.current_limit(), 1);

  // Boundary batching: deliver within demand, fail stops further emission
  actor.receive_batch(vec![100, 101], 1);
  assert_eq!(actor.deliver_from_batch(), Some(100));
  assert_eq!(actor.deliver_from_batch(), None);
  actor.fail_batch_boundary();
  assert!(actor.is_batch_failed());
  assert_eq!(actor.deliver_from_batch(), None);

  // Completing first shell keeps actor alive while second shell active
  assert!(actor.complete_shell(1));
  assert!(!actor.is_stopped());
  assert!(actor.complete_shell(2));
  assert!(actor.is_stopped());

  // Witness 3 (SCN-SAI-003): abruptStopShutdownAndDetacherTest
  let mut actor2 = ActorGraphInterpreter::new("default-disp", 2, GraphInterpreterShell::new(10, "active"));
  actor2.register_shell(GraphInterpreterShell::new(11, "pending-new"));
  let aborted = actor2.post_stop();
  assert!(actor2.is_stopped());
  assert!(actor2.is_abrupt_stop());
  assert_eq!(actor2.aborted_shell_count(), 2);
  assert_eq!(aborted.len(), 2);
  for s in &aborted {
    assert!(s.is_post_stop_invoked());
    assert!(s.aborted_with().unwrap().downcast_ref::<AbruptTerminationError>().is_some());
  }

  let mat = StreamMaterializer::defaults();
  assert!(!mat.is_shutdown());
  mat.shutdown();
  assert!(mat.is_shutdown());
  assert!(mat.materialize_traversal(&Traversal::empty()).is_err());

  let detacher = DetacherLogic::<u32>::new(InletId::new(0), OutletId::new(0));
  detacher.receive_elem(42);
  assert!(detacher.is_holding());
  detacher.on_upstream_complete_standalone();
  assert!(detacher.is_holding());
  assert!(!detacher.is_completed(), "detacher must hold last element until downstream pulls");
  assert_eq!(detacher.on_downstream_pull_standalone(), Some(42));
  assert!(detacher.is_completed());

  // §2.16: !Sync element (`Cell<u32>`) crosses async boundary via SendBox with zero unsafe
  fn assert_send_sync<T: Send + Sync>(_: &T) {}
  let cell_box = SendBox::new(Cell::new(99u32));
  assert_send_sync(&cell_box);
  assert_eq!(cell_box.take().unwrap().get(), 99u32);
}

#[test]
fn async_island_boundary_rejects_broken_modes() {
  // Negative control 1 (bugExitIslandForgetsSkippedSlotsTest)
  let mut tracking = IslandTracking::new();
  assert_eq!(tracking.wire_in().unwrap(), 0);
  tracking.enter_island(1);
  assert_eq!(tracking.wire_in().unwrap(), 0);
  assert_eq!(tracking.wire_in().unwrap(), 1);
  let _ = tracking.exit_island().unwrap();
  assert_eq!(tracking.wire_in().unwrap(), 1, "parent skipped slots must account for child slots");

  // Negative control 2 (bugCrossIslandDirectFuseTest)
  assert_eq!(WireLocality::classify(0, 1), WireLocality::CrossIslandBoundary);
  assert_ne!(WireLocality::classify(0, 1), WireLocality::SameIslandFused);

  // Negative control 3 (bugZeroLimitSkipsResumeTest)
  let mut actor = ActorGraphInterpreter::new("d", 1, GraphInterpreterShell::new(1, "s"));
  actor.enqueue_short_circuit(1);
  actor.enqueue_short_circuit(2);
  assert!(actor.is_resume_pending());

  // Negative control 4 (bugBatchEmitsAfterFailureTest)
  actor.receive_batch(vec![1, 2], 2);
  actor.fail_batch_boundary();
  assert_eq!(actor.deliver_from_batch(), None);

  // Negative control 5 (bugStopActorWithSubfusedShellAliveTest)
  actor.register_shell(GraphInterpreterShell::new(2, "sub"));
  assert!(actor.complete_shell(1));
  assert!(!actor.is_stopped(), "actor must stay alive while new_shells is non-empty");

  // Negative control 6 (bugAbruptStopLeavesNewShellUnabortedTest)
  let aborted = actor.post_stop();
  assert_eq!(aborted.len(), 1);
  assert!(aborted[0].is_post_stop_invoked());

  // Negative control 7 (bugMaterializeAfterShutdownAllowedTest)
  let mat = StreamMaterializer::defaults();
  mat.shutdown();
  assert!(mat.materialize_traversal(&Traversal::empty()).is_err());

  // Negative control 8 (bugDetacherCompletesDroppingLastElemTest)
  let detacher = DetacherLogic::<u32>::new(InletId::new(0), OutletId::new(0));
  detacher.receive_elem(7);
  detacher.on_upstream_complete_standalone();
  assert!(!detacher.is_completed());
  assert_eq!(detacher.on_downstream_pull_standalone(), Some(7));
  assert!(detacher.is_completed());
}
