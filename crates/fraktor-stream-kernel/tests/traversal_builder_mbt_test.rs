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

//! 1:1 MBT replay of `crates/fraktor-stream-kernel/specs/traversal_builder.qnt`
//! driving `TraversalBuilder`, `StreamMaterializer::materialize_traversal`, `KeepPlan`,
//! and `MatStackDelta` (#1888).

use std::sync::{
  atomic::{AtomicU32, Ordering},
  Arc,
};

use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  materializer::StreamMaterializer,
  traversal::{MatValue, NotUsed, TraversalBuilder, TraversalStep},
};
use fraktor_stream_kernel_domain::traversal::{KeepKind, KeepPlan, MatOpKind, MatStackDelta};

#[test]
fn traversal_builder_runs_replay() {
  let mat = StreamMaterializer::defaults();

  // Witness 1 (SCN-STB-001): wireCompleteAndKeepLeftTest
  let mut b1 = TraversalBuilder::new(2);
  assert_eq!(b1.unwired_outs(), 2);
  assert!(!b1.is_complete());
  assert_eq!(b1.linear_default_offset(), -1);
  // acquireTraversalWhenIncomplete
  assert!(b1.build_traversal().is_err());
  assert!(!b1.is_complete());
  // wireOutSlot + rewireCompositeInput
  for (out_slot, in_slot, expected_unwired, rewire_after) in [(0, 1, 1, true), (1, 2, 0, false)] {
    b1.wire_out(out_slot, in_slot).expect("wire");
    assert_eq!(b1.unwired_outs(), expected_unwired);
    if rewire_after {
      b1.rewire_first_to(1).expect("rewire");
      assert_eq!(b1.linear_default_offset(), 1);
      assert!(b1.is_rewired_first_to());
    }
  }
  // emitMaterializeAtomic x2 + applyKeepLeft
  b1.push_atomic(1, 0, 1, |_| Ok(MatValue::new(1u32)));
  b1.push_atomic(2, 1, 0, |_| Ok(MatValue::new(2u32)));
  b1.add_mat_compose(KeepKind::Left);
  // completeBuilder
  b1.complete().expect("complete");
  assert!(b1.is_complete());
  let t1 = b1.build_traversal().expect("traversal");
  let res1 = mat.materialize_traversal(&t1).expect("materialize");
  assert_eq!(res1.downcast::<u32>().expect("u32"), 1u32);

  // Witness 2 (SCN-STB-002): keepRightBothNoneAndTransformTest
  let transform_count = Arc::new(AtomicU32::new(0));
  let tc = transform_count.clone();
  let mut b2 = TraversalBuilder::new(2);
  b2.wire_out(0, 1).unwrap();
  b2.wire_out(1, 2).unwrap();
  b2.push_atomic(1, 0, 1, |_| Ok(MatValue::new(10u32)));
  b2.transform_mat(move |v| {
    tc.fetch_add(1, Ordering::SeqCst);
    let n = v.downcast::<u32>().expect("u32");
    Ok(MatValue::new(n + 1))
  });
  b2.push_atomic(2, 1, 1, |_| Ok(MatValue::new(20u32)));
  b2.add_mat_compose(KeepKind::Right);
  b2.push_atomic(3, 1, 1, |_| Ok(MatValue::new(30u32)));
  b2.add_mat_compose(KeepKind::Both);
  b2.push_atomic(4, 1, 0, |_| Ok(MatValue::new(40u32)));
  b2.add_mat_compose(KeepKind::None);
  b2.complete().unwrap();
  let t2 = b2.build_traversal().unwrap();
  let res2 = mat.materialize_traversal(&t2).expect("materialize");
  assert_eq!(res2.downcast::<NotUsed>().expect("NotUsed"), NotUsed);
  assert_eq!(transform_count.load(Ordering::SeqCst), 1);

  // Witness 3 (SCN-STB-003): asyncIslandNestingBalancedTest
  let mut b3 = TraversalBuilder::new(2);
  b3.wire_out(0, 1).unwrap();
  b3.wire_out(1, 2).unwrap();
  b3.push_atomic(1, 0, 0, |_| Ok(MatValue::new(77u32)));
  b3.set_attributes(Attributes::async_boundary());
  b3.complete().unwrap();
  let t3 = b3.build_traversal().unwrap();
  assert!(matches!(t3.steps()[0], TraversalStep::PushAttributes(_)));
  assert!(matches!(t3.steps()[1], TraversalStep::EnterIsland(_)));
  assert!(matches!(t3.steps()[t3.steps().len() - 2], TraversalStep::ExitIsland));
  assert!(matches!(t3.steps()[t3.steps().len() - 1], TraversalStep::PopAttributes));
  let res3 = mat.materialize_traversal(&t3).expect("materialize");
  assert_eq!(res3.downcast::<u32>().expect("u32"), 77u32);
}

#[test]
fn traversal_builder_rejects_broken_modes() {
  let mat = StreamMaterializer::defaults();

  // Negative control 1 (bugAcquireIncompleteTraversalTest)
  let mut incomplete = TraversalBuilder::new(2);
  assert!(incomplete.complete().is_err());
  assert!(!incomplete.is_complete());
  assert!(incomplete.build_traversal().is_err());

  // Negative control 2 (bugLinearOffsetWithoutCompositeRewireTest)
  let linear = TraversalBuilder::linear();
  assert_eq!(linear.linear_default_offset(), -1);
  assert!(!linear.is_rewired_first_to());

  // Negative control 3 (bugKeepLeftRightSwappedTest)
  let mut b_left = TraversalBuilder::linear();
  b_left.push_atomic(1, 0, 1, |_| Ok(MatValue::new(1u32)));
  b_left.push_atomic(2, 1, 0, |_| Ok(MatValue::new(2u32)));
  b_left.add_mat_compose(KeepKind::Left);
  b_left.complete().unwrap();
  let left_val = mat.materialize_traversal(&b_left.build_traversal().unwrap()).unwrap().downcast::<u32>().unwrap();
  assert_eq!(left_val, 1u32);
  assert_ne!(left_val, 2u32);

  // Negative control 4 (bugFinishWithWrongStackDepthTest)
  let mut b_wrong_depth = TraversalBuilder::linear();
  b_wrong_depth.push_atomic(1, 0, 1, |_| Ok(MatValue::new(1u32)));
  b_wrong_depth.push_atomic(2, 1, 0, |_| Ok(MatValue::new(2u32)));
  b_wrong_depth.complete().unwrap();
  assert!(mat.materialize_traversal(&b_wrong_depth.build_traversal().unwrap()).is_err());
  assert_eq!(MatStackDelta::apply_delta(0, MatOpKind::Pop), None);
  assert_eq!(KeepPlan::linear_stack_effect(2, KeepKind::Left), Some(1));

  // Negative control 5 & 6 (bugDropTransformBeforeEvalTest, bugDoubleExecuteTransformTest)
  let hits = Arc::new(AtomicU32::new(0));
  let h = hits.clone();
  let mut b_tr = TraversalBuilder::linear();
  b_tr.push_atomic(1, 0, 1, |_| Ok(MatValue::new(5u32)));
  b_tr.transform_mat(move |v| {
    h.fetch_add(1, Ordering::SeqCst);
    Ok(v)
  });
  b_tr.push_atomic(2, 1, 0, |_| Ok(MatValue::new(6u32)));
  b_tr.add_mat_compose(KeepKind::Right);
  b_tr.complete().unwrap();
  let right_val = mat.materialize_traversal(&b_tr.build_traversal().unwrap()).unwrap().downcast::<u32>().unwrap();
  assert_eq!(right_val, 6u32);
  assert_eq!(hits.load(Ordering::SeqCst), 1, "transform must execute exactly once even when discarded");

  // Negative control 7 (bugEnterIslandBeforePushAttributesTest)
  let mut b_async = TraversalBuilder::linear();
  b_async.push_atomic(1, 0, 0, |_| Ok(MatValue::not_used()));
  b_async.set_attributes(Attributes::async_boundary());
  b_async.complete().unwrap();
  let t = b_async.build_traversal().unwrap();
  assert!(matches!(t.steps()[0], TraversalStep::PushAttributes(_)));
  assert!(matches!(t.steps()[1], TraversalStep::EnterIsland(_)));
}
