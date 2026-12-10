// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2015-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Port of `stream-tests/.../ActorMaterializerSpec.scala` (#1888).

extern crate fraktor_actor;

use fraktor_stream_kernel::kernel::{
  materializer::StreamMaterializer,
  traversal::{MatValue, Traversal, TraversalBuilder},
};

#[test]
fn report_correctly_if_it_has_been_shut_down_from_the_side() {
  let mat = StreamMaterializer::defaults();
  assert!(!mat.is_shutdown());
  mat.shutdown();
  assert!(mat.is_shutdown());
}

#[test]
fn reject_materialization_after_shutdown() {
  let mat = StreamMaterializer::defaults();
  mat.shutdown();
  let err = mat.materialize_traversal(&Traversal::empty()).unwrap_err();
  assert!(err.to_string().contains("shut down"));
}

#[test]
fn reject_materialization_when_shut_down_during_materialization() {
  let mat = std::sync::Arc::new(StreamMaterializer::defaults());
  let mat_clone = mat.clone();
  let mut b = TraversalBuilder::linear();
  b.push_atomic(1, 0, 0, move |_| {
    mat_clone.shutdown();
    Ok(MatValue::not_used())
  });
  b.complete().unwrap();
  let err = mat.materialize_traversal(&b.build_traversal().unwrap()).unwrap_err();
  assert!(err.to_string().contains("shut down"));
}
