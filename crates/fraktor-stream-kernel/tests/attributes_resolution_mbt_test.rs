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

//! 1:1 MBT replay of `crates/fraktor-stream-kernel/specs/attributes_resolution.qnt`
//! driving `Attributes`, `AttributeLookup`, `StreamMaterializer`, and `Flow::from_materializer`
//! (#1888).

use std::any::Any;

use fraktor_stream_kernel::kernel::{
  attributes::{Attribute, Attributes, DispatcherAttribute, InputBufferAttribute},
  dsl::Flow,
  materializer::StreamMaterializer,
};
use fraktor_stream_kernel_domain::attributes::{AttributeEntry, AttributeKind, AttributeLookup};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct MissingMandatoryAttr;

impl Attribute for MissingMandatoryAttr {
  fn as_any(&self) -> &dyn Any {
    self
  }

  fn is_mandatory(&self) -> bool {
    true
  }
}

#[test]
fn attributes_resolution_runs_replay() {
  // Witness 1 (SCN-SAR-001, SCN-SAR-002, SCN-SAR-003): nestedScopePushPopAndFromMaterializerTest
  let defaults = Attributes::defaults();
  assert_eq!(defaults.get::<DispatcherAttribute>().unwrap().dispatcher(), DispatcherAttribute::DEFAULT_DISPATCHER);
  assert_eq!(
    defaults.get_first::<DispatcherAttribute>().unwrap().dispatcher(),
    DispatcherAttribute::DEFAULT_DISPATCHER
  );
  assert!(!Attributes::none().is_async());

  // pushGraphAttributes
  let graph_attrs =
    Attributes::dispatcher("graph-disp").and(&Attributes::input_buffer(8, 32).unwrap()).and(&Attributes::name("outer"));
  assert!(graph_attrs.is_async());
  let scope1 = defaults.and(&graph_attrs);
  assert_eq!(scope1.get::<DispatcherAttribute>().unwrap().dispatcher(), "graph-disp");
  assert_eq!(scope1.get_first::<DispatcherAttribute>().unwrap().dispatcher(), DispatcherAttribute::DEFAULT_DISPATCHER);
  assert_eq!(scope1.mandatory_attribute::<InputBufferAttribute>().unwrap().max(), 32);
  assert_eq!(scope1.name_lifted().as_deref(), Some("outer"));

  // pushStageAttributes
  let stage_attrs = Attributes::dispatcher("stage-disp")
    .and(&Attributes::input_buffer(16, 64).unwrap())
    .and(&Attributes::name("inner"));
  let scope2 = scope1.and(&stage_attrs);
  assert_eq!(scope2.get::<DispatcherAttribute>().unwrap().dispatcher(), "stage-disp");
  assert_eq!(scope2.get_first::<DispatcherAttribute>().unwrap().dispatcher(), DispatcherAttribute::DEFAULT_DISPATCHER);
  assert_eq!(scope2.mandatory_attribute::<InputBufferAttribute>().unwrap().max(), 64);
  assert_eq!(scope2.name_lifted().as_deref(), Some("outer-inner"));

  // fromMaterializerMerge: inner explicit overrides outer inherited
  let mat = StreamMaterializer::from_attributes(Attributes::none());
  let flow = Flow::<i32, i32, String>::from_materializer(|_m, inherited| {
    let seen_outer = inherited.get::<DispatcherAttribute>().unwrap().dispatcher().to_string();
    Ok(Flow::from_function(|x| x + 1, seen_outer).with_attributes(Attributes::dispatcher("inner-from-mat")))
  });
  let (_f, seen_outer) = flow.materialize_with_attrs(&mat, &scope2).expect("materialize");
  assert_eq!(seen_outer, "stage-disp");
  let scope3 = scope2.and(&Attributes::dispatcher("inner-from-mat"));
  assert_eq!(scope3.get::<DispatcherAttribute>().unwrap().dispatcher(), "inner-from-mat");
  assert_eq!(scope3.get_first::<DispatcherAttribute>().unwrap().dispatcher(), DispatcherAttribute::DEFAULT_DISPATCHER);

  // Witness 2 (SCN-SAR-002): asyncBoundaryOnlyAndMandatoryQueryTest
  let async_only = Attributes::async_boundary();
  assert!(async_only.is_async());
  let scope_async = defaults.and(&async_only);
  assert_eq!(scope_async.get::<DispatcherAttribute>().unwrap().dispatcher(), DispatcherAttribute::DEFAULT_DISPATCHER);
  assert_eq!(scope_async.mandatory_attribute::<InputBufferAttribute>().unwrap().max(), 16);
  assert!(scope_async.mandatory_attribute::<MissingMandatoryAttr>().is_err());
}

#[test]
fn attributes_resolution_rejects_broken_modes() {
  let defaults = Attributes::defaults();

  // Negative control 1 (bugAndPrependsWrongOrderTest)
  let merged = defaults.and(&Attributes::dispatcher("graph-disp"));
  assert_eq!(merged.get::<DispatcherAttribute>().unwrap().dispatcher(), "graph-disp");
  assert_ne!(merged.get::<DispatcherAttribute>().unwrap().dispatcher(), DispatcherAttribute::DEFAULT_DISPATCHER);

  // Negative control 2 (bugPopFailsToRestoreParentScopeTest)
  let scope1 = defaults.and(&Attributes::dispatcher("graph-disp"));
  let scope2 = scope1.and(&Attributes::dispatcher("stage-disp"));
  assert_eq!(scope2.get::<DispatcherAttribute>().unwrap().dispatcher(), "stage-disp");
  assert_eq!(scope1.get::<DispatcherAttribute>().unwrap().dispatcher(), "graph-disp");

  // Negative control 3 (bugGetFirstReturnsHeadTest)
  assert_eq!(merged.get_first::<DispatcherAttribute>().unwrap().dispatcher(), DispatcherAttribute::DEFAULT_DISPATCHER);
  let entries = [AttributeEntry::new(AttributeKind::Dispatcher, 2), AttributeEntry::new(AttributeKind::Dispatcher, 1)];
  assert_eq!(AttributeLookup::resolve_most_specific(&entries, AttributeKind::Dispatcher), Some(2));
  assert_eq!(AttributeLookup::resolve_least_specific(&entries, AttributeKind::Dispatcher), Some(1));

  // Negative control 4 (bugMandatoryMissingFromDefaultsTest)
  assert!(defaults.mandatory_attribute::<InputBufferAttribute>().is_ok());
  assert!(Attributes::none().mandatory_attribute::<InputBufferAttribute>().is_err());

  // Negative control 5 (bugNameLiftedInnermostFirstTest)
  let named = Attributes::name("outer").and(&Attributes::name("inner"));
  assert_eq!(named.name_lifted().as_deref(), Some("outer-inner"));
  assert_ne!(named.name_lifted().as_deref(), Some("inner-outer"));

  // Negative control 6 (bugIsAsyncIgnoresDispatcherTest)
  assert!(Attributes::dispatcher("custom-disp").is_async());
  assert!(!Attributes::name("sync-only").is_async());

  // Negative control 7 (bugOuterOverridesFromMaterializerInnerTest)
  let outer = Attributes::dispatcher("outer-disp");
  let inner = Attributes::dispatcher("inner-disp");
  let from_mat_merged = outer.and(&inner);
  assert_eq!(from_mat_merged.get::<DispatcherAttribute>().unwrap().dispatcher(), "inner-disp");
}
