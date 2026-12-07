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

use alloc::vec::Vec;

use super::LogMarker;

#[test]
fn a_marker_has_a_name_and_properties() {
  let marker = LogMarker::new("testMarker").with_property("p1", 1).with_property("p2", "B");
  assert_eq!(marker.name(), "testMarker");
  assert_eq!(marker.property("p1"), Some("1"));
  assert_eq!(marker.property("p2"), Some("B"));
  assert_eq!(marker.property("p3"), None);
  assert_eq!(marker.properties().collect::<Vec<_>>(), [("p1", "1"), ("p2", "B")]);
}

#[test]
fn the_security_marker_is_named_security_without_properties() {
  assert_eq!(LogMarker::SECURITY.name(), "SECURITY");
  assert_eq!(LogMarker::SECURITY.properties().count(), 0);
  assert_eq!(LogMarker::SECURITY, LogMarker::new("SECURITY"));
}
