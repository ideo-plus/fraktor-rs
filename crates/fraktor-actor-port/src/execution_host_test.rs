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

//! Tests for the link name of the execution host.

#[test]
fn the_link_name_carries_the_crate_version() {
  let version = env!("CARGO_PKG_VERSION").replace('.', "_");
  let source = include_str!("execution_host.rs");
  let name = alloc::format!("\"__fraktor_actor_port_execution_host_v{version}\"");
  assert_eq!(source.matches(name.as_str()).count(), 2, "the declaration and the definition both name {name}");
}
