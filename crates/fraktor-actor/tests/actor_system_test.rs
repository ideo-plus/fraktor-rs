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

// Ported from Pekko v2.0.0 (SHA 9fbd2283b1cf701c90a1223bf621942c191db61f):
//   actor-tests/src/test/java/org/apache/pekko/actor/ActorSystemTest.java

use core::time::Duration;
use std::sync::Arc;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor_system::ActorSystem;

fn new_system(name: &str) -> ActorSystem {
  ActorSystem::new(name, Arc::new(ChannelBoundary::new()))
}

// "testGetWhenTerminated" (lines 39-44)
#[test]
fn test_get_when_terminated() {
  let mut system = new_system("ActorSystemTest");
  system.terminate();
  let terminated =
    system.when_terminated().await_result(Duration::from_secs(2)).expect("whenTerminated completes after terminate");
  assert!(terminated.existence_confirmed());
}

// "testGetWhenTerminatedWithoutTermination" (lines 46-49)
#[test]
fn test_get_when_terminated_without_termination() {
  let mut system = new_system("ActorSystemTest");
  assert!(!system.when_terminated().is_completed());
  system.terminate();
}

// "testTryWithResources" (lines 51-59)
#[test]
fn test_try_with_resources() {
  let when_terminated = {
    let system = new_system("default");
    system.when_terminated()
  };
  assert!(when_terminated.is_completed());
}
