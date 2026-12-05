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

//! Unit tests for the function reference that carries the test actor.

use std::sync::Arc;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor_system::ActorSystem;

use super::spawn_function_ref;
use crate::test_kit::TestActor;

#[test]
fn a_stopped_test_actor_is_released_once_its_reference_is_dropped() {
  let mut system = ActorSystem::new("TestKitBaseTest", Arc::new(ChannelBoundary::new()));
  let actor = Arc::new(TestActor::new());
  let released = Arc::downgrade(&actor);
  let reference = spawn_function_ref(&system.downgrade(), "released", actor);

  system.downgrade().stop(&reference);
  system.run_until_idle();
  drop(reference);

  assert!(released.upgrade().is_none(), "the termination callback keeps the stopped test actor alive");
}
