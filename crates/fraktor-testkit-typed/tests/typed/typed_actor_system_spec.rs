// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Port of Pekko v2.0.0
//! `actor-typed-tests/.../actor/typed/ActorSystemSpec.scala`.
//!
//! One of the three cases is ported here (L56-62: `Drop` terminates the typed
//! `ActorSystem` automatically, mirroring Scala's `Using`). The other two stay
//! unported: L32-48 (`settings.toString` username scrubbing) and L50-54
//! (`ActorSystem::close`).

use std::sync::Arc;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_typed::{behavior::Behaviors, system::ActorSystem};

// ActorSystemSpec.scala L56-62:
// "Scala's Using automatically terminates ActorSystem"
#[test]
fn drop_automatically_terminates_actor_system() {
  let when_terminated = {
    let system = ActorSystem::new(
      Behaviors::empty::<()>(),
      "using-terminates-system",
      Arc::new(ChannelBoundary::new()),
    );
    system.when_terminated()
  };

  assert!(when_terminated.is_completed(), "dropping ActorSystem must terminate it");
}
