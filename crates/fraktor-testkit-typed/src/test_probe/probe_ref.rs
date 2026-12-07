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

//! The reference a test probe hands out.

use fraktor_actor_kernel::kernel::{actor_path::ActorPath, actor_ref::ActorRef as ClassicActorRef};
use fraktor_actor_typed::actor_ref::{ActorRef, ActorRefImpl};

use crate::test_probe::probe_command::ProbeCommand;

/// The `ActorRef[M]` of a test probe: it sends each message to the probe's
/// actor as a [`ProbeCommand::Message`].
pub(crate) struct ProbeRef<M: 'static> {
  actor: ActorRef<ProbeCommand<M>>,
  classic: ClassicActorRef,
}

impl<M: Send + 'static> ProbeRef<M> {
  /// Wraps `actor`, the probe's actor in the kernel system.
  ///
  /// # Panics
  ///
  /// Panics when no kernel actor is behind `actor`.
  #[cfg_attr(
    not(test),
    expect(
      clippy::expect_used,
      reason = "起動の順や借りている間の生存で必ずある値を確かめる一時の例外。作り直しは https://github.com/ideo-plus/fraktor-rs/issues/1996"
    )
  )]
  pub(crate) fn new(actor: ActorRef<ProbeCommand<M>>) -> Self {
    let classic = actor.classic_ref().expect("the actor of a test probe runs in a kernel system");
    Self { actor, classic }
  }
}

impl<M: Send + 'static> ActorRefImpl<M> for ProbeRef<M> {
  fn tell(&self, message: M) {
    self.actor.tell(ProbeCommand::Message(message));
  }

  fn path(&self) -> &ActorPath {
    self.actor.path()
  }

  fn uid(&self) -> i32 {
    self.classic.uid()
  }

  fn classic_ref(&self) -> Option<ClassicActorRef> {
    Some(self.classic.clone())
  }
}
