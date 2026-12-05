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

//! The reference of a test inbox.

use std::{
  collections::VecDeque,
  sync::{Arc, Mutex, PoisonError},
};

use fraktor_actor_kernel::kernel::actor_path::ActorPath;
use fraktor_actor_typed::actor_ref::ActorRefImpl;

/// Queues each message it is told for the inbox that owns it.
///
/// Mirrors the `FunctionRef` that Pekko's `TestInboxImpl` hands out.
pub(crate) struct InboxRef<T> {
  path: ActorPath,
  uid: i32,
  queue: Arc<Mutex<VecDeque<T>>>,
}

impl<T> InboxRef<T> {
  pub(crate) fn new(path: ActorPath, uid: i32, queue: Arc<Mutex<VecDeque<T>>>) -> Self {
    Self { path, uid, queue }
  }
}

impl<T: Send> ActorRefImpl<T> for InboxRef<T> {
  fn tell(&self, message: T) {
    self.queue.lock().unwrap_or_else(PoisonError::into_inner).push_back(message);
  }

  fn path(&self) -> &ActorPath {
    &self.path
  }

  fn uid(&self) -> i32 {
    self.uid
  }
}
