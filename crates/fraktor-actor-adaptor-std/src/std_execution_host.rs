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

//! The execution host of a build on the standard library.

use core::panic::AssertUnwindSafe;
use core::sync::atomic::{AtomicUsize, Ordering};

use fraktor_actor_port::{ExecutionHost, PanicPayload};

/// The next thread's name. It starts at 1 and only grows, so it never
/// reaches `usize::MAX`, which names no context.
static NEXT_THREAD: AtomicUsize = AtomicUsize::new(1);

std::thread_local! {
  static THREAD: usize = NEXT_THREAD.fetch_add(1, Ordering::Relaxed);
}

/// The host of a build on the standard library: it catches with
/// `catch_unwind`, raises with `resume_unwind`, and names each thread, so a
/// thread that holds a system's permit further out on its stack reuses it,
/// whatever the boundary names (#688).
///
/// This crate does not define the link symbol of the execution host: the
/// crate that assembles the actor system defines it, once, with this type
/// (`fraktor_actor`, design §2.8 and #999).
pub struct StdExecutionHost;

impl ExecutionHost for StdExecutionHost {
  fn catch(&self, body: &mut dyn FnMut()) -> Result<(), PanicPayload> {
    std::panic::catch_unwind(AssertUnwindSafe(body))
  }

  fn resume(&self, payload: PanicPayload) -> ! {
    std::panic::resume_unwind(payload)
  }

  fn context_id(&self) -> Option<usize> {
    Some(THREAD.with(|thread| *thread))
  }
}
