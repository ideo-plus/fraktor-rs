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

//! The execution host the kernel's unit tests link (#931, design §2.8).
//!
//! The test binary of this crate links this host in place of the adaptor's,
//! and catches, raises and names threads as that one does.

extern crate std;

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
struct StdExecutionHost;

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

fraktor_actor_port::define_execution_host!(StdExecutionHost);
