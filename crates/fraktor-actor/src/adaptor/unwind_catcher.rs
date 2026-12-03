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

//! A failure catcher backed by `catch_unwind`.

use alloc::boxed::Box;
use alloc::string::String;
use core::any::Any;
use core::panic::AssertUnwindSafe;

use crate::kernel::supervision::FailureCatcher;
use crate::kernel::supervision::RunOutcome;

/// The message reported when a panic carries no string payload.
const UNKNOWN_FAILURE_MESSAGE: &str = "";

/// Catches the panic a failing actor raises.
///
/// Pekko turns the exception of a failing actor into a supervisor decision.
/// The port models a failure as a panic, because a Rust handler has no return
/// value to carry a cause, and this adapter is what stops the panic from
/// unwinding through the executor. It lives in the adaptor because the kernel
/// cannot use the standard library.
///
/// The failure message is the payload of the panic: `&'static str` and `String`
/// are read as text, which is how a ported test states the cause it expects. A
/// panic with any other payload reports an empty message.
pub struct UnwindCatcher;

impl FailureCatcher for UnwindCatcher {
  fn run(&self, body: &mut dyn FnMut()) -> RunOutcome {
    match std::panic::catch_unwind(AssertUnwindSafe(body)) {
      | Ok(()) => RunOutcome::Completed,
      | Err(payload) => RunOutcome::Failed {
        message: panic_message(payload.as_ref()),
        cause_type: panic_cause_type(payload.as_ref()),
        payload: Some(payload),
      },
    }
  }
}

/// Returns the name of the type of the value a panic payload carries.
///
/// Mirrors the `getClass` of the exception Pekko catches: a `&str` and a
/// `String` payload name their own type, and any other payload names the
/// erased box, because Rust offers no way to recover the name of the type
/// inside a `Box<dyn Any + Send>`.
fn panic_cause_type(payload: &(dyn Any + Send)) -> &'static str {
  if payload.downcast_ref::<&'static str>().is_some() {
    return core::any::type_name::<&str>();
  }
  if payload.downcast_ref::<String>().is_some() {
    return core::any::type_name::<String>();
  }
  core::any::type_name::<Box<dyn Any + Send>>()
}

/// Returns the text a panic payload carries, or an empty string.
fn panic_message(payload: &(dyn Any + Send)) -> String {
  if let Some(text) = payload.downcast_ref::<&'static str>() {
    return String::from(*text);
  }
  if let Some(text) = payload.downcast_ref::<String>() {
    return text.clone();
  }
  String::from(UNKNOWN_FAILURE_MESSAGE)
}

/// What a panic that unwound out of an outermost call into a system carries.
pub(crate) type OutermostPanic = Box<dyn Any + Send>;

/// Runs `body`, the outermost call into a system, and catches the panic
/// that unwinds out of it so the system can settle before it goes on.
pub(crate) fn catch_outermost<R>(body: impl FnOnce() -> R) -> Result<R, OutermostPanic> {
  std::panic::catch_unwind(AssertUnwindSafe(body))
}

/// Resumes unwinding with the panic [`catch_outermost`] caught.
pub(crate) fn resume_outermost(payload: OutermostPanic) -> ! {
  std::panic::resume_unwind(payload)
}
