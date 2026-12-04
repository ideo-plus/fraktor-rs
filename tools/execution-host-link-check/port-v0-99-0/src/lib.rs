// SPDX-License-Identifier: Apache-2.0

//! The execution host of the port at version 0.99.0: the same as
//! `crates/fraktor-actor-port/src/execution_host.rs`, with the version in
//! the symbol's name changed.

#![no_std]

extern crate alloc;

use alloc::boxed::Box;
use core::any::Any;

/// The value a panic carries.
pub type PanicPayload = Box<dyn Any + Send>;

/// What the process can do for the kernel.
pub trait ExecutionHost: Send + Sync {
  /// Runs `body` once, and returns the payload when it unwinds.
  fn catch(&self, body: &mut dyn FnMut()) -> Result<(), PanicPayload>;

  /// Raises `payload` as a panic.
  fn resume(&self, payload: PanicPayload) -> !;

  /// Names the execution context of the caller.
  fn context_id(&self) -> Option<usize>;
}

/// Defines the host the final binary links, under this version's name.
#[doc(hidden)]
#[macro_export]
macro_rules! define_execution_host {
  ($host:expr) => {
    const _: () = {
      #[export_name = "__fraktor_actor_port_execution_host_v0_99_0"]
      fn linked_execution_host() -> &'static dyn $crate::ExecutionHost {
        &$host
      }
    };
  };
}
