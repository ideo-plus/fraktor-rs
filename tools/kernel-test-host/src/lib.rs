//! The execution host the kernel's unit tests link (#1021, #931 S10).
//!
//! The kernel's crate defines no host; the final binary links exactly one
//! (design §2.8). A kernel unit test binary is not a product, so it takes its
//! host from this crate, a dev-dependency of the kernel's crate. The product's
//! code then needs no test-only host and no `cfg(test)` switch, as the owner
//! ruled (#990, #1012).
//!
//! It depends on the port alone, so the kernel's dev graph holds no adaptor.
//! It behaves as the standard library's host of `fraktor-actor-adaptor-std`:
//! it catches with `catch_unwind`, raises with `resume_unwind`, and names each
//! thread.

use std::panic::AssertUnwindSafe;
use std::sync::atomic::{AtomicUsize, Ordering};

use fraktor_actor_port::{ExecutionHost, PanicPayload};

/// The next thread's name. It starts at 1 and only grows, so it never
/// reaches `usize::MAX`, which names no context.
static NEXT_THREAD: AtomicUsize = AtomicUsize::new(1);

std::thread_local! {
  static THREAD: usize = NEXT_THREAD.fetch_add(1, Ordering::Relaxed);
}

/// The host of the kernel's unit tests: it catches and raises panics with the
/// standard library and names each thread.
pub struct KernelTestHost;

impl ExecutionHost for KernelTestHost {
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

fraktor_actor_port::define_execution_host!(KernelTestHost);
