// SPDX-License-Identifier: Apache-2.0

//! The hosts the binary links, by its features, and the name of the one the
//! kernel runs on, printed as `ask.host=<name>` for check.py.

#[cfg(feature = "host-only")]
extern crate deadline_host_only as _;
#[cfg(feature = "with-deadlines")]
extern crate deadline_host_with_deadlines as _;
#[cfg(feature = "old-host")]
extern crate deadline_old_host as _;

/// Host A defined in the binary itself, whose object the linker always
/// takes: `define_execution_host!(HostOnlyInBinary)`, without a deadline
/// timer (control (ii)). It names its contexts as host A does.
#[cfg(feature = "host-only-in-binary")]
mod host_only_in_binary {
  #[cfg(not(feature = "variant-record"))]
  use fraktor_actor_port as port;
  #[cfg(feature = "variant-record")]
  use port_record as port;

  use port::{ExecutionHost, PanicPayload};

  struct HostOnlyInBinary;

  impl ExecutionHost for HostOnlyInBinary {
    fn catch(&self, body: &mut dyn FnMut()) -> Result<(), PanicPayload> {
      std::panic::catch_unwind(std::panic::AssertUnwindSafe(body))
    }

    fn resume(&self, payload: PanicPayload) -> ! {
      std::panic::resume_unwind(payload)
    }

    fn context_id(&self) -> Option<usize> {
      Some(1002)
    }
  }

  port::define_execution_host!(HostOnlyInBinary);
}

/// Prints the host whose symbol the binary resolved, then starts a system,
/// which under blocking-api reads the deadline timer (and, under option (a),
/// compares its marker with the host's).
pub fn print_host_and_start() {
  // Makes the linker take host A's object first (control (ii)).
  #[cfg(feature = "host-only-first")]
  std::hint::black_box(deadline_host_only::pull_first());
  // The same for the old host.
  #[cfg(feature = "old-host-first")]
  std::hint::black_box(deadline_old_host::pull_first());
  let host = match deadline_kernel::execution_context() {
    | Some(1001) => "with_deadlines",
    | Some(1002) => "host_only",
    | Some(1003) => "old",
    | _ => "unknown",
  };
  println!("ask.host={host}");
  deadline_kernel::start();
}
