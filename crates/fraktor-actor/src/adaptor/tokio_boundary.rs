// SPDX-License-Identifier: Apache-2.0

use core::time::Duration;
use std::io::{self, Write};
use std::sync::Arc;

use fraktor_actor_adaptor_std::{SystemClock, UnwindCatcher};
use fraktor_actor_adaptor_tokio::{TokioChannel, TokioSignal};
use fraktor_actor_kernel::kernel::executor::ShardBoundary;
use fraktor_actor_kernel::kernel::message::Envelope;
use fraktor_actor_port::supervision::FailureCatcher;
use fraktor_actor_port::{Clock, Transport, WakeSignal};

pub(super) struct TokioBoundary {
  transport: TokioChannel<Envelope>,
  wait_clock: SystemClock,
}

impl TokioBoundary {
  pub(super) fn new() -> Self {
    Self { transport: TokioChannel::new(), wait_clock: SystemClock::new() }
  }

  pub(super) fn signal(&self) -> Arc<TokioSignal> {
    self.transport.signal()
  }
}

impl ShardBoundary for TokioBoundary {
  fn failure_catcher(&self) -> Option<Arc<dyn FailureCatcher>> {
    Some(Arc::new(UnwindCatcher))
  }

  fn exit_on_fatal_error(&self) {
    let mut stderr = io::stderr().lock();
    drop(writeln!(stderr, "fraktor: exiting the process after a fatal actor system failure"));
    drop(stderr.flush());
    std::process::exit(-1)
  }

  fn monotonic_time(&self) -> Option<Duration> {
    Some(self.wait_clock.monotonic())
  }

  fn post(&self, envelope: Envelope) {
    self.transport.post(envelope);
  }

  fn poll(&self) -> Option<Envelope> {
    self.transport.poll()
  }

  fn poll_within(&self, max: Duration) -> Option<Envelope> {
    self.transport.poll_within(max)
  }

  fn has_pending(&self) -> bool {
    self.transport.has_pending()
  }

  fn wake_signal(&self) -> Option<Arc<dyn WakeSignal>> {
    Some(self.transport.wake_signal())
  }

  fn close(&self) {
    self.transport.close();
  }
}
