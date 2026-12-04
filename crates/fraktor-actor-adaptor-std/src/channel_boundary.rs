//! A shard boundary backed by a standard-library channel.

use core::time::Duration;
use std::io::{self, Write};
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::sync::mpsc::{self, Receiver, Sender};
use std::sync::Arc;
use std::sync::Mutex;

use fraktor_actor_port::{Clock, Transport, WakeSignal};

use crate::{CondvarSignal, SystemClock};

#[cfg(test)]
#[path = "channel_boundary_test.rs"]
mod tests;

/// Carries the values that have no mailbox to go to over a standard-library
/// channel, without looking inside them.
///
/// The boundary also owns the signal that wakes a thread waiting for work for
/// its system: a post raises it, and so do the system's mailboxes and
/// function references. The receiving end needs `&self` to poll it,
/// so it sits behind a `Mutex`; a poisoned lock still yields its data, because
/// a panic while sending must not lose the values already queued.
///
/// A counter of the values that were posted but not yet taken answers
/// `has_pending`. It is raised inside the lock that guards `open`, so a post
/// that observes an open boundary and the close that follows cannot interleave
/// and leave a stale count.
///
/// The value type stays generic, so this crate knows nothing of the kernel's
/// envelopes; the crate that assembles the actor system carries them through it
/// (#946, design §2.5).
pub struct ChannelBoundary<E> {
  sender: Sender<E>,
  receiver: Mutex<Receiver<E>>,
  open: Mutex<bool>,
  pending: AtomicUsize,
  clock: SystemClock,
  signal: Arc<CondvarSignal>,
}

impl<E> ChannelBoundary<E> {
  /// Creates a boundary whose two ends are held by this one object.
  pub fn new() -> Self {
    let (sender, receiver) = mpsc::channel();
    Self {
      sender,
      receiver: Mutex::new(receiver),
      open: Mutex::new(true),
      pending: AtomicUsize::new(0),
      clock: SystemClock::new(),
      signal: Arc::new(CondvarSignal::new()),
    }
  }

  /// Returns the signal a post raises, which wakes a thread waiting for work.
  pub fn wake_signal(&self) -> Arc<dyn WakeSignal> {
    let signal: Arc<dyn WakeSignal> = self.signal.clone();
    signal
  }

  /// Returns the platform's monotonic time.
  pub fn monotonic_time(&self) -> Duration {
    self.clock.monotonic()
  }

  /// Exits the process after a fatal failure of the actor system, as the
  /// platform does with a fatal error.
  pub fn exit_on_fatal_error(&self) -> ! {
    let mut stderr = io::stderr().lock();
    drop(writeln!(stderr, "fraktor: exiting the process after a fatal actor system failure"));
    drop(stderr.flush());
    std::process::exit(-1)
  }

  fn lock_receiver(&self) -> std::sync::MutexGuard<'_, Receiver<E>> {
    self.receiver.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
  }

  fn lock_open(&self) -> std::sync::MutexGuard<'_, bool> {
    self.open.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
  }

  fn take(&self, item: Option<E>) -> Option<E> {
    if item.is_some() {
      self.pending.fetch_sub(1, Ordering::AcqRel);
    }
    item
  }
}

impl<E> Default for ChannelBoundary<E> {
  fn default() -> Self {
    Self::new()
  }
}

impl<E: Send> Transport<E> for ChannelBoundary<E> {
  fn post(&self, item: E) {
    let open = self.lock_open();
    if !*open {
      return;
    }
    self.pending.fetch_add(1, Ordering::AcqRel);
    self.sender.send(item).ok();
    drop(open);
    self.signal.notify();
  }

  fn poll(&self) -> Option<E> {
    let item = self.lock_receiver().try_recv().ok();
    self.take(item)
  }

  fn poll_within(&self, max: Duration) -> Option<E> {
    let item = self.lock_receiver().recv_timeout(max).ok();
    self.take(item)
  }

  fn has_pending(&self) -> bool {
    self.pending.load(Ordering::Acquire) > 0
  }

  fn close(&self) {
    *self.lock_open() = false;
  }
}
