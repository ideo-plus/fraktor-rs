//! The kernel tests' shard boundary on a standard-library channel.
//!
//! The kernel does not depend on the adaptor, not even in its tests (#931), so
//! the tests carry their own copy of the standard boundary.

extern crate std;

use core::time::Duration;
use std::{
  io::{self, Write},
  sync::{
    atomic::{AtomicUsize, Ordering},
    mpsc::{self, Receiver, Sender},
    Arc, Mutex,
  },
  time::Instant,
};

use super::{CondvarSignal, UnwindCatcher};
use crate::kernel::{executor::ShardBoundary, message::Envelope};
use fraktor_actor_port::supervision::FailureCatcher;
use fraktor_actor_port::WakeSignal;

/// Carries the messages that have no mailbox to go to over a
/// standard-library channel, as the standard boundary does.
///
/// The boundary owns the signal that wakes a thread waiting for work for its
/// system: a post raises it, and so do the system's mailboxes and function
/// references. A poisoned lock still yields its data, because a panic while
/// sending must not lose the messages already queued.
///
/// A counter of the envelopes that were posted but not yet taken answers
/// `has_pending`. It is raised inside the lock that guards `open`, so a post
/// that observes an open boundary and the close that follows cannot interleave
/// and leave a stale count.
pub(crate) struct ChannelBoundary {
  sender: Sender<Envelope>,
  receiver: Mutex<Receiver<Envelope>>,
  open: Mutex<bool>,
  pending: AtomicUsize,
  epoch: Instant,
  signal: Arc<CondvarSignal>,
}

impl ChannelBoundary {
  /// Creates a boundary whose two ends are held by this one object.
  pub(crate) fn new() -> Self {
    let (sender, receiver) = mpsc::channel();
    Self {
      sender,
      receiver: Mutex::new(receiver),
      open: Mutex::new(true),
      pending: AtomicUsize::new(0),
      epoch: Instant::now(),
      signal: Arc::new(CondvarSignal::new()),
    }
  }

  fn lock_receiver(&self) -> std::sync::MutexGuard<'_, Receiver<Envelope>> {
    self.receiver.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
  }

  fn lock_open(&self) -> std::sync::MutexGuard<'_, bool> {
    self.open.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
  }

  fn take(&self, envelope: Option<Envelope>) -> Option<Envelope> {
    if envelope.is_some() {
      self.pending.fetch_sub(1, Ordering::AcqRel);
    }
    envelope
  }
}

impl ShardBoundary for ChannelBoundary {
  fn failure_catcher(&self) -> Option<Arc<dyn FailureCatcher>> {
    Some(Arc::new(UnwindCatcher))
  }

  fn exit_on_fatal_error(&self) {
    let mut stderr = io::stderr().lock();
    drop(writeln!(stderr, "fraktor: exiting the process after a fatal actor system failure"));
    drop(stderr.flush());
    std::process::exit(-1);
  }

  fn monotonic_time(&self) -> Option<Duration> {
    Some(self.epoch.elapsed())
  }

  fn post(&self, envelope: Envelope) {
    let open = self.lock_open();
    if !*open {
      return;
    }
    self.pending.fetch_add(1, Ordering::AcqRel);
    self.sender.send(envelope).ok();
    drop(open);
    self.signal.notify();
  }

  fn poll(&self) -> Option<Envelope> {
    let envelope = self.lock_receiver().try_recv().ok();
    self.take(envelope)
  }

  fn poll_within(&self, max: Duration) -> Option<Envelope> {
    let envelope = self.lock_receiver().recv_timeout(max).ok();
    self.take(envelope)
  }

  fn has_pending(&self) -> bool {
    self.pending.load(Ordering::Acquire) > 0
  }

  fn wake_signal(&self) -> Option<Arc<dyn WakeSignal>> {
    let signal: Arc<dyn WakeSignal> = self.signal.clone();
    Some(signal)
  }

  fn close(&self) {
    *self.lock_open() = false;
  }
}
