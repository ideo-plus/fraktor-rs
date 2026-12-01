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

//! The port that carries messages across a shard boundary.

use core::time::Duration;

use crate::kernel::dispatch::WakeSignal;
use crate::kernel::message::Envelope;
use crate::kernel::supervision::FailureCatcher;
use crate::kernel::sync::Arc;

/// The transport that carries the messages that have no mailbox to go to.
///
/// A message to an actor goes onto the actor's mailbox. A boundary carries
/// the rest: messages to a function reference, a guardian, a path that
/// resolved to no actor, and a selection that the system resolves when it
/// delivers it. Pekko has no direct equivalent: it always uses a mailbox and
/// a dispatcher. The port keeps the kernel free of threading and IO, and the
/// standard-library implementation lives in the adaptor.
pub trait ShardBoundary: Send + Sync {
  /// Reports elapsed monotonic time when the boundary supplies platform time.
  ///
  /// A system using a custom boundary without a clock can install one before
  /// starting actors whose supervisor counts restarts in a finite window.
  ///
  /// When this returns `Some`, the value is a platform monotonic clock: it
  /// increases monotonically and advances with real time, never going back
  /// and never standing still while real time passes. Callers bound
  /// real-time waits by this clock, so a clock that only moves when a test
  /// moves it does not belong here: a boundary that cannot report platform
  /// time returns `None`, and a hand-driven clock is installed on the
  /// system instead.
  fn monotonic_time(&self) -> Option<Duration> {
    None
  }

  /// Returns the failure catcher a system on this boundary starts with,
  /// when the boundary supplies one.
  ///
  /// A boundary on the standard library returns the platform catcher (the
  /// adaptor's `UnwindCatcher`), so a system built on it catches an actor's
  /// panic as Pekko does. A boundary that returns `None` here yields a
  /// system that does not catch: its actors' panics unwind to the caller
  /// unless a catcher is installed on the system itself.
  fn failure_catcher(&self) -> Option<Arc<dyn FailureCatcher>> {
    None
  }

  /// Ends the process after a fatal failure has escaped the supervisor.
  ///
  /// Mirrors the `System.exit(-1)` branch of Pekko's uncaught exception
  /// handler (`ActorSystem.scala:891-893`), taken when
  /// `pekko.jvm-exit-on-fatal-error` is `on`. The system calls this only
  /// after it has already marked itself fatal, so a boundary that does not
  /// exit still leaves the system terminating on the next call.
  ///
  /// The default does nothing: a `no_std` boundary cannot end a process, and a
  /// custom boundary may keep the port's `terminate()` behavior. The standard
  /// library boundary exits the process from here.
  fn exit_on_fatal_error(&self) {}

  /// Posts one envelope for another shard to pick up.
  fn post(&self, envelope: Envelope);

  /// Takes one envelope if one is already waiting.
  fn poll(&self) -> Option<Envelope>;

  /// Waits at most `max` for one envelope.
  fn poll_within(&self, max: Duration) -> Option<Envelope>;

  /// Returns whether an envelope is already waiting on this boundary.
  fn has_pending(&self) -> bool;

  /// Returns the signal that wakes a caller waiting for work for the system
  /// of this boundary, when the boundary has one. The boundary raises it when
  /// an envelope is posted; the system raises it when a mailbox has work or
  /// a function reference has handled a message. Without one, a wait polls the boundary.
  fn wake_signal(&self) -> Option<Arc<dyn WakeSignal>> {
    None
  }

  /// Stops the boundary from taking new envelopes.
  ///
  /// After this call, `post` discards the envelope instead of handing it on,
  /// so a terminated shard cannot accumulate messages that would keep its
  /// handles, and through them the boundary, alive. Envelopes already waiting
  /// can still be taken by `poll`, so the shard can drain them before it goes
  /// away.
  fn close(&self);
}
