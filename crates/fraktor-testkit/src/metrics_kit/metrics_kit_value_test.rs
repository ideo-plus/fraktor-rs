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

use core::time::Duration;
use std::cell::RefCell;
use std::io::{self, Write};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{self, Receiver, Sender};
use std::sync::{Arc, TryLockError};
use std::thread::{self, JoinHandle};
use std::time::Instant;

use super::{MetricKey, MetricsKit, MetricsKitSettings, ReporterThreadState};

const HANG_TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Debug, PartialEq, Eq)]
pub(super) enum ShutdownEvent {
  StartedJoin,
  ReachedJoinWait,
  BeforeShutdownReturn { reporter_exited: bool },
  Returned { reporter_exited: bool },
}

thread_local! {
  static SHUTDOWN_OBSERVER: RefCell<Option<ShutdownObserver>> = const { RefCell::new(None) };
  static REPORTER_EXIT: RefCell<Option<ReporterExit>> = const { RefCell::new(None) };
}

struct ShutdownObserver {
  events: Sender<ShutdownEvent>,
  reporter_exited: Arc<AtomicBool>,
}

pub(super) fn observe_shutdown(event: ShutdownEvent) {
  if let Some(observer) = SHUTDOWN_OBSERVER.with(|observer| observer.borrow_mut().take()) {
    observer.events.send(event).ok();
  }
}

pub(super) fn observe_join_wait(state: &ReporterThreadState) -> Option<JoinWait> {
  if !matches!(state, ReporterThreadState::Joining) {
    return None;
  }
  let observer = SHUTDOWN_OBSERVER.with(|observer| observer.borrow_mut().take())?;
  observer.events.send(ShutdownEvent::ReachedJoinWait).ok();
  Some(JoinWait(observer))
}

pub(super) struct JoinWait(ShutdownObserver);

impl Drop for JoinWait {
  fn drop(&mut self) {
    // The guard spans the whole call, including any spurious wakes. It
    // records the return boundary while the caller still holds the state lock.
    let reporter_exited = self.0.reporter_exited.load(Ordering::Acquire);
    self.0.events.send(ShutdownEvent::BeforeShutdownReturn { reporter_exited }).ok();
  }
}

struct ReporterExit(Arc<AtomicBool>);

impl Drop for ReporterExit {
  fn drop(&mut self) {
    self.0.store(true, Ordering::Release);
  }
}

struct BlockingWriter {
  first_write: Option<(Sender<()>, Receiver<()>)>,
  reporter_exited: Arc<AtomicBool>,
}

impl Write for BlockingWriter {
  fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
    if let Some((entered, release)) = self.first_write.take() {
      // Thread-local destruction marks thread exit, even though the kit
      // still owns its writer when the shutdown callers return.
      REPORTER_EXIT.with(|marker| *marker.borrow_mut() = Some(ReporterExit(Arc::clone(&self.reporter_exited))));
      entered.send(()).ok();
      release.recv().ok();
    }
    Ok(bytes.len())
  }

  fn flush(&mut self) -> io::Result<()> {
    Ok(())
  }
}

fn spawn_shutdown(kit: Arc<MetricsKit>, reporter_exited: Arc<AtomicBool>) -> (Receiver<ShutdownEvent>, JoinHandle<()>) {
  let (events, receiver) = mpsc::channel();
  let caller = thread::spawn(move || {
    let observer = ShutdownObserver { events: events.clone(), reporter_exited: Arc::clone(&reporter_exited) };
    SHUTDOWN_OBSERVER.with(|slot| *slot.borrow_mut() = Some(observer));
    kit.shutdown_metrics();
    events.send(ShutdownEvent::Returned { reporter_exited: reporter_exited.load(Ordering::Acquire) }).ok();
  });
  (receiver, caller)
}

#[test]
fn concurrent_shutdowns_both_wait_for_the_reporter_thread() {
  let (entered, writer_entered) = mpsc::channel();
  let (release, writer_release) = mpsc::channel();
  let reporter_exited = Arc::new(AtomicBool::new(false));
  let mut settings = MetricsKitSettings::default();
  settings.console.scheduled_report_interval = Duration::from_millis(1);
  let kit = Arc::new(MetricsKit::with_output(
    settings,
    Box::new(BlockingWriter {
      first_write: Some((entered, writer_release)),
      reporter_exited: Arc::clone(&reporter_exited),
    }),
  ));
  // Declare this after the kit, so unwinding releases the writer before
  // dropping the kit could try to join the reporter.
  let release_writer = release;
  kit.average_gauge(&MetricKey::from_string("avg-size")).expect("register gauge").add(4);
  writer_entered.recv_timeout(HANG_TIMEOUT).expect("reporter entered the writer");

  let (first_events, first) = spawn_shutdown(Arc::clone(&kit), Arc::clone(&reporter_exited));
  assert_eq!(first_events.recv_timeout(HANG_TIMEOUT).expect("first shutdown event"), ShutdownEvent::StartedJoin);

  let (second_events, second) = spawn_shutdown(Arc::clone(&kit), Arc::clone(&reporter_exited));
  assert_eq!(
    second_events.recv_timeout(HANG_TIMEOUT).expect("second shutdown event"),
    ShutdownEvent::ReachedJoinWait,
    "the second shutdown returned while the reporter was still blocked in the writer"
  );
  // The second caller must release the state lock by entering the condvar
  // wait. If it returns instead, the guard sends its event before unlocking.
  let deadline = Instant::now() + HANG_TIMEOUT;
  let state = loop {
    match kit.shared.reporter_thread.try_lock() {
      | Ok(state) => break state,
      | Err(TryLockError::WouldBlock) => {
        assert!(Instant::now() < deadline, "the second caller did not release the reporter state lock");
        thread::yield_now();
      },
      | Err(TryLockError::Poisoned(error)) => panic!("reporter state lock poisoned: {error}"),
    }
  };
  assert_eq!(
    second_events.try_recv(),
    Err(mpsc::TryRecvError::Empty),
    "the second shutdown returned before the reporter exited"
  );
  drop(state);
  drop(release_writer);

  assert_eq!(
    second_events.recv_timeout(HANG_TIMEOUT).expect("second shutdown return boundary"),
    ShutdownEvent::BeforeShutdownReturn { reporter_exited: true }
  );
  for (name, events, caller) in [("first", first_events, first), ("second", second_events, second)] {
    assert_eq!(
      events.recv_timeout(HANG_TIMEOUT).expect("shutdown returned after writer release"),
      ShutdownEvent::Returned { reporter_exited: true },
      "the {name} shutdown returned before the reporter exited"
    );
    caller.join().expect("shutdown caller");
  }
}
