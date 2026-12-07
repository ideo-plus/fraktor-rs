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

//! A thread that drives the system while another thread runs an actor of the
//! calling-thread dispatcher on its own `tell` (#259).
//!
//! Pekko's `CallingThreadDispatcher` keeps a lock per actor
//! (`CallingThreadDispatcher.scala:310-336`); a thread that drives other
//! work is never refused because some actor runs on another thread. The
//! port's sender holds the system's permit while it runs the actor, so a
//! thread that drives the system meanwhile must wait for it, not fail.

use core::time::Duration;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::mpsc::{channel, Receiver, Sender};
use std::sync::{Arc, Mutex};
use std::thread;

use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props};
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_testkit::fraktorspec::FraktorSpec;
use fraktor_testkit::test_actor_ref::CALLING_THREAD_DISPATCHER_ID;

const WAIT: Duration = Duration::from_secs(5);

/// Signals that it handles a message, then waits until it is let go.
struct Holds {
  entered: Mutex<Sender<()>>,
  release: Mutex<Receiver<()>>,
}

impl Actor for Holds {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) {
    self.entered.lock().unwrap().send(()).unwrap();
    self.release.lock().unwrap().recv_timeout(WAIT).expect("the test lets the actor go");
  }
}

#[test]
fn driving_the_system_while_another_thread_runs_a_calling_thread_actor_waits_for_it() {
  let mut spec = FraktorSpec::new("CallingThreadDriveTest");
  let (entered_sender, entered) = channel();
  let (release, release_receiver) = channel();
  let parts = Arc::new(Mutex::new(Some((Mutex::new(entered_sender), Mutex::new(release_receiver)))));
  let props = Props::new(move || {
    let (entered, release) = parts.lock().unwrap().take().expect("the actor starts once");
    Holds { entered, release }
  })
  .with_dispatcher(CALLING_THREAD_DISPATCHER_ID);
  let target = spec.system_mut().actor_of(props);
  spec.system_mut().run_until_idle();

  let sender = thread::spawn({
    let target = target.clone();
    move || target.tell("hold", target.clone())
  });
  entered.recv_timeout(WAIT).expect("the sending thread runs the actor");

  let (started, driving) = channel();
  let (finished, driven) = channel();
  let system = spec.system().downgrade();
  let driver = thread::spawn(move || {
    started.send(()).unwrap();
    let outcome = catch_unwind(AssertUnwindSafe(|| system.run_until_idle()));
    finished.send(outcome.is_ok()).unwrap();
  });
  driving.recv_timeout(WAIT).expect("the driving thread starts");
  assert!(
    driven.recv_timeout(Duration::from_millis(200)).is_err(),
    "the drive returned while the sending thread still ran the actor"
  );

  release.send(()).unwrap();
  let outcome = driven.recv_timeout(WAIT).expect("the drive returns once the actor's run ends");
  driver.join().unwrap();
  sender.join().expect("the sending thread ends");
  assert!(outcome, "the driving thread failed while the sending thread ran the actor");
  spec.terminate();
}
