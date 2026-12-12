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

//! Drives the fork-join executor through the public port only: wake-ups,
//! stealing, shutdown, panics, and worker exit.

use std::cell::RefCell;
use std::num::NonZeroUsize;
use std::panic;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc::{channel, Sender};
use std::sync::{Arc, Condvar, Mutex, Weak};
use std::thread;
use std::time::Duration;

use fraktor_actor_adaptor_std::ForkJoinExecutorFactory;
use fraktor_actor_port::{DispatcherExecutor, DispatcherExecutorFactory};

mod test_support;

use test_support::dilated;

const TIMEOUT: Duration = Duration::from_secs(5);

fn fork_join(name: &str, threads: usize) -> Arc<dyn DispatcherExecutor> {
  let factory = ForkJoinExecutorFactory::new(NonZeroUsize::new(threads).unwrap());
  Arc::from(factory.create(name))
}

fn submit(executor: &dyn DispatcherExecutor, task: impl FnOnce() + Send + 'static) -> bool {
  executor.execute(Box::new(task)).is_ok()
}

fn upgrade(executor: &Weak<dyn DispatcherExecutor>) -> Arc<dyn DispatcherExecutor> {
  executor.upgrade().expect("the test holds the executor")
}

/// Signals once when the worker thread that touched it ends.
struct ExitSignal(Sender<()>);

impl Drop for ExitSignal {
  fn drop(&mut self) {
    self.0.send(()).unwrap_or(());
  }
}

thread_local! {
  static EXIT: RefCell<Option<ExitSignal>> = const { RefCell::new(None) };
}

fn watch_exit(exits: &Sender<()>) {
  EXIT.with(|slot| {
    let mut slot = slot.borrow_mut();
    if slot.is_none() {
      *slot = Some(ExitSignal(exits.clone()));
    }
  });
}

/// Blocks each caller until `count` callers have arrived, or the timeout.
struct Rendezvous {
  arrived: Mutex<usize>,
  changed: Condvar,
  count: usize,
}

impl Rendezvous {
  fn new(count: usize) -> Arc<Self> {
    Arc::new(Self { arrived: Mutex::new(0), changed: Condvar::new(), count })
  }

  fn arrive(&self) -> bool {
    let mut arrived = self.arrived.lock().unwrap();
    *arrived += 1;
    self.changed.notify_all();
    let (arrived, _) =
      self.changed.wait_timeout_while(arrived, dilated(TIMEOUT), |arrived| *arrived < self.count).unwrap();
    *arrived >= self.count
  }
}

#[test]
fn an_idle_pool_wakes_for_every_external_and_local_submission() {
  for threads in [1, 2, 4] {
    let executor = fork_join("fork-join-ping", threads);
    let weak = Arc::downgrade(&executor);
    let (done, finished) = channel();
    for round in 0..20_000 {
      let done = done.clone();
      if round % 2 == 0 {
        assert!(submit(&*executor, move || done.send(round).unwrap()));
      } else {
        let weak = weak.clone();
        assert!(submit(&*executor, move || {
          assert!(submit(&*upgrade(&weak), move || done.send(round).unwrap()));
        }));
      }
      let received = finished.recv_timeout(dilated(TIMEOUT));
      assert_eq!(received, Ok(round), "{threads} threads lost the wake-up of round {round}");
    }
  }
}

#[test]
fn a_parent_blocked_on_its_local_children_is_rescued_by_its_peers() {
  for threads in [2, 4] {
    let executor = fork_join("fork-join-fan-out", threads);
    let weak = Arc::downgrade(&executor);
    for round in 0..300 {
      let (outcome, observed) = channel();
      let weak = weak.clone();
      assert!(submit(&*executor, move || {
        let executor = upgrade(&weak);
        let (child_done, children) = channel();
        for _ in 0..8 {
          let child_done = child_done.clone();
          assert!(submit(&*executor, move || child_done.send(()).unwrap()));
        }
        let all = (0..8).all(|_| children.recv_timeout(dilated(TIMEOUT)).is_ok());
        outcome.send(all).unwrap();
      }));
      let all = observed.recv_timeout(dilated(TIMEOUT) * 2);
      assert_eq!(all, Ok(true), "{threads} threads: local children of a blocked parent stalled in round {round}");
    }
  }
}

#[test]
fn shutdown_inside_a_run_still_runs_the_children_it_queued_locally() {
  for round in 0..200 {
    let executor = fork_join("fork-join-close-inside", 2);
    let weak = Arc::downgrade(&executor);
    let (ran, children) = channel();
    let (rejected, after_close) = channel();
    assert!(submit(&*executor, move || {
      let executor = upgrade(&weak);
      for child in 0..10 {
        let ran = ran.clone();
        assert!(submit(&*executor, move || ran.send(child).unwrap()));
      }
      executor.shutdown();
      rejected.send(!submit(&*executor, || panic!("a run submitted after shutdown ran"))).unwrap();
    }));
    assert_eq!(after_close.recv_timeout(dilated(TIMEOUT)), Ok(true), "round {round}");
    let mut seen: Vec<_> = (0..10).map(|_| children.recv_timeout(dilated(TIMEOUT)).expect("an accepted run")).collect();
    seen.sort_unstable();
    assert_eq!(seen, (0..10).collect::<Vec<_>>(), "round {round}");
  }
}

fn occupy_every_worker(executor: &dyn DispatcherExecutor, threads: usize, exits: &Sender<()>) {
  let rendezvous = Rendezvous::new(threads);
  let (arrived, all) = channel();
  for _ in 0..threads {
    let (rendezvous, arrived, exits) = (Arc::clone(&rendezvous), arrived.clone(), exits.clone());
    assert!(submit(executor, move || {
      watch_exit(&exits);
      arrived.send(rendezvous.arrive()).unwrap();
    }));
  }
  for _ in 0..threads {
    assert_eq!(all.recv_timeout(dilated(TIMEOUT) * 2), Ok(true), "every worker took one run");
  }
}

fn assert_workers_exit(exits: &std::sync::mpsc::Receiver<()>, threads: usize, how: &str) {
  for exited in 0..threads {
    assert!(exits.recv_timeout(dilated(TIMEOUT)).is_ok(), "only {exited} of {threads} idle workers ended after {how}");
  }
}

#[test]
fn idle_workers_end_after_shutdown() {
  for round in 0..50 {
    let threads = 4;
    let executor = fork_join("fork-join-exit", threads);
    let (exits, exited) = channel();
    occupy_every_worker(&*executor, threads, &exits);
    if round % 2 == 0 {
      thread::sleep(dilated(Duration::from_millis(20)));
    }
    executor.shutdown();
    assert_workers_exit(&exited, threads, "shutdown");
  }
}

#[test]
fn idle_workers_end_after_the_last_handle_is_dropped() {
  let threads = 4;
  let executor = fork_join("fork-join-drop", threads);
  let (exits, exited) = channel();
  occupy_every_worker(&*executor, threads, &exits);
  thread::sleep(dilated(Duration::from_millis(20)));
  drop(executor);
  assert_workers_exit(&exited, threads, "drop");
}

struct Ledger {
  accepted: AtomicUsize,
  executed: AtomicUsize,
}

fn resubmitting_task(
  weak: Weak<dyn DispatcherExecutor>,
  ledger: Arc<Ledger>,
  exits: Sender<()>,
) -> Box<dyn FnOnce() + Send> {
  Box::new(move || {
    watch_exit(&exits);
    ledger.executed.fetch_add(1, Ordering::SeqCst);
    let Some(executor) = weak.upgrade() else { return };
    let child = resubmitting_task(weak.clone(), Arc::clone(&ledger), exits);
    match executor.execute(child) {
      | Ok(()) => {
        ledger.accepted.fetch_add(1, Ordering::SeqCst);
      },
      | Err(rejected) => drop(rejected.into_task()),
    }
  })
}

#[test]
fn shutdown_racing_inside_and_outside_submissions_runs_exactly_the_accepted_runs() {
  for round in 0..40 {
    let threads = 4;
    let executor = fork_join("fork-join-race", threads);
    let weak = Arc::downgrade(&executor);
    let ledger = Arc::new(Ledger { accepted: AtomicUsize::new(0), executed: AtomicUsize::new(0) });
    let (exits, exited) = channel();
    occupy_every_worker(&*executor, threads, &exits);
    let submitters: Vec<_> = (0..3)
      .map(|_| {
        let (executor, ledger, exits, weak) = (Arc::clone(&executor), Arc::clone(&ledger), exits.clone(), weak.clone());
        thread::spawn(move || loop {
          match executor.execute(resubmitting_task(weak.clone(), Arc::clone(&ledger), exits.clone())) {
            | Ok(()) => {
              ledger.accepted.fetch_add(1, Ordering::SeqCst);
            },
            | Err(_) => return,
          }
          thread::yield_now();
        })
      })
      .collect();
    thread::sleep(dilated(Duration::from_millis(1 + (round % 5))));
    executor.shutdown();
    for submitter in submitters {
      submitter.join().unwrap();
    }
    // Once every worker has ended, no run is left to start or to count.
    assert_workers_exit(&exited, threads, "shutdown");
    let (accepted, executed) = (ledger.accepted.load(Ordering::SeqCst), ledger.executed.load(Ordering::SeqCst));
    assert_eq!(executed, accepted, "round {round}: every accepted run, and nothing else, runs");
  }
}

#[test]
fn a_panicking_run_leaves_the_runs_it_queued_locally_to_its_successor() {
  let hook = panic::take_hook();
  panic::set_hook(Box::new(|_| {}));
  for threads in [1, 2] {
    let executor = fork_join("fork-join-panic", threads);
    let weak = Arc::downgrade(&executor);
    for round in 0..100 {
      let (ran, children) = channel();
      let weak = weak.clone();
      assert!(submit(&*executor, move || {
        let executor = upgrade(&weak);
        for child in 0..5 {
          let ran = ran.clone();
          assert!(submit(&*executor, move || ran.send(child).unwrap()));
        }
        panic!("replayed panic");
      }));
      let mut seen: Vec<_> =
        (0..5).map(|_| children.recv_timeout(dilated(TIMEOUT)).expect("a queued run after a panic")).collect();
      seen.sort_unstable();
      assert_eq!(seen, (0..5).collect::<Vec<_>>(), "{threads} threads, round {round}");
    }
  }
  panic::set_hook(hook);
}

/// Pekko v2.0.0 `PekkoForkJoinTask.exec` rethrows into JDK
/// `ForkJoinTask.doExec`, which records the throwable on the task
/// (JDK 17 `ForkJoinTask.java:369-382`). The worker thread keeps running.
#[test]
fn a_panicking_run_does_not_end_its_fork_join_worker() {
  let executor = fork_join("fork-join-survivor", 1);
  let (threads, seen) = channel();
  let first = threads.clone();
  assert!(submit(&*executor, move || {
    first.send((thread::current().id(), thread::current().name().map(str::to_owned))).unwrap();
    panic!("replayed panic on the only worker");
  }));
  assert!(submit(&*executor, move || {
    threads.send((thread::current().id(), thread::current().name().map(str::to_owned))).unwrap();
  }));
  let before = seen.recv_timeout(dilated(TIMEOUT)).unwrap();
  let after = seen.recv_timeout(dilated(TIMEOUT)).unwrap();
  assert_eq!(after, before, "the next run continues on the same fork-join worker");
  assert_eq!(after.1.as_deref(), Some("fork-join-survivor-1"));
}

/// A worker reads whether the pool is closed before its last scan. A run
/// accepted before the close is then either seen by that scan or refused
/// with the close, so it runs; a worker that read the close after the scan
/// could leave it behind as the pool's only worker.
#[test]
fn a_run_accepted_while_the_only_worker_scans_before_a_close_still_runs() {
  for round in 0..20_000 {
    let executor = fork_join("fork-join-close-scan", 1);
    let (returning, about_to_return) = channel();
    assert!(submit(&*executor, move || returning.send(()).unwrap()));
    about_to_return.recv_timeout(dilated(TIMEOUT)).expect("the first run starts");
    let (ran, later) = channel();
    let accepted = submit(&*executor, move || ran.send(()).unwrap());
    executor.shutdown();
    if accepted {
      assert!(later.recv_timeout(dilated(TIMEOUT)).is_ok(), "round {round}: an accepted run was left behind");
    }
  }
}

#[test]
fn a_run_on_another_pool_submits_into_this_pools_shared_queue() {
  let left = fork_join("fork-join-left", 2);
  let right = fork_join("fork-join-right", 1);
  let (done, finished) = channel();
  for round in 0..2_000 {
    let (right, done) = (Arc::clone(&right), done.clone());
    assert!(submit(&*left, move || assert!(submit(&*right, move || done.send(round).unwrap()))));
    assert_eq!(finished.recv_timeout(dilated(TIMEOUT)), Ok(round));
  }
}
