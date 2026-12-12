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

//! Replays the production-budget runs of `std_fork_join_executor.qnt`.
//! The model's worker indices route commands to already started tasks.
//! The replay drives the public executor port: a held run blocks on the
//! outcome of a run it published (`Wait`) and reports when it goes on
//! (`Resume`); a model worker stays the thread that first claimed for it,
//! also after a panic; nothing starts while the model's worker scans an
//! empty pool (`Scan`); and every worker thread ends after the pool closes
//! (`Retire`, `End`). The races between a scan and a submission or a close
//! cannot be scheduled from outside, so their runs replay many times. When a
//! run completes and a held run publishes while the freed worker scans, the
//! publisher spins at a gate that the completing run opens on its way out,
//! and each round moves the publication a little later.

use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet};
use std::hint;
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::mpsc::{channel, Receiver, Sender, TryRecvError};
use std::sync::{Arc, Condvar, Mutex};
use std::thread;
use std::time::Duration;

use fraktor_actor_adaptor_std::ForkJoinExecutorFactory;
use fraktor_actor_port::{DispatcherExecutor, DispatcherExecutorFactory};
use serde::Deserialize;

mod test_support;

use test_support::dilated;

type TaskId = u8;
type Task = Box<dyn FnOnce() + Send>;
type Traces = BTreeMap<String, Vec<Row>>;

const TIMEOUT: Duration = Duration::from_secs(5);
/// How long the replay leaves a worker to park. Parking cannot be observed
/// from outside, and a worker that is still scanning takes the same path.
const PARK_GRACE: Duration = Duration::from_millis(1);
const RACE_ROUNDS: usize = 512;

#[derive(Debug, Deserialize)]
struct Row {
  s: Model,
  replay: RecordedMove,
}

#[derive(Debug, Deserialize)]
struct Model {
  active: [TaskId; 2],
  waiting: [TaskId; 2],
  accepted: BTreeSet<TaskId>,
  done: BTreeSet<TaskId>,
  failed: BTreeSet<TaskId>,
  queued: BTreeSet<TaskId>,
}

impl Model {
  fn missing(&self) -> Option<TaskId> {
    self.accepted.iter().copied().find(|id| {
      !self.active.contains(id) && !self.done.contains(id) && !self.failed.contains(id) && !self.queued.contains(id)
    })
  }
}

#[derive(Debug, Deserialize)]
struct RecordedMove {
  cursor: usize,
  #[serde(flatten)]
  operation: Move,
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "kind")]
enum Move {
  Begin,
  Outside { task: TaskId },
  Inside { worker: usize, task: TaskId },
  Claim { worker: usize },
  Complete { worker: usize },
  Crash { worker: usize },
  Wait { worker: usize },
  Resume { worker: usize },
  Scan { worker: usize },
  Park { worker: usize },
  Retire { worker: usize },
  Close,
  End,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Event {
  Started(TaskId),
  Done(TaskId),
  Failed(TaskId),
  Resumed(TaskId),
}

/// Whether a run has ended, in success, in a panic, or by being dropped.
#[derive(Default)]
struct Outcome {
  ended: Mutex<bool>,
  changed: Condvar,
}

impl Outcome {
  fn end(&self) {
    *self.ended.lock().unwrap_or_else(|poisoned| poisoned.into_inner()) = true;
    self.changed.notify_all();
  }

  fn wait(&self) -> bool {
    let ended = self.ended.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    let (ended, _) = self
      .changed
      .wait_timeout_while(ended, dilated(TIMEOUT), |ended| !*ended)
      .unwrap_or_else(|poisoned| poisoned.into_inner());
    *ended
  }
}

/// Ends the outcome when the run's frame goes, whichever way it goes.
struct EndOnDrop(Arc<Outcome>);

impl Drop for EndOnDrop {
  fn drop(&mut self) {
    self.0.end();
  }
}

/// Signals once when the worker thread that holds it ends.
struct ExitSignal(Sender<()>);

impl Drop for ExitSignal {
  fn drop(&mut self) {
    self.0.send(()).unwrap_or(());
  }
}

thread_local! {
  static EXIT: RefCell<Option<ExitSignal>> = const { RefCell::new(None) };
}

fn enroll(exits: &Sender<()>, enrolled: &AtomicUsize) {
  EXIT.with(|slot| {
    let mut slot = slot.borrow_mut();
    if slot.is_none() {
      *slot = Some(ExitSignal(exits.clone()));
      enrolled.fetch_add(1, Ordering::SeqCst);
    }
  });
}

enum Command {
  Submit(Task, Sender<bool>),
  SubmitAtGate { task: Task, ack: Sender<bool>, gate: Arc<AtomicBool>, delay: u32 },
  WaitFor(Arc<Outcome>),
  Finish,
  FinishOpening(Arc<AtomicBool>),
  Panic,
}

#[derive(Debug, PartialEq, Eq)]
struct Divergence {
  cursor: usize,
  expected: Event,
  actual: Event,
}

struct Replay {
  executor: Arc<dyn DispatcherExecutor>,
  events: Receiver<(Event, String)>,
  report: Sender<(Event, String)>,
  exits: Receiver<()>,
  exit: Sender<()>,
  enrolled: Arc<AtomicUsize>,
  controls: BTreeMap<TaskId, Sender<Command>>,
  outcomes: BTreeMap<TaskId, Arc<Outcome>>,
  threads: [Option<String>; 2],
  delay: u32,
  accepted: BTreeSet<TaskId>,
  done: BTreeSet<TaskId>,
  failed: BTreeSet<TaskId>,
}

fn thread_identity() -> String {
  format!("{:?}", thread::current().id())
}

impl Replay {
  fn new() -> Self {
    Self::delayed(0)
  }

  fn delayed(delay: u32) -> Self {
    let factory = ForkJoinExecutorFactory::new(NonZeroUsize::new(2).unwrap());
    let (report, events) = channel();
    let (exit, exits) = channel();
    Self {
      executor: Arc::from(factory.create("fork-join-mbt")),
      events,
      report,
      exits,
      exit,
      enrolled: Arc::new(AtomicUsize::new(0)),
      controls: BTreeMap::new(),
      outcomes: BTreeMap::new(),
      threads: [None, None],
      delay,
      accepted: BTreeSet::new(),
      done: BTreeSet::new(),
      failed: BTreeSet::new(),
    }
  }

  fn task(&mut self, id: TaskId) -> Task {
    let (commands, inbox) = channel();
    assert!(self.controls.insert(id, commands).is_none(), "a run is submitted at most once");
    let outcome = Arc::new(Outcome::default());
    self.outcomes.insert(id, Arc::clone(&outcome));
    let (report, exit, enrolled) = (self.report.clone(), self.exit.clone(), Arc::clone(&self.enrolled));
    let executor = Arc::downgrade(&self.executor);
    Box::new(move || {
      let _outcome = EndOnDrop(outcome);
      enroll(&exit, &enrolled);
      if report.send((Event::Started(id), thread_identity())).is_err() {
        return;
      }
      while let Ok(command) = inbox.recv() {
        match command {
          | Command::Submit(task, ack) => {
            let admitted = executor.upgrade().is_some_and(|pool| pool.execute(task).is_ok());
            ack.send(admitted).unwrap_or(());
          },
          | Command::SubmitAtGate { task, ack, gate, delay } => {
            while !gate.load(Ordering::Acquire) {
              hint::spin_loop();
            }
            (0..delay).for_each(|_| hint::spin_loop());
            let admitted = executor.upgrade().is_some_and(|pool| pool.execute(task).is_ok());
            ack.send(admitted).unwrap_or(());
          },
          | Command::WaitFor(other) => {
            if other.wait() {
              report.send((Event::Resumed(id), thread_identity())).unwrap_or(());
            }
          },
          | Command::Finish => {
            report.send((Event::Done(id), thread_identity())).unwrap_or(());
            return;
          },
          | Command::FinishOpening(gate) => {
            report.send((Event::Done(id), thread_identity())).unwrap_or(());
            gate.store(true, Ordering::Release);
            return;
          },
          | Command::Panic => {
            report.send((Event::Failed(id), thread_identity())).unwrap_or(());
            panic!("replayed panic in run {id}");
          },
        }
      }
    })
  }

  fn send(&self, id: TaskId, command: Command) {
    self.controls[&id].send(command).unwrap_or_else(|_| panic!("run {id} is still in flight"));
  }

  fn next(&self) -> (Event, String) {
    self.events.recv_timeout(dilated(TIMEOUT)).expect("the executor makes progress while the gates are held")
  }

  fn event(&self) -> Event {
    self.next().0
  }

  fn submit_inside(&mut self, owner: TaskId, id: TaskId) -> bool {
    let task = self.task(id);
    let (ack, accepted) = channel();
    self.send(owner, Command::Submit(task, ack));
    accepted.recv_timeout(dilated(TIMEOUT)).expect("re-entry returns while the owner is running")
  }

  fn finish(&mut self, id: TaskId) {
    self.send(id, Command::Finish);
    assert_eq!(self.event(), Event::Done(id));
    assert!(self.done.insert(id));
  }

  /// A model worker is the thread that first claimed for it.
  fn claimed_by(&mut self, worker: usize, thread: String) {
    let known = self.threads[worker].get_or_insert_with(|| thread.clone());
    assert_eq!(*known, thread, "model worker {worker} goes on on the same thread");
  }

  /// A worker that parks or leaves has run a task, so its thread is enrolled.
  fn known(&self, worker: usize) {
    assert!(self.threads[worker].is_some(), "model worker {worker} has claimed on a thread");
  }

  fn workers_end(&self) -> usize {
    let enrolled = self.enrolled.load(Ordering::SeqCst);
    (0..enrolled).take_while(|_| self.exits.recv_timeout(dilated(TIMEOUT)).is_ok()).count()
  }

  fn apply(&mut self, before: &Model, row: &Row) -> Result<(), Divergence> {
    match row.replay.operation {
      | Move::Outside { task } => {
        let run = self.task(task);
        self.executor.execute(run).unwrap();
        assert!(self.accepted.insert(task));
      },
      | Move::Inside { worker, task } => {
        assert!(self.submit_inside(before.active[worker], task));
        assert!(self.accepted.insert(task));
      },
      | Move::Claim { worker } => {
        let expected = Event::Started(row.s.active[worker]);
        let (actual, thread) = self.next();
        if actual != expected {
          return Err(Divergence { cursor: row.replay.cursor, expected, actual });
        }
        self.claimed_by(worker, thread);
      },
      | Move::Complete { worker } => self.finish(before.active[worker]),
      | Move::Crash { worker } => {
        let id = before.active[worker];
        self.send(id, Command::Panic);
        assert_eq!(self.event(), Event::Failed(id));
        assert!(self.failed.insert(id));
      },
      | Move::Wait { worker } => {
        let awaited = Arc::clone(&self.outcomes[&row.s.waiting[worker]]);
        self.send(before.active[worker], Command::WaitFor(awaited));
      },
      | Move::Resume { worker } => assert_eq!(self.event(), Event::Resumed(row.s.active[worker])),
      | Move::Scan { worker } => match self.events.try_recv() {
        | Err(TryRecvError::Empty) => {},
        | other => panic!("a run started while model worker {worker} saw an empty pool: {other:?}"),
      },
      | Move::Park { worker } => {
        self.known(worker);
        thread::sleep(dilated(PARK_GRACE));
      },
      | Move::Retire { worker } => self.known(worker),
      | Move::Close => self.executor.shutdown(),
      | Move::End => {
        assert_eq!(self.accepted, self.done.union(&self.failed).copied().collect());
        assert!(self.executor.execute(Box::new(|| panic!("closed executor ran a new task"))).is_err());
        let enrolled = self.enrolled.load(Ordering::SeqCst);
        assert_eq!(self.workers_end(), enrolled, "every worker thread ends after the pool closes");
      },
      | Move::Begin => {},
    }
    assert_eq!(self.accepted, row.s.accepted);
    assert_eq!(self.done, row.s.done);
    assert_eq!(self.failed, row.s.failed);
    Ok(())
  }

  /// Present the lost run's predecessor with the same release a draining
  /// pool gets. The only observation is the pending run starting.
  fn observe_loss(&mut self, row: &Row) -> Event {
    let lost = row.s.missing().expect("the fault erased a run the model accepted");
    if matches!(row.replay.operation, Move::Close) {
      self.finish(row.s.active[0]);
    }
    let event = self.event();
    assert_eq!(event, Event::Started(lost));
    event
  }

  /// `Complete(w)`, `Scan(w)`, `Inside`: the held run publishes while the
  /// worker the completion frees scans. Returns whether the rows matched.
  fn publish_during_scan(&mut self, rows: &[Row]) -> bool {
    let [before, completed, scanned, published, ..] = rows else { return false };
    let (Move::Complete { worker }, Move::Scan { worker: scanner }, Move::Inside { worker: owner, task }) =
      (completed.replay.operation, scanned.replay.operation, published.replay.operation)
    else {
      return false;
    };
    if worker != scanner {
      return false;
    }
    let gate = Arc::new(AtomicBool::new(false));
    let (ack, admitted) = channel();
    let run = self.task(task);
    let delay = self.delay;
    self.send(scanned.s.active[owner], Command::SubmitAtGate { task: run, ack, gate: Arc::clone(&gate), delay });
    let finishing = before.s.active[worker];
    self.send(finishing, Command::FinishOpening(gate));
    assert_eq!(self.event(), Event::Done(finishing));
    assert!(self.done.insert(finishing));
    assert_eq!(admitted.recv_timeout(dilated(TIMEOUT)), Ok(true), "re-entry returns while the owner is running");
    assert!(self.accepted.insert(task));
    assert_eq!((&self.accepted, &self.done), (&published.s.accepted, &published.s.done));
    true
  }

  fn replay(&mut self, rows: &[Row]) -> Result<(), Divergence> {
    let mut at = 0;
    while at + 1 < rows.len() {
      if self.publish_during_scan(&rows[at..]) {
        at += 3;
        continue;
      }
      self.apply(&rows[at].s, &rows[at + 1])?;
      at += 1;
    }
    Ok(())
  }
}

fn traces() -> Traces {
  serde_json::from_str(include_str!("std_fork_join_executor_traces.json")).unwrap()
}

const RACES: [&str; 3] = ["scanRaceReplayTest", "closeWhileParkedReplayTest", "closeRaceReplayTest"];

#[test]
fn std_fork_join_executor_replays_the_full_chain() {
  let trace = traces();
  let rows = &trace["fifoForkJoinChainTest"];
  let mut replay = Replay::new();
  for pair in rows.windows(2) {
    replay.apply(&pair[0].s, &pair[1]).unwrap();
    if matches!(pair[1].replay.operation, Move::Close) {
      let owner = pair[1].s.active[0];
      assert!(!replay.submit_inside(owner, 9), "a callback uses the same close boundary as an outside submitter");
    }
  }
  for name in RACES {
    for round in 0..RACE_ROUNDS {
      let delay = u32::try_from(round % 64).unwrap() * 4;
      Replay::delayed(delay)
        .replay(&trace[name])
        .unwrap_or_else(|divergence| panic!("{name} round {round}: {divergence:?}"));
    }
  }
}

#[test]
fn std_fork_join_executor_rejects_the_negative_traces() {
  let trace = traces();
  for (name, cursor, task) in [("discardAtCloseReplayTest", 6, 3), ("discardAtPanicReplayTest", 6, 3)] {
    let rows = &trace[name];
    let mut replay = Replay::new();
    replay.replay(rows).unwrap();
    let last = rows.last().unwrap();
    assert_eq!(last.replay.cursor, cursor, "{name}");
    assert_eq!(last.s.missing(), Some(task), "{name}");
    assert_eq!(replay.observe_loss(last), Event::Started(task), "{name}");
  }
  for (name, cursor, task) in
    [("disableStealingReplayTest", 4, 2), ("skipLastRecheckReplayTest", 9, 3), ("readCloseAfterScanReplayTest", 12, 3)]
  {
    let rows = &trace[name];
    let mut replay = Replay::new();
    replay.replay(rows).unwrap();
    let last = rows.last().unwrap();
    assert_eq!(last.replay.cursor, cursor, "{name}");
    assert_eq!(last.s.queued, BTreeSet::from([task]), "{name}");
    assert_eq!(replay.event(), Event::Started(task), "{name}: the run the fault strands starts");
  }
  for (name, cursor) in [("registerIgnoresCloseReplayTest", 10), ("closeWakesNobodyReplayTest", 11)] {
    let rows = &trace[name];
    let mut replay = Replay::new();
    replay.replay(rows).unwrap();
    assert_eq!(rows.last().unwrap().replay.cursor, cursor, "{name}");
    let enrolled = replay.enrolled.load(Ordering::SeqCst);
    assert_eq!(enrolled, 2, "{name}: both workers ran");
    assert_eq!(replay.workers_end(), enrolled, "{name}: the workers the fault leaves asleep end");
  }
  assert_eq!(
    Replay::new().replay(&trace["ignoreProductionQuotaReplayTest"]),
    Err(Divergence { cursor: 17, expected: Event::Started(6), actual: Event::Started(7) }),
  );
}
