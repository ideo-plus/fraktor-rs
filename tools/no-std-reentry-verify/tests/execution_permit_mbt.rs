// SPDX-License-Identifier: Apache-2.0
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Replays every run of `crates/fraktor-actor/specs/execution_permit.qnt`
//! (#688, #689) against fraktor-actor, step by step, from the fixture
//! `execution_permit_traces.json` (written by
//! `scripts/execution_permit_traces.py`).
//!
//! Each thread of the model is a host thread, and the boundary names each
//! host thread as its own execution context, so the default run checks the
//! `no_std` build, which tells contexts apart by that name, and
//! `--features std` checks the `std` build, which tells threads apart by
//! its own record. A call of the model is `run_one` on the system. A call
//! that stays on the stack while later steps run enters an actor's
//! `receive`, where the thread waits for its next step; a leave returns
//! from that `receive`, and an unwind panics out of all of them. The replay
//! compares what each call did, entered or refused, with the model's
//! `last`.
//!
//! A read of the dead letters (#430) reads them through the handle an actor
//! took with `context.system()` before it stopped. A publication (#688 C8)
//! stops one subscriber of the system's event stream and runs
//! `run_until_idle`, whose drain leaves the unsubscriber's `unwatching` debug
//! event to publish; the event reaches the listener, an actor, only when
//! the drain goes on after the publication, so the replay reads whether the
//! listener has it when `run_until_idle` returns.
//!
//! Each mutant fixture, written by the same script, is a broken version of
//! the model; the replay must leave it at the step the broken rule decides,
//! with the outcome the fixed rule gives.

mod support {
  pub mod host;
}

use std::{
  cell::{Cell, OnceCell},
  collections::VecDeque,
  panic::{catch_unwind, resume_unwind, AssertUnwindSafe},
  sync::{
    mpsc::{self, Receiver, Sender},
    Arc, Mutex,
  },
  thread,
};

use fraktor_actor::kernel::{
  actor::{
    Actor, ActorContext,
    Logging::{Debug, LogEvent},
    Props,
  },
  actor_ref::ActorRef,
  actor_system::{ActorSystem, WeakActorSystem},
  event::{EventClass, EventStream},
  message::Message,
};
use no_std_reentry_verify::system_declaring;
use serde::Deserialize;
use support::host::{context, panic_text, ALREADY_BORROWED, HANG_LIMIT};

// The values of `last` in the model.
const TAKEN: i64 = 1;
const REUSED: i64 = 2;
const REFUSED: i64 = 3;
const RETURNED: i64 = 4;
const READ: i64 = 5;
const READ_REFUSED: i64 = 6;
const PUBLISHED: i64 = 7;
const CUT: i64 = 8;

const THREADS: usize = 2;
const SYSTEMS: usize = 2;
const MAX_DEPTH: usize = 3;
const UNWIND: &str = "the model unwinds this thread";
// The subscribers each system keeps for the publications of a run.
const SUBSCRIBERS: usize = 4;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct State {
  last: i64,
  last_thread: i64,
  last_system: i64,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Traces {
  same_thread_reentry_is_reused_test: Vec<State>,
  another_thread_is_refused_test: Vec<State>,
  reentry_through_another_system_test: Vec<State>,
  unwind_returns_the_permit_test: Vec<State>,
  interleaved_threads_test: Vec<State>,
  dead_letters_from_another_thread_test: Vec<State>,
  publication_drains_inside_a_receive_test: Vec<State>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct DeadLettersBorrowTraces {
  dead_letters_from_another_thread_test: Vec<State>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct PublicationWithoutReuseTraces {
  publication_drains_inside_a_receive_test: Vec<State>,
}

fn traces() -> Traces {
  itf::from_str(include_str!("execution_permit_traces.json")).expect("decode the execution permit traces")
}

/// One step of a run. Threads and systems count from 0 here, from 1 in the
/// model.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Step {
  Call { thread: usize, system: usize, entered: bool },
  Leave { thread: usize },
  Unwind { thread: usize },
  DeadLetters { thread: usize, system: usize, answered: bool },
  Publish { thread: usize, system: usize, drained: bool },
}

impl Step {
  fn of(state: &State) -> Self {
    let index = |value: i64| usize::try_from(value - 1).expect("the model counts from 1");
    let thread = index(state.last_thread);
    match state.last {
      | TAKEN | REUSED => Self::Call { thread, system: index(state.last_system), entered: true },
      | REFUSED => Self::Call { thread, system: index(state.last_system), entered: false },
      // An unwind returns like a leave, and names no system.
      | RETURNED if state.last_system == 0 => Self::Unwind { thread },
      | RETURNED => Self::Leave { thread },
      | READ | READ_REFUSED => {
        Self::DeadLetters { thread, system: index(state.last_system), answered: state.last == READ }
      },
      | PUBLISHED | CUT => Self::Publish { thread, system: index(state.last_system), drained: state.last == PUBLISHED },
      | other => panic!("no step leads to last = {other}"),
    }
  }

  const fn thread(self) -> usize {
    match self {
      | Self::Call { thread, .. }
      | Self::Leave { thread }
      | Self::Unwind { thread }
      | Self::DeadLetters { thread, .. }
      | Self::Publish { thread, .. } => thread,
    }
  }
}

/// What the replay asks a thread to do.
enum Command {
  /// Calls `run_one` on the system from inside an actor's `receive`, and
  /// waits there for the next commands until a `Leave`.
  Enter(usize),
  /// Calls `run_one` on the system and returns.
  Probe(usize),
  Leave,
  Unwind,
  /// Reads the dead letters of the system through the kept handle.
  DeadLetters(usize),
  /// Stops the next subscriber of the system and runs `run_until_idle`.
  Publish(usize),
  Finish,
}

/// What a thread saw.
#[derive(Debug, PartialEq, Eq)]
enum Seen {
  Entered,
  Returned,
  Refused,
  Left,
  Unwound,
  Read,
  Published,
  Cut,
  Panicked(String),
}

/// How the commands at one level of a thread's stack ended.
#[derive(Clone, Copy, Default)]
enum Exit {
  #[default]
  Nothing,
  Leave,
  Finish,
}

/// A host thread of the replay, with the actors whose `receive` holds each
/// of its calls: `frames[system][depth]`.
struct Worker {
  commands: Receiver<Command>,
  seen: Sender<Seen>,
  systems: Vec<WeakActorSystem>,
  kept: Vec<WeakActorSystem>,
  publications: Vec<Arc<Publications>>,
  frames: Vec<Vec<ActorRef>>,
  depth: Cell<usize>,
}

type Log = Arc<Mutex<Vec<String>>>;

/// The subscribers of one system's event stream that the publications stop,
/// and what its listener received.
struct Publications {
  subscribers: Mutex<VecDeque<ActorRef>>,
  log: Log,
}

/// Records the debug events of the event stream.
struct Listener {
  log: Log,
}

impl Actor for Listener {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) {
    if let Some(debug) = message.downcast_ref::<Debug>() {
      self.log.lock().expect("the listener's log").push(debug.message().to_string());
    }
  }
}

/// Keeps the handle `context.system()` gives it.
struct Keeper {
  slot: Arc<Mutex<Option<WeakActorSystem>>>,
}

impl Actor for Keeper {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) {
    *self.slot.lock().expect("the kept handle") = Some(context.system());
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) {}
}

#[derive(Clone, Copy, Debug)]
struct Notice;

/// Returns the handle an actor of `system` took before it stopped.
fn handle_of_a_stopped_actor(system: &mut ActorSystem) -> WeakActorSystem {
  let slot = Arc::new(Mutex::new(None));
  let keeper = system.actor_of(Props::new({
    let slot = Arc::clone(&slot);
    move || Keeper { slot: Arc::clone(&slot) }
  }));
  system.run_until_idle();
  system.stop(&keeper);
  system.run_until_idle();
  let kept = slot.lock().expect("the kept handle").take();
  kept.expect("the keeper started before it stopped")
}

/// Starts the unsubscriber of a debug event stream on `system`, with a
/// listener actor and [`SUBSCRIBERS`] subscribers for the publications.
fn publications_of(system: &mut ActorSystem) -> (EventStream, Arc<Publications>) {
  let stream = EventStream::new(system.downgrade(), true);
  stream.start_unsubscriber();
  let log = Log::default();
  let listener = system.actor_of(Props::new({
    let log = Arc::clone(&log);
    move || Listener { log: Arc::clone(&log) }
  }));
  assert!(stream.subscribe(Some(listener), EventClass::of::<Debug>()).expect("a listener"));
  let subscribers: VecDeque<ActorRef> = (0..SUBSCRIBERS).map(|_| system.actor_of(Props::empty())).collect();
  for subscriber in &subscribers {
    assert!(stream.subscribe(Some(subscriber.clone()), EventClass::of::<Notice>()).expect("a subscriber"));
  }
  system.run_until_idle();
  (stream, Arc::new(Publications { subscribers: Mutex::new(subscribers), log }))
}

thread_local! {
  static WORKER: OnceCell<Worker> = const { OnceCell::new() };
  static EXIT: Cell<Exit> = const { Cell::new(Exit::Nothing) };
}

/// The actor whose `receive` holds one call of the model on the stack.
struct Frame;

impl Actor for Frame {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) {
    WORKER.with(|worker| {
      let worker = worker.get().expect("a frame runs on a worker thread");
      worker.report(Seen::Entered);
      let exit = worker.serve();
      EXIT.with(|cell| cell.set(exit));
    });
  }
}

impl Worker {
  fn report(&self, seen: Seen) {
    self.seen.send(seen).expect("the replay listens");
  }

  /// Runs `run_one` on `system`, reporting a refusal as `Seen::Refused`
  /// and letting any other panic, as the model's unwind, go on.
  fn run_one(&self, system: usize) -> Option<bool> {
    match catch_unwind(AssertUnwindSafe(|| self.systems[system].run_one())) {
      | Ok(delivered) => Some(delivered),
      | Err(payload) => {
        let text = panic_text(payload);
        if text.contains(ALREADY_BORROWED) {
          self.report(Seen::Refused);
          None
        } else {
          resume_unwind(Box::new(text))
        }
      },
    }
  }

  /// Reads the dead letters through the handle of the stopped actor.
  fn read_dead_letters(&self, system: usize) -> Seen {
    match catch_unwind(AssertUnwindSafe(|| self.kept[system].dead_letters())) {
      | Ok(_) => Seen::Read,
      | Err(payload) => {
        let text = panic_text(payload);
        if text.contains(ALREADY_BORROWED) {
          Seen::Refused
        } else {
          resume_unwind(Box::new(text))
        }
      },
    }
  }

  /// Stops the next subscriber and drives the system until it is idle,
  /// answering whether the listener has the `unwatching` event of that
  /// subscriber by then.
  fn publish(&self, system: usize) -> Seen {
    let publications = &self.publications[system];
    let subscriber =
      publications.subscribers.lock().expect("the subscribers").pop_front().expect("a subscriber for each publication");
    let unwatching = format!("unwatching {}, since has no subscriptions", subscriber.path());
    let drive = catch_unwind(AssertUnwindSafe(|| {
      self.systems[system].stop(&subscriber);
      self.systems[system].run_until_idle();
    }));
    if let Err(payload) = drive {
      let text = panic_text(payload);
      if text.contains(ALREADY_BORROWED) {
        return Seen::Refused;
      }
      resume_unwind(Box::new(text));
    }
    if publications.log.lock().expect("the listener's log").contains(&unwatching) {
      Seen::Published
    } else {
      Seen::Cut
    }
  }

  /// Serves the commands at the current level of the stack.
  fn serve(&self) -> Exit {
    loop {
      match self.commands.recv().expect("the replay ends with Finish") {
        | Command::Probe(system) => {
          if self.run_one(system).is_some() {
            self.report(Seen::Returned);
          }
        },
        | Command::Enter(system) => {
          let depth = self.depth.get();
          self.frames[system][depth].tell("enter", self.systems[system].dead_letters());
          self.depth.set(depth + 1);
          EXIT.with(|cell| cell.set(Exit::Nothing));
          let ran = self.run_one(system);
          self.depth.set(depth);
          if ran.is_some() {
            match EXIT.with(Cell::take) {
              | Exit::Leave => self.report(Seen::Left),
              | Exit::Finish => return Exit::Finish,
              | Exit::Nothing => self.report(Seen::Returned),
            }
          }
        },
        | Command::DeadLetters(system) => self.report(self.read_dead_letters(system)),
        | Command::Publish(system) => self.report(self.publish(system)),
        | Command::Leave => return Exit::Leave,
        | Command::Unwind => resume_unwind(Box::new(UNWIND.to_string())),
        | Command::Finish => return Exit::Finish,
      }
    }
  }

  /// Serves the thread until `Finish`, starting over at the bottom of the
  /// stack after an unwind.
  fn run(self) {
    WORKER.with(|cell| {
      assert!(cell.set(self).is_ok(), "one worker per thread");
      let worker = cell.get().expect("just set");
      loop {
        match catch_unwind(AssertUnwindSafe(|| worker.serve())) {
          | Ok(Exit::Finish) => return,
          | Ok(_) => {
            worker.report(Seen::Panicked("left the bottom of the stack".to_string()));
            return;
          },
          | Err(payload) => {
            let text = panic_text(payload);
            worker.depth.set(0);
            if text == UNWIND {
              worker.report(Seen::Unwound);
            } else {
              worker.report(Seen::Panicked(text));
              return;
            }
          },
        }
      }
    });
  }
}

/// The first step of a run whose thread saw something other than what the
/// model says.
#[derive(Debug)]
struct Divergence {
  step: Step,
  wanted: Seen,
  seen: Seen,
}

/// Replays `states` and fails at the first step whose thread saw something
/// other than what the model says.
fn check(name: &str, states: &[State]) {
  if let Err(divergence) = replay(name, states) {
    panic!("{name}: {divergence:?}");
  }
}

/// Replays `states` up to the first step whose thread saw something other
/// than what the model says, and answers that step.
fn replay(name: &str, states: &[State]) -> Result<(), Divergence> {
  let steps: Vec<Step> = states.iter().skip(1).map(Step::of).collect();
  assert!(!steps.is_empty(), "{name}: the run takes no step");
  let mut systems: Vec<ActorSystem> =
    (0..SYSTEMS).map(|index| system_declaring(&format!("Permit{name}{index}"), context)).collect();
  let kept: Vec<WeakActorSystem> = systems.iter_mut().map(handle_of_a_stopped_actor).collect();
  let (_streams, publications): (Vec<EventStream>, Vec<Arc<Publications>>) =
    systems.iter_mut().map(publications_of).unzip();
  let (seen_sender, seen) = mpsc::channel();
  let mut commands = Vec::new();
  let mut workers = Vec::new();
  for _ in 0..THREADS {
    let frames: Vec<Vec<ActorRef>> = systems
      .iter_mut()
      .map(|system| (0..MAX_DEPTH).map(|_| system.actor_of(Props::new(|| Frame))).collect())
      .collect();
    let (command_sender, command_receiver) = mpsc::channel();
    let worker = Worker {
      commands: command_receiver,
      seen: seen_sender.clone(),
      systems: systems.iter().map(ActorSystem::downgrade).collect(),
      kept: kept.clone(),
      publications: publications.clone(),
      frames,
      depth: Cell::new(0),
    };
    commands.push(command_sender);
    workers.push(thread::spawn(move || worker.run()));
  }
  for system in &mut systems {
    system.run_until_idle();
  }
  let mut observed = Vec::new();
  let mut divergence = None;
  let mut index = 0;
  while index < steps.len() {
    let step = steps[index];
    // What the thread is asked to do, and what it must see: a call the model
    // takes or reuses enters its frame, or returns when it holds none; a
    // call the model refuses is refused at once.
    let (command, wanted) = match step {
      | Step::Call { thread, system, entered: true } => match steps.get(index + 1) {
        // A call left right away, or by the end of the run, needs no frame
        // on the stack: the leave is folded into it.
        | Some(next) if *next == (Step::Leave { thread }) => {
          index += 1;
          (Command::Probe(system), Seen::Returned)
        },
        | Some(_) => (Command::Enter(system), Seen::Entered),
        | None => (Command::Probe(system), Seen::Returned),
      },
      | Step::Call { system, entered: false, .. } => (Command::Probe(system), Seen::Refused),
      | Step::Leave { .. } => (Command::Leave, Seen::Left),
      | Step::Unwind { .. } => (Command::Unwind, Seen::Unwound),
      | Step::DeadLetters { system, answered, .. } => {
        (Command::DeadLetters(system), if answered { Seen::Read } else { Seen::Refused })
      },
      | Step::Publish { system, drained, .. } => {
        (Command::Publish(system), if drained { Seen::Published } else { Seen::Cut })
      },
    };
    commands[step.thread()].send(command).expect("the worker serves until Finish");
    let reply = seen.recv_timeout(HANG_LIMIT).unwrap_or_else(|_| panic!("{name}: {step:?} hung; so far {observed:?}"));
    if reply != wanted {
      divergence = Some(Divergence { step, wanted, seen: reply });
      break;
    }
    observed.push((step, reply));
    index += 1;
  }
  for command in &commands {
    command.send(Command::Finish).expect("the worker serves until Finish");
  }
  for worker in workers {
    worker.join().expect("a worker thread panicked");
  }
  divergence.map_or(Ok(()), Err)
}

#[test]
fn same_thread_reentry_is_reused() {
  check("SameThread", &traces().same_thread_reentry_is_reused_test);
}

#[test]
fn another_thread_is_refused() {
  check("OtherThread", &traces().another_thread_is_refused_test);
}

#[test]
fn reentry_through_another_system() {
  check("ThroughAnother", &traces().reentry_through_another_system_test);
}

#[test]
fn unwind_returns_the_permit() {
  check("Unwind", &traces().unwind_returns_the_permit_test);
}

#[test]
fn interleaved_threads() {
  check("Interleaved", &traces().interleaved_threads_test);
}

#[test]
fn a_handle_from_a_stopped_actor_reads_dead_letters_on_another_thread() {
  check("DeadLetters", &traces().dead_letters_from_another_thread_test);
}

#[test]
fn a_drain_inside_a_receive_delivers_what_its_publication_sent() {
  check("Publication", &traces().publication_drains_inside_a_receive_test);
}

// Negative control: the read of the dead letters goes through the permit, as
// before #430, so the model refuses the read from the thread that does not
// drive the system; fraktor-actor answers it.
#[test]
fn the_replay_rejects_a_read_of_dead_letters_through_the_permit() {
  let traces: DeadLettersBorrowTraces = itf::from_str(include_str!("execution_permit_dead_letters_borrow_traces.json"))
    .expect("decode the dead letters mutant");
  let divergence =
    replay("DeadLettersBorrow", &traces.dead_letters_from_another_thread_test).expect_err("the mutant is rejected");
  assert!(
    matches!(divergence.step, Step::DeadLetters { thread: 1, system: 0, answered: false })
      && divergence.seen == Seen::Read,
    "{divergence:?}"
  );
}

// Negative control: the second stage of a publication does not reuse the
// permit its thread holds (#688 C8), so the model cuts the drain inside the
// receive; fraktor-actor drains to the end.
#[test]
fn the_replay_rejects_a_publication_that_does_not_reuse_the_permit() {
  let traces: PublicationWithoutReuseTraces =
    itf::from_str(include_str!("execution_permit_publication_without_reuse_traces.json"))
      .expect("decode the publication mutant");
  let divergence = replay("PublicationWithoutReuse", &traces.publication_drains_inside_a_receive_test)
    .expect_err("the mutant is rejected");
  assert!(
    matches!(divergence.step, Step::Publish { thread: 0, system: 0, drained: false })
      && divergence.seen == Seen::Published,
    "{divergence:?}"
  );
}
