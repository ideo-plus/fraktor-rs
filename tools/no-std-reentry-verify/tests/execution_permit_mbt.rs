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

mod support {
  pub mod host;
}

use std::{
  cell::{Cell, OnceCell},
  panic::{catch_unwind, resume_unwind, AssertUnwindSafe},
  sync::mpsc::{self, Receiver, Sender},
  thread,
};

use fraktor_actor::kernel::{
  actor::{Actor, ActorContext, Props},
  actor_ref::ActorRef,
  actor_system::{ActorSystem, WeakActorSystem},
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
const UNWOUND: i64 = 5;

const THREADS: usize = 2;
const SYSTEMS: usize = 2;
const MAX_DEPTH: usize = 3;
const UNWIND: &str = "the model unwinds this thread";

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
}

impl Step {
  fn of(state: &State) -> Self {
    let index = |value: i64| usize::try_from(value - 1).expect("the model counts from 1");
    let thread = index(state.last_thread);
    match state.last {
      | TAKEN | REUSED => Self::Call { thread, system: index(state.last_system), entered: true },
      | REFUSED => Self::Call { thread, system: index(state.last_system), entered: false },
      | RETURNED => Self::Leave { thread },
      | UNWOUND => Self::Unwind { thread },
      | other => panic!("no step leads to last = {other}"),
    }
  }

  const fn thread(self) -> usize {
    match self {
      | Self::Call { thread, .. } | Self::Leave { thread } | Self::Unwind { thread } => thread,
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
  seen:     Sender<Seen>,
  systems:  Vec<WeakActorSystem>,
  frames:   Vec<Vec<ActorRef>>,
  depth:    Cell<usize>,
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

/// What the implementation must show for `step`, seen as `seen`: a call the
/// model takes or reuses enters its frame, or returns when it holds none; a
/// call the model refuses is refused at once.
fn expected(step: Step, seen: &Seen) -> Seen {
  match step {
    | Step::Call { entered: false, .. } => Seen::Refused,
    | Step::Call { entered: true, .. } if *seen == Seen::Returned => Seen::Returned,
    | Step::Call { entered: true, .. } => Seen::Entered,
    | Step::Leave { .. } => Seen::Left,
    | Step::Unwind { .. } => Seen::Unwound,
  }
}

/// Replays `states` and fails at the first step whose thread saw something
/// other than what the model says.
fn check(name: &str, states: &[State]) {
  let steps: Vec<Step> = states.iter().skip(1).map(Step::of).collect();
  assert!(!steps.is_empty(), "{name}: the run takes no step");
  let mut systems: Vec<ActorSystem> =
    (0..SYSTEMS).map(|index| system_declaring(&format!("Permit{name}{index}"), context)).collect();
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
  let mut index = 0;
  while index < steps.len() {
    let step = steps[index];
    let command = match step {
      | Step::Call { thread, system, entered: true } => match steps.get(index + 1) {
        // A call left right away, or by the end of the run, needs no frame
        // on the stack: the leave is folded into it.
        | Some(next) if *next == (Step::Leave { thread }) => {
          index += 1;
          Command::Probe(system)
        },
        | Some(_) => Command::Enter(system),
        | None => Command::Probe(system),
      },
      | Step::Call { system, entered: false, .. } => Command::Probe(system),
      | Step::Leave { .. } => Command::Leave,
      | Step::Unwind { .. } => Command::Unwind,
    };
    commands[step.thread()].send(command).expect("the worker serves until Finish");
    let reply = seen.recv_timeout(HANG_LIMIT).unwrap_or_else(|_| panic!("{name}: {step:?} hung; so far {observed:?}"));
    let wanted = expected(step, &reply);
    observed.push((step, reply));
    assert_eq!(observed.last().map(|(_, seen)| seen), Some(&wanted), "{name}: {step:?}; replay so far {observed:?}");
    index += 1;
  }
  for command in &commands {
    command.send(Command::Finish).expect("the worker serves until Finish");
  }
  for worker in workers {
    worker.join().expect("a worker thread panicked");
  }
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
