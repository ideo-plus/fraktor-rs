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

// Replays the runs of `specs/pipe_to_and_forward.qnt` (#1545) from the fixture
// `pipe_to_and_forward_traces.json` (written by scripts/quint_run_fixtures.py)
// on a real actor system.
//
// The actors have the spec's numbers: 0 is no sender (the dead letters), 1 an
// actor that counts the replies it gets (`OriginTell`), 2 the temporary handle
// of an `ask` (`OriginAsk`), 3 to 5 the forwarders of the chain, each
// forwarding to the next with `ActorRef::forward`, and 6 the replier, which
// answers a chain message to its sender and records every piped value or
// `Status` failure with its sender.
//
// The steps:
// - `startPipe(kind, sender)`: the replay notes the route and the sender.
// - `completePipeSuccessWith`, `completePipeFailureWith`: `pattern::pipe_to`
//   (or `pipe_to_selection` for an `ActorSelection` of the replier's path) of a
//   ready future with the value or the error, with the noted sender.
// - `sendTellChain(origin)`, `sendAskChain`: the chain message, told to the
//   first forwarder from the origin or asked of it. The system runs the whole
//   chain, so `forwardHopWith` and `replierReply` take no step of their own.
// - `stopActor(id)`: `ActorSystem::stop`.
//
// The replay compares when no pipe and no chain message is in flight in the
// model: the last delivery (its kind, sender and target), the dead letters
// (how many, and the sender of the last), the replies the origin got, and
// whether the ask completed.
//
// The negative control replays runs of four mutants of the spec, each taking
// one defect's branch on the steps the spec runs with "none": `forward` sends
// with the forwarder as the sender, a failed future sends nothing or sends its
// error without `Status::failure`, and a piped value goes out with no sender.
// The system must reject each at a step it compares.

use core::error::Error;
use core::fmt;
use core::future::{ready, Future};
use core::pin::pin;
use core::task::{Context, Poll, Waker};
use std::sync::{Arc, Mutex};

use fraktor_actor::adaptor::{attach_wait_driver, ChannelBoundary};
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, DeadLetter, Props, Status};
use fraktor_actor_kernel::kernel::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::pattern::{pipe_to, pipe_to_selection, AskFuture};
use serde::Deserialize;

const NO_SENDER: i64 = 0;
const ORIGIN_TELL: i64 = 1;
const ORIGIN_ASK: i64 = 2;
const FORWARDERS: [i64; 3] = [3, 4, 5];
const REPLIER: i64 = 6;
const VALUE: i32 = 42;

#[derive(Debug)]
struct Failed;

impl fmt::Display for Failed {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str("failed")
  }
}

impl Error for Failed {}

/// The message the chain carries to the replier.
#[derive(Clone, Copy)]
struct Chain;

/// A message one of the actors received, by the spec's numbers.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
struct Delivery {
  kind: Kind,
  sender: i64,
  target: i64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
enum Kind {
  None,
  Value,
  StatusFailure,
  RawError,
}

const EMPTY: Delivery = Delivery { kind: Kind::None, sender: NO_SENDER, target: NO_SENDER };

/// What the actors and the replay share.
#[derive(Default)]
struct Shared {
  /// The actor references by the spec's numbers, once they exist.
  refs: Mutex<Vec<(i64, ActorRef)>>,
  /// The deliveries the replier and the origin received, in order.
  deliveries: Mutex<Vec<Delivery>>,
  /// Whether the replier received a chain message.
  chain_reached: Mutex<bool>,
  /// The senders of the dead letters, in order.
  dead_letters: Mutex<Vec<i64>>,
}

impl Shared {
  fn id_of(&self, actor: &ActorRef) -> i64 {
    self.refs.lock().unwrap().iter().find(|(_, known)| known == actor).map_or(-1, |(id, _)| *id)
  }

  fn record(&self, kind: Kind, sender: &ActorRef, target: i64) {
    let sender = self.id_of(sender);
    self.deliveries.lock().unwrap().push(Delivery { kind, sender, target });
  }
}

struct Replier(Arc<Shared>);

impl Actor for Replier {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) {
    if message.is::<Chain>() {
      *self.0.chain_reached.lock().unwrap() = true;
      // The sender of the chain message is the ask's handle when the chain
      // was asked; it gets the spec's number 2 the first time it is seen.
      let sender = context.sender();
      if self.0.id_of(&sender) == -1 {
        self.0.refs.lock().unwrap().push((ORIGIN_ASK, sender.clone()));
      }
      sender.tell(message, context.self_ref());
    } else if message.is::<i32>() {
      self.0.record(Kind::Value, &context.sender(), REPLIER);
    } else if message.downcast_ref::<Status>().is_some_and(|status| status.cause().is_some()) {
      self.0.record(Kind::StatusFailure, &context.sender(), REPLIER);
    } else {
      self.0.record(Kind::RawError, &context.sender(), REPLIER);
    }
  }
}

struct Forwarder(ActorRef);

impl Actor for Forwarder {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) {
    self.0.forward(message, context);
  }
}

struct Origin(Arc<Shared>);

impl Actor for Origin {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) {
    if message.is::<Chain>() {
      self.0.record(Kind::Value, &context.sender(), ORIGIN_TELL);
    }
  }
}

struct DeadLetterCounter(Arc<Shared>);

impl Actor for DeadLetterCounter {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) {
    if let Some(letter) = message.downcast_ref::<DeadLetter>() {
      let sender = self.0.id_of(letter.sender());
      self.0.dead_letters.lock().unwrap().push(sender);
    }
  }
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Row {
  action: String,
  pipe_pending: bool,
  fwd_hop: i64,
  last_delivery: Delivery,
  dead_letters: i64,
  last_dead_letter_sender: i64,
  origin_tell_replies: i64,
  ask_completed: bool,
}

#[derive(Debug, PartialEq, Eq)]
struct Observed {
  last_delivery: Delivery,
  dead_letters: i64,
  last_dead_letter_sender: i64,
  origin_tell_replies: i64,
  ask_completed: bool,
}

impl Row {
  fn expected(&self) -> Observed {
    Observed {
      last_delivery: self.last_delivery,
      dead_letters: self.dead_letters,
      last_dead_letter_sender: self.last_dead_letter_sender,
      origin_tell_replies: self.origin_tell_replies,
      ask_completed: self.ask_completed,
    }
  }

  fn name(&self) -> &str {
    self.action.split('(').next().unwrap_or(&self.action)
  }

  fn arguments(&self) -> Vec<&str> {
    self
      .action
      .split_once('(')
      .map_or("", |(_, rest)| rest.trim_end_matches(')'))
      .split(',')
      .map(|argument| argument.trim().trim_matches('"'))
      .filter(|argument| !argument.is_empty())
      .collect()
  }
}

fn actor_id(name: &str) -> i64 {
  match name {
    | "NoSender" => NO_SENDER,
    | "OriginTell" => ORIGIN_TELL,
    | "OriginAsk" => ORIGIN_ASK,
    | "Forwarder1" => FORWARDERS[0],
    | "Forwarder2" => FORWARDERS[1],
    | "Forwarder3" => FORWARDERS[2],
    | "Replier" => REPLIER,
    | other => panic!("unknown actor `{other}`"),
  }
}

/// Runs `future` once; the replay pipes only ready futures.
fn finish(future: impl Future<Output = ()>) {
  let poll = pin!(future).poll(&mut Context::from_waker(Waker::noop()));
  assert_eq!(poll, Poll::Ready(()), "a ready future pipes at once");
}

struct World {
  system: ActorSystem,
  shared: Arc<Shared>,
  replier: ActorRef,
  first: ActorRef,
  /// The route and the sender of the pipe `startPipe` noted.
  pipe: Option<(String, i64)>,
  ask: Option<AskFuture>,
  /// The last delivery of the model's sense: the delivery the last pipe or
  /// reply made, or none when it went to the dead letters.
  last_delivery: Delivery,
}

impl World {
  fn new() -> Self {
    let mut system = ActorSystem::new("PipeToAndForwardMbt", Arc::new(ChannelBoundary::new()));
    attach_wait_driver(&system);
    let shared = Arc::new(Shared::default());
    let dead = {
      let shared = Arc::clone(&shared);
      system.actor_of(Props::new(move || DeadLetterCounter(Arc::clone(&shared))))
    };
    system.event_stream().subscribe(Some(dead), EventClass::of::<DeadLetter>());
    let replier = {
      let shared = Arc::clone(&shared);
      system.actor_of(Props::new(move || Replier(Arc::clone(&shared))))
    };
    let origin = {
      let shared = Arc::clone(&shared);
      system.actor_of(Props::new(move || Origin(Arc::clone(&shared))))
    };
    let mut next = replier.clone();
    let mut forwarders = Vec::new();
    for id in FORWARDERS.iter().rev() {
      let forward_to = next.clone();
      next = system.actor_of(Props::new(move || Forwarder(forward_to.clone())));
      forwarders.push((*id, next.clone()));
    }
    {
      let mut refs = shared.refs.lock().unwrap();
      refs.push((NO_SENDER, system.dead_letters()));
      refs.push((ORIGIN_TELL, origin));
      refs.push((REPLIER, replier.clone()));
      refs.extend(forwarders);
    }
    system.run_until_idle();
    Self { system, shared, replier, first: next, pipe: None, ask: None, last_delivery: EMPTY }
  }

  fn actor(&self, id: i64) -> ActorRef {
    let refs = self.shared.refs.lock().unwrap();
    refs.iter().find(|(known, _)| *known == id).map(|(_, actor)| actor.clone()).unwrap_or_else(|| {
      panic!("actor {id} is not known yet");
    })
  }

  /// The deliveries this step makes, from the deliveries recorded before it.
  fn made_since(&self, before: usize) -> Option<Delivery> {
    self.shared.deliveries.lock().unwrap()[before..].last().copied()
  }

  fn complete_pipe(&mut self, failure: bool) {
    let (route, sender) = self.pipe.take().expect("a pipe was started");
    let sender = self.actor(sender);
    let before = self.shared.deliveries.lock().unwrap().len();
    let result = if failure { Err(Failed) } else { Ok(VALUE) };
    if route == "ActorSelection" {
      let selection = self.system.actor_selection(&self.replier.path());
      finish(pipe_to_selection(ready(result), &selection, sender));
    } else {
      finish(pipe_to(ready(result), &self.replier, sender));
    }
    self.system.run_until_idle();
    self.last_delivery = self.made_since(before).unwrap_or(EMPTY);
  }

  fn send_chain(&mut self, origin: Option<i64>) {
    let before = self.shared.deliveries.lock().unwrap().len();
    *self.shared.chain_reached.lock().unwrap() = false;
    match origin {
      | Some(origin) => self.first.tell(Chain, self.actor(origin)),
      | None => self.ask = Some(self.first.ask(Chain)),
    }
    self.system.run_until_idle();
    if *self.shared.chain_reached.lock().unwrap() {
      let ask_reply = self.ask.as_ref().is_some_and(AskFuture::is_completed) && origin.is_none();
      self.last_delivery = match self.made_since(before) {
        | Some(delivery) => delivery,
        | None if ask_reply => Delivery { kind: Kind::Value, sender: REPLIER, target: ORIGIN_ASK },
        | None => EMPTY,
      };
    }
  }

  fn apply(&mut self, row: &Row) {
    let arguments = row.arguments();
    match (row.name(), arguments.as_slice()) {
      | ("init" | "forwardHopWith" | "replierReply", _) => {},
      | ("startPipe", [route, sender]) => self.pipe = Some((route.to_string(), actor_id(sender))),
      | ("completePipeSuccessWith", _) => self.complete_pipe(false),
      | ("completePipeFailureWith", _) => self.complete_pipe(true),
      | ("sendTellChain", [origin]) => self.send_chain(Some(actor_id(origin))),
      | ("sendAskChain", _) => self.send_chain(None),
      | ("stopActor", [id]) => {
        let actor = self.actor(actor_id(id));
        self.system.stop(&actor);
        self.system.run_until_idle();
      },
      | (other, _) => panic!("unexpected step `{other}` in `{}`", row.action),
    }
  }

  fn observe(&self) -> Observed {
    let dead_letters = self.shared.dead_letters.lock().unwrap();
    let deliveries = self.shared.deliveries.lock().unwrap();
    Observed {
      last_delivery: self.last_delivery,
      dead_letters: dead_letters.len() as i64,
      last_dead_letter_sender: dead_letters.last().copied().unwrap_or(NO_SENDER),
      origin_tell_replies: deliveries.iter().filter(|delivery| delivery.target == ORIGIN_TELL).count() as i64,
      ask_completed: self.ask.as_ref().is_some_and(AskFuture::is_completed),
    }
  }
}

impl Drop for World {
  fn drop(&mut self) {
    drop(self.system.terminate());
    self.system.run_until_idle();
  }
}

/// The first step at which the system differs from the run: its index, its
/// action, what the run expects, and what the system shows.
type Departure = Box<(usize, String, Observed, Observed)>;

fn replay(rows: &[Row]) -> Result<(), Departure> {
  let mut world = World::new();
  for (index, row) in rows.iter().enumerate() {
    world.apply(row);
    if row.pipe_pending || row.fwd_hop != 0 {
      continue;
    }
    let observed = world.observe();
    if observed != row.expected() {
      return Err(Box::new((index, row.action.clone(), row.expected(), observed)));
    }
  }
  Ok(())
}

/// The runs of a fixture; a mutant keeps only the runs it changes.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Runs {
  pipe_to_actor_ref_success_and_sender_test: Option<Vec<Row>>,
  pipe_to_actor_ref_failure_test: Option<Vec<Row>>,
  pipe_to_selection_success_failure_and_sender_test: Option<Vec<Row>>,
  pipe_to_stopped_target_dead_letters_test: Option<Vec<Row>>,
  forward_on_tell_test: Option<Vec<Row>>,
  forward_on_ask_with_pipe_to_test: Option<Vec<Row>>,
  all_actions_reachable_test: Option<Vec<Row>>,
}

fn runs(json: &str) -> Vec<(&'static str, Vec<Row>)> {
  let runs: Runs = itf::from_str(json).expect("decode the pipe to and forward traces");
  [
    ("pipeToActorRefSuccessAndSenderTest", runs.pipe_to_actor_ref_success_and_sender_test),
    ("pipeToActorRefFailureTest", runs.pipe_to_actor_ref_failure_test),
    ("pipeToSelectionSuccessFailureAndSenderTest", runs.pipe_to_selection_success_failure_and_sender_test),
    ("pipeToStoppedTargetDeadLettersTest", runs.pipe_to_stopped_target_dead_letters_test),
    ("forwardOnTellTest", runs.forward_on_tell_test),
    ("forwardOnAskWithPipeToTest", runs.forward_on_ask_with_pipe_to_test),
    ("allActionsReachableTest", runs.all_actions_reachable_test),
  ]
  .into_iter()
  .filter_map(|(name, rows)| rows.map(|rows| (name, rows)))
  .collect()
}

#[test]
fn pipe_to_and_forward_replays_the_runs() {
  let runs = runs(include_str!("pipe_to_and_forward_traces.json"));
  assert_eq!(runs.len(), 7, "the fixture holds every positive run");
  for (run, rows) in runs {
    if let Err(departure) = replay(&rows) {
      panic!("{run}: {departure:?}");
    }
  }
}

#[test]
fn pipe_to_and_forward_rejects_each_mutant() {
  for (mutant, json) in [
    ("forward_overwrites_sender", include_str!("pipe_to_and_forward_forward_overwrites_sender_traces.json")),
    ("pipe_drops_failure", include_str!("pipe_to_and_forward_pipe_drops_failure_traces.json")),
    ("pipe_raw_failure", include_str!("pipe_to_and_forward_pipe_raw_failure_traces.json")),
    ("pipe_drops_sender", include_str!("pipe_to_and_forward_pipe_drops_sender_traces.json")),
  ] {
    let runs = runs(json);
    assert!(!runs.is_empty(), "{mutant}: the fixture holds runs of the mutant");
    for (run, rows) in runs {
      // Each mutant departs in the delivery it changes; the dead letters
      // follow the run.
      match replay(&rows) {
        | Err(departure)
          if departure.2.last_delivery != departure.3.last_delivery
            && departure.2.dead_letters == departure.3.dead_letters => {},
        | Err(departure) => panic!("{mutant} {run}: departs elsewhere: {departure:?}"),
        | Ok(()) => panic!("{mutant} {run}: the system follows the mutant"),
      }
    }
  }
}
