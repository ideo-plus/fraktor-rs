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

// Property-based tests of `TestActorRef` (docs/design/issue-182-test-actor-ref.md
// section 6). P3 lives in test_actor_ref_value_test.rs, where it can
// inspect the private handle.
//
// These are not ported from a Pekko test file and are not counted in the
// ledger. Each property draws its inputs from a fixed-seed SplitMix64, so a
// failure repeats, and every failure message names the seed and the case. They
// check the invariants of section 4 (I1 to I11) that the ported cases cannot
// reach on their own.
//
// Where a property cannot observe a value the design names, the reason is
// written next to it:
// - P1 checks the parent and name conditions (I1, I8, I9) through the parent
//   path the created actor reports, and through what the `in_context` child
//   reports, so the check does not depend on the system's name.
// - P6 cannot read the number of queued messages: no public entry reports a
//   mailbox's length. The property checks the order instead: after the direct
//   receive, the queued messages are echoed in the order they were sent, and
//   the actor handled exactly one more message than it was queued.

use core::any::Any;
use std::panic::{self, AssertUnwindSafe};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::ThreadId;
use std::time::{Duration, Instant};

use fraktor_actor::kernel::actor::test_support::ActorHandle;
use fraktor_actor::kernel::actor::{
  Actor, ActorContext, ActorCreationError, DeadLetter, Kill, NotInfluenceReceiveTimeout, Props, ReceiveTimeout,
  ReceiveTimeoutSetting,
};
use fraktor_actor::kernel::actor_path::ActorPath;
use fraktor_actor::kernel::actor_ref::ActorRef;
use fraktor_actor::kernel::actor_system::ActorSystem;
use fraktor_actor::kernel::dispatch::{DispatcherConfig, DispatcherKind, DEFAULT_DISPATCHER_ID};
use fraktor_actor::kernel::event::EventClass;
use fraktor_actor::kernel::message::Message;
use fraktor_actor::kernel::supervision::SupervisorStrategy;
use fraktor_actor::kernel::Clock;
use fraktor_testkit::default_timeout::DefaultTimeout;
use fraktor_testkit::event_filter::EventFilter;
use fraktor_testkit::fraktorspec::FraktorSpec;
use fraktor_testkit::test_actor_ref::{TestActorRef, CALLING_THREAD_DISPATCHER_ID};

const SPEC_SYSTEM_NAME: &str = "TestActorRefPropertyTest";
const SEED: u64 = 0x0182_0000_C0FF_EE01;

// ---------------------------------------------------------------------------
// Inputs

struct SplitMix64 {
  state: u64,
}

impl SplitMix64 {
  fn new(seed: u64) -> Self {
    Self { state: seed }
  }

  fn next_u64(&mut self) -> u64 {
    self.state = self.state.wrapping_add(0x9E37_79B9_7F4A_7C15);
    let mut z = self.state;
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
  }

  fn below(&mut self, bound: u64) -> u64 {
    self.next_u64() % bound
  }

  fn chance(&mut self, percent: u64) -> bool {
    self.below(100) < percent
  }

  fn pick<T: Copy>(&mut self, items: &[T]) -> T {
    items[self.below(items.len() as u64) as usize]
  }
}

// ---------------------------------------------------------------------------
// Helpers

fn user_guardian_path() -> ActorPath {
  ActorPath::from_string(&format!("pekko://{SPEC_SYSTEM_NAME}")).expect("the root path parses").with_child("user")
}

fn resolve(system: &ActorSystem, path: &ActorPath) -> ActorRef {
  system.resolve_actor_ref(path)
}

/// Original: `assertThread()`. A message handled off the test's thread is
/// recorded, so a case can check none was.
type OtherThread = Arc<Mutex<Option<ThreadId>>>;

fn record_off_test_thread(cell: &(ThreadId, OtherThread)) {
  let (test_thread, other_thread) = cell;
  let current = std::thread::current().id();
  if current != *test_thread {
    *other_thread.lock().unwrap() = Some(current);
  }
}

fn assert_thread(cell: &(ThreadId, OtherThread)) {
  let (test_thread, other_thread) = cell;
  let recorded = *other_thread.lock().unwrap();
  assert!(recorded.is_none() || recorded == Some(*test_thread), "a message was handled on another thread");
}

fn new_cell() -> (ThreadId, OtherThread) {
  (std::thread::current().id(), Arc::new(Mutex::new(None)))
}

/// An actor that handles nothing, for the supervisors and the dispatcher cases.
struct Idle;

impl Actor for Idle {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) {}
}

/// An actor that records, for the companion object's observation, the handle
/// it saw as itself in `pre_start` (section 1, note 9).
#[derive(Clone)]
struct SeenSelf {
  self_ref: ActorRef,
}

struct SeenActor {
  seen: Arc<Mutex<Option<SeenSelf>>>,
}

impl SeenActor {
  fn new(seen: &Arc<Mutex<Option<SeenSelf>>>) -> Self {
    Self { seen: seen.clone() }
  }
}

impl Actor for SeenActor {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) {
    *self.seen.lock().unwrap() = Some(SeenSelf { self_ref: context.self_ref() });
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) {}

  fn underlying_snapshot(&self) -> Option<Box<dyn Any + Send + Sync>> {
    let seen = self.seen.lock().unwrap().clone();
    seen.map(|seen| Box::new(seen) as Box<dyn Any + Send + Sync>)
  }
}

// ---------------------------------------------------------------------------
// P1: creation below a supervisor, under a name (I1, I8, I9)

#[derive(Clone, Copy, Debug)]
enum ParentKind {
  Guardian,
  GuardianExplicit,
  StartedActor,
  TestActor,
}

fn random_parent(rng: &mut SplitMix64) -> ParentKind {
  rng.pick(&[
    ParentKind::Guardian,
    ParentKind::Guardian,
    ParentKind::GuardianExplicit,
    ParentKind::StartedActor,
    ParentKind::TestActor,
  ])
}

/// A name P1 draws: a reused name, a name that starts with `$`, a long name,
/// the empty name, or a fresh name.
///
/// `$` and the empty name are refused by `ActorPath::validate_path_element`;
/// the reused name is in use before the case runs. A wildcard is not drawn,
/// because `*` is one of the characters a path element may hold, so the
/// kernel accepts it and the design's "wildcard" is a legal name.
fn random_name(rng: &mut SplitMix64, reused: &str) -> String {
  match rng.below(6) {
    | 0 => reused.to_string(),
    | 1 => "$refused".to_string(),
    | 2 => "x".repeat(200),
    | 3 => format!("long{}", "y".repeat(150)),
    | 4 => String::new(),
    | _ => format!("n{}", rng.below(10_000)),
  }
}

/// Whether `name` is one the kernel accepts below the case's supervisor: the
/// empty name and a leading `$` are refused everywhere, and the reused name is
/// refused only below the guardian, where the case occupies it.
fn name_is_accepted(name: &str, reused: &str, parent: ParentKind) -> bool {
  let reused_here = matches!(parent, ParentKind::Guardian | ParentKind::GuardianExplicit) && name == reused;
  !name.is_empty() && !name.starts_with('$') && !reused_here
}

#[test]
fn p1_a_creation_lands_below_the_supervisor_under_the_name() {
  let mut rng = SplitMix64::new(SEED);
  for case in 0..40u64 {
    let parent_kind = random_parent(&mut rng);
    let reused = format!("reused{case}");
    let name = random_name(&mut rng, &reused);
    let accepted = name_is_accepted(&name, &reused, parent_kind);
    let context = format!("seed {SEED:#x} case {case} parent {parent_kind:?} name {name:?}");

    let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
    let guardian = resolve(spec.system(), &user_guardian_path());
    // The name is in use below the guardian before the case runs, so the reused
    // draw is refused there.
    let _occupant = spec.system_mut().actor_of_named(Props::new(|| Idle), &reused).expect("the first name is free");
    let (parent, parent_path) = match parent_kind {
      | ParentKind::Guardian | ParentKind::GuardianExplicit => (guardian.clone(), guardian.path().clone()),
      | ParentKind::StartedActor => {
        let parent = spec.system_mut().actor_of(Props::new(|| Idle));
        // A supervisor must have started: the actor starts in the run that
        // handles its `Create`, so the system is driven before the child.
        spec.system_mut().run_until_idle();
        (parent.clone(), parent.path().clone())
      },
      | ParentKind::TestActor => {
        let parent = spec.test_actor();
        // A supervisor must have started. The test actor starts on the run
        // that handles its first message, so a message is sent through it and
        // its reply is read before the child is made.
        parent.tell("start", parent.clone());
        spec.system_mut().run_until_idle();
        spec.expect_msg("start");
        (resolve(spec.system(), &parent.path().clone()), parent.path().clone())
      },
    };

    let seen = Arc::new(Mutex::new(None));
    // Omitting the supervisor and naming the `/user` guardian are the same
    // creation: both place the actor directly below the guardian.
    let created = if matches!(parent_kind, ParentKind::Guardian) {
      let seen = seen.clone();
      TestActorRef::with_name(spec.system_mut(), move || SeenActor::new(&seen), &name)
    } else {
      let seen = seen.clone();
      TestActorRef::with_supervisor_and_name(spec.system_mut(), move || SeenActor::new(&seen), &parent, &name)
    };

    match created {
      | Ok(reference) => {
        assert!(accepted, "{context}: a name the kernel should refuse was accepted");
        assert_eq!(reference.name(), name, "{context}: the actor was started under another name");
        assert_eq!(reference.actor_ref().path().parent(), parent_path, "{context}: the actor has another parent");
        assert_eq!(reference.supervisor(), parent, "{context}: the reported supervisor is not the one asked for");
        // I1: the reference of the parent path resolves to the supervisor.
        assert_eq!(resolve(spec.system(), &reference.actor_ref().path().parent()), parent, "{context}");
        let snapshot: SeenSelf = reference.underlying_snapshot();
        assert_eq!(snapshot.self_ref, reference.actor_ref(), "{context}: the actor saw another reference");
        assert_eq!(snapshot.self_ref.path().parent(), parent_path, "{context}: the actor saw another parent");
      },
      | Err(_) => {
        assert!(!accepted, "{context}: a name the kernel should accept was refused");
        // A refusal leaves the supervisor and its other children as they were.
        assert_eq!(resolve(spec.system(), &parent_path), parent, "{context}: a refusal changed the supervisor");
      },
    }
    spec.terminate();
  }
}

/// Builds a nested `TestActorRef` from the parent's `pre_start`, with the
/// supervisor and name the case draws, and answers the ask with it. This is
/// the `in_context` observation of I9.
struct NestedInContext {
  supervisor: Option<ActorRef>,
  name: Option<String>,
  nested: Option<ActorRef>,
}

impl Actor for NestedInContext {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) {
    let supervisor = self.supervisor.clone();
    let name = self.name.clone();
    let nested = TestActorRef::in_context(context, Props::new(|| Idle), supervisor.as_ref(), name.as_deref())
      .expect("the nested actor starts");
    self.nested = Some(nested.actor_ref());
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, _message: Message) {
    let sender = context.sender();
    match self.nested.as_ref() {
      | Some(nested) => context.tell(&sender, nested.clone()),
      | None => panic!("the nested actor was not built"),
    }
  }
}

#[test]
fn p1_in_context_builds_below_the_supervisor_it_is_given() {
  let mut rng = SplitMix64::new(SEED ^ 0x11);
  for case in 0..16u64 {
    let give_supervisor = rng.chance(50);
    let give_name = rng.chance(50);
    let context = format!("seed {SEED:#x} case {case} supervisor {give_supervisor} name {give_name}");

    let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
    let guardian = resolve(spec.system(), &user_guardian_path());
    let supervisor = if give_supervisor {
      let started = spec.system_mut().actor_of(Props::new(|| Idle));
      Some(resolve(spec.system(), &started.path().clone()))
    } else {
      None
    };
    let name = if give_name { Some(format!("inContext{case}")) } else { None };
    let outer = TestActorRef::from_props(
      spec.system_mut(),
      Props::new({
        let supervisor = supervisor.clone();
        let name = name.clone();
        move || NestedInContext { supervisor: supervisor.clone(), name: name.clone(), nested: None }
      }),
    );
    let reply = outer.actor_ref().ask("any").await_result(DefaultTimeout::timeout(spec.system()).duration());
    let nested = reply.downcast_ref::<ActorRef>().cloned().expect("the reply is an ActorRef");

    let expected_parent = supervisor.clone().unwrap_or_else(|| guardian.clone());
    assert_eq!(nested.path().parent(), expected_parent.path(), "{context}: the child has another parent");
    assert_eq!(resolve(spec.system(), &nested.path().parent()), expected_parent, "{context}");
    if let Some(name) = &name {
      assert_eq!(nested.path().name(), name, "{context}: the child has another name");
    }
    assert_ne!(nested, outer.actor_ref(), "{context}: the child is the outer actor");
    spec.terminate();
  }
}

// ---------------------------------------------------------------------------
// P2: a random message sequence against an actor that publishes its state
// (I4, I5)

/// Counts the strings it has seen and adds the numbers it has seen. `"add"`
/// switches it to adding, `"count"` back to counting; `"wait"` stashes the
/// message being handled and `"go"` returns the stashed messages to the front
/// of the mailbox, after the one being handled.
struct StateActor {
  count: i64,
  sum: i64,
  counting: bool,
}

impl StateActor {
  fn new() -> Self {
    Self { count: 0, sum: 0, counting: true }
  }
}

impl Actor for StateActor {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) {
    if let Some(text) = message.downcast_ref::<&'static str>() {
      match *text {
        | "count" => {
          self.counting = true;
          return;
        },
        | "add" => {
          self.counting = false;
          return;
        },
        | "wait" => {
          context.stash();
          return;
        },
        | "go" => {
          context.unstash_all();
          return;
        },
        | _ => {
          if self.counting {
            self.count += 1;
          }
          return;
        },
      }
    }
    if let Some(value) = message.downcast_ref::<i64>() {
      self.sum += value;
    }
  }

  fn underlying_snapshot(&self) -> Option<Box<dyn Any + Send + Sync>> {
    Some(Box::new((self.count, self.sum)))
  }
}

#[derive(Clone, Copy, Debug)]
enum P2Step {
  Text,
  Number(i64),
  Add,
  Count,
  Wait,
  Go,
}

/// The model of a sequence: it runs the same queue the actor's mailbox runs.
/// A `"wait"` stashes the message being handled, and a `"go"` returns the
/// stashed messages to the front of the queue, before the ones still queued.
#[derive(Default)]
struct P2Model {
  count: i64,
  sum: i64,
  counting: bool,
  stashed: Vec<P2Step>,
  queued: std::collections::VecDeque<P2Step>,
}

impl P2Model {
  fn new() -> Self {
    Self { count: 0, sum: 0, counting: true, stashed: Vec::new(), queued: std::collections::VecDeque::new() }
  }

  fn handle(&mut self, step: P2Step) {
    match step {
      | P2Step::Text => {
        if self.counting {
          self.count += 1;
        }
      },
      | P2Step::Number(value) => self.sum += value,
      | P2Step::Add => self.counting = false,
      | P2Step::Count => self.counting = true,
      | P2Step::Wait => self.stashed.push(step),
      | P2Step::Go => {
        for stashed in self.stashed.drain(..).rev() {
          self.queued.push_front(stashed);
        }
      },
    }
  }

  /// Sends the next step, then handles everything the queue now holds: the
  /// actor drains its mailbox the same way before the case reads the state.
  fn send(&mut self, step: P2Step) {
    self.queued.push_back(step);
    while let Some(next) = self.queued.pop_front() {
      // `go` returns the stashed steps to the front, so the queue shrinks
      // and grows again in the same order the actor sees.
      self.handle(next);
    }
  }
}

fn random_p2_step(rng: &mut SplitMix64) -> P2Step {
  match rng.below(8) {
    | 0..=2 => P2Step::Text,
    | 3 | 4 => P2Step::Number(rng.below(21) as i64 - 10),
    | 5 => {
      if rng.chance(50) {
        P2Step::Add
      } else {
        P2Step::Count
      }
    },
    | 6 => P2Step::Wait,
    | _ => P2Step::Go,
  }
}

fn tell_step(reference: &TestActorRef, step: P2Step, sender: &ActorRef) {
  match step {
    | P2Step::Text => reference.tell("text", sender.clone()),
    | P2Step::Number(value) => reference.tell(value, sender.clone()),
    | P2Step::Add => reference.tell("add", sender.clone()),
    | P2Step::Count => reference.tell("count", sender.clone()),
    | P2Step::Wait => reference.tell("wait", sender.clone()),
    | P2Step::Go => reference.tell("go", sender.clone()),
  }
}

#[test]
fn p2_the_snapshot_matches_the_sequence_run_by_a_model() {
  let mut rng = SplitMix64::new(SEED ^ 0x2);
  for case in 0..20u64 {
    let sequence: Vec<P2Step> = (0..rng.below(12)).map(|_| random_p2_step(&mut rng)).collect();
    let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
    let sender = spec.test_actor();
    let reference = TestActorRef::from_props(spec.system_mut(), Props::new(StateActor::new));
    let mut model = P2Model::new();
    // I5 before the sequence: the probe waits for the start, so every message
    // the case sends is handled after it and none waits behind it.
    let _: (i64, i64) = reference.underlying_snapshot();
    for (step, event) in sequence.iter().enumerate() {
      tell_step(&reference, *event, &sender);
      model.send(*event);
      let snapshot: (i64, i64) = reference.underlying_snapshot();
      let expected = (model.count, model.sum);
      assert_eq!(expected, snapshot, "seed {SEED:#x} case {case} step {step} event {event:?}");
    }
    // Sequences whose state returns to an earlier value are part of the draw;
    // the fixed test below pins one so a returned state is read again.
    spec.terminate();
  }
}

// A sequence that goes away and comes back: the reads at the two ends agree,
// and the middle read sees the change.
#[test]
fn p2_a_sequence_that_returns_to_its_start() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let sender = spec.test_actor();
  let reference = TestActorRef::from_props(spec.system_mut(), Props::new(StateActor::new));
  let start: (i64, i64) = reference.underlying_snapshot();
  reference.tell(7i64, sender.clone());
  let middle: (i64, i64) = reference.underlying_snapshot();
  reference.tell(-7i64, sender);
  let end: (i64, i64) = reference.underlying_snapshot();
  assert_eq!(start, end, "a sequence that goes away and comes back returns the starting state");
  assert_ne!(start, middle, "the middle read sees the number added");
  spec.terminate();
}

// ---------------------------------------------------------------------------
// P4: the kind of dispatcher a recipe names (I2)

#[test]
fn p4_the_dispatcher_kind_follows_the_recipe() {
  let mut rng = SplitMix64::new(SEED ^ 0x4);
  let recipes = [
    (None, DispatcherKind::CallingThread),
    (Some(DEFAULT_DISPATCHER_ID), DispatcherKind::Default),
    (Some(CALLING_THREAD_DISPATCHER_ID), DispatcherKind::CallingThread),
    (Some("pinned"), DispatcherKind::Pinned),
  ];
  for case in 0..40u64 {
    let mut spec = FraktorSpec::with_dispatchers(
      SPEC_SYSTEM_NAME,
      vec![DispatcherConfig { id: "pinned".to_string(), kind: DispatcherKind::Pinned }],
    );
    let (dispatcher, expected) = rng.pick(&recipes);
    let mut props = Props::new(|| Idle);
    if let Some(id) = dispatcher {
      props = props.with_dispatcher(id);
    }
    let reference = TestActorRef::from_props(spec.system_mut(), props);
    assert_eq!(reference.dispatcher_kind(), Some(expected), "seed {SEED:#x} case {case} dispatcher {dispatcher:?}");
    spec.terminate();
  }
}

#[test]
fn p4_an_undefined_dispatcher_is_refused() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let dispatcher = "nowhere";
  let props = Props::new(|| Idle).with_dispatcher(dispatcher);
  let error = match TestActorRef::from_props_with_name(spec.system_mut(), props, "dispatcher-check") {
    | Err(ActorCreationError::Configuration(error)) => error,
    | Err(error) => panic!("expected a configuration error for dispatcher {dispatcher}, got {error:?}"),
    | Ok(_) => panic!("creation succeeded with undefined dispatcher {dispatcher}"),
  };
  let message = error.to_string();
  assert!(message.contains(&format!("[{dispatcher}]")), "the refusal must name the dispatcher: {message}");
  spec.terminate();
}

#[test]
fn p4_the_caller_definition_overrides_the_calling_thread_dispatcher_with_the_same_id() {
  let mut spec = FraktorSpec::with_dispatchers(
    SPEC_SYSTEM_NAME,
    vec![DispatcherConfig { id: CALLING_THREAD_DISPATCHER_ID.to_string(), kind: DispatcherKind::Pinned }],
  );
  for (name, props) in
    [("implicit", Props::new(|| Idle)), ("explicit", Props::new(|| Idle).with_dispatcher(CALLING_THREAD_DISPATCHER_ID))]
  {
    let reference =
      TestActorRef::from_props_with_name(spec.system_mut(), props, name).expect("the dispatcher is defined");
    assert_eq!(reference.dispatcher_kind(), Some(DispatcherKind::Pinned), "{name} dispatcher selection");
  }
  spec.terminate();
}

// ---------------------------------------------------------------------------
// P5: a snapshot read ends promptly at a stop, with no published dead letter
// addressed to the stopped actor (I7)

struct DeadLetterSink {
  dead: Arc<Mutex<Vec<DeadLetter>>>,
}

impl Actor for DeadLetterSink {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) {
    if let Some(letter) = message.downcast_ref::<DeadLetter>() {
      self.dead.lock().unwrap().push(letter.clone());
    }
  }
}

#[derive(Clone, Copy)]
enum P5Stop {
  PoisonPill,
  Kill,
  DuringRead,
  AfterRestart,
}

struct P5Actor {
  restarted: bool,
}

impl Actor for P5Actor {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) {
    match message.downcast_ref::<&'static str>().copied() {
      | Some("stop") => context.stop(&context.self_ref()),
      | Some("boom") => panic!("expected"),
      | _ => {},
    }
  }

  fn post_restart(&mut self, _context: &mut ActorContext<'_>) {
    self.restarted = true;
  }

  fn underlying_snapshot(&self) -> Option<Box<dyn Any + Send + Sync>> {
    Some(Box::new(self.restarted))
  }
}

struct DeadLetterControl;

fn panic_message(payload: &Box<dyn Any + Send>) -> String {
  if let Some(text) = payload.downcast_ref::<String>() {
    return text.clone();
  }
  if let Some(text) = payload.downcast_ref::<&'static str>() {
    return (*text).to_string();
  }
  String::from("<non-string panic>")
}

fn assert_snapshot_ends_at_stop(reference: &TestActorRef, spec: &FraktorSpec, case: usize) {
  let started = Instant::now();
  let error = panic::catch_unwind(AssertUnwindSafe(|| reference.underlying_snapshot::<bool>()))
    .expect_err("reading an actor that stops panics");
  assert!(
    panic_message(&error).contains("underlying actor is terminated"),
    "seed {SEED:#x} case {case}: {}",
    panic_message(&error)
  );
  let limit = DefaultTimeout::timeout(spec.system()).duration();
  assert!(started.elapsed() < limit, "seed {SEED:#x} case {case}: the read waited for the timeout");
}

#[test]
fn p5_a_read_after_the_stop_ends_at_once() {
  let mut rng = SplitMix64::new(SEED ^ 0x5);
  let stops =
    (0..10).map(|_| rng.pick(&[P5Stop::PoisonPill, P5Stop::Kill])).chain([P5Stop::DuringRead, P5Stop::AfterRestart]);
  for (case, stop) in stops.enumerate() {
    let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
    let sender = spec.test_actor();
    let dead = Arc::new(Mutex::new(Vec::new()));
    let sink = dead.clone();
    let subscriber = spec.system_mut().actor_of(Props::new(move || DeadLetterSink { dead: sink.clone() }));
    spec
      .system()
      .event_stream()
      .subscribe(Some(subscriber), EventClass::of::<DeadLetter>())
      .expect("the subscriber is not null");
    let reference = TestActorRef::from_props(spec.system_mut(), Props::new(|| P5Actor { restarted: false }));
    let target = reference.actor_ref();
    match stop {
      | P5Stop::PoisonPill => reference.tell("PoisonPill", sender.clone()),
      | P5Stop::Kill => EventFilter::typed("ActorKilledException").intercept_any(spec.system_mut(), || {
        reference.tell(Kill, sender.clone());
      }),
      | P5Stop::DuringRead => {
        // The stop request is ahead of the snapshot probe in the mailbox.
        // The read drives the handler, which asks to stop before the probe runs.
        reference.tell("stop", sender.clone());
        assert!(!reference.is_terminated(), "seed {SEED:#x} case {case}: the read must start before the stop");
        assert_snapshot_ends_at_stop(&reference, &spec, case);
      },
      | P5Stop::AfterRestart => {
        EventFilter::typed("RuntimeException").with_message("expected").intercept_any(spec.system_mut(), || {
          reference.tell("boom", sender.clone());
        });
        assert!(reference.underlying_snapshot::<bool>(), "seed {SEED:#x} case {case}: the actor did not restart");
        reference.tell("PoisonPill", sender.clone());
      },
    }
    spec.system_mut().run_until_idle();
    assert!(reference.is_terminated(), "seed {SEED:#x} case {case}: the actor did not stop");
    assert_snapshot_ends_at_stop(&reference, &spec, case);
    spec.system_mut().run_until_idle();

    // Internal probes may be dropped without publication. Observe the
    // recipient of every DeadLetter that does reach the event stream.
    let letters_to_target =
      || dead.lock().unwrap().iter().filter(|letter| letter.recipient() == &target).cloned().collect::<Vec<_>>();
    assert!(
      letters_to_target().is_empty(),
      "seed {SEED:#x} case {case}: a dead letter was addressed to the stopped actor"
    );

    target.tell(DeadLetterControl, sender.clone());
    spec.system_mut().run_until_idle();
    let observed = letters_to_target();
    assert_eq!(observed.len(), 1, "seed {SEED:#x} case {case}: expected one dead letter for the control");
    assert!(
      observed[0].message().is::<DeadLetterControl>(),
      "seed {SEED:#x} case {case}: the control payload is missing"
    );
    assert_eq!(observed[0].sender(), &sender, "seed {SEED:#x} case {case}: the control has the wrong sender");
    spec.terminate();
  }
}

// ---------------------------------------------------------------------------
// P6: a direct receive leaves the mailbox in order (I11)

/// Echoes every number it handles to `echo_to`, and stops itself on "stop".
struct EchoActor {
  echo_to: ActorRef,
  cell: (ThreadId, OtherThread),
  handled: Arc<Mutex<i64>>,
}

impl Actor for EchoActor {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) {
    record_off_test_thread(&self.cell);
    if message.downcast_ref::<&'static str>() == Some(&"stop") {
      let me = context.self_ref();
      context.stop(&me);
      return;
    }
    if let Some(value) = message.downcast_ref::<i64>() {
      *self.handled.lock().unwrap() += 1;
      context.tell(&self.echo_to.clone(), *value);
    }
  }

  fn underlying_snapshot(&self) -> Option<Box<dyn Any + Send + Sync>> {
    Some(Box::new(*self.handled.lock().unwrap()))
  }
}

#[test]
fn p6_a_direct_receive_keeps_the_queued_order() {
  let mut rng = SplitMix64::new(SEED ^ 0x6);
  for case in 0..20u64 {
    let queued: Vec<i64> = (0..rng.below(6)).map(|_| rng.below(100) as i64).collect();
    let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
    let echo_to = spec.test_actor();
    let cell = new_cell();
    let handled = Arc::new(Mutex::new(0i64));
    let reference = TestActorRef::from_props(
      spec.system_mut(),
      Props::new({
        let echo_to = echo_to.clone();
        let cell = cell.clone();
        let handled = handled.clone();
        move || EchoActor { echo_to: echo_to.clone(), cell: cell.clone(), handled: handled.clone() }
      }),
    );
    let sender = spec.test_actor();
    // A snapshot read before the direct receive: its probe waits for the
    // start, so the queue is drained and the messages below are handled after
    // it.
    let handled_before: i64 = reference.underlying_snapshot();
    for value in &queued {
      reference.tell(*value, sender.clone());
    }
    // The direct receive runs the behaviour once, outside the mailbox. Its
    // value is never one a queued message echoes, so the echoes are exactly
    // the queued values.
    reference.receive(-1i64);
    let mut observed: Vec<i64> = Vec::new();
    // The direct receive echoes `-1` too, so that reply is taken out of the
    // observation; the rest must arrive in the order the queue was sent.
    let mut seen_direct = false;
    for _ in 0..(queued.len() + 1) {
      let reply = spec.expect_msg_type::<i64>();
      if reply == -1 && !seen_direct {
        seen_direct = true;
      } else {
        observed.push(reply);
      }
    }
    assert!(seen_direct, "seed {SEED:#x} case {case}: the direct receive echoed no reply");
    let sorted_sent = {
      let mut sent = queued.clone();
      sent.sort_unstable();
      sent
    };
    let mut sorted_got = observed.clone();
    sorted_got.sort_unstable();
    assert_eq!(sorted_got, sorted_sent, "seed {SEED:#x} case {case}: a queued message was lost or repeated");
    // The design's claim: the queued messages keep their order.
    assert_eq!(observed, queued, "seed {SEED:#x} case {case}: the queued messages changed order");
    let handled_after: i64 = reference.underlying_snapshot();
    // The direct receive handles one message of its own; every queued message
    // is handled once more, so the total is one more than the queue.
    assert_eq!(
      handled_after - handled_before,
      queued.len() as i64 + 1,
      "seed {SEED:#x} case {case}: the queued messages were not handled once each"
    );
    assert_thread(&cell);
    spec.terminate();
  }
}

#[test]
fn p6_a_direct_receive_that_stops_the_actor_ends_it() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let echo_to = spec.test_actor();
  let cell = new_cell();
  let handled = Arc::new(Mutex::new(0i64));
  let reference = TestActorRef::from_props(
    spec.system_mut(),
    Props::new({
      let echo_to = echo_to.clone();
      let cell = cell.clone();
      move || EchoActor { echo_to: echo_to.clone(), cell: cell.clone(), handled: handled.clone() }
    }),
  );
  // The actor is started before the direct receive, so the stop below is the
  // one the direct receive itself queues and handles, not the start's.
  spec.system_mut().run_until_idle();
  assert!(!reference.is_terminated(), "the actor is running before the direct receive");
  reference.receive("stop");
  // The calling-thread kind handles the stop the receive queued before it
  // returns, so the actor is terminated at once.
  assert!(reference.is_terminated(), "a direct receive that stops the actor leaves it terminated");
  spec.terminate();
}

// ---------------------------------------------------------------------------
// I3 exercises the explicit numbered probe. The initialized getters
// correspond to the direct branch of Pekko v2.0.0 TestActorRef.scala:124-131.

#[derive(Default)]
struct SecondsClock(AtomicU64);

impl SecondsClock {
  fn set(&self, second: u64) {
    self.0.store(second, Ordering::Relaxed);
  }
}

impl Clock for SecondsClock {
  fn monotonic(&self) -> Duration {
    Duration::from_secs(self.0.load(Ordering::Relaxed))
  }
}

// Advancing the test clock during delivery lets Create run at 0 and an already
// queued initialization read run at 5. This message must preserve the first reservation.
struct AdvanceDuringDelivery(Arc<SecondsClock>);
impl NotInfluenceReceiveTimeout for AdvanceDuringDelivery {}

#[derive(Default)]
struct ReadCounts {
  starts: AtomicUsize,
  snapshots: AtomicUsize,
  deliveries: AtomicUsize,
}

const TEN_SECONDS: ReceiveTimeoutSetting = ReceiveTimeoutSetting::Finite(Duration::from_secs(10));

struct TimeoutCounter {
  counts: Arc<ReadCounts>,
  value: u32,
  initial: ReceiveTimeoutSetting,
}

impl Actor for TimeoutCounter {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) {
    self.counts.starts.fetch_add(1, Ordering::Relaxed);
    context.set_receive_timeout(self.initial);
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) {
    if let Some(setting) = message.downcast_ref::<ReceiveTimeoutSetting>() {
      context.set_receive_timeout(*setting);
    } else if message.is::<ReceiveTimeout>() {
      self.counts.deliveries.fetch_add(1, Ordering::Relaxed);
    } else if let Some(value) = message.downcast_ref::<u32>() {
      self.value = *value;
    } else if let Some(advance) = message.downcast_ref::<AdvanceDuringDelivery>() {
      advance.0.set(5);
    }
  }

  fn underlying_snapshot(&self) -> Option<Box<dyn Any + Send + Sync>> {
    self.counts.snapshots.fetch_add(1, Ordering::Relaxed);
    Some(Box::new(self.value))
  }
}

struct ReadDeadlines {
  spec: FraktorSpec,
  clock: Arc<SecondsClock>,
  counts: Arc<ReadCounts>,
}

impl ReadDeadlines {
  fn new() -> Self {
    let spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
    let clock = Arc::new(SecondsClock::default());
    spec.system().set_clock(clock.clone());
    Self { spec, clock, counts: Arc::default() }
  }

  fn props(&self, initial: ReceiveTimeoutSetting) -> Props {
    let counts = self.counts.clone();
    Props::new(move || TimeoutCounter { counts: counts.clone(), value: 73, initial })
  }

  fn started(&mut self) -> TestActorRef {
    let props = self.props(TEN_SECONDS);
    TestActorRef::from_props(self.spec.system_mut(), props)
  }

  fn assert_deliveries(&mut self, expected: [usize; 4]) {
    let observed = [9, 10, 14, 15].map(|second| {
      self.clock.set(second);
      self.spec.system_mut().run_until_idle();
      self.counts.deliveries.load(Ordering::Relaxed)
    });
    assert_eq!(observed, expected, "cumulative ReceiveTimeout deliveries at [9, 10, 14, 15] seconds");
  }
}

#[test]
fn i3_explicit_probe_rearms_the_deadline() {
  let mut world = ReadDeadlines::new();
  let handle = ActorHandle::new();
  let target = world
    .spec
    .system()
    .downgrade()
    .try_spawn_test_actor(
      None,
      world.props(ReceiveTimeoutSetting::Undefined).with_dispatcher(CALLING_THREAD_DISPATCHER_ID),
      None,
      handle.clone(),
    )
    .unwrap();
  world.spec.system_mut().run_until_idle();
  assert!(handle.has_started());
  // Check the original fresh actor condition using an actual processed probe.
  let first = handle.send_probe(&target);
  world.spec.system_mut().run_until_idle();
  assert_eq!(handle.processed_sequence(), first);
  assert_eq!(handle.receive_timeout(), ReceiveTimeoutSetting::Undefined);

  target.tell(TEN_SECONDS, world.spec.system().dead_letters());
  world.spec.system_mut().run_until_idle();
  world.clock.set(5);
  let second = handle.send_probe(&target);
  world.spec.system_mut().run_until_idle();
  assert_eq!(second, first + 1);
  assert_eq!(handle.processed_sequence(), second);
  assert_eq!(handle.receive_timeout(), TEN_SECONDS);
  assert_eq!(handle.read_snapshot::<u32>(), Some(73));
  world.assert_deliveries([0, 0, 0, 1]);
}

#[test]
fn initialized_actor_without_reads_keeps_deadline() {
  let mut world = ReadDeadlines::new();
  let _reference = world.started();
  world.assert_deliveries([0, 1, 1, 1]);
}

#[test]
fn initialized_setting_read_keeps_deadline() {
  let mut world = ReadDeadlines::new();
  let reference = world.started();
  world.clock.set(5);
  assert_eq!(reference.receive_timeout(), TEN_SECONDS);
  world.assert_deliveries([0, 1, 1, 1]);
  assert_eq!(world.counts.snapshots.load(Ordering::Relaxed), 0);
}

#[test]
fn initialized_snapshot_read_keeps_deadline() {
  let mut world = ReadDeadlines::new();
  let reference = world.started();
  world.clock.set(5);
  assert_eq!(reference.underlying_snapshot::<u32>(), 73);
  world.assert_deliveries([0, 1, 1, 1]);
  assert_eq!(world.counts.snapshots.load(Ordering::Relaxed), 1);
}

#[test]
fn successive_initialized_reads_preserve_the_first_deadline() {
  let mut world = ReadDeadlines::new();
  let reference = world.started();
  world.clock.set(4);
  assert_eq!(reference.receive_timeout(), TEN_SECONDS);
  world.clock.set(5);
  assert_eq!(reference.underlying_snapshot::<u32>(), 73);
  world.assert_deliveries([0, 1, 1, 1]);
}

#[test]
fn snapshot_follows_queued_update_and_preserves_its_deadline() {
  let mut world = ReadDeadlines::new();
  let reference = world.started();
  world.clock.set(3);
  reference.tell(91u32, world.spec.system().dead_letters());
  // The update runs at 5 while the reader drives the queue.
  world.clock.set(5);
  assert_eq!(reference.underlying_snapshot::<u32>(), 91);
  world.clock.set(7);
  assert_eq!(reference.underlying_snapshot::<u32>(), 91);
  world.assert_deliveries([0, 0, 0, 1]);
}

fn pending_with_clock_advance(world: &ReadDeadlines) -> TestActorRef {
  world.spec.system().register_not_influence_receive_timeout::<AdvanceDuringDelivery>();
  let reference = TestActorRef::from_props(world.spec.system().downgrade(), world.props(TEN_SECONDS));
  reference.tell(AdvanceDuringDelivery(world.clock.clone()), world.spec.system().dead_letters());
  assert_eq!(world.counts.starts.load(Ordering::Relaxed), 0);
  reference
}

#[test]
fn clock_advance_queued_before_start_does_not_rearm_by_itself() {
  let mut world = ReadDeadlines::new();
  let _reference = pending_with_clock_advance(&world);
  world.spec.system_mut().run_until_idle();
  assert_eq!(world.clock.monotonic(), Duration::from_secs(5));
  world.assert_deliveries([0, 1, 1, 1]);
}

fn initialization_read(snapshot: bool) {
  let mut world = ReadDeadlines::new();
  let reference = pending_with_clock_advance(&world);
  if snapshot {
    assert_eq!(reference.underlying_snapshot::<u32>(), 73);
  } else {
    assert_eq!(reference.receive_timeout(), TEN_SECONDS);
  }
  assert_eq!(world.counts.starts.load(Ordering::Relaxed), 1);
  assert_eq!(world.clock.monotonic(), Duration::from_secs(5));
  world.assert_deliveries([0, 0, 0, 1]);
  assert_eq!(world.counts.snapshots.load(Ordering::Relaxed), usize::from(snapshot));
}

#[test]
fn pre_start_setting_read_rearms_without_taking_snapshot() {
  initialization_read(false);
}

#[test]
fn pre_start_snapshot_read_rearms_and_returns_current_actor() {
  initialization_read(true);
}

// The public read budget uses Instant. A preceding handler occupies one
// synchronous run_one past that budget; no scheduler race or concurrent drive is needed.
struct CrossReadBudget {
  wait: Duration,
  stop: bool,
}

struct SlowReadActor(u32);

impl Actor for SlowReadActor {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) {
    if let Some(command) = message.downcast_ref::<CrossReadBudget>() {
      std::thread::sleep(command.wait);
      if command.stop {
        context.stop(&context.self_ref());
      }
    } else if let Some(value) = message.downcast_ref::<u32>() {
      self.0 = *value;
    }
  }

  fn underlying_snapshot(&self) -> Option<Box<dyn Any + Send + Sync>> {
    Some(Box::new(self.0))
  }
}

fn cross_read_budget(spec: &mut FraktorSpec, stop: bool) -> TestActorRef {
  let reference = TestActorRef::new(spec.system_mut(), || SlowReadActor(1));
  let wait = DefaultTimeout::timeout(spec.system()).duration() + Duration::from_millis(10);
  reference.tell(CrossReadBudget { wait, stop }, spec.system().dead_letters());
  reference
}

#[test]
fn read_reports_stop_when_preceding_handler_crosses_the_budget_and_stops() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let reference = cross_read_budget(&mut spec, true);
  let error = panic::catch_unwind(AssertUnwindSafe(|| reference.receive_timeout())).unwrap_err();
  assert!(reference.is_terminated());
  assert_eq!(panic_message(&error), "underlying actor is terminated");
}

#[test]
fn late_snapshot_after_a_live_expiry_cannot_complete_the_next_read() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let reference = cross_read_budget(&mut spec, false);
  let error = panic::catch_unwind(AssertUnwindSafe(|| reference.underlying_snapshot::<u32>())).unwrap_err();
  assert!(panic_message(&error).contains("timeout"), "unexpected failure: {}", panic_message(&error));
  assert!(!reference.is_terminated());

  // FIFO now contains the first read (value 1), the update and the second read.
  reference.tell(92u32, spec.system().dead_letters());
  assert_eq!(reference.underlying_snapshot::<u32>(), 92);
}

struct FailingCreate;

impl Actor for FailingCreate {
  fn pre_start(&mut self, _: &mut ActorContext<'_>) {
    panic!("test initialization failure");
  }

  fn receive(&mut self, _: &mut ActorContext<'_>, _: Message) {}
}

#[test]
fn pending_read_reports_terminal_create_failure() {
  let spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let reference = TestActorRef::from_props(spec.system().downgrade(), Props::new(|| FailingCreate));
  assert!(!reference.is_terminated());
  let error = panic::catch_unwind(AssertUnwindSafe(|| reference.receive_timeout())).unwrap_err();
  assert!(reference.is_terminated());
  assert_eq!(panic_message(&error), "underlying actor is terminated");
}

#[test]
fn pending_read_after_system_termination_reports_stop() {
  let mut world = ReadDeadlines::new();
  let reference = TestActorRef::from_props(world.spec.system().downgrade(), world.props(TEN_SECONDS));
  world.spec.system_mut().terminate();
  let error = panic::catch_unwind(AssertUnwindSafe(|| reference.underlying_snapshot::<u32>())).unwrap_err();
  assert_eq!(panic_message(&error), "underlying actor is terminated");
}

#[test]
fn owned_snapshot_outlives_the_actor_and_its_system() {
  let mut world = ReadDeadlines::new();
  let reference = world.started();
  let before = reference.underlying_snapshot::<u32>();
  reference.tell(91u32, world.spec.system().dead_letters());
  let after = reference.underlying_snapshot::<u32>();
  let actor_counts = Arc::downgrade(&world.counts);
  // Only the executor owns this clock after world is dropped. A strong
  // system back-edge introduced by a read would keep it alive.
  let executor_clock = Arc::downgrade(&world.clock);
  drop(world);
  assert!(executor_clock.upgrade().is_none(), "the surviving test reference retained its system");
  drop(reference);
  assert!(actor_counts.upgrade().is_none(), "the actor or its factory is still retained");
  assert_eq!((before, after), (73, 91));
}

struct ReadSupervisor;

impl Actor for ReadSupervisor {
  fn receive(&mut self, _: &mut ActorContext<'_>, _: Message) {}

  fn supervisor_strategy(&self) -> SupervisorStrategy {
    SupervisorStrategy::one_for_one_restarting_initialization_failures(1)
  }
}

struct ReadIncarnation {
  generation: usize,
  restarted: bool,
}

impl Actor for ReadIncarnation {
  fn receive(&mut self, _: &mut ActorContext<'_>, _: Message) {
    panic!("fail the current instance");
  }

  fn post_restart(&mut self, _: &mut ActorContext<'_>) {
    self.restarted = true;
  }

  fn underlying_snapshot(&self) -> Option<Box<dyn Any + Send + Sync>> {
    Some(Box::new((self.generation, self.restarted)))
  }
}

#[test]
fn pending_read_waits_for_successful_create_retry() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let parent = TestActorRef::new(spec.system_mut(), || ReadSupervisor);
  let attempts = Arc::new(AtomicUsize::new(0));
  let count = attempts.clone();
  let props = Props::new(move || {
    let attempt = count.fetch_add(1, Ordering::Relaxed);
    if attempt == 0 {
      panic!("fail the first factory call");
    }
    ReadIncarnation { generation: attempt, restarted: false }
  });
  let reference = TestActorRef::from_props_with_supervisor(spec.system().downgrade(), props, &parent.actor_ref());
  assert_eq!(attempts.load(Ordering::Relaxed), 0);
  assert_eq!(reference.underlying_snapshot::<(usize, bool)>(), (1, false));
  assert_eq!(attempts.load(Ordering::Relaxed), 2);
}

#[test]
fn suspended_reads_wait_for_supervision_and_observe_the_selected_instance() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let parent = TestActorRef::new(spec.system_mut(), || ReadSupervisor);
  let generations = Arc::new(AtomicUsize::new(0));
  let count = generations.clone();
  let reference = TestActorRef::with_supervisor(
    spec.system_mut(),
    move || ReadIncarnation { generation: count.fetch_add(1, Ordering::Relaxed), restarted: false },
    &parent.actor_ref(),
  );
  reference.tell("fail", spec.system().dead_letters());
  assert!(spec.system_mut().run_one(), "the failed delivery suspends the child");
  assert_eq!(generations.load(Ordering::Relaxed), 1);
  assert_eq!(reference.underlying_snapshot::<(usize, bool)>(), (1, true));
}

// A function supervisor whose decider throws resumes an already created
// child. This exercises same-instance resume via the public supervision path.
#[test]
fn queued_read_after_resume_sees_the_surviving_instance() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let weak = spec.system().downgrade();
  let supervisor = weak.function_ref("supervisor", |_, _| {});
  let decisions = Arc::new(AtomicUsize::new(0));
  let seen = decisions.clone();
  weak.register_supervisor_strategy(
    &supervisor,
    SupervisorStrategy::one_for_one(1).with_decider(move |_, _| {
      seen.fetch_add(1, Ordering::Relaxed);
      panic!("resume after function supervisor fails to decide");
    }),
  );
  let reference = TestActorRef::with_supervisor(
    spec.system_mut(),
    || ReadIncarnation { generation: 0, restarted: false },
    &supervisor,
  );
  reference.tell("fail", spec.system().dead_letters());
  assert_eq!(reference.underlying_snapshot::<(usize, bool)>(), (0, false));
  assert_eq!(decisions.load(Ordering::Relaxed), 1);
}

#[test]
fn queued_read_reports_terminal_restart_failure() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let attempts = Arc::new(AtomicUsize::new(0));
  let count = attempts.clone();
  let reference = TestActorRef::new(spec.system_mut(), move || {
    assert_eq!(count.fetch_add(1, Ordering::Relaxed), 0, "fail to create the replacement");
    ReadIncarnation { generation: 0, restarted: false }
  });
  reference.tell("fail", spec.system().dead_letters());
  let error = panic::catch_unwind(AssertUnwindSafe(|| reference.underlying_snapshot::<(usize, bool)>())).unwrap_err();
  assert_eq!(panic_message(&error), "underlying actor is terminated");
  assert!(reference.is_terminated());
  assert_eq!(attempts.load(Ordering::Relaxed), 2);
}

struct BrokenSnapshot {
  panic: bool,
}

impl Actor for BrokenSnapshot {
  fn receive(&mut self, _: &mut ActorContext<'_>, _: Message) {}

  fn underlying_snapshot(&self) -> Option<Box<dyn Any + Send + Sync>> {
    assert!(!self.panic, "fail the snapshot hook");
    None
  }
}

#[test]
fn missing_or_panicking_snapshot_fails_only_its_reader() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  for panic in [false, true] {
    let reference = TestActorRef::new(spec.system_mut(), move || BrokenSnapshot { panic });
    let error = panic::catch_unwind(AssertUnwindSafe(|| reference.underlying_snapshot::<u32>())).unwrap_err();
    assert!(panic_message(&error).contains("does not provide an underlying snapshot"));
    assert!(!reference.is_terminated());
    assert_eq!(reference.receive_timeout(), ReceiveTimeoutSetting::Undefined);
  }
}

#[test]
fn mismatched_snapshot_type_leaves_the_published_value_readable() {
  let mut world = ReadDeadlines::new();
  let reference = world.started();
  let error = panic::catch_unwind(AssertUnwindSafe(|| reference.underlying_snapshot::<String>())).unwrap_err();
  assert!(panic_message(&error).contains("published an underlying snapshot of another type"));
  assert_eq!(reference.underlying_snapshot::<u32>(), 73);
}
