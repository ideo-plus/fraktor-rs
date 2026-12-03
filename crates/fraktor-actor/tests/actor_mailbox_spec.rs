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

//! Ports the mailbox selection cases of Pekko's `ActorMailboxSpec`.

use std::{
  borrow::Cow,
  marker::PhantomData,
  sync::{Arc, Mutex},
};

use fraktor_actor::{
  adaptor::ChannelBoundary,
  kernel::{
    actor::{
      dispatch_settings::{DispatchSettings, MailboxDefinition, MailboxKind, MailboxRequirement, MailboxSemantics},
      Actor, ActorContext, ActorCreationError, PoolKind, Props, RouterConfig,
    },
    actor_ref::ActorRef,
    actor_system::ActorSystem,
    dispatch::{
      BoundedQueue, ControlMessage, DispatcherConfig, DispatcherKind, Dispatchers, MessageQueue, MessageQueueFactory,
      DEFAULT_DISPATCHER_ID,
    },
    message::Message,
    setup::ActorSystemSetup,
    sync::LockFactory,
  },
};

const DEFAULT: &str = "pekko.actor.default-mailbox";
const BOUNDED: &str = "pekko.actor.mailbox.bounded-queue-based";
const UNBOUNDED_DEQUE: &str = "pekko.actor.mailbox.unbounded-deque-based";
const BOUNDED_DEQUE: &str = "pekko.actor.mailbox.bounded-deque-based";
const BOUNDED_CONTROL: &str = "pekko.actor.mailbox.bounded-control-aware-queue-based";
const UNBOUNDED_CONTROL: &str = "pekko.actor.mailbox.unbounded-control-aware-queue-based";
const SELECTION_TRACES: &str = include_str!("fixtures/mailbox_selection.json");

type Received = Arc<Mutex<Vec<&'static str>>>;

struct Control;
impl ControlMessage for Control {}

trait QueueNeed {
  const REQUIREMENT: Option<MailboxRequirement>;
}

struct AnyQueue;
impl QueueNeed for AnyQueue {
  const REQUIREMENT: Option<MailboxRequirement> = None;
}

struct Bounded;
impl QueueNeed for Bounded {
  const REQUIREMENT: Option<MailboxRequirement> = Some(MailboxRequirement::Semantics(MailboxSemantics::Bounded));
}

struct BoundedControl;
impl QueueNeed for BoundedControl {
  const REQUIREMENT: Option<MailboxRequirement> =
    Some(MailboxRequirement::Semantics(MailboxSemantics::BoundedControlAware));
}

struct UnboundedControl;
impl QueueNeed for UnboundedControl {
  const REQUIREMENT: Option<MailboxRequirement> =
    Some(MailboxRequirement::Semantics(MailboxSemantics::UnboundedControlAware));
}

struct Deque;
impl QueueNeed for Deque {
  const REQUIREMENT: Option<MailboxRequirement> = Some(MailboxRequirement::Deque);
}

struct ControlAware;
impl QueueNeed for ControlAware {
  const REQUIREMENT: Option<MailboxRequirement> = Some(MailboxRequirement::ControlAware);
}

struct MissingBinding;
impl QueueNeed for MissingBinding {
  const REQUIREMENT: Option<MailboxRequirement> =
    Some(MailboxRequirement::Semantics(MailboxSemantics::Custom(Cow::Borrowed("no-binding"))));
}

struct Recorder<N> {
  received: Received,
  flushing: bool,
  need: PhantomData<fn() -> N>,
}

impl<N: QueueNeed> Actor for Recorder<N> {
  fn mailbox_requirement() -> Option<MailboxRequirement> {
    N::REQUIREMENT
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) {
    if message.is::<Control>() {
      self.received.lock().unwrap().push("control");
    } else if let Some(&text) = message.downcast_ref::<&'static str>() {
      match text {
        | "stash" if !self.flushing => context.stash(),
        | "flush" => {
          self.flushing = true;
          context.unstash_all();
        },
        | _ => self.received.lock().unwrap().push(text),
      }
    }
  }
}

fn fixture() -> DispatchSettings {
  let mut settings = DispatchSettings::new();
  settings
    .define_mailbox(DEFAULT, MailboxDefinition::bounded(2, 0))
    .set_mailbox_kind(DEFAULT, MailboxKind::Unbounded)
    .set_dispatcher_mailbox_kind("unbounded", MailboxKind::Unbounded)
    .set_dispatcher_mailbox_kind("bounded-no-requirement", MailboxKind::Bounded)
    .set_dispatcher_mailbox_kind("requiring-bounded", MailboxKind::Bounded)
    .set_dispatcher_mailbox_requirement("requiring-bounded", MailboxSemantics::Bounded.into());
  settings
}

fn system(settings: DispatchSettings, dispatchers: Dispatchers) -> ActorSystem {
  let setup = ActorSystemSetup::empty().with_setup(settings).with_setup(dispatchers);
  let system = ActorSystem::with_setup("ActorMailboxSpec", Arc::new(ChannelBoundary::new()), setup);
  system.register_control_message::<Control>();
  system
}

fn recorder<N: QueueNeed + 'static>() -> (Props, Received) {
  let received = Arc::new(Mutex::new(Vec::new()));
  let sink = Arc::clone(&received);
  let props = Props::new(move || Recorder::<N> { received: Arc::clone(&sink), flushing: false, need: PhantomData });
  (props, received)
}

fn assert_delivery<N: QueueNeed + 'static>(
  system: &mut ActorSystem,
  configure: impl FnOnce(Props) -> Props,
  expected: &[&str],
) {
  let (props, received) = recorder::<N>();
  let actor = system.try_actor_of(configure(props), None).expect("mailbox satisfies its requirements");
  assert_eq!(deliver(system, &actor, &received), expected);
}

fn deliver(system: &mut ActorSystem, actor: &ActorRef, received: &Mutex<Vec<&'static str>>) -> Vec<&'static str> {
  actor.tell("first", actor.clone());
  actor.tell(Control, actor.clone());
  actor.tell("last", actor.clone());
  system.run_until_idle();
  std::mem::take(&mut *received.lock().unwrap())
}

#[test]
fn actor_requirements_select_the_reference_queues() {
  let mut settings = fixture();
  settings.define_dispatcher("capacity-only", MailboxDefinition::bounded(1, 0));
  let mut system = system(settings, Dispatchers::default());
  assert_delivery::<AnyQueue>(&mut system, |props| props, &["first", "control", "last"]);
  assert_delivery::<Bounded>(&mut system, |props| props.with_dispatcher("capacity-only"), &["first", "control"]);
  assert_delivery::<BoundedControl>(&mut system, |props| props, &["control", "first"]);
  assert_delivery::<UnboundedControl>(&mut system, |props| props, &["control", "first", "last"]);
}

#[test]
fn explicit_mailbox_and_dispatcher_choices_are_verified_in_priority_order() {
  let mut system = system(fixture(), Dispatchers::default());
  assert_delivery::<AnyQueue>(
    &mut system,
    |props| props.with_dispatcher("bounded-no-requirement").with_mailbox(UNBOUNDED_CONTROL),
    &["control", "first", "last"],
  );
  assert_delivery::<AnyQueue>(
    &mut system,
    |props| props.with_dispatcher("bounded-no-requirement"),
    &["first", "control"],
  );
  assert_delivery::<AnyQueue>(&mut system, |props| props.with_mailbox(BOUNDED_CONTROL), &["control", "first"]);
  assert_delivery::<Bounded>(
    &mut system,
    |props| props.with_dispatcher("unbounded").with_mailbox(BOUNDED),
    &["first", "control"],
  );
  assert_delivery::<Deque>(
    &mut system,
    |props| props.with_dispatcher("requiring-bounded").with_mailbox(BOUNDED_DEQUE),
    &["first", "control"],
  );
  let bounded = recorder::<Bounded>().0;
  let deque = recorder::<Deque>().0;
  for rejected in [
    bounded.clone().with_mailbox(UNBOUNDED_DEQUE),
    bounded.with_dispatcher("unbounded"),
    deque.clone().with_dispatcher("requiring-bounded").with_mailbox(UNBOUNDED_DEQUE),
    deque.with_dispatcher("requiring-bounded"),
  ] {
    assert!(matches!(system.actor_of_named(rejected, "candidate"), Err(ActorCreationError::Configuration(_))));
  }
  assert!(system.actor_of_named(Props::empty(), "candidate").is_ok());
}

#[test]
fn omitted_dispatcher_still_enforces_its_requirement() {
  let mut settings = fixture();
  settings
    .set_dispatcher_mailbox_kind(DEFAULT_DISPATCHER_ID, MailboxKind::Unbounded)
    .set_dispatcher_mailbox_requirement(DEFAULT_DISPATCHER_ID, MailboxSemantics::Bounded.into());
  let mut system = system(settings, Dispatchers::default());
  assert_delivery::<AnyQueue>(&mut system, |props| props, &["first", "control"]);
  assert_delivery::<BoundedControl>(&mut system, |props| props, &["control", "first"]);
  let props = Props::empty().with_dispatcher(DEFAULT_DISPATCHER_ID);
  assert!(matches!(system.actor_of_named(props, "explicit"), Err(ActorCreationError::Configuration(_))));
}

#[test]
fn actor_binding_can_fall_back_to_dispatcher_binding() {
  let mut settings = fixture();
  settings
    .set_dispatcher_mailbox_requirement("bounded", MailboxSemantics::Bounded.into())
    .alias_dispatcher("alias", "bounded")
    .bind_mailbox_requirement(MailboxSemantics::Bounded.into(), BOUNDED_DEQUE);
  let mut system = system(settings, Dispatchers::default());
  assert_delivery::<Deque>(&mut system, |props| props.with_dispatcher("alias"), &["first", "control"]);
  assert_delivery::<AnyQueue>(&mut system, |props| props.with_dispatcher("alias"), &["first", "control"]);
}

#[test]
fn an_invalid_actor_binding_is_reported_even_if_the_default_queue_would_fit() {
  let mut settings = fixture();
  settings
    .set_mailbox_kind(DEFAULT, MailboxKind::Bounded)
    .bind_mailbox_requirement(MailboxSemantics::Bounded.into(), "absent");
  let mut system = system(settings, Dispatchers::default());
  let error = system.actor_of_named(recorder::<Bounded>().0, "invalid").unwrap_err();
  assert!(matches!(error, ActorCreationError::Configuration(_)));
}

#[test]
fn stash_uses_a_deque_and_keeps_the_stash_capacity_from_props() {
  let mut settings = fixture();
  settings
    .define_mailbox(BOUNDED_DEQUE, MailboxDefinition::bounded(3, 1))
    .bind_mailbox_requirement(MailboxRequirement::Deque, BOUNDED_DEQUE)
    .define_dispatcher(DEFAULT_DISPATCHER_ID, MailboxDefinition::bounded(0, 2));
  let mut system = system(settings, Dispatchers::default());
  let (props, received) = recorder::<Deque>();
  let actor = system.try_actor_of(props, None).unwrap();
  for message in ["stash", "stash", "flush"] {
    actor.tell(message, actor.clone());
    system.run_until_idle();
  }
  for message in ["first", "second", "third", "overflow"] {
    actor.tell(message, actor.clone());
  }
  system.run_until_idle();
  assert_eq!(*received.lock().unwrap(), ["stash", "stash", "first", "second", "third"]);
}

struct SmallQueue;
impl MessageQueueFactory for SmallQueue {
  fn create_queue(&self, locks: &dyn LockFactory) -> Arc<dyn MessageQueue> {
    Arc::new(BoundedQueue::new(1, locks))
  }
}

#[test]
fn balancing_dispatcher_selects_a_queue_with_multiple_consumer_semantics() {
  let custom = MailboxSemantics::Custom(Cow::Borrowed("shared-bounded"));
  let mut settings = fixture();
  settings
    .set_dispatcher_mailbox_kind("balancing-bounded", MailboxKind::Bounded)
    .set_dispatcher_mailbox_requirement("balancing-custom", custom.clone().into())
    .set_mailbox_kind("small", MailboxKind::Custom(Arc::new(SmallQueue), custom.clone()))
    .bind_mailbox_requirement(custom.into(), "small")
    .declare_custom_mailbox_requirements("shared-bounded", vec![MailboxRequirement::MultipleConsumer]);
  let dispatchers = Dispatchers::new(
    ["balancing", "balancing-bounded", "balancing-custom"]
      .into_iter()
      .map(|id| DispatcherConfig { id: id.into(), kind: DispatcherKind::Balancing })
      .collect(),
  );
  let mut system = system(settings, dispatchers);
  assert_delivery::<AnyQueue>(&mut system, |props| props.with_dispatcher("balancing"), &["first", "control", "last"]);
  assert_delivery::<AnyQueue>(&mut system, |props| props.with_dispatcher("balancing-bounded"), &["first", "control"]);
  assert_delivery::<AnyQueue>(&mut system, |props| props.with_dispatcher("balancing-custom"), &["first"]);
}

#[test]
fn pool_checks_routee_requirements_before_registering_the_router() {
  let mut settings = fixture();
  settings.set_dispatcher_mailbox_requirement("head", MailboxSemantics::Bounded.into());
  let mut system = system(settings, Dispatchers::default());
  let router = RouterConfig { pool: PoolKind::RoundRobin, nr_of_instances: 1, router_dispatcher: Some("head".into()) };
  let rejected = recorder::<UnboundedControl>().0.with_dispatcher("unbounded").with_router(router.clone());
  assert!(matches!(system.actor_of_named(rejected, "pool"), Err(ActorCreationError::Configuration(_))));

  let (props, received) = recorder::<UnboundedControl>();
  let actor = system.actor_of_named(props.with_router(router), "pool").unwrap();
  actor.tell("first", actor.clone());
  actor.tell(Control, actor.clone());
  system.run_until_idle();
  assert_eq!(*received.lock().unwrap(), ["control", "first"]);
}

#[test]
fn pool_rejects_an_incompatible_head_mailbox() {
  let mut settings = fixture();
  settings
    .set_dispatcher_mailbox_requirement("head", MailboxSemantics::Bounded.into())
    .set_dispatcher_mailbox_kind("head", MailboxKind::Unbounded);
  let mut system = system(settings, Dispatchers::default());
  let props = recorder::<ControlAware>().0.with_router(RouterConfig {
    pool: PoolKind::RoundRobin,
    nr_of_instances: 1,
    router_dispatcher: Some("head".into()),
  });
  assert!(matches!(system.actor_of_named(props.clone(), "pool"), Err(ActorCreationError::Configuration(_))));
  assert!(system.actor_of_named(props.with_mailbox(BOUNDED_CONTROL), "pool").is_ok());
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct SelectionInput {
  name: String,
  mailbox: String,
  named_dispatcher: bool,
  balancing: bool,
  dispatcher_kind: String,
  actor_need: Need,
  dispatcher_need: Need,
  actor_binding: String,
  dispatcher_binding: String,
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "kebab-case")]
enum Need {
  #[serde(rename = "")]
  None,
  Bounded,
  Deque,
  Control,
  UnboundedControl,
  BoundedControl,
  Unknown,
}

impl Need {
  fn requirement(&self) -> Option<MailboxRequirement> {
    match self {
      | Self::None => AnyQueue::REQUIREMENT,
      | Self::Bounded => Bounded::REQUIREMENT,
      | Self::Deque => Deque::REQUIREMENT,
      | Self::Control => ControlAware::REQUIREMENT,
      | Self::UnboundedControl => UnboundedControl::REQUIREMENT,
      | Self::BoundedControl => BoundedControl::REQUIREMENT,
      | Self::Unknown => MissingBinding::REQUIREMENT,
    }
  }

  fn recorder(&self) -> (Props, Received) {
    match self {
      | Self::None => recorder::<AnyQueue>(),
      | Self::Bounded => recorder::<Bounded>(),
      | Self::Deque => recorder::<Deque>(),
      | Self::Control => recorder::<ControlAware>(),
      | Self::UnboundedControl => recorder::<UnboundedControl>(),
      | Self::BoundedControl => recorder::<BoundedControl>(),
      | Self::Unknown => recorder::<MissingBinding>(),
    }
  }
}

fn mailbox_id(kind: &str) -> &str {
  match kind {
    | "unbounded" | "missing" => kind,
    | "bounded" => BOUNDED,
    | "unbounded-deque" => UNBOUNDED_DEQUE,
    | "bounded-deque" => BOUNDED_DEQUE,
    | "control" => UNBOUNDED_CONTROL,
    | "bounded-control" => BOUNDED_CONTROL,
    | _ => panic!("unknown mailbox in the Quint trace: {kind}"),
  }
}

impl SelectionInput {
  fn settings(&self, dispatcher: &str) -> DispatchSettings {
    let mut settings = fixture();
    let kind = match self.dispatcher_kind.as_str() {
      | "" => None,
      | "unbounded" => Some(MailboxKind::Unbounded),
      | "bounded" => Some(MailboxKind::Bounded),
      | "bounded-control" => Some(MailboxKind::BoundedControlAware),
      | kind => panic!("unknown dispatcher mailbox in the Quint trace: {kind}"),
    };
    if let Some(kind) = kind {
      settings.set_dispatcher_mailbox_kind(dispatcher, kind);
    }
    if let Some(requirement) = self.dispatcher_need.requirement() {
      settings.set_dispatcher_mailbox_requirement(dispatcher, requirement);
    }
    let bindings = [(&self.actor_need, &self.actor_binding), (&self.dispatcher_need, &self.dispatcher_binding)];
    for (need, binding) in bindings {
      if !binding.is_empty() {
        settings.bind_mailbox_requirement(need.requirement().expect("binding for a requirement"), mailbox_id(binding));
      }
    }
    settings
  }

  fn observe(&self) -> Vec<&'static str> {
    let (dispatcher, dispatchers) = if self.balancing {
      let id = "balancing";
      (id, Dispatchers::new(vec![DispatcherConfig { id: id.into(), kind: DispatcherKind::Balancing }]))
    } else {
      (DEFAULT_DISPATCHER_ID, Dispatchers::default())
    };
    let mut system = system(self.settings(dispatcher), dispatchers);
    let (mut props, received) = self.actor_need.recorder();
    if self.named_dispatcher {
      props = props.with_dispatcher(dispatcher);
    }
    if !self.mailbox.is_empty() {
      props = props.with_mailbox(mailbox_id(&self.mailbox));
    }
    match system.actor_of_named(props, "candidate") {
      | Ok(actor) => deliver(&mut system, &actor, &received),
      | Err(ActorCreationError::Configuration(_)) => vec!["rejected"],
      | Err(error) => panic!("{}: {error}", self.name),
    }
  }
}

#[derive(serde::Deserialize)]
struct SelectionStep {
  input: SelectionInput,
  observed: Vec<String>,
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct SelectionTraces {
  fixed: Vec<SelectionStep>,
  without_fallback: SelectionStep,
  without_dispatcher_check: SelectionStep,
  without_balancing_control: SelectionStep,
}

fn selection_traces() -> SelectionTraces {
  itf::from_str(SELECTION_TRACES).expect("decode the mailbox selection traces")
}

#[test]
fn mailbox_selection_matches_quint() {
  for step in selection_traces().fixed {
    assert_eq!(step.input.observe(), step.observed, "{}", step.input.name);
  }
}

#[test]
fn mailbox_selection_rejects_quint_counterexamples() {
  let traces = selection_traces();
  for step in [traces.without_fallback, traces.without_dispatcher_check, traces.without_balancing_control] {
    assert_ne!(step.input.observe(), step.observed, "{}", step.input.name);
  }
}
