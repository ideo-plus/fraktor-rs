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

//! Model-based tests that replay `specs/receive_timeout.qnt` traces against
//! [`ReceiveTimeoutState`](crate::kernel::actor::ReceiveTimeoutState) and
//! [`Executor`](super::super::Executor) via `quint-connect`.

use alloc::{collections::BTreeSet, format, string::ToString, vec, vec::Vec};
use core::{
  any::TypeId,
  mem, result,
  sync::atomic::{AtomicBool, AtomicI64, Ordering},
  time::Duration,
};
use std::io;

use fraktor_actor_port::{sync::LockFactory, Clock};
use quint_connect::{
  runner::{run_test, Config as TestRunner, TestConfig},
  Config, Driver, Result, State, Step,
};
use serde::Deserialize;
use spin::Mutex;

use super::{death_watch_executor, ActorKey, Executor, Guardian};
use crate::kernel::{
  actor::{
    actor_ref::ActorRef,
    dispatch_settings::{DispatchSettings, MailboxKind, MailboxSemantics},
    supervision::{ActorError, SupervisorStrategy},
    Actor, ActorContext, ActorIdentity, DeadLetter, Fsm, FsmState, Identify, PoisonPill, Props, ReceiveTimeout,
    ReceiveTimeoutSetting, StateTimeout,
  },
  dispatch::{ClassifiedEnvelope, Mailbox, MessageQueue, MessageQueueFactory, UnboundedQueue},
  event::{EventClass, EventStreamBus},
  message::{Envelope, Message},
  sync::Arc,
  tests::{assert_rejects_run_mutants, pick_bool, pick_enum, run_mbt, RunMutant, UnwindCatcher},
};
const FINITE_SECONDS: i64 = 1_000;
const TIMER_INTERVAL: Duration = Duration::from_millis(100);
const SPEC: &str = "../../crates/fraktor-actor/specs/receive_timeout.qnt";
const SEED: &str = "0x2a04";
const TIMEOUT_MAILBOX: &str = "observe-receive-timeout";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(tag = "tag", content = "value")]
enum Setting {
  Undefined,
  Infinite,
  Finite(i64),
}

impl Setting {
  fn into_rust(self) -> ReceiveTimeoutSetting {
    match self {
      | Self::Undefined => ReceiveTimeoutSetting::Undefined,
      | Self::Infinite => ReceiveTimeoutSetting::Infinite,
      | Self::Finite(seconds) => ReceiveTimeoutSetting::Finite(Duration::from_secs(seconds as u64)),
    }
  }

  fn from_rust(setting: ReceiveTimeoutSetting) -> Self {
    match setting {
      | ReceiveTimeoutSetting::Undefined => Self::Undefined,
      | ReceiveTimeoutSetting::Infinite => Self::Infinite,
      | ReceiveTimeoutSetting::Finite(duration) => Self::Finite(duration.as_secs() as i64),
    }
  }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(tag = "tag", content = "value")]
enum Task {
  Empty,
  Scheduled(i64),
  Fired,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Deserialize)]
#[serde(tag = "tag")]
enum TimeoutSender {
  NoSender,
  SelfSender,
  Other,
}

#[derive(Debug, Default, PartialEq, Eq, Deserialize)]
struct PoisonPillSends {
  before: i64,
  after: i64,
}

#[derive(Default)]
struct TimeoutEnqueues {
  senders: Vec<ActorKey>,
  last_payload: i64,
  zero_count: i64,
  zero_before_poison_pill: Option<i64>,
}

impl TimeoutEnqueues {
  fn poison_pill_sends(&self) -> PoisonPillSends {
    self
      .zero_before_poison_pill
      .map_or_else(PoisonPillSends::default, |before| PoisonPillSends { before, after: self.zero_count - before })
  }
}

struct TimeoutQueueFactory(Arc<Mutex<TimeoutEnqueues>>);

impl MessageQueueFactory for TimeoutQueueFactory {
  fn create_queue(&self, locks: &dyn LockFactory) -> Arc<dyn MessageQueue> {
    Arc::new(TimeoutQueue { queue: UnboundedQueue::new(locks), enqueues: self.0.clone() })
  }
}

struct TimeoutQueue {
  queue: UnboundedQueue,
  enqueues: Arc<Mutex<TimeoutEnqueues>>,
}

impl MessageQueue for TimeoutQueue {
  fn enqueue_classified(&self, classified: ClassifiedEnvelope) -> result::Result<(), Envelope> {
    let priority = classified.priority();
    let (recipient, message, sender) = classified.into_envelope().into_parts();
    let timeout = message.downcast_ref::<ReceiveTimeout>().map(|timeout| (sender.key(), timeout.timeout()));
    let envelope = match recipient {
      | Some(recipient) => Envelope::new(recipient, message, sender),
      | None => Envelope::without_recipient(message, sender),
    };
    self.queue.enqueue_classified(ClassifiedEnvelope::new(envelope, priority))?;
    if let Some((sender, duration)) = timeout {
      let mut enqueues = self.enqueues.lock();
      enqueues.senders.push(sender);
      enqueues.last_payload = duration.as_secs() as i64;
      enqueues.zero_count += i64::from(duration.is_zero());
    }
    Ok(())
  }

  fn dequeue(&self) -> Option<Envelope> {
    let envelope = self.queue.dequeue()?;
    if envelope.message().is::<PoisonPill>() {
      let mut enqueues = self.enqueues.lock();
      enqueues.zero_before_poison_pill = Some(enqueues.zero_count);
    }
    Some(envelope)
  }

  fn has_messages(&self) -> bool {
    self.queue.has_messages()
  }

  fn number_of_messages(&self) -> usize {
    self.queue.number_of_messages()
  }

  fn drain(&self) -> Vec<Envelope> {
    self.queue.drain()
  }

  fn enqueue_first(&self, envelopes: Vec<Envelope>) -> result::Result<(), Vec<Envelope>> {
    self.queue.enqueue_first(envelopes)
  }
}

#[derive(Debug)]
struct DroppedTimeout {
  timeout: Duration,
  recipient: ActorKey,
  sender: ActorKey,
}

struct MbtClock {
  now: Arc<spin::Mutex<Duration>>,
}

impl MbtClock {
  fn new() -> Self {
    Self { now: Arc::new(spin::Mutex::new(Duration::from_secs(1))) }
  }

  fn get(&self) -> Duration {
    *self.now.lock()
  }

  fn advance(&self, delta: Duration) {
    let mut guard = self.now.lock();
    *guard += delta;
  }

  fn set(&self, target: Duration) {
    *self.now.lock() = target;
  }
}

impl Clock for MbtClock {
  fn monotonic(&self) -> Duration {
    *self.now.lock()
  }
}

struct SetTimeoutCmd(Setting);
struct NotInfluencingSetTimeoutCmd(Setting);
struct SetTwiceCmd(Setting, Setting);
struct StartPeriodic;
struct StopPeriodic;

#[derive(Deserialize)]
#[serde(tag = "tag")]
enum MessageKind {
  IdentifyMsg,
  Marked,
  Ordinary,
}

impl MessageKind {
  fn into_message(self) -> Message {
    match self {
      | Self::IdentifyMsg => Message::new(Identify::new(Option::<()>::None)),
      | Self::Marked => Message::new(NotInfluencingMsg),
      | Self::Ordinary => Message::new(InfluencingMsg),
    }
  }
}

#[derive(Default)]
struct TimerDeliveries {
  marked: AtomicI64,
  identity_in_actor: AtomicI64,
  identity_in_dead_letters: AtomicI64,
}
struct InfluencingMsg;
struct NotInfluencingMsg;
struct LateQuietMsg;
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct PeriodicDeliveries {
  marked: i64,
  identities_to_actor: i64,
  identities_to_dead_letters: i64,
}

struct FailMsg {
  set_on_restart: bool,
}

struct SpawnTargetCmd {
  props: Arc<spin::Mutex<Option<Props>>>,
  slot: Arc<spin::Mutex<Option<ActorRef>>>,
}

struct RestartSupervisor;

impl Actor for RestartSupervisor {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> result::Result<(), ActorError> {
    if let Some(cmd) = message.downcast_ref::<SpawnTargetCmd>() {
      let props = cmd.props.lock().take().expect("props present once");
      let child = context.actor_of(props, "target").expect("spawn target actor");
      *cmd.slot.lock() = Some(child);
    };
    Ok(())
  }

  fn supervisor_strategy(&self) -> SupervisorStrategy {
    SupervisorStrategy::default_strategy()
  }
}

struct TargetActor {
  set_on_restart: Arc<AtomicBool>,
  timers: Arc<TimerDeliveries>,
  delivered: Arc<AtomicI64>,
  starts: Arc<AtomicI64>,
  pending_hook: Arc<spin::Mutex<Option<Option<Setting>>>>,
}

impl Actor for TargetActor {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> result::Result<(), ActorError> {
    self.starts.fetch_add(1, Ordering::SeqCst);
    if self.set_on_restart.swap(false, Ordering::SeqCst) {
      context.set_receive_timeout(Setting::Finite(FINITE_SECONDS).into_rust());
    }
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> result::Result<(), ActorError> {
    if let Some(cmd) = message.downcast_ref::<SetTimeoutCmd>() {
      context.set_receive_timeout(cmd.0.into_rust());
    } else if let Some(cmd) = message.downcast_ref::<NotInfluencingSetTimeoutCmd>() {
      context.set_receive_timeout(cmd.0.into_rust());
    } else if let Some(cmd) = message.downcast_ref::<SetTwiceCmd>() {
      context.set_receive_timeout(cmd.0.into_rust());
      context.set_receive_timeout(cmd.1.into_rust());
    } else if message.is::<StartPeriodic>() {
      context.timers().start_timer_with_fixed_delay("marked", Message::new(NotInfluencingMsg), TIMER_INTERVAL);
      context.timers().start_timer_with_fixed_delay(
        "identify",
        Message::new(Identify::new(Option::<()>::None)),
        TIMER_INTERVAL,
      );
    } else if message.is::<StopPeriodic>() {
      context.timers().cancel_all();
    } else if message.is::<NotInfluencingMsg>() {
      self.timers.marked.fetch_add(1, Ordering::SeqCst);
    } else if message.is::<ActorIdentity>() {
      self.timers.identity_in_actor.fetch_add(1, Ordering::SeqCst);
    } else if let Some(cmd) = message.downcast_ref::<FailMsg>() {
      self.set_on_restart.store(cmd.set_on_restart, Ordering::SeqCst);
      panic!("mbt induced failure for restart");
    } else if message.is::<ReceiveTimeout>() {
      assert_eq!(
        context.sender(),
        context.dead_letters(),
        "I6: delivered ReceiveTimeout sender must be no_sender (dead_letters)"
      );
      self.delivered.fetch_add(1, Ordering::SeqCst);
    };
    Ok(())
  }

  fn supervisor_strategy(&self) -> SupervisorStrategy {
    let pending_hook = Arc::clone(&self.pending_hook);
    SupervisorStrategy::default_strategy().with_child_terminated(move |context, _child, _siblings| {
      if let Some(Some(setting)) = pending_hook.lock().take() {
        context.set_receive_timeout(setting.into_rust());
      }
    })
  }
}

struct ZeroTimeoutTarget(Arc<AtomicI64>);

impl Actor for ZeroTimeoutTarget {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> result::Result<(), ActorError> {
    context.set_receive_timeout(ReceiveTimeoutSetting::Finite(Duration::ZERO));
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, _message: Message) -> result::Result<(), ActorError> {
    self.0.fetch_add(1, Ordering::SeqCst);
    context.set_receive_timeout(ReceiveTimeoutSetting::Undefined);
    Ok(())
  }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum StartupState {
  Initial,
  Done,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(tag = "tag")]
enum StartupDelivery {
  StateTimeout,
  ReceiveTimeoutZero,
  ReceiveTimeoutNonZero,
}

impl StartupDelivery {
  fn record(seen: &Mutex<Vec<Self>>, context: &mut ActorContext<'_>, message: &Message) -> bool {
    let delivery = match message.downcast_ref::<ReceiveTimeout>() {
      | Some(timeout) if timeout.timeout().is_zero() => Self::ReceiveTimeoutZero,
      | Some(_) => Self::ReceiveTimeoutNonZero,
      | None if message.is::<StateTimeout>() => Self::StateTimeout,
      | None => return false,
    };
    seen.lock().push(delivery);
    context.set_receive_timeout(ReceiveTimeoutSetting::Undefined);
    true
  }
}

struct ZeroTimeoutsFsm(Fsm<StartupState, ()>);

impl ZeroTimeoutsFsm {
  fn new(seen: Arc<Mutex<Vec<StartupDelivery>>>) -> Self {
    let mut fsm = Fsm::new();
    fsm.start_with(StartupState::Initial, ());
    let initial_seen = seen.clone();
    fsm.when_with_state_timeout(StartupState::Initial, Some(Duration::ZERO), move |context, _, message, _| {
      if StartupDelivery::record(&initial_seen, context, message) {
        Some(FsmState::goto(StartupState::Done))
      } else {
        Some(FsmState::stay())
      }
    });
    fsm.when(StartupState::Done, move |context, _, message, _| {
      StartupDelivery::record(&seen, context, message);
      Some(FsmState::stay())
    });
    fsm.initialize();
    Self(fsm)
  }
}

impl Actor for ZeroTimeoutsFsm {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> result::Result<(), ActorError> {
    self.0.pre_start(context)?;
    context.set_receive_timeout(ReceiveTimeoutSetting::Finite(Duration::ZERO));
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> result::Result<(), ActorError> {
    self.0.receive(context, message)
  }
}

#[derive(Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ReceiveTimeoutModelState {
  setting: Setting,
  task: Task,
  last_payload: i64,
  periodic_deliveries: PeriodicDeliveries,
  queued: i64,
  delivered: i64,
  dropped: i64,
  fires: i64,
  epoch: i64,
  fire_senders: BTreeSet<TimeoutSender>,
  fires_this_epoch: i64,
  alive: bool,
  restarts: i64,
  startup_deliveries: Vec<StartupDelivery>,
  poison_pill_sends: PoisonPillSends,
  armed: bool,
}

struct ReceiveTimeoutDriver {
  timers: Arc<TimerDeliveries>,
  periodic_deliveries: PeriodicDeliveries,
  executor: Executor,
  _dead_letter_bus: EventStreamBus,
  clock: Arc<MbtClock>,
  actor: ActorRef,
  dead_letters_ref: ActorRef,
  delivered: Arc<AtomicI64>,
  dropped: Arc<Mutex<Vec<DroppedTimeout>>>,
  starts: Arc<AtomicI64>,
  pending_hook: Arc<spin::Mutex<Option<Option<Setting>>>>,
  timeout_enqueues: Arc<Mutex<TimeoutEnqueues>>,
  startup_deliveries: Vec<StartupDelivery>,
  epoch: i64,
  fires_this_epoch: i64,
  last_deadline: Option<Duration>,
  last_version: u32,
}

impl Default for ReceiveTimeoutDriver {
  fn default() -> Self {
    let executor = death_watch_executor();
    let dead_letter_bus = EventStreamBus::new();
    executor.set_dead_letter_bus(dead_letter_bus.downgrade());
    let clock = Arc::new(MbtClock::new());
    executor.set_clock(clock.clone());
    executor.set_failure_catcher(Arc::new(UnwindCatcher));
    executor.register_not_influence_receive_timeout(TypeId::of::<NotInfluencingMsg>());
    executor.register_not_influence_receive_timeout(TypeId::of::<NotInfluencingSetTimeoutCmd>());
    executor.register_not_influence_receive_timeout(TypeId::of::<SetTwiceCmd>());
    executor.register_not_influence_receive_timeout(TypeId::of::<StartPeriodic>());
    executor.register_not_influence_receive_timeout(TypeId::of::<StopPeriodic>());

    let timers = Arc::new(TimerDeliveries::default());
    let observed_timers = Arc::clone(&timers);
    let dropped = Arc::new(Mutex::new(Vec::new()));
    let observed_drops = dropped.clone();
    let dl_ref = executor.dead_letters();
    let dead_letters_key = dl_ref.key();
    let collector =
      executor.function_ref("mbtReceiveTimeoutDeadLetters", move |_: Option<&ActorRef>, message: Message| {
        let Some(dl) = message.downcast_ref::<DeadLetter>() else {
          return;
        };
        if dl.message().is::<ActorIdentity>() && dl.recipient().key() == dead_letters_key {
          observed_timers.identity_in_dead_letters.fetch_add(1, Ordering::SeqCst);
        }
        if let Some(timeout) = dl.message().downcast_ref::<ReceiveTimeout>() {
          observed_drops.lock().push(DroppedTimeout {
            timeout: timeout.timeout(),
            recipient: dl.recipient().key(),
            sender: dl.sender().key(),
          });
        }
      });
    dead_letter_bus.subscribe(Some(collector), EventClass::of::<DeadLetter>());

    let delivered = Arc::new(AtomicI64::new(0));
    let starts = Arc::new(AtomicI64::new(0));
    let pending_hook = Arc::new(spin::Mutex::new(None));
    let timeout_enqueues = Arc::new(Mutex::new(TimeoutEnqueues::default()));
    let mut dispatch = DispatchSettings::new();
    dispatch.set_mailbox_kind(
      TIMEOUT_MAILBOX,
      MailboxKind::Custom(Arc::new(TimeoutQueueFactory(timeout_enqueues.clone())), MailboxSemantics::UnboundedDeque),
    );
    executor.set_dispatch_settings(dispatch);

    let target_props = Props::new({
      let delivered = Arc::clone(&delivered);
      let starts = Arc::clone(&starts);
      let pending_hook = Arc::clone(&pending_hook);
      let timers = Arc::clone(&timers);
      let set_on_restart = Arc::new(AtomicBool::new(false));
      move || TargetActor {
        set_on_restart: Arc::clone(&set_on_restart),
        timers: Arc::clone(&timers),
        delivered: Arc::clone(&delivered),
        starts: Arc::clone(&starts),
        pending_hook: Arc::clone(&pending_hook),
      }
    });
    let actor = Self::spawn_target(&executor, target_props.with_mailbox(TIMEOUT_MAILBOX));
    Self {
      executor,
      timers,
      periodic_deliveries: PeriodicDeliveries::default(),
      _dead_letter_bus: dead_letter_bus,
      clock,
      actor,
      dead_letters_ref: dl_ref,
      delivered,
      dropped,
      starts,
      pending_hook,
      timeout_enqueues,
      startup_deliveries: Vec::new(),
      epoch: 0,
      fires_this_epoch: 0,
      last_deadline: None,
      last_version: 0,
    }
  }
}

impl ReceiveTimeoutDriver {
  fn spawn_target(executor: &Executor, props: Props) -> ActorRef {
    let supervisor = executor.try_spawn_user(Props::new(|| RestartSupervisor), Some("sup")).expect("spawn supervisor");
    let target_slot = Arc::new(spin::Mutex::new(None));
    supervisor.send_message(
      Message::new(SpawnTargetCmd { props: Arc::new(spin::Mutex::new(Some(props))), slot: Arc::clone(&target_slot) }),
      executor.dead_letters(),
    );
    executor.run_until_idle();
    let actor = target_slot.lock().take();
    actor.expect("supervisor spawned target actor")
  }

  fn spawn_startup_actor(&mut self, props: Props) -> Result {
    self.actor = self.executor.try_spawn_user(props.with_mailbox(TIMEOUT_MAILBOX), Some("startup"))?;
    Ok(())
  }

  fn poison_pill_at_zero_timeout(&mut self) -> Result {
    let delivered = self.delivered.clone();
    self.spawn_startup_actor(Props::new(move || ZeroTimeoutTarget(delivered.clone())))?;
    self.actor.send_message(Message::new(PoisonPill), self.dead_letters_ref.clone());
    self.executor.run_until_idle();
    if self.dropped.lock().iter().any(|dropped| !dropped.timeout.is_zero()) {
      return Err(io::Error::other("PoisonPill dead letters must contain ReceiveTimeout(0)").into());
    }
    Ok(())
  }

  fn fsm_with_zero_timeouts(&mut self) -> Result {
    let seen = Arc::new(Mutex::new(Vec::new()));
    let deliveries = seen.clone();
    self.spawn_startup_actor(Props::new(move || ZeroTimeoutsFsm::new(deliveries.clone())))?;
    self.executor.run_until_idle();
    self.startup_deliveries = mem::take(&mut *seen.lock());
    let timeouts = self.startup_deliveries.iter().filter(|event| **event != StartupDelivery::StateTimeout).count();
    self.delivered.store(timeouts as i64, Ordering::SeqCst);
    Ok(())
  }

  fn current_task(&self) -> Task {
    let Some(state) = self.executor.inner.with(|s| s.receive_timeouts.get(&self.actor.key()).copied()) else {
      return Task::Empty;
    };
    if let Some((_, duration)) = state.scheduled() {
      return Task::Scheduled(duration.as_secs() as i64);
    }
    let debug = format!("{state:?}");
    if debug.contains("task: Fired") {
      Task::Fired
    } else {
      Task::Empty
    }
  }

  /// Reads the cell's record that the actor set a receive timeout, as the
  /// executor's entry of the actor shares it.
  fn receive_timeout_recorded(&self) -> bool {
    self
      .executor
      .inner
      .with(|s| s.actors.get(&self.actor.key()).is_some_and(|entry| entry.activity.receive_timeout_set()))
  }

  fn current_deadline(&self) -> Option<Duration> {
    self
      .executor
      .inner
      .with(|s| s.receive_timeouts.get(&self.actor.key()).and_then(|state| state.scheduled().map(|(d, _)| d)))
  }

  fn current_version(&self) -> u32 {
    self.executor.inner.with(|s| s.receive_timeouts.get(&self.actor.key()).map_or(0, |state| state.version()))
  }

  fn queued_count(&self) -> i64 {
    self.executor.mailbox_of(&self.actor).map_or(0, |mailbox| mailbox.number_of_messages() as i64)
  }

  fn push_front_and_run_one(&mut self, message: Message) -> Result {
    let mailbox =
      self.executor.mailbox_of(&self.actor).ok_or_else(|| io::Error::other("target actor mailbox missing"))?;
    let envelope = Envelope::new(self.actor.clone(), message, self.dead_letters_ref.clone());
    Mailbox::send_first(&mailbox, vec![envelope])
      .map_err(|_| io::Error::other("failed to prepend message to target mailbox"))?;
    let ran = self.executor.run_one();
    if !ran {
      return Err(io::Error::other("expected run_one to process prepended message").into());
    }
    Ok(())
  }

  fn drive_periodic_timers(&mut self) -> Result {
    let marked_before = self.timers.marked.load(Ordering::SeqCst);
    let live_before = self.timers.identity_in_actor.load(Ordering::SeqCst);
    let dead_before = self.timers.identity_in_dead_letters.load(Ordering::SeqCst);
    self.push_front_and_run_one(Message::new(StartPeriodic))?;
    let scheduler = self.executor.revolver_scheduler();
    scheduler.fire_due_tasks();
    let tick = scheduler.tick_duration();
    for _ in 0..2 {
      self.clock.advance(TIMER_INTERVAL + tick);
      scheduler.fire_due_tasks();
      self.executor.run_until_idle();
    }
    self.push_front_and_run_one(Message::new(StopPeriodic))?;
    self.periodic_deliveries = PeriodicDeliveries {
      marked: self.timers.marked.load(Ordering::SeqCst) - marked_before,
      identities_to_actor: self.timers.identity_in_actor.load(Ordering::SeqCst) - live_before,
      identities_to_dead_letters: self.timers.identity_in_dead_letters.load(Ordering::SeqCst) - dead_before,
    };
    self.sync_epoch_from_deadline();
    Ok(())
  }

  fn sync_epoch_from_deadline(&mut self) {
    let cur_deadline = self.current_deadline();
    let cur_version = self.current_version();
    if cur_deadline.is_some() && cur_deadline != self.last_deadline {
      self.epoch += 1;
      self.fires_this_epoch = 0;
    }
    self.last_deadline = cur_deadline;
    self.last_version = cur_version;
  }
}

impl State<ReceiveTimeoutDriver> for ReceiveTimeoutModelState {
  fn from_driver(driver: &ReceiveTimeoutDriver) -> Result<Self> {
    let alive = driver.executor.is_live(&driver.actor);
    let actor = driver.actor.key();
    let dead_letters = driver.dead_letters_ref.key();
    let setting = Setting::from_rust(driver.executor.receive_timeout_setting(actor));
    let dropped = driver.dropped.lock();
    if dropped.iter().any(|timeout| timeout.recipient != actor || timeout.sender != dead_letters) {
      return Err(io::Error::other(format!("unexpected ReceiveTimeout dead letters: {dropped:?}")).into());
    }
    let enqueues = driver.timeout_enqueues.lock();
    let fire_senders = enqueues
      .senders
      .iter()
      .map(|&sender| {
        if sender == dead_letters {
          TimeoutSender::NoSender
        } else if sender == actor {
          TimeoutSender::SelfSender
        } else {
          TimeoutSender::Other
        }
      })
      .collect();
    Ok(Self {
      setting,
      task: driver.current_task(),
      last_payload: enqueues.last_payload,
      periodic_deliveries: driver.periodic_deliveries,
      queued: driver.queued_count(),
      delivered: driver.delivered.load(Ordering::SeqCst),
      dropped: dropped.len() as i64,
      fires: enqueues.senders.len() as i64,
      epoch: driver.epoch,
      fire_senders,
      fires_this_epoch: driver.fires_this_epoch,
      alive,
      restarts: driver.starts.load(Ordering::SeqCst) - 1,
      startup_deliveries: driver.startup_deliveries.clone(),
      poison_pill_sends: enqueues.poison_pill_sends(),
      armed: driver.receive_timeout_recorded(),
    })
  }
}

impl Driver for ReceiveTimeoutDriver {
  type State = ReceiveTimeoutModelState;

  fn config() -> Config {
    Config { state: &[], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &Step) -> Result {
    match step.action_taken.as_str() {
      | "Init" => {
        *self = Self::default();
      },
      | "SetTimeout" => {
        let s: Setting = pick_enum(step, "s")?;
        self.clock.advance(Duration::from_secs(1));
        self.push_front_and_run_one(Message::new(SetTimeoutCmd(s)))?;
        self.sync_epoch_from_deadline();
      },
      | "SetTimeoutNotInfluencing" => {
        let s: Setting = pick_enum(step, "s")?;
        self.clock.advance(Duration::from_secs(1));
        self.push_front_and_run_one(Message::new(NotInfluencingSetTimeoutCmd(s)))?;
        self.sync_epoch_from_deadline();
      },
      | "ProcessInfluencing" => {
        self.clock.advance(Duration::from_secs(1));
        self.push_front_and_run_one(Message::new(InfluencingMsg))?;
        self.sync_epoch_from_deadline();
      },
      | "ProcessNotInfluencing" => {
        self.clock.advance(Duration::from_secs(1));
        self.push_front_and_run_one(Message::new(NotInfluencingMsg))?;
        self.sync_epoch_from_deadline();
      },
      | "ProcessClassified" => {
        let kind: MessageKind = pick_enum(step, "kind")?;
        self.clock.advance(Duration::from_secs(1));
        self.push_front_and_run_one(kind.into_message())?;
        self.sync_epoch_from_deadline();
      },
      | "ProcessPeriodic" => self.drive_periodic_timers()?,
      | "SetTwice" => {
        let first = pick_enum(step, "first")?;
        let last = pick_enum(step, "last")?;
        self.clock.advance(Duration::from_secs(1));
        self.push_front_and_run_one(Message::new(SetTwiceCmd(first, last)))?;
        self.sync_epoch_from_deadline();
      },
      | "DeadlineComes" => {
        let deadline = self
          .current_deadline()
          .ok_or_else(|| io::Error::other("deadlineComes requires a scheduled receive timeout"))?;
        let queued_before = self.queued_count();
        self.clock.set(deadline);
        let fired = self.executor.fire_one_receive_timeout(self.clock.get(), self.executor.clock_sample().1);
        if !fired {
          return Err(io::Error::other("fire_one_receive_timeout returned false at deadline").into());
        }
        let queued_after = self.queued_count();
        if queued_after != queued_before + 1 {
          return Err(
            io::Error::other(format!(
              "deadlineComes expected mailbox length {} -> {}, got {}",
              queued_before,
              queued_before + 1,
              queued_after
            ))
            .into(),
          );
        }
        self.fires_this_epoch += 1;
        self.last_deadline = self.current_deadline();
        self.last_version = self.current_version();
      },
      | "ProcessReceiveTimeout" => {
        self.clock.advance(Duration::from_secs(1));
        let ran = self.executor.run_one();
        if !ran {
          return Err(io::Error::other("processReceiveTimeout expected one queued ReceiveTimeout").into());
        }
        self.sync_epoch_from_deadline();
      },
      | "ChildTerminated" => {
        self.clock.advance(Duration::from_secs(1));
        let change = pick_bool(step, "change")?;
        let hook_setting: Setting = pick_enum(step, "hookSetting")?;
        *self.pending_hook.lock() = Some(if change { Some(hook_setting) } else { None });
        let target_mailbox =
          self.executor.mailbox_of(&self.actor).ok_or_else(|| io::Error::other("target actor mailbox missing"))?;
        // Suspend target's user mailbox so system messages (DeathWatchNotification)
        // run without consuming any queued ReceiveTimeout user messages.
        target_mailbox.suspend();
        let child =
          self.executor.spawn_child(&self.actor, Props::new(|| Guardian), None, SupervisorStrategy::default_strategy());
        self.executor.run_until_idle();
        self.executor.stop(&child);
        self.executor.run_until_idle();
        target_mailbox.resume();
        if target_mailbox.number_of_messages() > 0 {
          Mailbox::schedule(&target_mailbox);
        }
        self.sync_epoch_from_deadline();
      },
      | "Restart" | "RestartWithFirstSetting" => {
        self.clock.advance(Duration::from_secs(1));
        let before_deadline = self.current_deadline();
        let before_version = self.current_version();
        let target_mailbox =
          self.executor.mailbox_of(&self.actor).ok_or_else(|| io::Error::other("target actor mailbox missing"))?;
        self.push_front_and_run_one(Message::new(FailMsg {
          set_on_restart: step.action_taken == "RestartWithFirstSetting",
        }))?;
        // Hold off queued ReceiveTimeout messages while supervisor Restart + Recreate finish.
        target_mailbox.suspend();
        self.executor.run_until_idle();
        target_mailbox.resume();
        if target_mailbox.number_of_messages() > 0 {
          Mailbox::schedule(&target_mailbox);
        }
        let after_deadline = self.current_deadline();
        let after_version = self.current_version();
        if after_deadline.is_some() && after_deadline != before_deadline {
          // Both the failed influencing message and finish_recreate call
          // check_receive_timeout(true).
          let delta = after_version.wrapping_sub(before_version);
          let schedules = if step.action_taken == "Restart" && delta >= 2 { 2 } else { 1 };
          self.epoch += schedules;
          self.fires_this_epoch = 0;
        }
        self.last_deadline = after_deadline;
        self.last_version = after_version;
      },
      | "Stop" => {
        let deadline = self.current_deadline();
        self.executor.stop(&self.actor);
        self.executor.run_until_idle();
        if let Some(deadline) = deadline {
          self.clock.set(deadline);
          let generation = self.executor.clock_sample().1;
          assert!(!self.executor.fire_one_receive_timeout(deadline, generation), "stopped deadline fired");
        }
        self.last_deadline = None;
        self.last_version = 0;
      },
      | "PoisonPillAtZeroTimeout" => self.poison_pill_at_zero_timeout()?,
      | "FsmWithZeroTimeouts" => self.fsm_with_zero_timeouts()?,
      | other => {
        return Err(io::Error::other(format!("unexpected receive_timeout action `{other}`")).into());
      },
    }
    Ok(())
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn receive_timeout_mbt() {
  run_mbt("receive_timeout_mbt", SPEC, None, SEED, 40, 25, ReceiveTimeoutDriver::default());
  replay_scenario("firedIsDeliveredAfterTurnOffTest");
}

fn replay_scenario(run: &str) {
  let config = TestRunner {
    test_name: run.to_string(),
    gen_config: TestConfig {
      spec: SPEC.to_string(),
      main: None,
      test: run.to_string(),
      max_samples: Some(1),
      seed: SEED.to_string(),
    },
  };
  run_test(ReceiveTimeoutDriver::default(), config).unwrap_or_else(|error| panic!("{run}: {error:#}"));
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn receive_timeout_sender_mbt() {
  replay_scenario("deadlineHasNoSenderTest");
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn receive_timeout_child_stop_mbt() {
  replay_scenario("childStopKeepsDeadlineTest");
  replay_scenario("hookTurnOffStillFiresTest");
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn receive_timeout_zero_poison_pill_mbt() {
  replay_scenario("poisonPillAtZeroTimeoutTest");
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn receive_timeout_zero_fsm_mbt() {
  replay_scenario("fsmWithZeroTimeoutsTest");
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn receive_timeout_schedule_mbt() {
  replay_scenario("setTimeoutMatchesTheSettingTest");
  replay_scenario("influencingReschedulesTest");
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn receive_timeout_record_mbt() {
  replay_scenario("notInfluencingSetReschedulesTest");
  replay_scenario("firstSetInNotInfluencingTest");
  replay_scenario("restartKeepsTheRecordTest");
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn receive_timeout_spec_mbt() {
  for run in [
    "classifyDeadlineTest",
    "configuredDurationTest",
    "periodicKeepsDeadlineTest",
    "nonFiniteHasNoDeadlineTest",
    "stopDrainsAndCancelsTest",
    "lastWriteSetsDeadlineTest",
    "firstRestartTimeoutDeliveredTest",
  ] {
    replay_scenario(run);
  }
}

const CHILD_TERMINATED: &str = "action childTerminated(change: bool, s: Setting): bool = {";
const CHILD_TERMINATED_MUTANT: &str =
  "action childTerminated(change: bool, s: Setting): bool = childTerminatedBugChecks(change, s)\n  \
   action childTerminatedFixed(change: bool, s: Setting): bool = {";

/// A type registered as `NotInfluenceReceiveTimeout` after the actor has
/// looked the registered types up once still keeps the deadline: the cell's
/// copy of the types follows the registration (#2322).
#[test]
fn a_late_registration_reaches_a_cell_that_already_looked() {
  let mut driver = ReceiveTimeoutDriver::default();
  driver.clock.advance(Duration::from_secs(1));
  driver.push_front_and_run_one(Message::new(SetTimeoutCmd(Setting::Finite(FINITE_SECONDS)))).expect("set the timeout");
  driver.clock.advance(Duration::from_secs(1));
  driver.push_front_and_run_one(Message::new(InfluencingMsg)).expect("handle a message that influences it");
  let deadline = driver.current_deadline().expect("a deadline after the influencing message");
  driver.executor.register_not_influence_receive_timeout(TypeId::of::<LateQuietMsg>());
  driver.clock.advance(Duration::from_secs(1));
  driver.push_front_and_run_one(Message::new(LateQuietMsg)).expect("handle the late registered type");
  assert_eq!(driver.current_deadline(), Some(deadline), "a NotInfluenceReceiveTimeout message keeps the deadline");
}

const SET_TIMEOUT: &str = "action setTimeout(s: Setting): bool = setTimeoutIn(s, true, SetTimeout({ s: s }))";

#[test]
fn observes_periodic_identify_delivery() {
  let mut driver = ReceiveTimeoutDriver::default();
  driver.push_front_and_run_one(Message::new(SetTimeoutCmd(Setting::Finite(1)))).unwrap();
  driver.push_front_and_run_one(Message::new(StartPeriodic)).unwrap();
  let deadline = driver.current_deadline().unwrap();
  while driver.clock.get() < deadline {
    driver.clock.set((driver.clock.get() + TIMER_INTERVAL).min(deadline));
    driver.executor.revolver_scheduler().fire_due_tasks();
    driver.executor.run_until_idle();
  }
  let marked = driver.timers.marked.load(Ordering::SeqCst);
  let identity_in_actor = driver.timers.identity_in_actor.load(Ordering::SeqCst);
  let identity_in_dead_letters = driver.timers.identity_in_dead_letters.load(Ordering::SeqCst);
  let delivered = driver.delivered.load(Ordering::SeqCst);
  assert_eq!(delivered, 1);
  assert!(marked > 0);
  assert_eq!(identity_in_actor, 0);
  assert!(identity_in_dead_letters > 0);
}

const MUTANTS: &[RunMutant<'_, ReceiveTimeoutModelState>] = &[
  RunMutant {
    name: "identify-influences",
    from: "processMessage(influences(kind), ProcessClassified({ kind: kind }))",
    to: "classifyAsInfluencing(kind)",
    run: "classifyDeadlineTest",
    at: "ProcessClassified",
    differs: |model, rust| model.epoch == rust.epoch + 1,
  },
  RunMutant {
    name: "uses-current-duration",
    from: "action deadlineComes: bool = fireWith(NoSender)",
    to: "action deadlineComes: bool = fireCurrentSetting",
    run: "configuredDurationTest",
    at: "DeadlineComes",
    differs: |model, rust| (model.last_payload, rust.last_payload) == (2_000, 1_000),
  },
  RunMutant {
    name: "periodic-reschedules",
    from: "action processPeriodic: bool = periodicBatch(false)",
    to: "action processPeriodic: bool = periodicReschedules",
    run: "periodicKeepsDeadlineTest",
    at: "ProcessPeriodic",
    differs: |model, rust| model.epoch == rust.epoch + 1,
  },
  RunMutant {
    name: "schedules-infinite",
    from: SET_TIMEOUT,
    to: "action setTimeout(s: Setting): bool = if (s == Infinite) setTimeoutRegardlessOfSetting(s) else setTimeoutIn(s, true, SetTimeout({ s: s }))",
    run: "nonFiniteHasNoDeadlineTest",
    at: "SetTimeout",
    differs: |model, rust| (model.task, rust.task) == (Task::Scheduled(FINITE_SECONDS), Task::Empty),
  },
  RunMutant {
    name: "stop-keeps-deadline",
    from: "action stop: bool = stopWith(true, true)",
    to: "action stop: bool = keepStoppedDeadline",
    run: "stopDrainsAndCancelsTest",
    at: "Stop",
    differs: |model, rust| (model.task, rust.task) == (Task::Scheduled(FINITE_SECONDS), Task::Empty),
  },
  RunMutant {
    name: "stop-keeps-queue",
    from: "action stop: bool = stopWith(true, true)",
    to: "action stop: bool = keepStoppedQueue",
    run: "stopDrainsAndCancelsTest",
    at: "Stop",
    differs: |model, rust| (model.queued, rust.queued, model.dropped, rust.dropped) == (1, 0, 0, 1),
  },
  RunMutant {
    name: "uses-first-write",
    from: "setTimeoutIn(last, false, SetTwice({ first: first, last: last }))",
    to: "setTwiceUsingFirst(first, last)",
    run: "lastWriteSetsDeadlineTest",
    at: "SetTwice",
    differs: |model, rust| (model.task, rust.task) == (Task::Scheduled(2_000), Task::Scheduled(FINITE_SECONDS)),
  },
  RunMutant {
    name: "restart-skips-check",
    from: "firstSettingOnRestart(Finite(1000), true)",
    to: "restartWithoutChecking",
    run: "restartWithFirstSettingTest",
    at: "RestartWithFirstSetting",
    differs: |model, rust| (model.task, rust.task) == (Task::Empty, Task::Scheduled(FINITE_SECONDS)),
  },
  RunMutant {
    name: "keeps-the-deadline",
    from: "action deadlineComes: bool = fireWith(NoSender)",
    to: "action deadlineComes: bool = deadlineComesBugKeeps",
    run: "deadlineHasNoSenderTest",
    at: "DeadlineComes",
    differs: |model, rust| (model.task, rust.task) == (Task::Scheduled(FINITE_SECONDS), Task::Fired),
  },
  RunMutant {
    name: "self-sender",
    from: "action deadlineComes: bool = fireWith(NoSender)",
    to: "action deadlineComes: bool = deadlineComesBugSelfSender",
    run: "deadlineHasNoSenderTest",
    at: "DeadlineComes",
    differs: |model, rust| {
      model.fire_senders.iter().copied().eq([TimeoutSender::SelfSender])
        && rust.fire_senders.iter().copied().eq([TimeoutSender::NoSender])
    },
  },
  RunMutant {
    name: "not-influencing-cancels",
    from: "action processNotInfluencing: bool = processMessage(false, ProcessNotInfluencing)",
    to: "action processNotInfluencing: bool = processNotInfluencingBugCancels",
    run: "notInfluencingDoesNotRearmFiredTest",
    at: "ProcessNotInfluencing",
    differs: |model, rust| (model.task, rust.task) == (Task::Scheduled(FINITE_SECONDS), Task::Fired) && model.epoch == rust.epoch + 1,
  },
  RunMutant {
    name: "influencing-keeps-the-deadline",
    from: "action processInfluencing: bool = processMessage(true, ProcessInfluencing)",
    to: "action processInfluencing: bool = processInfluencingBugKeeps",
    run: "influencingReschedulesTest",
    at: "ProcessInfluencing",
    differs: |model, rust| {
      (model.task, rust.task) == (Task::Scheduled(FINITE_SECONDS), Task::Scheduled(FINITE_SECONDS)) && model.epoch + 1 == rust.epoch
    },
  },
  RunMutant {
    name: "set-timeout-skips-scheduling",
    from: SET_TIMEOUT,
    to: "action setTimeout(s: Setting): bool = setTimeoutBugSkips(s)",
    run: "setTimeoutMatchesTheSettingTest",
    at: "SetTimeout",
    differs: |model, rust| (model.task, rust.task) == (Task::Empty, Task::Scheduled(FINITE_SECONDS)) && model.epoch + 1 == rust.epoch,
  },
  RunMutant {
    name: "gate-read-only-before",
    from: SET_TIMEOUT,
    to: "action setTimeout(s: Setting): bool = setTimeoutBugGateBefore(s)",
    run: "setTimeoutMatchesTheSettingTest",
    at: "SetTimeout",
    differs: |model, rust| {
      (model.task, rust.task) == (Task::Empty, Task::Scheduled(FINITE_SECONDS))
        && model.armed
        && rust.armed
        && model.epoch + 1 == rust.epoch
    },
  },
  RunMutant {
    name: "not-influencing-set-ignores-the-version",
    from: "action setTimeoutNotInfluencing(s: Setting): bool =\n    \
           setTimeoutIn(s, false, SetTimeoutNotInfluencing({ s: s }))",
    to: "action setTimeoutNotInfluencing(s: Setting): bool = setTimeoutNotInfluencingBugIgnoresVersion(s)",
    run: "notInfluencingSetReschedulesTest",
    at: "SetTimeoutNotInfluencing",
    differs: |model, rust| {
      (model.task, rust.task) == (Task::Scheduled(FINITE_SECONDS), Task::Scheduled(FINITE_SECONDS)) && model.epoch + 1 == rust.epoch
    },
  },
  RunMutant {
    name: "restart-forgets-the-record",
    from: "action restart: bool = restartKeeping(armed)",
    to: "action restart: bool = restartKeeping(false)",
    run: "restartKeepsTheRecordTest",
    at: "Restart",
    differs: |model, rust| !model.armed && rust.armed,
  },
  RunMutant {
    name: "hook-checks-rearm",
    from: CHILD_TERMINATED,
    to: CHILD_TERMINATED_MUTANT,
    run: "childStopKeepsDeadlineTest",
    at: "ChildTerminated",
    differs: |model, rust| {
      model.task == Task::Scheduled(FINITE_SECONDS) && rust.task == Task::Scheduled(FINITE_SECONDS) && model.epoch == rust.epoch + 1
    },
  },
  RunMutant {
    name: "hook-checks-cancel",
    from: CHILD_TERMINATED,
    to: CHILD_TERMINATED_MUTANT,
    run: "hookTurnOffKeepsDeadlineTest",
    at: "ChildTerminated",
    differs: |model, rust| (model.task, rust.task) == (Task::Empty, Task::Scheduled(FINITE_SECONDS)),
  },
  RunMutant {
    name: "discards-after-turn-off",
    from: "action processReceiveTimeout: bool = {",
    to: "action processReceiveTimeout: bool = processReceiveTimeoutBugDiscards\n  \
         action processReceiveTimeoutFixed: bool = {",
    run: "firedIsDeliveredAfterTurnOffTest",
    at: "ProcessReceiveTimeout",
    differs: |model, rust| (model.delivered, rust.delivered) == (0, 1),
  },
  RunMutant {
    name: "poison-pill-drops-one-timeout",
    from: "action poisonPillAtZeroTimeout: bool = stopAfterZeroTimeouts(1, 1)",
    to: "action poisonPillAtZeroTimeout: bool = stopAfterZeroTimeouts(0, 1)",
    run: "poisonPillAtZeroTimeoutTest",
    at: "PoisonPillAtZeroTimeout",
    differs: |model, rust| (model.dropped, rust.dropped) == (1, 2),
  },
  RunMutant {
    name: "both-timeouts-before-poison-pill",
    from: "action poisonPillAtZeroTimeout: bool = stopAfterZeroTimeouts(1, 1)",
    to: "action poisonPillAtZeroTimeout: bool = stopAfterZeroTimeouts(2, 0)",
    run: "poisonPillAtZeroTimeoutTest",
    at: "PoisonPillAtZeroTimeout",
    differs: |model, rust| {
      (model.dropped, rust.dropped) == (2, 2)
        && model.poison_pill_sends == (PoisonPillSends { before: 2, after: 0 })
        && rust.poison_pill_sends == (PoisonPillSends { before: 1, after: 1 })
    },
  },
  RunMutant {
    name: "fsm-loses-state-timeout",
    from: "action fsmWithZeroTimeouts: bool = deliverStartupTimeouts(List(StateTimeout, ReceiveTimeoutZero))",
    to: "action fsmWithZeroTimeouts: bool = deliverStartupTimeouts(List(ReceiveTimeoutZero))",
    run: "fsmWithZeroTimeoutsTest",
    at: "FsmWithZeroTimeouts",
    differs: |model, rust| {
      model.startup_deliveries == [StartupDelivery::ReceiveTimeoutZero]
        && rust.startup_deliveries == [StartupDelivery::StateTimeout, StartupDelivery::ReceiveTimeoutZero]
    },
  },
];

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn receive_timeout_rejects_each_mutant() {
  assert_rejects_run_mutants(SPEC, SEED, MUTANTS, ReceiveTimeoutDriver::default);
}
