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

use alloc::{format, vec};
use core::{
  any::TypeId,
  sync::atomic::{AtomicI64, Ordering},
  time::Duration,
};

use quint_connect::{Driver, Result, State, Step};
use serde::Deserialize;

use super::{death_watch_executor, Actor, ActorContext, ActorRef, EventStreamBus, Executor, Message, Props};
use crate::kernel::{
  actor::{DeadLetter, ReceiveTimeout, ReceiveTimeoutSetting},
  dispatch::Mailbox,
  event::EventClass,
  message::Envelope,
  supervision::SupervisorStrategy,
  sync::Arc,
  tests::{assert_rejects_mutants, pick_bool, pick_enum, run_mbt, TraceMutant, UnwindCatcher},
  Clock,
};

const FINITE_TIMEOUT: Duration = Duration::from_secs(1_000);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(tag = "tag")]
enum Setting {
  Undefined,
  Infinite,
  Finite,
}

impl Setting {
  fn into_rust(self) -> ReceiveTimeoutSetting {
    match self {
      | Self::Undefined => ReceiveTimeoutSetting::Undefined,
      | Self::Infinite => ReceiveTimeoutSetting::Infinite,
      | Self::Finite => ReceiveTimeoutSetting::Finite(FINITE_TIMEOUT),
    }
  }

  fn from_rust(setting: ReceiveTimeoutSetting) -> Self {
    match setting {
      | ReceiveTimeoutSetting::Undefined => Self::Undefined,
      | ReceiveTimeoutSetting::Infinite => Self::Infinite,
      | ReceiveTimeoutSetting::Finite(_) => Self::Finite,
    }
  }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(tag = "tag")]
enum Task {
  Empty,
  Scheduled,
  Fired,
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
struct InfluencingMsg;
struct NotInfluencingMsg;
struct FailMsg;

struct SpawnTargetCmd {
  props: Arc<spin::Mutex<Option<Props>>>,
  slot: Arc<spin::Mutex<Option<ActorRef>>>,
}

struct RestartSupervisor;

impl Actor for RestartSupervisor {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) {
    if let Some(cmd) = message.downcast_ref::<SpawnTargetCmd>() {
      let props = cmd.props.lock().take().expect("props present once");
      let child = context.actor_of(props, "target").expect("spawn target actor");
      *cmd.slot.lock() = Some(child);
    }
  }

  fn supervisor_strategy(&self) -> SupervisorStrategy {
    SupervisorStrategy::default_strategy()
  }
}

struct TargetActor {
  delivered: Arc<AtomicI64>,
  restarts: Arc<AtomicI64>,
  dead_letters: ActorRef,
  pending_hook: Arc<spin::Mutex<Option<Option<Setting>>>>,
}

impl Actor for TargetActor {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) {
    if let Some(cmd) = message.downcast_ref::<SetTimeoutCmd>() {
      context.set_receive_timeout(cmd.0.into_rust());
    } else if message.is::<InfluencingMsg>() || message.is::<NotInfluencingMsg>() {
      // Handled without changing the receive timeout setting.
    } else if message.is::<FailMsg>() {
      panic!("mbt induced failure for restart");
    } else if message.is::<ReceiveTimeout>() {
      assert_eq!(
        context.sender(),
        self.dead_letters,
        "I6: delivered ReceiveTimeout sender must be no_sender (dead_letters)"
      );
      self.delivered.fetch_add(1, Ordering::SeqCst);
    }
  }

  fn post_restart(&mut self, _context: &mut ActorContext<'_>) {
    self.restarts.fetch_add(1, Ordering::SeqCst);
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

#[derive(Debug, PartialEq, Eq, Deserialize)]
struct ReceiveTimeoutModelState {
  setting: Setting,
  task: Task,
  queued: i64,
  delivered: i64,
  dropped: i64,
  fires: i64,
  epoch: i64,
  #[serde(rename = "firesThisEpoch")]
  fires_this_epoch: i64,
  alive: bool,
  restarts: i64,
}

struct ReceiveTimeoutDriver {
  executor: Executor,
  _dead_letter_bus: EventStreamBus,
  clock: Arc<MbtClock>,
  actor: ActorRef,
  dead_letters_ref: ActorRef,
  delivered: Arc<AtomicI64>,
  dropped: Arc<AtomicI64>,
  restarts: Arc<AtomicI64>,
  pending_hook: Arc<spin::Mutex<Option<Option<Setting>>>>,
  fires: i64,
  epoch: i64,
  fires_this_epoch: i64,
  last_deadline: Option<Duration>,
  last_version: u32,
}

impl ReceiveTimeoutDriver {
  fn reset(&mut self) {
    let executor = death_watch_executor();
    let dead_letter_bus = EventStreamBus::new();
    executor.set_dead_letter_bus(dead_letter_bus.downgrade());
    let clock = Arc::new(MbtClock::new());
    executor.set_clock(clock.clone());
    executor.set_failure_catcher(Arc::new(UnwindCatcher));
    executor.register_not_influence_receive_timeout(TypeId::of::<NotInfluencingMsg>());

    let dropped = Arc::new(AtomicI64::new(0));
    let dropped_counter = Arc::clone(&dropped);
    let dl_ref = executor.dead_letters();
    let expected_dl = dl_ref.clone();
    let collector = executor.function_ref("mbtReceiveTimeoutDeadLetters", move |_: &ActorRef, message: Message| {
      if let Some(dl) = message.downcast_ref::<DeadLetter>() {
        if dl.message().is::<ReceiveTimeout>() {
          assert_eq!(
            dl.sender(),
            &expected_dl,
            "I6: dropped ReceiveTimeout dead letter sender must be no_sender (dead_letters)"
          );
          dropped_counter.fetch_add(1, Ordering::SeqCst);
        }
      }
    });
    dead_letter_bus.subscribe(Some(collector), EventClass::of::<DeadLetter>()).expect("subscribe dead letters");

    let delivered = Arc::new(AtomicI64::new(0));
    let restarts = Arc::new(AtomicI64::new(0));
    let pending_hook = Arc::new(spin::Mutex::new(None));

    let supervisor = executor.try_spawn_user(Props::new(|| RestartSupervisor), Some("sup")).expect("spawn supervisor");
    let target_props = Props::new({
      let delivered = Arc::clone(&delivered);
      let restarts = Arc::clone(&restarts);
      let dead_letters = dl_ref.clone();
      let pending_hook = Arc::clone(&pending_hook);
      move || TargetActor {
        delivered: Arc::clone(&delivered),
        restarts: Arc::clone(&restarts),
        dead_letters: dead_letters.clone(),
        pending_hook: Arc::clone(&pending_hook),
      }
    });
    let target_slot = Arc::new(spin::Mutex::new(None));
    let sender = dl_ref.clone();
    supervisor.send_message(
      Message::new(SpawnTargetCmd {
        props: Arc::new(spin::Mutex::new(Some(target_props))),
        slot: Arc::clone(&target_slot),
      }),
      sender,
    );
    executor.run_until_idle();
    let actor = target_slot.lock().clone().expect("supervisor spawned target actor");

    self.executor = executor;
    self._dead_letter_bus = dead_letter_bus;
    self.clock = clock;
    self.actor = actor;
    self.dead_letters_ref = dl_ref;
    self.delivered = delivered;
    self.dropped = dropped;
    self.restarts = restarts;
    self.pending_hook = pending_hook;
    self.fires = 0;
    self.epoch = 0;
    self.fires_this_epoch = 0;
    self.last_deadline = None;
    self.last_version = 0;
  }

  fn current_task(&self) -> Task {
    let Some(state) = self.executor.inner.with(|s| s.receive_timeouts.get(&self.actor.key()).copied()) else {
      return Task::Empty;
    };
    if state.scheduled().is_some() {
      return Task::Scheduled;
    }
    let debug = alloc::format!("{state:?}");
    if debug.contains("task: Fired") {
      Task::Fired
    } else {
      Task::Empty
    }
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
      self.executor.mailbox_of(&self.actor).ok_or_else(|| std::io::Error::other("target actor mailbox missing"))?;
    let envelope = Envelope::new(self.actor.clone(), message, self.dead_letters_ref.clone());
    Mailbox::send_first(&mailbox, vec![envelope])
      .map_err(|_| std::io::Error::other("failed to prepend message to target mailbox"))?;
    let ran = self.executor.run_one();
    if !ran {
      return Err(std::io::Error::other("expected run_one to process prepended message").into());
    }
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

impl Default for ReceiveTimeoutDriver {
  fn default() -> Self {
    let executor = death_watch_executor();
    let dead_letter_bus = EventStreamBus::new();
    let placeholder = executor.try_spawn_user(Props::new(|| super::Guardian), None).expect("placeholder");
    let mut driver = Self {
      executor,
      _dead_letter_bus: dead_letter_bus,
      clock: Arc::new(MbtClock::new()),
      actor: placeholder.clone(),
      dead_letters_ref: placeholder,
      delivered: Arc::new(AtomicI64::new(0)),
      dropped: Arc::new(AtomicI64::new(0)),
      restarts: Arc::new(AtomicI64::new(0)),
      pending_hook: Arc::new(spin::Mutex::new(None)),
      fires: 0,
      epoch: 0,
      fires_this_epoch: 0,
      last_deadline: None,
      last_version: 0,
    };
    driver.reset();
    driver
  }
}

impl State<ReceiveTimeoutDriver> for ReceiveTimeoutModelState {
  fn from_driver(driver: &ReceiveTimeoutDriver) -> Result<Self> {
    let alive = driver.executor.is_live(&driver.actor);
    let setting = Setting::from_rust(driver.executor.receive_timeout_setting(driver.actor.key()));
    Ok(Self {
      setting,
      task: driver.current_task(),
      queued: driver.queued_count(),
      delivered: driver.delivered.load(Ordering::SeqCst),
      dropped: driver.dropped.load(Ordering::SeqCst),
      fires: driver.fires,
      epoch: driver.epoch,
      fires_this_epoch: driver.fires_this_epoch,
      alive,
      restarts: driver.restarts.load(Ordering::SeqCst),
    })
  }
}

impl Driver for ReceiveTimeoutDriver {
  type State = ReceiveTimeoutModelState;

  fn step(&mut self, step: &Step) -> Result {
    match step.action_taken.as_str() {
      | "init" | "step" => {
        self.reset();
      },
      | "setTimeout" => {
        let s: Setting = pick_enum(step, "s")?;
        self.clock.advance(Duration::from_secs(1));
        self.push_front_and_run_one(Message::new(SetTimeoutCmd(s)))?;
        self.sync_epoch_from_deadline();
      },
      | "processInfluencing" => {
        self.clock.advance(Duration::from_secs(1));
        self.push_front_and_run_one(Message::new(InfluencingMsg))?;
        self.sync_epoch_from_deadline();
      },
      | "processNotInfluencing" => {
        self.clock.advance(Duration::from_secs(1));
        self.push_front_and_run_one(Message::new(NotInfluencingMsg))?;
        self.sync_epoch_from_deadline();
      },
      | "deadlineComes" => {
        let deadline = self
          .current_deadline()
          .ok_or_else(|| std::io::Error::other("deadlineComes requires a scheduled receive timeout"))?;
        let queued_before = self.queued_count();
        self.clock.set(deadline);
        let fired = self.executor.fire_one_receive_timeout(self.clock.get());
        if !fired {
          return Err(std::io::Error::other("fire_one_receive_timeout returned false at deadline").into());
        }
        let queued_after = self.queued_count();
        if queued_after != queued_before + 1 {
          return Err(
            std::io::Error::other(format!(
              "deadlineComes expected mailbox length {} -> {}, got {}",
              queued_before,
              queued_before + 1,
              queued_after
            ))
            .into(),
          );
        }
        self.fires += 1;
        self.fires_this_epoch += 1;
        self.last_deadline = self.current_deadline();
        self.last_version = self.current_version();
      },
      | "processReceiveTimeout" => {
        self.clock.advance(Duration::from_secs(1));
        let ran = self.executor.run_one();
        if !ran {
          return Err(std::io::Error::other("processReceiveTimeout expected one queued ReceiveTimeout").into());
        }
        self.sync_epoch_from_deadline();
      },
      | "childTerminated" => {
        let change = pick_bool(step, "change")?;
        let hook_setting: Setting = pick_enum(step, "hookSetting")?;
        *self.pending_hook.lock() = Some(if change { Some(hook_setting) } else { None });
        let target_mailbox =
          self.executor.mailbox_of(&self.actor).ok_or_else(|| std::io::Error::other("target actor mailbox missing"))?;
        // Suspend target's user mailbox so system messages (DeathWatchNotification)
        // run without consuming any queued ReceiveTimeout user messages.
        target_mailbox.suspend();
        let child = self.executor.spawn_child(
          &self.actor,
          Props::new(|| super::Guardian),
          None,
          SupervisorStrategy::default_strategy(),
        );
        self.executor.run_until_idle();
        self.executor.stop(&child);
        self.executor.run_until_idle();
        target_mailbox.resume();
        if target_mailbox.number_of_messages() > 0 {
          Mailbox::schedule(&target_mailbox);
        }
        self.sync_epoch_from_deadline();
      },
      | "restart" => {
        self.clock.advance(Duration::from_secs(1));
        let before_deadline = self.current_deadline();
        let before_version = self.current_version();
        let target_mailbox =
          self.executor.mailbox_of(&self.actor).ok_or_else(|| std::io::Error::other("target actor mailbox missing"))?;
        self.push_front_and_run_one(Message::new(FailMsg))?;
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
          // Both the failed influencing message and finish_recreate call check_receive_timeout(true).
          let delta = after_version.wrapping_sub(before_version);
          let schedules = if delta >= 2 { 2 } else { 1 };
          self.epoch += schedules;
          self.fires_this_epoch = 0;
        }
        self.last_deadline = after_deadline;
        self.last_version = after_version;
      },
      | "stop" => {
        self.executor.stop(&self.actor);
        self.executor.run_until_idle();
        self.last_deadline = None;
        self.last_version = 0;
      },
      | other => {
        return Err(std::io::Error::other(format!("unexpected receive_timeout action `{other}`")).into());
      },
    }
    Ok(())
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn receive_timeout_mbt() {
  run_mbt("receive_timeout_mbt", "specs/receive_timeout.qnt", None, "0x2a04", 40, 25, ReceiveTimeoutDriver::default());
}

type Mutant = TraceMutant<'static, ReceiveTimeoutModelState>;

// Negative controls (#739): each mutant puts one of the defects the spec
// names in place of the action it breaks, and the real receive timeout
// rejects its traces. Two defects are not among them:
// `processReceiveTimeoutBugDiscards` differs only when a ReceiveTimeout is
// handled while the setting is not finite, which these traces never reach;
// `deadlineComesBugSelfSender` changes only `fireSenders`, which the replay
// does not compare, and the real timer fires without a sender either way.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn receive_timeout_rejects_each_mutant() {
  assert_rejects_mutants(
    "receive_timeout_mbt",
    "specs/receive_timeout.qnt",
    None,
    ("0x2a04", 40, 25),
    &[
      // A deadline that fires stays in place.
      Mutant {
        name: "keeps-the-deadline",
        from: "action deadlineComes: bool = fireWith(NoSender)",
        to: "action deadlineComes: bool = deadlineComesBugKeeps",
        differs: |model, rust| model.task != rust.task,
      },
      // A message that does not influence the timeout cancels it. The check
      // cancels and reschedules: a task of a new epoch.
      Mutant {
        name: "not-influencing-cancels",
        from: "action processNotInfluencing: bool = {",
        to: "action processNotInfluencing: bool = processNotInfluencingBugCancels\n  action processNotInfluencingFixed: bool = {",
        differs: |model, rust| (&model.task, model.epoch) != (&rust.task, rust.epoch),
      },
      // The child-terminated hook reschedules or cancels by what it checks, a
      // task of a new epoch.
      Mutant {
        name: "hook-checks",
        from: "action childTerminated(change: bool, s: Setting): bool = {",
        to: "action childTerminated(change: bool, s: Setting): bool = childTerminatedBugChecks(change, s)\n  action childTerminatedFixed(change: bool, s: Setting): bool = {",
        differs: |model, rust| (&model.task, model.epoch) != (&rust.task, rust.epoch),
      },
    ],
    ReceiveTimeoutDriver::default,
  );
}
