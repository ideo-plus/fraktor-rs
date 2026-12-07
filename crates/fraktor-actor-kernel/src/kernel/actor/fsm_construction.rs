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

//! What a finite state machine does while its constructor runs: the named
//! timers it starts and cancels there, and `initialize`.

use alloc::string::String;
use core::time::Duration;

use crate::kernel::actor::fsm_timer_mark::FsmTimerMode;
use crate::kernel::actor::fsm_view::{check_named_delay, check_named_period, note_setting, FsmTimerOp};
use crate::kernel::actor::scheduler_settings::check_max_delay;
use crate::kernel::actor::ActorContext;
use crate::kernel::actor::Fsm;
use crate::kernel::actor::FsmStopReason;
use crate::kernel::message::Message;

impl<S, D> Fsm<S, D>
where
  S: Clone + PartialEq + Send + Sync + 'static,
  D: Send + 'static,
{
  /// Verifies the initial state and makes the machine report its move into
  /// it once the actor starts.
  ///
  /// Mirrors `FSM.initialize()` (`FSM.scala:690-701`), which runs
  /// `makeTransition(currentState)` at the call, inside the constructor.
  /// What the original decides at the call is decided here at the call:
  /// when the initial state has no state function, the machine records the
  /// failure `Next state ... does not exist` now, ends the named timers
  /// started before this call (a timer started after it stands, as in the
  /// original), and keeps the termination handler registered before this
  /// call as the one that hears the failure. A handler registered after
  /// this call never hears it, and since the reason stays recorded, the
  /// stop that follows does not call it either (`FSM.scala:933-946`).
  ///
  /// What needs the actor's context runs in `pre_start`, the first point
  /// the actor has one, before the first message: the error log and the
  /// handler call of a failed initial state, and, for a present one, the
  /// transition from the initial state to itself, which the transition
  /// handlers and listeners hear.
  ///
  /// # Panics
  ///
  /// Panics when `start_with` was not called, as Pekko throws
  /// `IllegalStateException`. The panic happens while the recipe builds the
  /// actor, so the actor fails to start.
  pub fn initialize(&mut self) {
    assert!(self.current.is_some(), "You must call `startWith` before calling `initialize`");
    self.initialized = true;
    let Some((state, _)) = self.current.as_ref() else {
      return;
    };
    if self.has_state(state) || self.stop_reason.is_some() {
      return;
    }
    let reason = self.missing_state_reason(state);
    // Nothing has reached the executor yet, so ending the timers is
    // emptying the table and the queued operations; the values are
    // dropped after the lock is released.
    let ended =
      self.timer_state.with(|timers| (core::mem::take(&mut timers.timers), core::mem::take(&mut timers.pending_ops)));
    drop(ended);
    self.stop_reason = Some(reason);
    self.initial_termination = Some(self.termination_handler.take());
  }

  /// Starts a timer that delivers `message` to the machine once, after
  /// `delay`, from outside a state function.
  ///
  /// Mirrors `FSM.startSingleTimer` (`FSM.scala:593`) called from the
  /// constructor of an FSM subclass, before or without `initialize()`.
  /// The table answers [`is_timer_active`](Self::is_timer_active) at once;
  /// the timer reaches the executor when the actor starts, in the same
  /// dispatch as the constructor, so its delay counts from there. Inside a
  /// state function or a transition handler, use the
  /// [`FsmView`](crate::kernel::actor::FsmView) the handler receives,
  /// whose starts reach the executor when the handler returns.
  ///
  /// # Panics
  ///
  /// Panics when `delay` is over the limit of the scheduler's tick, as
  /// Pekko's scheduler rejects it when the timer is armed. A machine that
  /// has not started yet does not know the tick, so the check runs when
  /// the actor starts, which fails the start as the original's constructor
  /// fails.
  pub fn start_single_timer(&mut self, name: &str, message: Message, delay: Duration) {
    self.start_named_timer(name, message, delay, FsmTimerMode::Single);
  }

  /// Starts a timer that delivers `message`, then again one `delay` after
  /// each delivery, from outside a state function.
  ///
  /// Mirrors `FSM.startTimerWithFixedDelay` (`FSM.scala:553`). See
  /// [`start_single_timer`](Self::start_single_timer) for when the timer
  /// reaches the executor.
  ///
  /// # Panics
  ///
  /// Panics at the call when `delay` is zero, and when the actor starts
  /// when `delay` is over the scheduler's limit.
  pub fn start_timer_with_fixed_delay(&mut self, name: &str, message: Message, delay: Duration) {
    self.start_named_timer(name, message, delay, FsmTimerMode::FixedDelay);
  }

  /// Starts a timer that delivers `message` every `interval`, at a fixed
  /// rate, from outside a state function.
  ///
  /// Mirrors `FSM.startTimerAtFixedRate`. See
  /// [`start_single_timer`](Self::start_single_timer) for when the timer
  /// reaches the executor.
  ///
  /// # Panics
  ///
  /// Panics at the call when `interval` is zero, and when the actor
  /// starts when `interval` is over the scheduler's limit.
  pub fn start_timer_at_fixed_rate(&mut self, name: &str, message: Message, interval: Duration) {
    self.start_named_timer(name, message, interval, FsmTimerMode::FixedRate);
  }

  /// Cancels the timer running under `name`, if any, from outside a state
  /// function.
  ///
  /// Mirrors `FSM.cancelTimer` (`FSM.scala:611`). The table answers
  /// [`is_timer_active`](Self::is_timer_active) at once.
  pub fn cancel_timer(&mut self, name: &str) {
    self.timer_state.with(|timers| timers.cancel(name));
  }

  fn start_named_timer(&mut self, name: &str, message: Message, delay: Duration, mode: FsmTimerMode) {
    note_setting(&self.timer_state, name, &message, delay, mode);
    let timers = Some(self.timer_state.clone());
    if mode != FsmTimerMode::Single {
      check_named_period(&timers, name, delay);
    }
    if let Some(tick_duration) = self.tick_duration {
      check_named_delay(&timers, name, delay, tick_duration);
    }
    self.timer_state.with(|state| state.start(name, message, delay, mode, None));
  }

  /// Runs, once the actor has a context, what the constructor left for it:
  /// the delay check and the executor rows of the timers it started, and
  /// the error log and the handler call of an initial state `initialize`
  /// found missing. Returns whether `initialize` found it missing, in
  /// which case the initial transition does not run.
  pub(super) fn start_constructed(&mut self, context: &mut ActorContext<'_>) -> bool {
    let tick_duration = context.scheduler_tick_duration();
    self.tick_duration = Some(tick_duration);
    let over_limit: Option<String> = self.timer_state.with(|timers| {
      timers.pending_ops.iter().find_map(|op| match op {
        | FsmTimerOp::Start { delay, .. } => check_max_delay(tick_duration, *delay).err(),
        | _ => None,
      })
    });
    if let Some(message) = over_limit {
      panic!("{message}");
    }
    self.flush_timer_ops(context);
    let Some(handler_at_initialize) = self.initial_termination.take() else {
      return false;
    };
    let message = match &self.stop_reason {
      | Some(FsmStopReason::Failure(cause)) => cause.downcast_ref::<String>().cloned(),
      | _ => None,
    };
    if let Some(message) = message {
      context.publish_error(&message);
    }
    let registered_later = core::mem::replace(&mut self.termination_handler, handler_at_initialize);
    if let (Some(handler), Some(reason), Some((state, data))) =
      (self.termination_handler.as_mut(), self.stop_reason.as_ref(), self.current.as_ref())
    {
      handler(context, reason, state, data);
    }
    // The handler the machine keeps is the last one registered, as
    // `onTermination` overwrites: one registered after `initialize`
    // replaces the one that heard the failure.
    if registered_later.is_some() {
      let replaced = core::mem::replace(&mut self.termination_handler, registered_later);
      drop(replaced);
    }
    true
  }
}
