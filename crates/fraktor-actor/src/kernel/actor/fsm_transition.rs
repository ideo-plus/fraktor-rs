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

//! The move to the next state, and the notices that report it.

use alloc::vec::Vec;

use super::fsm::Fsm;
use super::fsm::TransitionHandler;
use crate::kernel::actor::ActorContext;
use crate::kernel::actor::FsmView;
use crate::kernel::actor::Transition;
use crate::kernel::actor_ref::ActorRef;
use crate::kernel::message::Message;

impl<S, D> Fsm<S, D>
where
  S: Clone + PartialEq + Send + Sync + 'static,
  D: Send + 'static,
{
  /// Moves to `next`, telling the handlers when Pekko's `makeTransition` would.
  ///
  /// A `goto` into a state with no state function keeps the current state and
  /// data, tells no handler, notifies no listener, and sends no reply.
  /// Pekko's `makeTransition` records the failure
  /// `Next state %s does not exist` through `terminate`, which logs it and runs
  /// `onTermination`, but does not stop the actor; the port has no
  /// `onTermination` hook, so only the unchanged state remains.
  ///
  /// When the move happens, the replies recorded with `replying` are
  /// sent to the event's sender first, then the handlers run, then the
  /// listeners are told, which is Pekko's order. Returns whether the move
  /// happened, which a caller that arms the state timer only for a move
  /// that took place needs to know.
  pub(super) fn make_transition(
    &mut self,
    context: &mut ActorContext<'_>,
    target: Option<S>,
    data: Option<D>,
    replies: Vec<Message>,
    sender: ActorRef,
  ) -> bool {
    let Some((current_state, _)) = self.current.as_ref() else {
      return false;
    };
    let current_state = current_state.clone();
    let notifies = target.is_some();
    let next_state = target.unwrap_or_else(|| current_state.clone());
    if !self.has_state(&next_state) {
      return false;
    }
    let self_ref = context.self_ref();
    for reply in replies {
      context.tell_message(&sender, reply, self_ref.clone());
    }
    let reported = notifies || current_state != next_state;
    if reported {
      for handler in &mut self.transition_handlers {
        match handler {
          | TransitionHandler::Plain(handler) => {
            let current_data_ref = &self.current.as_ref().expect("the current state stands").1;
            match &data {
              | Some(next_data) => handler(context, &current_state, &next_state, current_data_ref, next_data),
              | None => handler(context, &current_state, &next_state, current_data_ref, current_data_ref),
            }
          },
          | TransitionHandler::WithView(handler) => {
            let view = FsmView::with_timers(
              self.listeners.len(),
              current_state.clone(),
              self.timer_state.clone(),
              Some(context.fsm_clock_source()),
              context.scheduler_tick_duration(),
            );
            handler(context, &view, &current_state, &next_state);
          },
        }
      }
      self.notify_listeners(context, &current_state, &next_state);
    }
    match data {
      | Some(next_data) => {
        self.current = Some((next_state, next_data));
      },
      | None => {
        if let Some((_, current_data)) = self.current.take() {
          self.current = Some((next_state, current_data));
        }
      },
    }
    // A transition that takes place clears the stop reason, as
    // Pekko's `makeTransition` replaces `currentState` with a state
    // that carries no reason.
    self.stop_reason_recorded = false;
    #[cfg(feature = "test-support")]
    if let (Some(handle), Some((state, data))) = (&self.handle, &self.current) {
      handle.write_snapshot(state, data);
    }
    true
  }

  fn notify_listeners(&mut self, context: &mut ActorContext<'_>, from: &S, to: &S) {
    if self.listeners.is_empty() {
      return;
    }
    let self_ref = context.self_ref();
    let notice = Transition { fsm: self_ref, from: from.clone(), to: to.clone() };
    for listener in &self.listeners {
      context.tell(listener, notice.clone());
    }
  }
}
