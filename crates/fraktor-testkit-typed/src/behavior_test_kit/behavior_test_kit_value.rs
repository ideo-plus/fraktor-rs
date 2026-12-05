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

//! Runs a behavior one message at a time.

use std::{
  any::Any,
  panic::{self, AssertUnwindSafe},
};

use fraktor_actor_typed::behavior::{Behavior, Signal};

use crate::behavior_test_kit::{
  effect::Effect,
  stubbed_actor_context::StubbedActorContext,
  test_inbox::{next_uid, TestInbox},
};

/// Runs a behavior synchronously on the calling thread, one message or signal
/// at a time, without an actor system.
///
/// Mirrors `org.apache.pekko.actor.testkit.typed.scaladsl.BehaviorTestKit`.
pub struct BehaviorTestKit<T: 'static> {
  context: StubbedActorContext<T>,
  current: Behavior<T>,
  returned: Behavior<T>,
}

impl<T: Send + 'static> BehaviorTestKit<T> {
  /// Starts `initial_behavior` as the actor named `testkit`.
  pub fn new(initial_behavior: Behavior<T>) -> Self {
    Self::named(initial_behavior, "testkit")
  }

  /// Starts `initial_behavior` as the actor named `name`, under the user
  /// guardian of a stubbed system.
  ///
  /// # Panics
  ///
  /// Panics when the started behavior is `same` or `unhandled`.
  pub fn named(initial_behavior: Behavior<T>, name: &str) -> Self {
    let path = StubbedActorContext::<T>::user_guardian().with_child(name);
    let mut context = StubbedActorContext::at(path, next_uid());
    let current = initial_behavior.clone().start(&mut context).validate_as_initial();
    context.set_current_behavior(current.clone());
    Self { context, current, returned: initial_behavior }
  }

  /// Lets the behavior handle `message`.
  ///
  /// # Panics
  ///
  /// Panics with the behavior's own panic, after the behavior is sent
  /// `PostStop`, when it fails.
  pub fn run(&mut self, message: T) {
    let outcome = panic::catch_unwind(AssertUnwindSafe(|| {
      let returned = self.current.interpret_message(&mut self.context, message);
      let current = returned.clone().canonicalize(&self.current, &mut self.context);
      (returned, current)
    }));
    self.advance(outcome);
  }

  /// Lets the behavior handle the oldest message of its own inbox.
  ///
  /// # Panics
  ///
  /// Panics when the inbox is empty, and as [`Self::run`] does.
  pub fn run_one(&mut self) {
    let message = self.context.self_inbox().receive_message();
    self.run(message);
  }

  /// Lets the behavior handle `signal`.
  ///
  /// # Panics
  ///
  /// Panics as [`Self::run`] does.
  pub fn signal(&mut self, signal: &Signal) {
    let outcome = panic::catch_unwind(AssertUnwindSafe(|| {
      let returned = self.current.interpret_signal(&mut self.context, signal);
      let current = returned.clone().canonicalize(&self.current, &mut self.context);
      (returned, current)
    }));
    self.advance(outcome);
  }

  /// Returns the inbox of the actor's own reference.
  pub fn self_inbox(&self) -> &TestInbox<T> {
    self.context.self_inbox()
  }

  /// Returns the context the behavior runs with.
  ///
  /// Mirrors `BehaviorTestKitImpl.context`, which `BehaviorSpec` uses to let
  /// the current behavior interpret a message outside of [`Self::run`].
  pub fn context_mut(&mut self) -> &mut StubbedActorContext<T> {
    &mut self.context
  }

  /// Returns the behavior the last message or signal left the actor with.
  pub fn current_behavior(&self) -> &Behavior<T> {
    &self.current
  }

  /// Returns the behavior the last message or signal returned, before it was
  /// resolved against the current one.
  pub fn returned_behavior(&self) -> &Behavior<T> {
    &self.returned
  }

  /// Takes the oldest recorded effect and asserts that it is `expected`.
  ///
  /// Mirrors `BehaviorTestKit.expectEffect`: with no effect recorded, only
  /// [`Effect::NoEffects`] is expected.
  ///
  /// # Panics
  ///
  /// Panics when the effect is another one.
  pub fn expect_effect(&mut self, expected: &Effect) {
    match self.context.poll_effect() {
      | Some(effect) => assert!(*expected == effect, "expected: {expected:?} but found {effect:?}"),
      | None => assert!(*expected == Effect::NoEffects, "expected: {expected:?} but no effects were recorded"),
    }
  }

  /// Takes the oldest recorded effect, or [`Effect::NoEffects`] when none was
  /// recorded, and returns what `matcher` makes of it.
  ///
  /// Mirrors `BehaviorTestKit.expectEffectPF` and, since an effect's variant
  /// is not a type of its own in Rust, `expectEffectType`: `matcher` returns
  /// `None` for an effect it does not match.
  ///
  /// # Panics
  ///
  /// Panics when `matcher` does not match the effect.
  pub fn expect_effect_matching<R>(&mut self, matcher: impl FnOnce(&Effect) -> Option<R>) -> R {
    let effect = self.context.poll_effect().unwrap_or(Effect::NoEffects);
    match matcher(&effect) {
      | Some(result) => result,
      | None => panic!("expected matching effect but got: {effect:?}"),
    }
  }

  /// Returns whether the actor is still alive.
  pub fn is_alive(&self) -> bool {
    self.current.is_alive()
  }

  fn advance(&mut self, outcome: Result<(Behavior<T>, Behavior<T>), Box<dyn Any + Send>>) {
    match outcome {
      | Ok((returned, current)) => {
        self.returned = returned;
        self.context.set_current_behavior(current.clone());
        self.current = current;
      },
      | Err(payload) => {
        let current = self.current.clone();
        let stopped = panic::catch_unwind(AssertUnwindSafe(|| {
          current.interpret_signal(&mut self.context, &Signal::PostStop).canonicalize(&current, &mut self.context)
        }));
        drop(stopped);
        panic::resume_unwind(payload);
      },
    }
  }
}
