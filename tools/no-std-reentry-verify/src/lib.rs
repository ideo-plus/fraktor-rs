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

//! The scenarios of #689: an actor calls back into its own system from
//! `receive` on the same execution context, in a build of fraktor-actor
//! without its `std` feature.
//!
//! The scenarios are `no_std` so that the same code checks for
//! `thumbv7em-none-eabihf`. The tests in `tests/` run them on the host,
//! where fraktor-actor is still built without `std`: this crate sits
//! outside the root workspace so that fraktor-testkit cannot turn the
//! feature back on.

#![no_std]

extern crate alloc;

use alloc::{format, string::String, sync::Arc, vec::Vec};
use core::time::Duration;

use fraktor_actor::kernel::{
  actor::{Actor, ActorContext, Props},
  actor_ref::ActorRef,
  actor_system::ActorSystem,
  executor::ShardBoundary,
  message::{Envelope, Message},
};

/// A boundary with no other shard, no clock and no failure catcher, as a
/// single-shard system on a board has. A panic in an actor unwinds to the
/// caller that drives the system.
pub struct LocalBoundary;

impl ShardBoundary for LocalBoundary {
  fn post(&self, _envelope: Envelope) {}

  fn poll(&self) -> Option<Envelope> {
    None
  }

  fn poll_within(&self, _max: Duration) -> Option<Envelope> {
    None
  }

  fn has_pending(&self) -> bool {
    false
  }

  fn close(&self) {}
}

/// Creates a system on a [`LocalBoundary`].
pub fn system(name: &str) -> ActorSystem {
  ActorSystem::new(name, Arc::new(LocalBoundary))
}

/// What the actors of a scenario observed, in order.
#[derive(Clone, Default)]
pub struct Log(Arc<spin::Mutex<Vec<String>>>);

impl Log {
  pub fn push(&self, entry: impl Into<String>) {
    self.0.lock().push(entry.into());
  }

  pub fn entries(&self) -> Vec<String> {
    self.0.lock().clone()
  }
}

struct Recorder {
  name: &'static str,
  log:  Log,
}

impl Actor for Recorder {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) {
    let text = message.downcast_ref::<&str>().copied().unwrap_or("other");
    self.log.push(format!("{} got {text}", self.name));
  }
}

/// Props of an actor that records each `&str` it receives as
/// "`name` got `text`".
pub fn recorder(name: &'static str, log: &Log) -> Props {
  let log = log.clone();
  Props::new(move || Recorder { name, log: log.clone() })
}

/// Runs `body` once, on the first message it receives.
struct OnReceive<F>(Option<F>);

impl<F> Actor for OnReceive<F>
where
  F: FnOnce(&mut ActorContext<'_>) + Send + 'static,
{
  fn receive(&mut self, context: &mut ActorContext<'_>, _message: Message) {
    if let Some(body) = self.0.take() {
      body(context);
    }
  }
}

/// Props of an actor that runs `body` on its first message.
pub fn on_receive<F>(body: F) -> Props
where
  F: FnOnce(&mut ActorContext<'_>) + Clone + Send + Sync + 'static, {
  Props::new(move || OnReceive(Some(body.clone())))
}

/// Control: the system delivers a message when it is driven from outside
/// any `receive`.
pub fn drive_outside_receive(log: &Log) {
  let mut system = system("NoStdDrive");
  let inner = system.actor_of(recorder("inner", log));
  inner.tell("go", system.dead_letters());
  system.run_until_idle();
}

/// The target of #689: `receive` sends to another actor, drives the system
/// once through `context.system().run_one()`, and records that it resumed.
/// Pekko lets `receive` reach the system (`ActorCell.scala:568-585`), so the
/// other actor's message is handled before the `receive` returns.
pub fn run_one_from_receive(log: &Log) {
  let mut system = system("NoStdReentryRunOne");
  let inner = system.actor_of(recorder("inner", log));
  let outer_log = log.clone();
  let outer = system.actor_of(on_receive(move |context: &mut ActorContext<'_>| {
    inner.tell("go", context.self_ref());
    let delivered = context.system().run_one();
    outer_log.push(format!("outer resumed after run_one {delivered}"));
  }));
  system.run_until_idle();
  outer.tell("go", system.dead_letters());
  system.run_until_idle();
}

/// `receive` resolves its own path through `context.system()`. With `std`,
/// fraktor-actor already reuses the permit for this entry on the same
/// thread, so the outcome tells which build of fraktor-actor ran.
pub fn resolve_from_receive(log: &Log) {
  let mut system = system("NoStdReentryResolve");
  let outer_log = log.clone();
  let outer = system.actor_of(on_receive(move |context: &mut ActorContext<'_>| {
    let me: ActorRef = context.self_ref();
    let resolved = context.system().resolve_actor_ref(&me.path());
    outer_log.push(format!("resolved itself {}", resolved == me));
  }));
  system.run_until_idle();
  outer.tell("go", system.dead_letters());
  system.run_until_idle();
}
