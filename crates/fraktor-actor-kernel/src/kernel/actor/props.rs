// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! A recipe that creates one actor.

use alloc::boxed::Box;

use crate::kernel::actor::dispatch_settings::MailboxRequirement;
use crate::kernel::actor::logging::ActorLogClass;
use crate::kernel::actor::logging::LogPublisher;
use crate::kernel::actor::Actor;
use crate::kernel::actor::ActorContext;
use crate::kernel::actor::DiagnosticActorAdapter;
use crate::kernel::actor::DiagnosticActorLogging;
use crate::kernel::message::Message;
use crate::kernel::sync::Arc;

#[cfg(test)]
#[path = "props_test.rs"]
mod tests;

type ActorFactory = Arc<dyn Fn(&mut ActorContext<'_>) -> Box<dyn Actor> + Send + Sync>;

/// A recipe that creates an actor when the system is asked to start it.
///
/// Mirrors `org.apache.pekko.actor.Props`, which packages a factory, the actor
/// class, and its arguments. The factory captures its arguments and the recipe
/// records the actor type's mailbox requirement. A supervisor can reuse the
/// recipe to build a fresh actor when a child fails.
///
/// A recipe travels as a message, because a test supervisor answers an `ask`
/// with the recipe for the child it creates. A `Message` must be `Send + Sync`,
/// so the recipe must be too.
pub struct Props {
  factory: ActorFactory,
  actor_log_class: ActorLogClass,
  mailbox_requirement: Option<Arc<MailboxRequirement>>,
  dispatcher: Option<Arc<str>>,
  mailbox: Option<Arc<str>>,
  router: Option<crate::kernel::actor::RouterConfig>,
  group_router: Option<crate::kernel::actor::GroupRouterConfig>,
  from_config: Option<crate::kernel::actor::FromConfig>,
  custom_router: Option<Arc<dyn crate::kernel::actor::CustomRouterConfig>>,
}

/// The actor that [`Props::empty`] builds.
///
/// Mirrors `Props.EmptyActor`, whose `receive` is `Actor.emptyBehavior`: it
/// covers no message. The port has no partial function to fall through, so the
/// actor reports each message it is given through
/// [`ActorContext::unhandled`](crate::kernel::actor::ActorContext::unhandled).
struct EmptyActor;

impl Actor for EmptyActor {
  fn receive(
    &mut self,
    context: &mut ActorContext<'_>,
    message: Message,
  ) -> Result<(), crate::kernel::actor::supervision::ActorError> {
    context.unhandled(message);
    Ok(())
  }
}

impl Props {
  /// Creates a recipe for an actor that handles no message.
  ///
  /// Mirrors `Props.empty`, which is `Props[EmptyActor]()` over
  /// `Actor.emptyBehavior`. Every message that reaches the actor is reported
  /// through [`ActorContext::unhandled`], so an actor built from this recipe
  /// answers nothing and reports each message it is sent.
  ///
  /// Do not make this actor a subscriber of
  /// [`UnhandledMessage`](crate::kernel::actor::UnhandledMessage) or of every
  /// event: it treats the report it receives as another message it does not
  /// handle and reports that in turn, so the stream never goes idle. Pekko
  /// behaves the same way, because `aroundReceive` calls `unhandled` for a
  /// message `emptyBehavior` does not match. A subscriber that watches
  /// unhandled messages must handle or ignore them.
  pub fn empty() -> Self {
    Self::new(|| EmptyActor)
  }

  /// Creates a recipe from a factory.
  ///
  /// The factory is wrapped so that a recipe can travel as a message and be
  /// cloned, which a shared `Arc` gives for free. A recipe inherits the
  /// `Send + Sync` bound of `Message`, so the factory must satisfy it: a
  /// recipe that crosses a shard boundary is created on the receiving thread.
  ///
  /// The factory cannot borrow the actor that makes the recipe, as Pekko
  /// refuses a creator that closes over its enclosing instance
  /// (`Props.create` with a non-static anonymous `Creator`). A child's recipe
  /// moves what it needs instead:
  ///
  /// ```
  /// # use fraktor_actor_port::ExecutionHost;
  /// # struct Host;
  /// # impl ExecutionHost for Host {
  /// #   fn catch(&self, body: &mut dyn FnMut()) -> Result<(), Box<dyn core::any::Any + Send>> {
  /// #     body();
  /// #     Ok(())
  /// #   }
  /// #   fn resume(&self, _payload: Box<dyn core::any::Any + Send>) -> ! {
  /// #     panic!("resumed")
  /// #   }
  /// #   fn context_id(&self) -> Option<usize> {
  /// #     None
  /// #   }
  /// #
  /// #   fn random_u64(&self) -> u64 {
  /// #     0x5eed
  /// #   }
  /// # }
  /// # fraktor_actor_port::define_execution_host!(Host);
  /// use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
  /// use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props};
  /// use fraktor_actor_kernel::kernel::message::Message;
  ///
  /// struct Child(usize);
  /// impl Actor for Child {
  ///   fn receive(&mut self, _: &mut ActorContext<'_>, _: Message) -> Result<(), ActorError> {
  ///     Ok(())
  ///   }
  /// }
  ///
  /// struct Parent {
  ///   greeting: String,
  /// }
  /// impl Parent {
  ///   fn child_props(&self) -> Props {
  ///     let length = self.greeting.len();
  ///     Props::new(move || Child(length))
  ///   }
  /// }
  /// # Parent { greeting: String::from("hello") }.child_props();
  /// ```
  ///
  /// A factory that borrows the parent does not compile:
  ///
  /// ```compile_fail
  /// # use fraktor_actor_port::ExecutionHost;
  /// # struct Host;
  /// # impl ExecutionHost for Host {
  /// #   fn catch(&self, body: &mut dyn FnMut()) -> Result<(), Box<dyn core::any::Any + Send>> {
  /// #     body();
  /// #     Ok(())
  /// #   }
  /// #   fn resume(&self, _payload: Box<dyn core::any::Any + Send>) -> ! {
  /// #     panic!("resumed")
  /// #   }
  /// #   fn context_id(&self) -> Option<usize> {
  /// #     None
  /// #   }
  /// #
  /// #   fn random_u64(&self) -> u64 {
  /// #     0x5eed
  /// #   }
  /// # }
  /// # fraktor_actor_port::define_execution_host!(Host);
  /// use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
  /// use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props};
  /// use fraktor_actor_kernel::kernel::message::Message;
  ///
  /// struct Child(usize);
  /// impl Actor for Child {
  ///   fn receive(&mut self, _: &mut ActorContext<'_>, _: Message) -> Result<(), ActorError> {
  ///     Ok(())
  ///   }
  /// }
  ///
  /// struct Parent {
  ///   greeting: String,
  /// }
  /// impl Parent {
  ///   fn child_props(&self) -> Props {
  ///     Props::new(|| Child(self.greeting.len()))
  ///   }
  /// }
  /// ```
  ///
  /// The factory makes one concrete actor type, as Pekko refuses an abstract
  /// actor class. A factory of an unsized actor does not compile:
  ///
  /// ```compile_fail
  /// # use fraktor_actor_port::ExecutionHost;
  /// # struct Host;
  /// # impl ExecutionHost for Host {
  /// #   fn catch(&self, body: &mut dyn FnMut()) -> Result<(), Box<dyn core::any::Any + Send>> {
  /// #     body();
  /// #     Ok(())
  /// #   }
  /// #   fn resume(&self, _payload: Box<dyn core::any::Any + Send>) -> ! {
  /// #     panic!("resumed")
  /// #   }
  /// #   fn context_id(&self) -> Option<usize> {
  /// #     None
  /// #   }
  /// #
  /// #   fn random_u64(&self) -> u64 {
  /// #     0x5eed
  /// #   }
  /// # }
  /// # fraktor_actor_port::define_execution_host!(Host);
  /// use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
  /// use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props};
  /// use fraktor_actor_kernel::kernel::message::Message;
  ///
  /// struct Child;
  /// impl Actor for Child {
  ///   fn receive(&mut self, _: &mut ActorContext<'_>, _: Message) -> Result<(), ActorError> {
  ///     Ok(())
  ///   }
  /// }
  ///
  /// Props::new(|| -> Box<dyn Actor> { Box::new(Child) });
  /// ```
  pub fn new<F, A>(factory: F) -> Self
  where
    F: Fn() -> A + Send + Sync + 'static,
    A: Actor + 'static,
  {
    Self::with_context(move |_context| factory())
  }

  /// Creates a recipe from a factory that receives this actor's [`ActorContext`]
  /// during construction.
  ///
  /// Mirrors Pekko's `ActorCell.newActor`, which binds the actor's `context`
  /// before invoking the actor constructor so construction may spawn children
  /// with [`ActorContext::actor_of`], watch actors, or replace the initial
  /// behaviour before `pre_start` runs. If the initial factory call panics,
  /// supervision handles the initialization failure before `pre_start` runs.
  pub fn with_context<F, A>(factory: F) -> Self
  where
    F: Fn(&mut ActorContext<'_>) -> A + Send + Sync + 'static,
    A: Actor + 'static,
  {
    Self {
      factory: Arc::new(move |context| Box::new(factory(context))),
      actor_log_class: ActorLogClass::of::<A>(),
      mailbox_requirement: A::mailbox_requirement().map(Arc::new),
      dispatcher: None,
      mailbox: None,
      router: None,
      group_router: None,
      from_config: None,
      custom_router: None,
    }
  }

  /// Creates a recipe for an actor that mixes in `DiagnosticActorLogging`.
  ///
  /// Mirrors `Props[A]` for a class that extends `DiagnosticActorLogging`.
  /// Rust cannot override `aroundReceive` through a trait, so the recipe is
  /// where the actor states it: `factory` receives the actor's log, which the
  /// actor returns from [`DiagnosticActorLogging::log`]. The system binds the
  /// log to its event stream and the actor's path when the instance starts,
  /// and installs [`DiagnosticActorLogging::mdc`] of each message on it while
  /// the behaviour handles that message.
  pub fn diagnostic<F, A>(factory: F) -> Self
  where
    F: Fn(LogPublisher) -> A + Send + Sync + 'static,
    A: DiagnosticActorLogging + 'static,
  {
    let mut props = Self::new(move || DiagnosticActorAdapter::new(factory(LogPublisher::unbound())));
    props.actor_log_class = ActorLogClass::of::<A>();
    props
  }

  /// Records the name of the dispatcher the actor should run on.
  ///
  /// Mirrors `Props.withDispatcher(name)`. The goal that introduces the child
  /// name records states that the port keeps the name only: interpreting a
  /// configuration text and modelling a thread pool belong to a later goal.
  /// The name therefore travels with the recipe and is readable through
  /// [`Props::dispatcher`]. It is not inert, though: at spawn the
  /// executor resolves it against the system's
  /// [`DispatchSettings`](crate::kernel::actor::dispatch_settings::DispatchSettings)
  /// and the resolved definition decides the actor's stash and mailbox
  /// capacities.
  pub fn with_dispatcher(mut self, name: &str) -> Self {
    self.dispatcher = Some(Arc::from(name));
    self
  }

  /// Returns the dispatcher name the recipe records, when one was set.
  ///
  /// Mirrors `Props.dispatcher`, narrowed to the name record this port keeps.
  pub fn dispatcher(&self) -> Option<&str> {
    self.dispatcher.as_deref()
  }

  /// Records the name of the mailbox the actor should use.
  ///
  /// Mirrors `Props.withMailbox(name)`. As with
  /// [`with_dispatcher`](Self::with_dispatcher), the port keeps the name
  /// only: the executor resolves it against the system's
  /// [`DispatchSettings`](crate::kernel::actor::dispatch_settings::DispatchSettings) when
  /// the actor is spawned. Naming a mailbox selects that mailbox's
  /// definition for mailbox capacity. A bounded built-in mailbox inherits
  /// capacity from `default-mailbox` when its own capacity is unset. The stash
  /// capacity can fall back to the dispatcher's definition.
  /// A router uses this mailbox for its head and, for a pool, its routees.
  pub fn with_mailbox(mut self, name: &str) -> Self {
    self.mailbox = Some(Arc::from(name));
    self
  }

  /// Returns the mailbox name the recipe records, when one was set.
  ///
  /// Mirrors `Props.mailbox`, narrowed to the name record this port keeps.
  pub fn mailbox(&self) -> Option<&str> {
    self.mailbox.as_deref()
  }

  pub(crate) fn mailbox_requirement(&self) -> Option<&MailboxRequirement> {
    self.mailbox_requirement.as_deref()
  }

  /// Records the router this recipe's actor would head.
  ///
  /// Mirrors `Props.withRouter(router)`. A supported pool creates a router
  /// head and uses this recipe to create its child routees.
  pub fn with_router(mut self, router: crate::kernel::actor::RouterConfig) -> Self {
    self.router = Some(router);
    self.group_router = None;
    self.from_config = None;
    self.custom_router = None;
    self
  }

  /// Returns the router the recipe records, when one was set.
  ///
  /// Mirrors `Props.routerConfig` narrowed to the record this port
  /// keeps.
  pub fn router(&self) -> Option<&crate::kernel::actor::RouterConfig> {
    self.router.as_ref()
  }

  /// Records the group router this recipe's actor heads, clearing any pool
  /// router configuration previously set on this recipe.
  ///
  /// Mirrors `Props.withRouter(group)`.
  pub fn with_group_router(mut self, router: crate::kernel::actor::GroupRouterConfig) -> Self {
    self.group_router = Some(router);
    self.router = None;
    self.from_config = None;
    self.custom_router = None;
    self
  }

  /// Returns the group router the recipe records, when one was set.
  pub fn group_router(&self) -> Option<&crate::kernel::actor::GroupRouterConfig> {
    self.group_router.as_ref()
  }

  /// Records that this recipe's actor heads the router the deployment
  /// section of its path names, clearing any pool or group router
  /// previously set on this recipe.
  ///
  /// Mirrors `Props.withRouter(FromConfig)`, which `FromConfig.props`
  /// builds.
  pub fn with_from_config(mut self, from_config: crate::kernel::actor::FromConfig) -> Self {
    self.from_config = Some(from_config);
    self.router = None;
    self.group_router = None;
    self.custom_router = None;
    self
  }

  pub(crate) fn router_from_config(&self) -> Option<&crate::kernel::actor::FromConfig> {
    self.from_config.as_ref()
  }

  /// Records that this recipe's actor heads a router the user writes,
  /// clearing any other router previously set on this recipe.
  ///
  /// Mirrors `Props.withRouter(customRouterConfig)`, which the deployment
  /// of a section naming a user's router applies.
  pub(crate) fn with_custom_router(mut self, router: Arc<dyn crate::kernel::actor::CustomRouterConfig>) -> Self {
    self.custom_router = Some(router);
    self.router = None;
    self.group_router = None;
    self.from_config = None;
    self
  }

  pub(crate) fn custom_router(&self) -> Option<&Arc<dyn crate::kernel::actor::CustomRouterConfig>> {
    self.custom_router.as_ref()
  }

  /// Returns whether the recipe records a router of any kind: a pool, a
  /// group, a user's router, or one taken from the deployment.
  ///
  /// Mirrors `props.routerConfig != NoRouter`, the test that sends a
  /// creation down the router branch of `LocalActorRefProvider.actorOf`.
  pub(crate) fn has_router(&self) -> bool {
    self.router.is_some() || self.group_router.is_some() || self.from_config.is_some() || self.custom_router.is_some()
  }

  /// Builds head props with the original mailbox and the head's dispatcher.
  pub(crate) fn for_router_head<F, A>(&self, dispatcher: &str, factory: F) -> Self
  where
    F: Fn() -> A + Send + Sync + 'static,
    A: Actor + 'static,
  {
    let mut head = Self::new(factory).with_dispatcher(dispatcher);
    head.mailbox.clone_from(&self.mailbox);
    head
  }

  /// Returns this router head's recipe, which panics as Pekko's
  /// `RouterActor` constructor throws in a plain `ActorCell` once `failed`
  /// holds: a head whose queue threw is started by `initWithFailure` as a
  /// plain cell (`routing/RoutedActorCell.scala:158-162`), so every later
  /// build of it fails instead of running a head without routees.
  pub(crate) fn failing_router_head_when(mut self, failed: impl Fn() -> bool + Send + Sync + 'static) -> Self {
    let factory = Arc::clone(&self.factory);
    self.factory = Arc::new(move |context: &mut ActorContext<'_>| {
      assert!(
        !failed(),
        "Router actor can only be used in RoutedActorRef, not in class org.apache.pekko.actor.ActorCell"
      );
      factory(context)
    });
    self
  }

  /// Returns a copy of this recipe with any router configuration removed, for
  /// spawning individual routees under a router head.
  pub(crate) fn without_router(&self) -> Self {
    Self {
      factory: Arc::clone(&self.factory),
      actor_log_class: self.actor_log_class,
      mailbox_requirement: self.mailbox_requirement.clone(),
      dispatcher: self.dispatcher.clone(),
      mailbox: self.mailbox.clone(),
      router: None,
      group_router: None,
      from_config: None,
      custom_router: None,
    }
  }

  pub(crate) fn create_actor(&self, context: &mut ActorContext<'_>) -> Box<dyn Actor> {
    (self.factory)(context)
  }

  pub(crate) fn actor_log_class(&self) -> ActorLogClass {
    self.actor_log_class
  }
}

impl Clone for Props {
  fn clone(&self) -> Self {
    Self {
      factory: Arc::clone(&self.factory),
      actor_log_class: self.actor_log_class,
      mailbox_requirement: self.mailbox_requirement.clone(),
      dispatcher: self.dispatcher.clone(),
      mailbox: self.mailbox.clone(),
      router: self.router.clone(),
      group_router: self.group_router.clone(),
      from_config: self.from_config.clone(),
      custom_router: self.custom_router.clone(),
    }
  }
}
