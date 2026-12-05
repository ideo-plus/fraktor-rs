// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2014-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! An actor system and its lifecycle.

use alloc::collections::BTreeMap;
use alloc::string::String;
use alloc::string::ToString;
use core::any::{Any, TypeId};
use core::fmt;
use core::time::Duration;

use crate::kernel::actor::dispatch_settings::DispatchSettings;
use crate::kernel::actor::ActorSelection;
use crate::kernel::actor::AllDeadLetters;
use crate::kernel::actor::DeadLetter;
use crate::kernel::actor::DeadLetterLogLimit;
use crate::kernel::actor::DeadLetterSettings;
use crate::kernel::actor::DeadLetterSuppression;
use crate::kernel::actor::Dropped;
use crate::kernel::actor::FunctionRef;
use crate::kernel::actor::NotInfluenceReceiveTimeout;
use crate::kernel::actor::Props;
use crate::kernel::actor::SuppressedDeadLetter;
use crate::kernel::actor::UnhandledMessage;
use crate::kernel::actor_path::ActorPath;
use crate::kernel::actor_path::RootActorPath;
use crate::kernel::actor_ref::ActorRef;
use crate::kernel::actor_system::actor_name_arg::ActorNameArg;
use crate::kernel::actor_system::coordinated_shutdown::{
  ActorSystemTerminateReason, CoordinatedShutdownId, CoordinatedShutdownSettings,
};
use crate::kernel::actor_system::termination_future::TerminationFuture;
use crate::kernel::actor_system::weak_actor_system::WeakActorSystem;
use crate::kernel::actor_system::FatalErrorSettings;
use crate::kernel::actor_system::InvalidActorSystemNameException;
use crate::kernel::actor_system::RejectedExecutionException;
#[cfg(feature = "blocking-api")]
use crate::kernel::actor_system::{TerminationWaitError, WaitDeadline};
use crate::kernel::address::Address;
use crate::kernel::event::EventClass;
use crate::kernel::event::EventStream;
use crate::kernel::executor::Executor;
use crate::kernel::executor::GatedExecutor;
use crate::kernel::executor::ShardBoundary;
use crate::kernel::extension::{ExtensionEntry, ExtensionError, ExtensionId, ExtensionStartup, LibraryExtension};
use crate::kernel::scheduler::{LightArrayRevolverScheduler, Scheduler, TaskExecutor};
use crate::kernel::setup::ActorSystemSetup;
use crate::kernel::sync::Arc;
use crate::kernel::sync::Weak;
#[cfg(feature = "test-support")]
use fraktor_actor_port::scheduler::TickOutcome;
use fraktor_actor_port::supervision::FailureCatcher;
use fraktor_actor_port::DeadLetterTrampoline;

#[cfg(test)]
#[path = "actor_system_value_test.rs"]
mod tests;

/// The protocol of the address a local ported actor system answers on.
const LOCAL_PROTOCOL: &str = "pekko";

/// The root of an actor hierarchy, named by the caller at creation.
///
/// Mirrors `org.apache.pekko.actor.ActorSystem` for the lifecycle the ported
/// tests need: creating a system by name on a given shard boundary, starting
/// actors with `actor_of`, driving their messages to completion, stopping an
/// actor, and terminating the system. Dispatchers and guardians belong to
/// later goals.
///
/// The executor sits behind an `Arc` so that a [`WeakActorSystem`] can
/// reach it after the guardian is gone. A `Weak` is the only shared pointer
/// here; the executor stays singly owned by the system while the system is
/// alive.
///
/// The system is `Send + Sync` from stage 1 of #234. A call takes the
/// system's execution permit for its duration. A call made from inside
/// `receive` on the same thread reuses the permit, as Pekko lets an actor
/// call its system. Before stage 5, a call from another thread while the
/// permit is held panics with "already borrowed: re-entrant or concurrent
/// use". With `no_std`, a call from inside `receive` reuses the permit only
/// when the boundary names the caller's execution context
/// (`ShardBoundary::reentry_context_id`), and is refused in the same way
/// otherwise (#689).
///
/// Whether the system has been terminated is kept by the executor, so a handle
/// that reaches the system by its weak reference is refused in exactly the same
/// way as this value.
pub struct ActorSystem {
  name: String,
  pub(super) executor: Arc<GatedExecutor>,
  when_terminated: TerminationFuture,
  boundary: Weak<dyn ShardBoundary>,
  dead_letters: Weak<ActorRef>,
  scheduler: Arc<LightArrayRevolverScheduler>,
  default_task_executor: Arc<dyn TaskExecutor>,
  event_stream: EventStream,
  setup: ActorSystemSetup,
  extensions: BTreeMap<TypeId, ExtensionEntry>,
}

impl ActorSystem {
  /// Creates a running actor system with the given name, whose actors share
  /// `boundary` as the edge of their shard.
  ///
  /// The actors run under the panic catcher `boundary.failure_catcher()`
  /// returns, when it returns one, as [`with_setup`](Self::with_setup) wires
  /// it. The system holds an empty [`ActorSystemSetup`].
  ///
  /// The system creates the extensions libraries registered with
  /// [`library_extension!`](crate::library_extension) before it returns,
  /// as every constructor does.
  ///
  /// # Panics
  ///
  /// Panics with the message of [`InvalidActorSystemNameException`] when
  /// `name` is not made of word characters, as `ActorSystem(name)` throws
  /// (`ActorSystem.scala:837-840`). Every other constructor checks the name
  /// in the same way; [`try_new`](Self::try_new) returns the error instead.
  ///
  /// Panics, after terminating the half-started system, when a registered
  /// extension fails to be created or the registrations cannot be read.
  /// [`with_extensions`](Self::with_extensions) returns that failure
  /// instead.
  pub fn new(name: &str, boundary: Arc<dyn ShardBoundary>) -> Self {
    Self::with_setup(name, boundary, ActorSystemSetup::empty())
  }

  /// Creates a running actor system as [`new`](Self::new) does, or returns
  /// the error that refuses `name`.
  ///
  /// Mirrors `ActorSystem(name)` with the original's
  /// `IllegalArgumentException` as a value: a name matches
  /// `^[a-zA-Z0-9][a-zA-Z0-9-_]*$`, ASCII only.
  ///
  /// # Errors
  ///
  /// Returns [`InvalidActorSystemNameException`] when `name` is not made of
  /// word characters. No system is created then.
  pub fn try_new(name: &str, boundary: Arc<dyn ShardBoundary>) -> Result<Self, InvalidActorSystemNameException> {
    InvalidActorSystemNameException::check(name)?;
    Ok(Self::new(name, boundary))
  }

  /// Creates a running actor system as [`new`](Self::new) does, holding
  /// `setup` for [`setup`](Self::setup) to return.
  ///
  /// Mirrors `ActorSystem(name, setup)`. Most setups only keep their
  /// values for later reads, but a setup can affect how the system
  /// runs: a [`DispatchSettings`] in the setup is installed on the
  /// executor, whose spawn-time resolution then bounds the stash and
  /// mailbox capacities of the actors it names.
  ///
  /// # Panics
  ///
  /// Panics when `name` is not made of word characters, as
  /// [`new`](Self::new) does, before anything of the system is created.
  /// Panics as [`new`](Self::new) does when a library extension fails.
  pub fn with_setup(name: &str, boundary: Arc<dyn ShardBoundary>, setup: ActorSystemSetup) -> Self {
    Self::start(name, boundary, setup, None).with_library_extensions()
  }

  /// Starts the system without creating any extension. Every public
  /// constructor creates the library extensions after this.
  ///
  /// # Panics
  ///
  /// Panics when `name` is not made of word characters, before anything of
  /// the system is created, so every constructor refuses it in the same way.
  pub(super) fn start(
    name: &str,
    boundary: Arc<dyn ShardBoundary>,
    setup: ActorSystemSetup,
    guardian: Option<Props>,
  ) -> Self {
    if let Err(error) = InvalidActorSystemNameException::check(name) {
      panic!("{error}");
    }
    // A build with the blocking API keeps the deadlines of its asks on the
    // deadline timer the binary links (#931 S10, A2). Reading it in every
    // system's start makes a binary without one fail to link, naming the
    // symbol, whether or not it ever asks, and checks that the timer and the
    // host come from one invocation of `define_execution_host!` before any
    // actor runs.
    #[cfg(feature = "blocking-api")]
    let _deadline_timer = fraktor_actor_port::deadline_timer();
    let fatal_error_settings = setup.get::<FatalErrorSettings>().copied().unwrap_or_default();
    let boundary_catcher = boundary.failure_catcher();
    let boundary_weak = Arc::downgrade(&boundary);
    let scheduler_settings = setup
      .get::<crate::kernel::actor::SchedulerSettings>()
      .copied()
      .unwrap_or_else(crate::kernel::actor::SchedulerSettings::defaults);
    let executor = Executor::new_with_scheduler(
      Self::root_path(name),
      boundary,
      scheduler_settings,
      boundary_catcher,
      fatal_error_settings,
      guardian.is_some(),
    );
    let executor = Arc::new(GatedExecutor::for_setup(&setup, executor));
    let when_terminated = Executor::lend(&executor, |executor| executor.termination_future());
    let dead_letters = Executor::lend(&executor, |executor| executor.dead_letters_weak());
    let scheduler = Executor::lend(&executor, |executor| executor.revolver_scheduler());
    let default_task_executor = Executor::lend(&executor, |executor| executor.default_task_executor());
    let system = WeakActorSystem::new(
      name.to_string(),
      Arc::downgrade(&executor),
      boundary_weak.clone(),
      dead_letters.clone(),
      Arc::downgrade(&scheduler),
      Arc::downgrade(&default_task_executor),
    );
    let self_handle = Arc::downgrade(&executor);
    Executor::lend(&executor, |executor| executor.set_self_handle(self_handle));
    let debug = setup
      .get::<crate::kernel::actor::DebugSettings>()
      .copied()
      .unwrap_or_else(crate::kernel::actor::DebugSettings::defaults);
    // Pekko ActorSystemImpl (ActorSystem.scala:984):
    // `new EventStream(this, DebugEventStream)`.
    let event_stream = EventStream::new(system, debug.event_stream());
    Executor::lend(&executor, |executor| executor.set_event_stream(event_stream.clone()));
    if let Some(settings) = setup.get::<DispatchSettings>() {
      Executor::lend(&executor, |executor| executor.set_dispatch_settings(settings.clone()));
    }
    if let Some(guardian_strategy) = setup.get::<crate::kernel::supervision::GuardianSupervisorStrategy>() {
      let created = guardian_strategy.create();
      Executor::lend(&executor, |executor| executor.set_guardian_strategy(created));
    }
    Executor::lend(&executor, |executor| executor.apply_dispatch_setup(&setup));
    if let Some(deployer) = setup.get::<crate::kernel::actor::deploy::Deployer>() {
      Executor::lend(&executor, |executor| executor.set_deployer(deployer.clone()));
    }
    if let Some(guardian) = guardian {
      Executor::lend(&executor, |executor| executor.install_user_guardian(guardian));
    }
    Executor::lend(&executor, |executor| executor.set_debug_lifecycle(debug.lifecycle()));
    Executor::lend(&executor, |executor| executor.set_dead_letter_bus(event_stream.downgrade()));
    // The four dead letter classes are subclasses of the AllDeadLetters
    // channel, as the trait links declare in Pekko.
    event_stream.declare_subclass::<DeadLetter, AllDeadLetters>();
    event_stream.declare_subclass::<SuppressedDeadLetter, AllDeadLetters>();
    event_stream.declare_subclass::<Dropped, AllDeadLetters>();
    event_stream.declare_subclass::<UnhandledMessage, AllDeadLetters>();
    let mut system = Self {
      name: name.to_string(),
      executor,
      when_terminated,
      boundary: boundary_weak,
      dead_letters,
      scheduler,
      default_task_executor,
      event_stream,
      setup,
      extensions: BTreeMap::new(),
    };
    // Pekko ActorSystemImpl._start (ActorSystem.scala:1099-1101): the
    // listener when log-dead-letters > 0, then the unsubscriber.
    let settings = system.setup.get::<DeadLetterSettings>().copied().unwrap_or_else(DeadLetterSettings::defaults);
    if settings.limit() != DeadLetterLogLimit::Off {
      system.start_dead_letter_listener(settings);
    }
    // The system's own start installs the unsubscriber directly,
    // before the system is published: the handle is installed and the
    // subscribers present are taken first, and the watches are then
    // registered inside one borrow of the executor, so no notice is
    // left at the boundary of a freshly created system.
    let (unsubscriber, subscribers) = system.event_stream.start_unsubscriber_at_system_start();
    let bus = system.event_stream.downgrade();
    Executor::lend(&system.executor, |executor| {
      for subscriber in &subscribers {
        let subscribed = bus.upgrade().is_some_and(|bus| bus.has_subscriptions(subscriber));
        if subscribed && executor.owns(subscriber) {
          executor.watch(&unsubscriber, subscriber);
        }
      }
    });
    // The listener is now a real actor, so its initial `Create` waits on
    // the manual dispatcher. Consume it before the system is published, as
    // Pekko has its listener started by the time `ActorSystem` returns:
    // a freshly built system must leave no ready work behind.
    Executor::lend(&system.executor, |executor| executor.run_until_idle());
    system
  }

  /// Creates the extensions libraries registered at link time, or
  /// terminates the system and panics with the failure.
  pub(super) fn with_library_extensions(mut self) -> Self {
    if let Err(error) = LibraryExtension::load_all_into(&mut self) {
      self.terminate();
      panic!("the library extensions failed to load: {error}");
    }
    self
  }

  /// Creates a running actor system with `setup`, as
  /// [`with_setup`](Self::with_setup) does, that also reports a failing
  /// actor to `catcher`, as
  /// [`with_failure_catcher`](Self::with_failure_catcher) does.
  pub fn with_setup_and_failure_catcher(
    name: &str,
    boundary: Arc<dyn ShardBoundary>,
    setup: ActorSystemSetup,
    catcher: Arc<dyn FailureCatcher>,
  ) -> Self {
    let system = Self::start(name, boundary, setup, None);
    Executor::lend(&system.executor, |executor| executor.set_failure_catcher(catcher));
    system.with_library_extensions()
  }

  /// Creates a running actor system that reports a failing actor to `catcher`.
  ///
  /// The catcher is what lets a parent apply a supervisor strategy: the kernel
  /// cannot catch a panic, so it asks the port. A system created with `new`
  /// starts with the catcher its boundary supplies: the standard channel
  /// boundary supplies the platform catcher, so such a system catches a
  /// panic as Pekko does, while a boundary that supplies none lets a panic
  /// out. This entry replaces that starting catcher with `catcher`.
  pub fn with_failure_catcher(name: &str, boundary: Arc<dyn ShardBoundary>, catcher: Arc<dyn FailureCatcher>) -> Self {
    Self::with_setup_and_failure_catcher(name, boundary, ActorSystemSetup::empty(), catcher)
  }

  /// Creates a running actor system with no failure catcher, even when
  /// its boundary supplies one.
  ///
  /// Test support only: a panic of an actor of this system unwinds to the
  /// caller. This constructor disables process exit through
  /// [`FatalErrorSettings`], so the outermost call terminates the system
  /// before the panic reaches the caller.
  #[cfg(feature = "test-support")]
  #[doc(hidden)]
  pub fn without_failure_catcher(name: &str, boundary: Arc<dyn ShardBoundary>) -> Self {
    let setup = ActorSystemSetup::empty().with_setup(FatalErrorSettings::new(false));
    let system = Self::start(name, boundary, setup, None);
    Executor::lend(&system.executor, |executor| executor.clear_failure_catcher());
    system.with_library_extensions()
  }

  /// Creates a running actor system whose dead letter publications run
  /// through `trampoline` instead of the kernel's own trampoline.
  pub fn with_dead_letter_trampoline(
    name: &str,
    boundary: Arc<dyn ShardBoundary>,
    trampoline: Arc<dyn DeadLetterTrampoline>,
  ) -> Self {
    let system = Self::start(name, boundary, ActorSystemSetup::empty(), None);
    system.set_dead_letter_trampoline(trampoline);
    system.with_library_extensions()
  }

  /// Installs the trampoline the system's dead letter publications run
  /// through, replacing the one installed before.
  ///
  /// A system created with [`new`](Self::new) publishes through the
  /// kernel's own trampoline, which keeps one queue per system. The
  /// standard-library trampoline keeps its queue on the sender's thread
  /// instead, shared by every system on that thread that installed it.
  pub fn set_dead_letter_trampoline(&self, trampoline: Arc<dyn DeadLetterTrampoline>) {
    Executor::lend(&self.executor, |executor| executor.set_dead_letter_trampoline(trampoline));
  }

  /// Installs `sink`, which receives the log events the system raises.
  ///
  /// Mirrors the role of Pekko's event stream for the failures of a faulty
  /// actor: a test attaches a sink to watch the `Error` events of a stopped or
  /// restarted child. The sink also receives a `Warning` for every message an
  /// actor reports through `ActorContext::unhandled`, in the place of Pekko's
  /// `TestEventListener`; the event stream gets the `UnhandledMessage` either
  /// way. A sink outside tests therefore sees one warning per unhandled
  /// message. A system created without a sink drops the events.
  pub fn set_event_sink(&self, sink: Arc<dyn crate::kernel::actor::logging::EventSink>) {
    Executor::lend(&self.executor, |executor| executor.set_event_sink(sink));
  }

  /// Installs the monotonic clock a time-windowed supervisor strategy reads.
  ///
  /// Mirrors the `System.nanoTime` clock a Pekko `withinTimeRange` reads. The
  /// standard channel boundary supplies a clock. A custom boundary can supply
  /// its own time, or the caller can install this override before starting
  /// actors supervised with a finite window.
  pub fn set_clock(&self, clock: Arc<dyn fraktor_actor_port::Clock>) {
    Executor::lend(&self.executor, |executor| executor.set_clock(clock));
  }

  fn root_path(name: &str) -> ActorPath {
    let root = RootActorPath::new(Address::new(LOCAL_PROTOCOL, name));
    ActorPath::from_root(root)
  }

  /// Returns the name the system was created with.
  pub fn name(&self) -> &str {
    &self.name
  }

  /// Returns the setup the system was created with.
  ///
  /// Mirrors `system.settings.setup`. The port has no settings layer, so the
  /// system returns its setup directly. A system created with
  /// [`new`](Self::new) returns an empty setup.
  pub fn setup(&self) -> &ActorSystemSetup {
    &self.setup
  }

  /// Returns whether the system enables process exit on fatal errors.
  ///
  /// Mirrors `ActorSystem.Settings.JvmExitOnFatalError`. This reads the
  /// setting fixed at construction, including after the system terminates.
  pub fn exit_on_fatal_error(&self) -> bool {
    self.executor.executor().exit_on_fatal_error()
  }

  /// Starts the actor a recipe describes and returns a handle to it.
  ///
  /// Each call hands out a handle with a fresh identifier and generation zero,
  /// so handles of different actors compare unequal. The actor is started below
  /// `/user`, with the default supervisor strategy, as the guardian does for a
  /// top-level actor. The call returns before `pre_start` runs: the actor
  /// starts in its own run, once the dispatcher has run it, as Pekko's
  /// `actorOf` returns once it has enqueued `Create`.
  ///
  /// Panics once the system has been terminated, with the same cause as Pekko,
  /// which throws `IllegalStateException` from `attachChild` when a defunct
  /// guardian cannot create children.
  pub fn actor_of(&mut self, props: Props) -> ActorRef {
    match self.try_actor_of(props, None) {
      | Ok(reference) => reference,
      | Err(error) => panic!("{error}"),
    }
  }

  /// Starts a top-level actor after both the name checks and the
  /// configuration checks, answering with the refusal instead of
  /// throwing it.
  ///
  /// Mirrors `ActorSystem.actorOf(props, name)`, which throws
  /// `InvalidActorNameException` for a name that is taken, empty, or
  /// malformed, `IllegalStateException` on a terminated system, and
  /// `ConfigurationException` for a configuration that fails
  /// verification. The name is free again once the actor that holds it
  /// has stopped. The port returns these refusals as one
  /// [`ActorCreationError`](crate::kernel::actor::ActorCreationError).
  ///
  /// The name is taken as an [`ActorNameArg`]: a reference to a
  /// type that implements `AsRef<str>` is the name, and `None` (an
  /// `Option` spelling) stands for Pekko's `null` name in
  /// `actorOf(props, null)`, which is refused as an invalid name
  /// whose message mentions `null`. That is the opposite of
  /// [`try_actor_of`](Self::try_actor_of), whose `None` asks for an
  /// automatically generated name, as Pekko's `actorOf(props)` does.
  ///
  /// # Errors
  ///
  /// Returns [`ActorCreationError`](crate::kernel::actor::ActorCreationError)
  /// when the name, system state, or configuration is refused.
  pub fn actor_of_named<'name>(
    &mut self,
    props: Props,
    name: impl ActorNameArg<'name>,
  ) -> Result<ActorRef, crate::kernel::actor::ActorCreationError> {
    match name.into_option() {
      | Some(name) => self.try_actor_of(props, Some(name)),
      | None => {
        Executor::lend(&self.executor, |executor| executor.refuse_outside_top_level(Some("null")))?;
        Err(crate::kernel::actor::InvalidActorNameException::null_name().into())
      },
    }
  }

  /// Starts a top-level actor, named when `name` is given, after both
  /// the name checks and the configuration checks.
  ///
  /// This is the combined entry point the two Pekko `actorOf` forms
  /// share: both checks always run, the name checks first.
  /// [`actor_of`](Self::actor_of) is this call with no name, panicking
  /// on a refusal as Pekko throws.
  ///
  /// Here `None` means no name was requested: the actor receives an
  /// automatically generated name, as with Pekko's `actorOf(props)`.
  /// That is the opposite of [`actor_of_named`](Self::actor_of_named),
  /// whose `None` stands for Pekko's `null` name in
  /// `actorOf(props, null)` and is refused.
  ///
  /// # Errors
  ///
  /// Returns [`ActorCreationError`](crate::kernel::actor::ActorCreationError)
  /// when the name, system state, or configuration is refused.
  pub fn try_actor_of(
    &mut self,
    props: Props,
    name: Option<&str>,
  ) -> Result<ActorRef, crate::kernel::actor::ActorCreationError> {
    Executor::lend(&self.executor, |executor| executor.try_spawn_user(props, name))
  }

  /// Resolves `path` to a handle, as `ActorRefProvider.resolveActorRef`
  /// does.
  ///
  /// A live actor resolves to its own handle; a guardian path (`/`,
  /// `/user`, `/system`) resolves to the guardian's handle; any other
  /// path of this system resolves to a handle that keeps the path and
  /// answers nothing (Pekko's `EmptyLocalActorRef`); a path whose root
  /// belongs to another system resolves to the dead letters.
  pub fn resolve_actor_ref(&self, path: &ActorPath) -> ActorRef {
    Executor::lend(&self.executor, |executor| executor.resolve_actor_ref(path))
  }

  /// Creates a running actor system as [`new`](Self::new) does, and then
  /// creates the extensions `startup` lists, the library column first.
  ///
  /// Mirrors a Pekko system whose configuration lists extensions in
  /// `pekko.extensions` and `pekko.library-extensions`. The extensions
  /// libraries registered with
  /// [`library_extension!`](crate::library_extension) come before both
  /// columns, as the `reference.conf` entries of the libraries are part
  /// of `pekko.library-extensions`.
  ///
  /// # Errors
  ///
  /// A failure to create any of the extensions, or to read the link-time
  /// registrations, fails the system's creation: the half-started system
  /// is terminated and the failure is returned.
  pub fn with_extensions(
    name: &str,
    boundary: Arc<dyn ShardBoundary>,
    startup: ExtensionStartup,
  ) -> Result<Self, ExtensionError> {
    let mut system = Self::start(name, boundary, ActorSystemSetup::empty(), None);
    let created = LibraryExtension::load_all_into(&mut system).and_then(|()| startup.run(&mut system));
    if let Err(error) = created {
      system.terminate();
      return Err(error);
    }
    Ok(system)
  }

  /// Creates the extension of `id` in this system, or returns the instance
  /// an earlier registration created.
  ///
  /// Mirrors `ExtensionId.apply` and `ActorSystem.registerExtension`: the
  /// first request for an id type creates the extension, and every later
  /// request returns that same instance. A creation failure is kept and
  /// returned to later requests instead of being retried, as Pekko keeps
  /// the `Throwable` a creation raised. A request that arrives while the
  /// extension is being created — including one the creation itself makes
  /// for its own id — fails with an in-progress error. If a creation
  /// panics, the panic propagates and the id stays marked as being
  /// created, so later requests return the in-progress error rather than
  /// the panic's content; Pekko rethrows the kept exception there.
  pub fn register_extension<E: ExtensionId>(&mut self, id: &E) -> Result<Arc<E::Ext>, ExtensionError> {
    let key = TypeId::of::<E>();
    match self.extensions.get(&key) {
      | Some(ExtensionEntry::Created(erased)) => return Ok(Self::downcast_extension::<E>(erased)),
      | Some(ExtensionEntry::Failed(error)) => return Err(error.clone()),
      | Some(ExtensionEntry::Creating) => return Err(ExtensionError::in_progress()),
      | None => {},
    }
    self.extensions.insert(key, ExtensionEntry::Creating);
    // A panic in create_extension propagates with the `Creating` marker
    // left in place, as documented: the kernel has no way to catch it.
    match id.create_extension(self) {
      | Ok(extension) => {
        let erased: Arc<dyn Any + Send + Sync> = Arc::new(extension);
        self.extensions.insert(key, ExtensionEntry::Created(erased.clone()));
        Ok(Self::downcast_extension::<E>(&erased))
      },
      | Err(error) => {
        self.extensions.insert(key, ExtensionEntry::Failed(error.clone()));
        Err(error)
      },
    }
  }

  /// Returns the extension of `id` when it has been created in this
  /// system, without creating it.
  ///
  /// Mirrors `ActorSystem.extension`, which only looks up: an id that was
  /// never registered fails, a creation that failed returns its kept
  /// failure, and a creation still in progress returns an in-progress
  /// error.
  pub fn extension<E: ExtensionId>(&self, _id: &E) -> Result<Arc<E::Ext>, ExtensionError> {
    match self.extensions.get(&TypeId::of::<E>()) {
      | Some(ExtensionEntry::Created(erased)) => Ok(Self::downcast_extension::<E>(erased)),
      | Some(ExtensionEntry::Failed(error)) => Err(error.clone()),
      | Some(ExtensionEntry::Creating) => Err(ExtensionError::in_progress()),
      | None => Err(ExtensionError::not_registered()),
    }
  }

  /// Returns whether the extension of `id` has been created successfully
  /// in this system.
  ///
  /// Mirrors `ActorSystem.hasExtension` within the promise of its
  /// documentation: an id whose creation failed answers `false` here,
  /// where Pekko's `hasExtension` rethrows the kept failure. Use
  /// [`extension`](Self::extension) to see the failure itself.
  pub fn has_extension<E: ExtensionId>(&self, _id: &E) -> bool {
    matches!(self.extensions.get(&TypeId::of::<E>()), Some(ExtensionEntry::Created(_)))
  }

  /// Narrows a stored extension back to the type its id created. The
  /// registry only ever stores the value `create_extension` returned for
  /// the id type it is keyed under, so the narrowing cannot fail.
  fn downcast_extension<E: ExtensionId>(erased: &Arc<dyn Any + Send + Sync>) -> Arc<E::Ext> {
    erased.clone().downcast::<E::Ext>().expect("the registry stores the type the id created")
  }

  /// Asks `target` to stop. Its watchers are told once it has stopped.
  ///
  /// Mirrors `org.apache.pekko.actor.ActorSystem.stop`. An actor with a mailbox
  /// stops in its own run. A top-level child (`/user/*` or
  /// `/system/*`) is stopped by its guardian, which takes a `StopChild` as an
  /// ordinary message (`ActorSystem.scala:970-979`), so the message the child
  /// already holds runs first and a guardian that has stopped reports the
  /// stop as a `DeadLetter`. The system guardian leaves `StopChild` unhandled
  /// while it waits for termination hooks. Every other target gets `Terminate`
  /// directly. A temporary ask or scatter-gather reply address and a
  /// `/system/<name>` function reference stop immediately.
  pub fn stop(&mut self, target: &ActorRef) {
    Executor::lend(&self.executor, |executor| executor.stop_from_system(target));
  }

  /// Registers `watcher` to receive the `Terminated` notice of `target`.
  ///
  /// Mirrors `ActorContext.watch`. The target can be an actor from another
  /// system in the same process, a function reference, or an `ask` reply
  /// address.
  pub fn watch(&mut self, watcher: &ActorRef, target: &ActorRef) {
    Executor::lend(&self.executor, |executor| executor.watch(watcher, target));
  }

  /// Returns whether `target` no longer has a running actor behind it.
  ///
  /// Mirrors `ActorRef.isTerminated` for the actors and function references of
  /// this system: a handle reports false while its actor runs and true once the
  /// actor has stopped. A handle to a restarted actor keeps reporting false
  /// after the restart, because the restarted cell answers for the same
  /// identifier and generation. A handle of another system, or the reply
  /// address of an `ask`, has no cell here and reports true.
  pub fn is_actor_terminated(&self, target: &ActorRef) -> bool {
    Executor::lend(&self.executor, |executor| executor.is_actor_terminated(target))
  }

  /// Starts a handle whose shard runs `handler` for each delivered message.
  ///
  /// This is how the port expresses Pekko's test actor, which runs on the
  /// calling-thread dispatcher: the handle shares no cell, and posting to it
  /// runs the handler before the sender returns. The path is
  /// `<root>/system/<name>`, mirroring `systemActorOf`.
  ///
  /// Panics once the system has been terminated, as `actor_of` does: Pekko's
  /// `systemActorOf` asks the guardian for a child, so a defunct system refuses
  /// it with the same cause.
  pub fn function_ref<H>(&mut self, name: &str, handler: H) -> ActorRef
  where
    H: Fn(&ActorRef, crate::kernel::message::Message) + Send + Sync + 'static,
  {
    Executor::lend(&self.executor, |executor| executor.function_ref(name, handler))
  }

  /// Registers the function reference `watcher` to receive the
  /// `Terminated` of `target` as a message to its function.
  ///
  /// Mirrors `FunctionRef.watch`, lent through the system because the
  /// handle itself holds no executor reference.
  pub fn function_ref_watch(&mut self, watcher: &FunctionRef, target: &ActorRef) -> ActorRef {
    Executor::lend(&self.executor, |executor| executor.function_ref_watch(watcher, target))
  }

  /// Stops the function reference `watcher` from watching `target`.
  ///
  /// Mirrors `FunctionRef.unwatch`, which is idempotent.
  pub fn function_ref_unwatch(&mut self, watcher: &FunctionRef, target: &ActorRef) -> ActorRef {
    Executor::lend(&self.executor, |executor| executor.function_ref_unwatch(watcher, target))
  }

  /// Returns whether the function reference `watcher` watches `target`.
  ///
  /// Mirrors `FunctionRef.isWatching`: the registration survives the
  /// target's end until the reference unwatches or stops.
  pub fn function_ref_is_watching(&self, watcher: &FunctionRef, target: &ActorRef) -> bool {
    Executor::lend(&self.executor, |executor| executor.function_ref_is_watching(watcher, target))
  }

  /// Returns a handle that can reach the executor without owning the system.
  pub fn downgrade(&self) -> WeakActorSystem {
    WeakActorSystem::new(
      self.name.clone(),
      Arc::downgrade(&self.executor),
      self.boundary.clone(),
      self.dead_letters.clone(),
      Arc::downgrade(&self.scheduler),
      Arc::downgrade(&self.default_task_executor),
    )
  }

  /// Returns the scheduler of the system.
  ///
  /// Mirrors `ActorSystem.scheduler`.
  pub fn scheduler(&self) -> Arc<dyn Scheduler> {
    Arc::clone(&self.scheduler) as Arc<dyn Scheduler>
  }

  /// Returns the default task executor used for scheduled tasks on this system.
  pub fn default_task_executor(&self) -> Arc<dyn TaskExecutor> {
    Arc::clone(&self.default_task_executor)
  }

  /// Advances the system's scheduler by a single deterministic tick step.
  #[cfg(feature = "test-support")]
  #[doc(hidden)]
  pub fn advance_scheduler_tick(&self) -> TickOutcome {
    self.scheduler.next_tick()
  }

  /// Returns the event stream of the system.
  ///
  /// Mirrors `ActorSystem.eventStream`: the returned handle shares the
  /// subscribers of this system, so subscribing to it reaches the same stream
  /// that the system publishes its own events to.
  pub fn event_stream(&self) -> EventStream {
    self.event_stream.clone()
  }

  /// Registers the payload type `T` for dead letter suppression.
  ///
  /// Mirrors the run-time half of Pekko's `DeadLetterSuppression` marker
  /// trait: Rust cannot test trait membership at run time, so the system
  /// records the type's identity in the table the dead letter routing
  /// rules read. A message whose payload is a registered type is reported
  /// as a `SuppressedDeadLetter` and never counted by the dead letter
  /// listener.
  pub fn register_dead_letter_suppression<T: core::any::Any + DeadLetterSuppression>(&self) {
    Executor::lend(&self.executor, |executor| executor.register_dead_letter_suppression(core::any::TypeId::of::<T>()));
  }

  /// Registers `T` as a message type that does not influence the receive
  /// timeout.
  ///
  /// Mirrors the marker trait `NotInfluenceReceiveTimeout` in Pekko. Call
  /// before the first message is delivered in this system.
  pub fn register_not_influence_receive_timeout<T: core::any::Any + NotInfluenceReceiveTimeout>(&self) {
    Executor::lend(&self.executor, |executor| {
      executor.register_not_influence_receive_timeout(core::any::TypeId::of::<T>())
    });
  }

  /// Registers `T` as a control message prioritized by control-aware
  /// mailboxes.
  ///
  /// Mirrors the run-time half of Pekko's `ControlMessage` marker trait: Rust
  /// cannot test trait membership at run time, so the system records the
  /// type's identity in the table control-aware mailboxes read.
  pub fn register_control_message<T: core::any::Any + crate::kernel::dispatch::ControlMessage>(&self) {
    Executor::lend(&self.executor, |executor| executor.register_control_message(core::any::TypeId::of::<T>()));
  }

  /// Returns whether `message` does not influence the receive timeout.
  ///
  /// Test-only view of the classification, mirroring the `private[pekko]`
  /// `ReceiveTimeoutCompat`. Not a public API promise.
  #[cfg(feature = "test-support")]
  #[doc(hidden)]
  pub fn is_not_influence_receive_timeout(&self, message: &crate::kernel::message::Message) -> bool {
    Executor::lend(&self.executor, |executor| executor.is_not_influence_receive_timeout(message))
  }

  /// Starts the dead letter listener with `settings` and returns its
  /// handle, replacing the listener that is already running.
  ///
  /// Mirrors the `DeadLetterListener` a Pekko system starts at start-up
  /// when `pekko.log-dead-letters` is not off. A system starts one with
  /// the [`DeadLetterSettings`] in its setup, or the defaults when the
  /// setup holds none, so this entry is the way to change the settings
  /// of a running system: the previous listener is unsubscribed and
  /// stopped first, as Pekko's listener unsubscribes itself in
  /// `postStop`. The port has no configuration layer for the two
  /// settings, so the caller hands them in as a value.
  pub fn start_dead_letter_listener(&mut self, settings: DeadLetterSettings) -> ActorRef {
    // The subscription is made here, after the executor lock is
    // released: subscribing registers the listener with the unsubscriber,
    // whose watch locks the executor again and would panic on the
    // lock the executor's own start still holds. With the limit `Off`
    // the listener is not subscribed at all: Pekko's listener
    // with dead letter logging off never receives an event, so the handle
    // is created and returned without a subscription.
    let limit = settings.limit();
    let previous = Executor::lend(&self.executor, |executor| executor.take_dead_letter_listener());
    if let Some(previous) = previous {
      self.event_stream.unsubscribe_all(Some(previous.clone()));
      Executor::lend(&self.executor, |executor| executor.stop(&previous));
    }
    let listener = Executor::lend(&self.executor, |executor| executor.start_dead_letter_listener(settings));
    if limit != DeadLetterLogLimit::Off {
      self.event_stream.subscribe(Some(listener.clone()), EventClass::of::<DeadLetter>());
      self.event_stream.subscribe(Some(listener.clone()), EventClass::of::<Dropped>());
      self.event_stream.subscribe(Some(listener.clone()), EventClass::of::<UnhandledMessage>());
    }
    listener
  }

  /// Returns a selection that resolves `path` when a message is delivered.
  ///
  /// Mirrors `ActorSystem.actorSelection`. The selection captures the
  /// shard boundary, so it never borrows the executor when it sends.
  pub fn actor_selection(&self, path: &ActorPath) -> ActorSelection {
    Executor::lend(&self.executor, |executor| executor.actor_selection(path.clone()))
  }

  /// Returns the handle that absorbs messages which no actor takes.
  ///
  /// Mirrors `ActorSystem.deadLetters`. Pekko names the handle below the root
  /// path; the port makes one when the system is created and answers that same
  /// handle afterwards.
  pub fn dead_letters(&self) -> ActorRef {
    self.dead_letters.upgrade().unwrap_or_else(|| panic!("the actor system {} is gone", self.name)).as_ref().clone()
  }

  /// Runs every mailbox that has work, and delivers every message waiting at
  /// the boundary, until nothing is left. A mailbox runs up to the
  /// throughput of its dispatcher at a time.
  ///
  /// It first runs the work of the system's scheduler whose time has come,
  /// such as the timers of `ActorContext::timers()`, without holding the
  /// system's permit, so the messages that work sends are among those the call
  /// delivers (#938).
  pub fn run_until_idle(&mut self) {
    self.scheduler.fire_due_tasks();
    // A drain can leave an unsubscriber debug event waiting: publish
    // it with no borrow of the executor held, then resume the drain,
    // so the notices that follow are delivered after it, in order.
    let drain = |executor: &Executor| {
      executor.run_until_idle();
      executor.take_unsubscriber_debug()
    };
    let mut pending = Executor::lend(&self.executor, drain);
    while let Some(publication) = pending {
      // A publication that could not finish under a fresh borrow
      // leaves its completion to the next driver; this drain stops
      // here instead of borrowing against the driver that holds the
      // executor. A drain that resumes borrows without waiting too,
      // for the same reason.
      if !publication.publish(Some(&self.executor)) {
        return;
      }
      pending = Executor::try_lend(&self.executor, drain).flatten();
    }
  }

  /// Delivers at most one message of the manually driven dispatcher and
  /// returns whether it delivered one.
  ///
  /// This is a stepping aid for tests that check a deadline between
  /// messages; it is not one run of a mailbox. A run of a mailbox handles up
  /// to `throughput` messages; `run_one` hands a single message to a single
  /// actor and then returns, whatever the throughput of its dispatcher is.
  /// Use `run_until_idle` to drive the system the way a dispatcher does.
  ///
  /// It keeps running ready mailboxes that only have system messages to
  /// handle until it delivers one message or nothing is ready. Returns
  /// false if this call delivered neither a normal message nor an
  /// envelope.
  ///
  /// It first takes at most one envelope from the boundary and puts it
  /// behind the work that waits, so a call that delivers an envelope
  /// taken at that first step, such as an internal notice the event
  /// stream posted before the call, counts it and returns `true`. A
  /// notice posted during the call itself, after that first take - for
  /// example by the `pre_start` of an actor the call creates - is not
  /// delivered by that call: when the call then delivers no message and
  /// no envelope it returns `false`, and the notice waits for the next
  /// call.
  ///
  /// It first runs the work of the system's scheduler whose time has come,
  /// such as the timers of `ActorContext::timers()`, without holding the
  /// system's permit, so the messages that work sends are among those the call
  /// delivers (#938).
  pub fn run_one(&mut self) -> bool {
    self.scheduler.fire_due_tasks();
    // A publication this call leaves is sent before the call goes
    // on. A publication that only resumes an earlier notice does not
    // count as this call's delivery, so the call then tries the work
    // that is already ready, without polling the boundary again. The
    // continuation borrows without waiting: when another driver
    // holds the executor - the publication has left its completion
    // to that driver - the call returns what it delivered and stops.
    let mut delivered = false;
    let mut first = true;
    loop {
      let step = if first {
        Some(Executor::lend(&self.executor, |executor| {
          let step_delivered = executor.run_one();
          (step_delivered, executor.take_unsubscriber_debug())
        }))
      } else {
        Executor::try_lend(&self.executor, |executor| {
          let step_delivered = executor.run_one_without_poll();
          (step_delivered, executor.take_unsubscriber_debug())
        })
      };
      first = false;
      let Some((step_delivered, publication)) = step else {
        return delivered;
      };
      delivered = delivered || step_delivered;
      match publication {
        | Some(publication) => {
          publication.publish(Some(&self.executor));
          if delivered {
            return true;
          }
        },
        | None => return delivered,
      }
    }
  }

  /// Waits at most `max` for work for the system: a mailbox with a message
  /// to handle, a message at the boundary, or a message that one of the
  /// system's function references handled. Returns whether work came,
  /// without delivering anything; call `run_one` or `run_until_idle` to
  /// deliver it.
  pub fn await_envelope(&mut self, max: Duration) -> bool {
    Executor::lend(&self.executor, |executor| executor.await_envelope(max))
  }

  pub(super) fn next_async_wait(&self) -> Option<Duration> {
    // Only read timer state here. Lending the executor can also drive a
    // reserved termination and run its callbacks.
    let timer = self.executor.executor().time_until_next_timer();
    timer.into_iter().chain(self.scheduler.time_until_next_tick()).min()
  }

  /// Returns the end of the system, completing when it terminates.
  ///
  /// Mirrors `ActorSystem.whenTerminated` (`ActorSystem.scala:710`): a normal
  /// end answers `Ok` with the root guardian's [`Terminated`], and a failure
  /// of the root guardian answers `Err` with its
  /// [`TerminationFailure`](crate::kernel::actor_system::TerminationFailure).
  /// A failure of `/user` or `/system` ends the system normally, as the
  /// original's root guardian strategy stops it without a failure of its own.
  ///
  /// The call only copies a handle: it does not borrow the executor, so it
  /// can be taken from inside `receive` or after the system has been dropped.
  /// [`Terminated`]: crate::kernel::actor::Terminated
  pub fn when_terminated(&self) -> TerminationFuture {
    self.when_terminated.clone()
  }

  /// Stops the system and returns its end.
  ///
  /// Mirrors `ActorSystem.terminate` (`ActorSystem.scala:680`, `:1120-1135`),
  /// which starts the shutdown and answers its own `whenTerminated` future.
  /// When `run-by-actor-system-terminate` is on, the call runs the system's
  /// [`CoordinatedShutdown`](crate::kernel::actor_system::coordinated_shutdown::CoordinatedShutdown)
  /// with [`ActorSystemTerminateReason`], whose last phase terminates the
  /// system; the system ends once the tasks of the earlier phases have ended
  /// or timed out. Otherwise, or when the shutdown's phases leave out
  /// `actor-system-terminate`, the call terminates the system directly.
  /// Calling it again is a no-op that answers the same handle, as in Pekko.
  /// The returned value is not `#[must_use]`, so an existing call that only
  /// states the intent keeps compiling.
  pub fn terminate(&mut self) -> TerminationFuture {
    if !self.is_terminated() {
      let run_by_terminate = self
        .setup
        .get::<CoordinatedShutdownSettings>()
        .map_or(true, CoordinatedShutdownSettings::run_by_actor_system_terminate);
      let coordinated = if run_by_terminate { self.register_extension(&CoordinatedShutdownId).ok() } else { None };
      match coordinated.filter(|coordinated| coordinated.terminates_system()) {
        | Some(coordinated) => drop(coordinated.run(ActorSystemTerminateReason)),
        | None => self.final_terminate(),
      }
    }
    self.when_terminated.clone()
  }

  /// Terminates the system without running its coordinated shutdown.
  ///
  /// Mirrors `ActorSystemImpl.finalTerminate` (`ActorSystem.scala:1143-1148`).
  fn final_terminate(&self) {
    if !self.is_terminated() {
      Executor::lend(&self.executor, |executor| executor.terminate_system());
    }
  }

  /// Registers `callback` to run once when the system terminates.
  ///
  /// Mirrors `ActorSystem.registerOnTermination`. The system runs the
  /// callbacks it has accepted after every actor has stopped, once each, in
  /// the reverse of the order they were registered. A call made once
  /// registration has closed - after the system has terminated, or from
  /// inside a callback - is refused instead of being dropped silently.
  ///
  /// # Errors
  ///
  /// Returns [`RejectedExecutionException`] when the system has already
  /// terminated or has begun running its callbacks.
  pub fn register_on_termination<F>(&self, callback: F) -> Result<(), RejectedExecutionException>
  where
    F: FnOnce() + Send + 'static,
  {
    Executor::register_on_termination(&self.executor, callback)
  }

  /// Returns whether the system has been terminated.
  pub fn is_terminated(&self) -> bool {
    Executor::lend(&self.executor, |executor| executor.is_terminated())
  }

  /// Returns the identity of the shard boundary this system posts to.
  ///
  /// A waiting `ask` uses the same identity, taken from the recipient handle,
  /// to find the step that drives this system.
  pub fn shard_key(&self) -> usize {
    Executor::lend(&self.executor, |executor| executor.boundary_key())
  }

  /// Returns the event sink the system publishes to, if one was installed.
  ///
  /// The test kit reads it back to arm an `EventFilter` for the duration of an
  /// `intercept`.
  pub fn event_sink(&self) -> Option<Arc<dyn crate::kernel::actor::logging::EventSink>> {
    Executor::lend(&self.executor, |executor| executor.event_sink())
  }
}

#[cfg(feature = "blocking-api")]
impl ActorSystem {
  /// Lets the blocking waits of the calling context drive this system.
  ///
  /// The port drives a system from one context at a time, so a ported test
  /// that asks an actor and waits for the reply on its own thread has to run
  /// the system while it waits. After this call, a wait of this context on
  /// the system - `AskFuture::await_result` for an actor of the system,
  /// [`TerminationFuture::await_result`] for its end - steps the system one
  /// message at a time until it completes or its limit passes. A context that
  /// did not attach only waits, so another context has to drive the system.
  /// Attaching again from the same context changes nothing.
  pub fn attach_wait_driver(&self) {
    self.when_terminated.wait_drivers().attach(&self.downgrade());
  }

  /// Terminates the system and waits for it to end.
  ///
  /// Mirrors `ActorSystem.close` (`ActorSystem.scala:1137-1141`), the
  /// `AutoCloseable` side of the system: `terminate()`, and then a wait of at
  /// most `pekko.coordinated-shutdown.close-actor-system-timeout` for
  /// `whenTerminated`. The limit is read from the
  /// [`CoordinatedShutdownSettings`] of the system's setup, 60 seconds by
  /// default, and measured on the execution host's wait clock. Once it
  /// returns `Ok`, the future of [`when_terminated`](ActorSystem::when_terminated)
  /// is complete. A system that ended because its root guardian failed has
  /// ended too, so `close` answers `Ok` for it, as the original's
  /// `whenTerminated` completes in either case.
  ///
  /// The original's dispatcher threads finish the termination while `close`
  /// waits. Here the wait drives the system itself, one message at a time, so
  /// an end that `terminate()` does not finish, such as one whose termination
  /// hook answers later from another thread, is finished by the wait.
  /// Dropping the system only terminates it, as before.
  ///
  /// # Errors
  ///
  /// Returns [`TerminationWaitError::WaitTimedOut`] when the system has not
  /// ended within the limit, where the original throws `TimeoutException`.
  pub fn close(&mut self) -> Result<(), TerminationWaitError> {
    let limit = self.setup().get::<CoordinatedShutdownSettings>().map_or_else(
      || CoordinatedShutdownSettings::defaults().close_actor_system_timeout(),
      CoordinatedShutdownSettings::close_actor_system_timeout,
    );
    let future = self.terminate();
    if WaitDeadline::after(limit).drive(|| self.run_one(), || future.is_completed()) {
      Ok(())
    } else {
      Err(TerminationWaitError::WaitTimedOut)
    }
  }
}

impl Drop for ActorSystem {
  fn drop(&mut self) {
    // A dropped system gets no later call, so when its end unwinds, the drop
    // drives it once more after the unwinding has ended. The termination
    // callbacks the end has taken run then, as the next drive would run them.
    // A shutdown task that is still waiting would hold the end back, and
    // nothing drives the system after the drop, so the drop then terminates
    // the system directly.
    let executor = Arc::clone(&self.executor);
    crate::kernel::execution_host::settle_unwind(
      || {
        self.terminate();
        self.final_terminate();
      },
      || {
        let _settled = Executor::try_lend(&executor, |_| ());
      },
    );
  }
}

impl fmt::Debug for ActorSystem {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.debug_struct("ActorSystem").field("name", &self.name).field("terminated", &self.is_terminated()).finish()
  }
}
