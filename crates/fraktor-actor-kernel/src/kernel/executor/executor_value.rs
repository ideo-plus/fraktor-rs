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
// Copyright (C) 2014-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The executor that owns one shard of actors and runs their messages.

use alloc::{
  borrow::Cow,
  boxed::Box,
  collections::{BTreeMap, BTreeSet, VecDeque},
  string::{String, ToString},
  vec::Vec,
};
use core::time::Duration;

#[cfg(target_has_atomic = "64")]
use portable_atomic::AtomicU64;
use portable_atomic::{AtomicBool, AtomicUsize, Ordering};

use super::all_for_one_children::AllForOneChildren;
use super::boundary_gate::BoundaryGate;
use super::child_names::ChildNames;
use super::clock_generation::ClockGeneration;
use super::dispatcher_task_executor::DispatcherTaskExecutor;
use super::end_stage::{EndStage, SystemDown};
use super::executor_id::ExecutorId;
#[cfg(feature = "test-support")]
use super::gated_executor::CallingThreadHold;
use super::gated_executor::{GatedExecutor, Permit, SettlePoint};
use super::internal_task_executor::InternalTaskExecutor;
use super::supervision_sends::SupervisionSends;
use super::system_lifecycle::{FatalDelivery, Guardian, SystemGuardianPhase, SystemLifecycle, TerminationOrder};
use super::user_guardian_sender_generation::UserGuardianSenderGeneration;
use super::user_guardian_watch_delivery::UserGuardianWatchDelivery;
#[cfg(feature = "blocking-api")]
use crate::kernel::actor::actor_system::WaitDrivers;
use crate::kernel::actor::actor_system::{
  FatalErrorSettings, TerminationFailure, TerminationFuture, TerminationOutcome,
};
use crate::kernel::actor::check_max_delay;
#[cfg(feature = "blocking-api")]
use crate::kernel::actor::scheduler::ScheduleError;
#[cfg(feature = "test-support")]
use crate::kernel::actor::test_support::ActorControl;
#[cfg(feature = "test-support")]
use crate::kernel::actor::test_support::ActorHandle;
#[cfg(feature = "test-support")]
use crate::kernel::actor::test_support::SyncSetStateReply;
#[cfg(feature = "test-support")]
use crate::kernel::dispatch::AcquireCell;
use crate::kernel::dispatch::CallingThreadRunner;
use crate::kernel::dispatch::CauseOrigin;
use crate::kernel::dispatch::InitializationWrapper;
use crate::kernel::dispatch::UnstartedQueue;
#[cfg(feature = "blocking-api")]
use crate::kernel::executor::SystemBoundDeadline;
#[cfg(not(target_has_atomic = "64"))]
use crate::kernel::id_allocator::IdAllocator;
use crate::kernel::{
  actor::actor_path::{ActorPath, RootActorPath},
  actor::actor_ref::{
    next_actor_id, next_actor_ref, next_actor_uid, ActorRef, ActorRefKind, DeadLettersEndpoint, SystemRoute,
  },
  actor::actor_system::RejectedExecutionException,
  actor::address::{ActorPathExtractor, RelativeActorPath},
  actor::scheduler::{
    fixed_rate_next_deadline, wheel_deadline_rounded, LightArrayRevolverScheduler, Scheduler, TaskExecutor,
  },
  actor::supervision::{CauseLink, Directive, ErrorCause, FailureCause, FailureKind, SupervisorStrategy},
  actor::{
    deploy::{Deployer, GroupKind},
    dispatch_settings::{
      CapacityLimit, DispatchResolutionError, DispatchSettings, MailboxKind, MailboxRequirement, MailboxSemantics,
      DEFAULT_BOUNDED_MAILBOX_CAPACITY, DEFAULT_MAILBOX_ID,
    },
    logging::{empty_mdc, ActorLogClass, Debug, Error, EventSink, LogEvent, Warning},
    ActorContext, ActorCreationError, ActorIdentity, ActorKilledException, ActorSelection, ActorSelectionMessage,
    AnyDeadLetter, BehaviorStack, ConfigurationException, DeadLetter, DeadLetterSettings, DeadLettersShared,
    DeathPactException, DebugSettings, FsmTimerMark, FsmTimerMode, FunctionRef, Identify, IllegalStateException,
    InvalidActorNameException, Kill, NotInfluenceReceiveTimeoutTimerMsg, PoisonPill, PoolKind, Props, ReceiveTimeout,
    ReceiveTimeoutSetting, ReceiveTimeoutState, RegisterTerminationHook, SchedulerSettings, SharedTrampoline,
    Terminated, TerminationHook, TerminationHookDone, TimerSchedulerImpl, UnhandledMessage,
    UnsupportedOperationException, WatchNotice,
  },
  dispatch::{
    ActorInitializationException, BoundedControlAwareQueue, BoundedQueue, ControlAwareQueue,
    DispatcherExecutorSettings, DispatcherKind, DispatcherPool, Dispatchers, ExecutionContextExecutor, Failure,
    LoggerQueue, Mailbox, MailboxCell, MailboxRun, ManualExecutor, ManualTask, MessageDispatcher, MessageQueue, Next,
    ReadyTask, ReservationTracker, RestartCause, RunLimits, RunOutcome as MailboxOutcome, SystemMessage, Throughput,
    Ticket, UnboundedQueue, UserTurn, DEFAULT_DISPATCHER_ID,
  },
  event::{DeadLetterListener, EventStream, EventStreamBus, EventStreamBusWeak},
  executor::{
    ActorCell, ActorTree, ArrivalNotice, DeathWatch, DeferredReply, FailedMessage, FunctionBoundary,
    ScatterGatherTimeoutKey, ShardBoundary, TerminatedNotice, WatchKey,
  },
  message::{Envelope, Message},
  routing::{
    AddRoutee, AdjustPoolSize, BroadcastRoutingLogic, GetRoutees, RandomRoutingLogic, RemoveRoutee, Resize,
    RoundRobinRoutingLogic, RoutedEndpoint, Routee, Routees, Router, RoutingLogic,
    ScatterGatherFirstCompletedRoutingLogic, SmallestMailboxRoutingLogic,
  },
  sync::{Arc, LockCell, SpinLockFactory, Weak},
};
use fraktor_actor_kernel_domain::executor::{FallbackExecutorChoice, FallbackThroughputChoice};
use fraktor_actor_kernel_domain::supervision::{RestartHistory, RetryLimit};
use fraktor_actor_port::supervision::{FailureCatcher, RunOutcome};
use fraktor_actor_port::sync::LockFactory;
use fraktor_actor_port::{
  Clock, DeadLetterTrampoline, DispatcherExecutor, DispatcherExecutorConfig, DispatcherExecutorFactory, PanicPayload,
};

#[cfg(test)]
#[path = "executor_value_test.rs"]
mod tests;

#[cfg(all(feature = "test-support", target_has_atomic = "64"))]
static NEXT_SPAWN: AtomicU64 = AtomicU64::new(0);

#[cfg(all(feature = "test-support", not(target_has_atomic = "64")))]
static NEXT_SPAWN: IdAllocator = IdAllocator::new(0);

/// The cause name Pekko reports when `Kill` ends an actor.
const ACTOR_KILLED_CAUSE: &str = "ActorKilledException";

/// The cause name Pekko reports when an actor leaves `Terminated` unhandled.
const DEATH_PACT_CAUSE: &str = "DeathPactException";

/// The cause name Pekko reports when an actor fails during `preStart`.
const ACTOR_INITIALIZATION_CAUSE: &str = "ActorInitializationException";

/// The cause a pool routee's refused configuration raises.
const CONFIGURATION_CAUSE: &str = "ConfigurationException";

/// The cause name Pekko reports when `pre_restart` throws.
const PRE_RESTART_CAUSE: &str = "PreRestartException";

/// The cause name Pekko reports when a restart itself fails.
const POST_RESTART_CAUSE: &str = "PostRestartException";

/// The cause name Pekko reports for a rejected timer delay.
const ILLEGAL_ARGUMENT_CAUSE: &str = "IllegalArgumentException";

/// The cause name Pekko reports when one of its own `assert`s fails in an
/// actor's run.
const ASSERTION_ERROR_CAUSE: &str = "AssertionError";

/// The message a `Kill` carries into the failure of the instance it ends.
const ACTOR_KILLED_MESSAGE: &str = "Kill";

/// The log class the ported tests pass for an event an actor raises.
pub(crate) const ACTOR_LOG_CLASS: i32 = 3;

/// Outcome of resolving a dispatcher name across `DispatchSettings` and
/// `Dispatchers`.
enum DispatcherLookup<'a> {
  Configured(&'a str),
  Undefined,
  Broken(DispatchResolutionError),
}

/// Returns the next number from the counter that names test actors without a
/// name, which `TestActorRef` keeps for the whole process
/// (`TestActorRef.scala:161-165`).
#[cfg(feature = "test-support")]
fn next_test_actor_number() -> u64 {
  #[cfg(target_has_atomic = "64")]
  {
    NEXT_SPAWN.fetch_add(1, Ordering::Relaxed)
  }
  #[cfg(not(target_has_atomic = "64"))]
  {
    NEXT_SPAWN.next()
  }
}

/// The cause Pekko throws when a defunct guardian is asked for a child.
///
/// Mirrors the `IllegalStateException` of `Children.attachChild`.
pub(crate) const TERMINATED_MESSAGE: &str = "cannot create children while terminating or terminated";

/// The cause name Pekko reports when the child-terminated hook fails.
///
/// Mirrors the `IllegalStateException("handleChildTerminated failed")` that
/// `FaultHandling.handleChildTerminated` logs when the hook throws while its
/// actor is terminating.
const HANDLE_CHILD_TERMINATED_FAILED_CAUSE: &str = "IllegalStateException";

/// The message Pekko attaches to the logged failure of the child-terminated
/// hook.
const HANDLE_CHILD_TERMINATED_FAILED_MESSAGE: &str = "handleChildTerminated failed";

/// The throughput of the dispatcher a test drives by hand, as Pekko's default
/// (`reference.conf:622`).
const MANUAL_THROUGHPUT: u32 = 5;
/// The throughput of the default dispatcher when a `BootstrapSetup` gives
/// its execution context, as `pekko.actor.default-dispatcher.throughput`
/// (`reference.conf`).
const DEFAULT_THROUGHPUT: u32 = 5;

/// How long a wait on a boundary without a wake signal polls the boundary
/// before it looks at the mailboxes again.
const POLL_SLICE: Duration = Duration::from_millis(1);
/// The longest one sleep for an arrival lasts in a system whose callers wait
/// for the permit (#256).
const SHARED_ARRIVAL_SLICE: Duration = Duration::from_millis(10);

/// The key the executor finds an actor's entry by: the identifier and the
/// generation of its handle.
pub(crate) type ActorKey = (u64, u32);

#[derive(Clone, Copy, PartialEq, Eq)]
enum SpawnOrigin {
  Explicit,
  Inherited,
  External,
  /// A top-level actor of `ActorSystem::actor_of` (Pekko's `attachChild`):
  /// the handle returns at once and the user guardian starts the actor in
  /// its own turn.
  Attach,
}

impl SpawnOrigin {
  /// Returns whether the actor waits for its parent's `Supervise` before it starts.
  fn is_deferred(self) -> bool {
    matches!(self, Self::External | Self::Attach)
  }
}

/// What the shared actor table keeps for one live actor: its handle, mailbox,
/// supervision record, restart history for a child without a parent record,
/// and routee configuration for a pool that has yet to start.
struct ActorEntry {
  self_ref: ActorRef,
  mailbox: Arc<Mailbox<ActorCell>>,
  log_class: ActorLogClass,
  supervision: Option<ParentEntry>,
  restart_history: RestartHistory,
  deferred_pool: Option<DeferredPool>,
  child_names: ChildNames,
}

/// What a parent waits for its dying children for (Pekko's
/// `ChildrenContainer.SuspendReason` without `UserRequest`: a child that a
/// user stops leaves nothing to go on with once it has gone).
#[derive(Clone)]
enum WaitReason {
  /// A start that failed is tried again once the children of the failed
  /// attempt have gone (Pekko's `faultCreate`).
  Creation,
  /// The second half of a restart runs once the children that the first half
  /// stopped have gone (Pekko's `faultRecreate`).
  Recreation(RestartCause),
  /// The parent itself stops, and finishes once every child has gone
  /// (Pekko's `terminate`). An actor waiting in this reason is only
  /// suspended: it is not in the child-waiting state that sets system
  /// messages aside (state 2).
  Termination,
}

/// One parent and the facts the executor keeps on its behalf.
///
/// Mirrors the `Children` container that a Pekko `ActorCell` holds for one
/// actor: the strategy the parent applies to its children, every child from
/// its creation until the parent has handled its `ChildTerminated`, the
/// children asked to stop, and what the parent waits for them for. The
/// executor keeps this apart from the parent's cell because the cell is out of
/// the table while the parent handles a message, yet the parent may still ask
/// for a child inside that delivery.
struct ParentEntry {
  parent: ActorRef,
  strategy: SupervisorStrategy,
  /// Every child, named or not, from its creation until the parent has
  /// handled its `ChildTerminated` (Pekko's `ChildrenContainer`).
  children: ChildTable,
  /// The children asked to stop that have not ended yet, by the key of
  /// their handle (Pekko's `shallDie`, which adds to the `toDie` set of
  /// `TerminatingChildrenContainer`).
  dying: BTreeSet<ActorKey>,
  /// What the parent waits for its dying children for (Pekko's
  /// `TerminatingChildrenContainer`).
  waiting: Option<WaitReason>,
}

/// What a parent's table keeps of one child (Pekko's `ChildRestartStats`
/// together with the name and the strategy the child was started under).
#[derive(Clone)]
struct ChildRecord {
  /// The name the child was reserved under.
  name: String,
  /// The child's handle, with its identifier and generation.
  child: ActorRef,
  /// The restarts the child has used, which the parent's decision reads
  /// and a granted restart adds to.
  history: RestartHistory,
  /// The strategy the child was started under, or `None` when it
  /// inherits the parent's.
  spawn_strategy: Option<SupervisorStrategy>,
}

/// The children of one parent, by name, found by their handle and by their
/// name without walking the table.
///
/// Pekko's `ChildrenContainer` keeps the children in an immutable `TreeMap`
/// by name (`dungeon/ChildrenContainer.scala:120-125`), so adding, finding and
/// removing one child costs a logarithm of their number, and `children`
/// walks them by name. The table keys each record by its name and a number
/// handed out at creation, so that children sharing a name keep the order
/// they were created in, and finds a child through the key of its handle.
///
/// A handle is in the table at most once: every child is recorded once, at
/// its creation, under a handle with a new identifier.
#[derive(Default)]
struct ChildTable {
  /// The number the next child is recorded under.
  next: u64,
  /// The records, by name and then by the number of their creation.
  records: BTreeMap<(String, u64), ChildRecord>,
  /// The key of each child's record, by the key of its handle.
  by_ref: BTreeMap<ActorKey, (String, u64)>,
  /// How many children hold each name.
  names: BTreeMap<String, usize>,
}

impl ChildTable {
  /// Records `record` under its name, after every child already in the
  /// table that holds the same name.
  fn push(&mut self, record: ChildRecord) {
    let key = (record.name.clone(), self.next);
    self.next += 1;
    debug_assert!(!self.by_ref.contains_key(&record.child.key()), "a child is recorded once");
    self.by_ref.insert(record.child.key(), key.clone());
    *self.names.entry(record.name.clone()).or_insert(0) += 1;
    self.records.insert(key, record);
  }

  /// Returns whether the table holds `child`.
  fn contains(&self, child: &ActorRef) -> bool {
    self.by_ref.contains_key(&child.key())
  }

  /// Returns whether a child in the table holds `name`.
  fn has_name(&self, name: &str) -> bool {
    self.names.contains_key(name)
  }

  /// Returns whether the table holds no child.
  fn is_empty(&self) -> bool {
    self.records.is_empty()
  }

  /// Returns the record of `child`, when the table holds it.
  fn get(&self, child: &ActorRef) -> Option<&ChildRecord> {
    self.by_ref.get(&child.key()).and_then(|key| self.records.get(key))
  }

  /// Returns the record of `child` to change, when the table holds it.
  fn get_mut(&mut self, child: &ActorRef) -> Option<&mut ChildRecord> {
    let key = self.by_ref.get(&child.key())?;
    self.records.get_mut(key)
  }

  /// Takes the record of `child` out of the table, when the table holds it.
  fn remove(&mut self, child: &ActorRef) -> Option<ChildRecord> {
    let key = self.by_ref.remove(&child.key())?;
    let record = self.records.remove(&key)?;
    if let Some(count) = self.names.get_mut(&record.name) {
      *count -= 1;
      if *count == 0 {
        self.names.remove(&record.name);
      }
    }
    Some(record)
  }

  /// Returns the records by name, as Pekko's `children` walks the `TreeMap`
  /// (`dungeon/ChildrenContainer.scala:134-138`).
  fn iter(&self) -> impl Iterator<Item = &ChildRecord> {
    self.records.values()
  }
}

impl ParentEntry {
  fn new(parent: ActorRef, strategy: SupervisorStrategy) -> Self {
    Self { parent, strategy, children: ChildTable::default(), dying: BTreeSet::new(), waiting: None }
  }

  /// Returns whether `child` is in the table, by the identifier and the
  /// generation of its handle (Pekko's `getChildByRef`).
  fn holds(&self, child: &ActorRef) -> bool {
    self.children.contains(child)
  }

  /// Returns the record of `child`, when the table holds it.
  fn child_record(&self, child: &ActorRef) -> Option<&ChildRecord> {
    self.children.get(child)
  }

  /// Returns the record of `child` to change, when the table holds it.
  fn child_record_mut(&mut self, child: &ActorRef) -> Option<&mut ChildRecord> {
    self.children.get_mut(child)
  }

  /// Returns whether the parent stops (Pekko's `isTerminating`).
  fn is_terminating(&self) -> bool {
    matches!(self.waiting, Some(WaitReason::Termination))
  }

  /// Returns whether the parent waits for its children (Pekko's
  /// `waitingForChildrenOrNull`, `dungeon/Children.scala:203-206`).
  /// `WaitingForChildren` is `Creation` and `Recreation` only; an actor
  /// that waits in `Termination` is only suspended
  /// (`dungeon/ChildrenContainer.scala:58-60`).
  fn waits_for_children(&self) -> bool {
    matches!(self.waiting, Some(WaitReason::Creation | WaitReason::Recreation(_)))
  }

  /// Counts `child` among the children that are to die, when the table holds
  /// it (Pekko's `Children.stop`, which calls `shallDie` for a child only).
  fn mark_dying(&mut self, child: &ActorRef) {
    if self.holds(child) {
      self.dying.insert(child.key());
    }
  }

  /// Records the stopping children and returns the previous wait reason for
  /// the caller to drop outside the executor lock.
  fn wait_for_children(&mut self, reason: WaitReason, dying: Vec<ActorRef>) -> Option<WaitReason> {
    if matches!(reason, WaitReason::Termination) || !dying.is_empty() {
      self.dying = dying.iter().map(ActorRef::key).collect();
      self.waiting.replace(reason)
    } else {
      None
    }
  }

  /// Takes `child` out of the table once it has ended (Pekko's
  /// `removeChildAndGetStateChange`). Returns `None` when the table does not
  /// hold that handle, which leaves the table as it was. Otherwise returns
  /// what the parent waited for when `child` was the last dying child: the
  /// wait ends there, except a stop, which stays marked while it finishes. The
  /// caller drops the removed child record and its strategy outside the executor
  /// lock, together with any returned wait reason.
  fn remove_child(&mut self, child: &ActorRef) -> Option<(ChildRecord, Option<WaitReason>)> {
    let record = self.children.remove(child)?;
    self.dying.remove(&child.key());
    if !self.dying.is_empty() {
      return Some((record, None));
    }
    let ended = self.waiting.take();
    if matches!(&ended, Some(WaitReason::Termination)) {
      self.waiting = Some(WaitReason::Termination);
    }
    Some((record, ended))
  }
}

/// What a decision for one failure is made from: the strategies that may
/// decide for it and the two facts that say which strategy's decider may
/// speak for it.
struct DecisionInputs {
  /// The strategy the deciding parent applies to its children, when it
  /// keeps a table.
  governing: Option<SupervisorStrategy>,
  /// The strategy the failed child was started under, or `None` when it
  /// inherits the deciding parent's.
  spawn_strategy: Option<SupervisorStrategy>,
  /// Whether the failed child's recorded failure answers for one of its
  /// own children (its decider panicked on a child's `Failed`).
  escalation: bool,
  /// Whether the deciding parent itself stands under a parent.
  parent_not_top: bool,
}

/// Says where an all-for-one reach that a decision carries came from:
/// nowhere, the strategy the deciding parent applies to its children,
/// or the strategy the failed child was started under.
#[derive(Clone, Copy, PartialEq, Eq)]
enum AllForOne {
  /// The chosen strategy is not all-for-one.
  None,
  /// The all-for-one strategy is the deciding parent's own strategy.
  Governing,
  /// The all-for-one strategy is the one the child was started under.
  Spawned,
}

/// The outcome of choosing a directive for one failure.
enum Decision {
  /// Apply this directive, which the strategy it names chose; the last
  /// field says where the strategy's all-for-one reach came from, when
  /// it has one.
  Apply(Directive, SupervisorStrategy, AllForOne),
  /// The chosen decider panicked, with the panic's message, the name of the
  /// type of the value it threw, and the value itself: the deciding actor
  /// fails with it.
  DeciderPanicked { message: Option<String>, cause_type: &'static str, payload: FailurePayload },
}

/// How a guardian took one ordinary message.
#[derive(Clone, Copy, PartialEq, Eq)]
enum GuardianReceipt {
  /// The guardian received the message and its handling returned normally.
  Completed,
  /// The guardian has no handling for the message, which is reported as
  /// unhandled.
  Unhandled,
  /// The message was consumed without a completed receive: it went to dead
  /// letters, was a stale internal delivery, or failed the guardian.
  Discarded,
}

/// The value a failure raised, as [`RunOutcome`] reports it.
type FailurePayload = Option<Box<dyn core::any::Any + Send>>;

/// The failure a child-terminated hook raised: the name of its cause, the
/// name of the type of the value it threw, its message, and the value itself.
type HookFailure = (&'static str, &'static str, Option<String>, FailurePayload);

/// The panic a decider raised: its message, the name of the type of the value
/// it threw, and the value itself.
type DeciderFailure = (Option<String>, &'static str, FailurePayload);

/// The directives [`SharedTables::apply_directive`] applies.
///
/// [`Directive::Escalate`] never reaches the function: its caller escalates the
/// failure instead of applying a local action. Keeping the three local
/// directives in their own enum makes that split a type, so the match inside
/// `apply_directive` stays exhaustive without an unreachable arm.
#[derive(Clone, Copy, PartialEq, Eq)]
enum LocalDirective {
  /// Resume message processing for the failed child without recreating it.
  Resume,
  /// Re-create the child from its recipe and run its `post_restart`.
  Restart,
  /// Stop the child and tell its watchers.
  Stop,
}

/// The function of one callback that the executor runs with the handle of a
/// stopped actor.
type TerminationFunction = Box<dyn Fn(&ActorRef) + Send>;

/// One callback that the executor runs with the handle of a stopped actor.
///
/// The slot is empty while the callback runs: the driver lends the function
/// out and calls it outside every lock, so a callback that stops another
/// reference on the same call stack queues that notice instead of waiting
/// for its own slot.
type TerminationCallback = Arc<LockCell<Option<TerminationFunction>>>;

/// One callback that the executor runs once when the system terminates.
type SystemTerminationCallback = Box<dyn FnOnce() + Send + 'static>;

/// The system termination callbacks that still accept registrations.
///
/// `Some(list)` accepts registrations; `None` is closed, either because the
/// system has terminated or because the callbacks have started. The only
/// transition is `Some -> None`, so a callback is taken out at most once.
struct SystemTerminationCallbacks {
  pending: Option<Vec<SystemTerminationCallback>>,
}

/// The message a guardian takes to stop one of its own children.
///
/// Mirrors Pekko's `private[pekko] final case class StopChild(child: ActorRef)`
/// (`ActorRefProvider.scala:297`). `ActorSystem::stop` on a top-level child
/// sends it to that child's guardian as an ordinary message, and the guardian
/// stops the child in the order its own queue holds, as
/// `ActorRefProvider.scala:328` and `:357` do. Nothing outside this module can
/// make one, and the built-in guardians take it in `handle_guardian_message`
/// before they would report the message unhandled. A guardian the system was
/// given is an ordinary cell and receives it as an ordinary message, as a
/// custom guardian does in Pekko, whose `autoReceiveMessage` has no case for
/// it (`ActorCell.scala:587-601`).
#[derive(Clone, Debug, PartialEq, Eq)]
struct StopChild {
  child: ActorRef,
}

impl SystemTerminationCallbacks {
  fn new() -> Self {
    Self { pending: Some(Vec::new()) }
  }

  /// Takes `callback` while the list accepts registrations. A closed list
  /// hands the callback back with the refusal, so the caller drops it
  /// outside the lock that guards this list.
  fn register(
    &mut self,
    callback: SystemTerminationCallback,
  ) -> Result<(), (RejectedExecutionException, SystemTerminationCallback)> {
    match &mut self.pending {
      | Some(callbacks) => {
        callbacks.push(callback);
        Ok(())
      },
      | None => Err((RejectedExecutionException::actor_system_already_terminated(), callback)),
    }
  }

  fn close_and_take(&mut self) -> Option<Vec<SystemTerminationCallback>> {
    self.pending.take()
  }
}

/// The dead letter listener as the system actor Pekko starts below
/// `/system`.
///
/// It owns the counting state machine and the stream and sink it
/// publishes to. Running it as a mailbox actor is what keeps the
/// `Unlimited` log from cycling: a `DeadLetter` for a stopped `Info`
/// subscriber that its publication produces is only enqueued here, so
/// the sender's step returns and the unsubscriber gets its turn before
/// the next batch runs (Pekko `DeadLetterListener.scala:34-108`,
/// `Mailbox.scala:262-294`).
struct DeadLetterListenerActor {
  listener: DeadLetterListener,
  shared: Arc<DeadLettersShared>,
  clock: Option<Arc<dyn Clock>>,
  boundary: Arc<dyn ShardBoundary>,
  bus: Option<EventStreamBusWeak>,
  sink: Arc<LockCell<Option<Arc<dyn EventSink>>>>,
}

impl DeadLetterListenerActor {
  /// Returns the time the state machine counts against: the installed
  /// clock when there is one, otherwise the boundary's monotonic time.
  fn now(&self) -> Duration {
    match self.clock.as_ref() {
      | Some(clock) => clock.monotonic(),
      | None => self.boundary.monotonic_time().unwrap_or(Duration::ZERO),
    }
  }
}

impl crate::kernel::actor::Actor for DeadLetterListenerActor {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) {
    let Some(event) = AnyDeadLetter::from_message(&message) else {
      return;
    };
    let now = self.now();
    let shared = self.shared.clone();
    let text = self.listener.on_event(&event, now, &|candidate: &Message| shared.is_suppressed(candidate));
    if let Some(text) = text {
      let info = crate::kernel::event::dead_letter_info(&event, &text);
      if let Some(bus) = self.bus.as_ref() {
        bus.publish(info.clone());
      }
      let current = self.sink.with(|sink| sink.clone());
      if let Some(current) = current {
        current.publish(&info);
      }
    }
    if self.listener.is_stopped() {
      // Pekko's listener calls `context.stop(self)` when the limit stopped
      // the machine (`DeadLetterListener.scala:104`).
      let me = context.self_ref();
      context.stop(&me);
    }
  }

  /// Restart must not run the default `post_stop`, which would unsubscribe
  /// the listener, so both restart hooks are empty as in Pekko
  /// (`DeadLetterListener.scala:62-67`).
  fn pre_restart(
    &mut self,
    _context: &mut ActorContext<'_>,
    _reason: &(dyn core::any::Any + Send),
    _message: Option<&Message>,
  ) {
  }

  fn post_restart(&mut self, _context: &mut ActorContext<'_>, _reason: &FailureCause) {}

  /// Mirrors `DeadLetterListener.postStop`, which unsubscribes itself
  /// (`DeadLetterListener.scala:69-70`).
  fn post_stop_with_context(&mut self, context: &mut ActorContext<'_>) {
    if let Some(bus) = self.bus.as_ref().and_then(|bus| bus.upgrade()) {
      bus.unsubscribe_all(&context.self_ref());
    }
  }
}

/// A DeathWatch registration of a watcher without a cell (a function
/// reference, a test actor, or a guardian's unsubscriber).
struct NonCellWatch {
  watcher: ActorRef,
  watchee: ActorRef,
  /// The notice the user guardian asked for with `watch_with`; every
  /// other watcher without a cell receives the plain `Terminated`.
  message: Option<Message>,
}

/// Mode of a [`RouterHeadActor`]: pool routers own child routees and handle
/// [`AdjustPoolSize`], while group routers address external routees and report
/// [`AdjustPoolSize`] as unhandled.
enum RouterHeadMode {
  Pool { routee_props: Box<Props>, strategy: SupervisorStrategy },
  Group,
}

impl RouterHeadMode {
  /// Returns the strategy the head applies to its children.
  ///
  /// A pool supervises its routees with the pool's strategy, as
  /// `RouterPoolActor` does with `Pool.supervisorStrategy`; unset, it is
  /// `Pool.defaultSupervisorStrategy`, which escalates every failure of a
  /// routee to the router's parent. A group has no child routees and keeps
  /// the actor's default, as `RouterActor` does.
  fn supervisor_strategy(&self) -> SupervisorStrategy {
    match self {
      | Self::Pool { strategy, .. } => strategy.clone(),
      | Self::Group => SupervisorStrategy::default_strategy(),
    }
  }
}

struct PoolRoutees {
  endpoint: Arc<RoutedEndpoint>,
  routees: Vec<PreparedRoutee>,
  /// The recipe of the routees the initial resize adds.
  routee_props: Box<Props>,
  /// The problem a resizer that throws in the initial resize refuses the
  /// pool with (`ActorRefProvider.scala:759-761`).
  problem: String,
}

/// The first routees of a pool whose head waits for its parent's `Supervise`.
enum DeferredPool {
  /// Prepared before the head was registered, as for a child the
  /// parent's `context.actorOf` creates, with a plan to retry on `Restart`.
  Prepared(PoolRoutees, Box<PoolPlan>),
  /// Prepared when the user guardian starts the head, as Pekko's
  /// `RoutedActorCell.start` creates them inside `point`
  /// (`routing/RoutedActorCell.scala:114-128`).
  OnSupervise(Box<PoolPlan>),
  /// Kept after a deferred pool's initial resize failed so that a parent's
  /// `Restart` decision retries pool initialization after the failed attempt's
  /// children have stopped.
  Retry(Box<PoolPlan>),
}

/// What the user guardian needs to prepare the first routees of an
/// attached pool.
#[derive(Clone)]
struct PoolPlan {
  /// The guardian that starts the head, which a refused routee fails.
  guardian: ActorRef,
  endpoint: Arc<RoutedEndpoint>,
  props: Props,
  head_dispatcher: String,
  routee_props: Props,
  count: usize,
}

/// A first routee of a pool whose deployed props were verified and whose
/// mailbox was built before the head was registered.
struct PreparedRoutee {
  path: ActorPath,
  props: Props,
  mailbox: BuiltMailbox,
}

/// Sends [`PoisonPill`] to `routee` only when it is a direct child of the
/// router head actor.
///
/// Mirrors `RoutedActorCell.stopIfChild`.
fn stop_if_child(context: &mut ActorContext<'_>, routee: &Routee) {
  if let Routee::ActorRef(actor_ref) = routee {
    if context.child(actor_ref.path().name()).as_ref() == Some(actor_ref) {
      context.tell(actor_ref, PoisonPill);
    }
  }
}

/// Stops the head once its routees are gone, unless the pool has a resizer.
///
/// Mirrors `RouterActor.stopIfAllRouteesRemoved` with
/// `Pool.stopRouterWhenAllRouteesRemoved`, which is `resizer.isEmpty`.
fn stop_if_all_routees_removed(context: &mut ActorContext<'_>, routed: &RoutedEndpoint, empty: bool) {
  if empty && routed.resizable().is_none() {
    let self_ref = context.self_ref();
    context.stop(&self_ref);
  }
}

/// Adds `change` new routees to a resizable pool, or removes the last
/// `-change` of them and stops those that are its children.
///
/// Mirrors the body of `ResizablePoolCell.resize` and of
/// `ResizablePoolActor`'s `AdjustPoolSize`: `addRoutees` with new routees,
/// or `removeRoutees(abandon, stopChild = true)`.
fn change_pool_size(context: &mut ActorContext<'_>, routed: &RoutedEndpoint, routee_props: &Props, change: i32) {
  if change > 0 {
    let added = (0..change)
      .map(|_| {
        let child = context.spawn_pool_routee(Props::clone(routee_props));
        context.watch(&child);
        Routee::ActorRef(child)
      })
      .collect();
    routed.add_routees(added);
  } else if change < 0 {
    let current = routed.routees();
    let abandon = RoutedEndpoint::abandoned(&current, change);
    routed.remove_routees(abandon);
    for routee in abandon {
      if let Routee::ActorRef(actor_ref) = routee {
        context.unwatch(actor_ref);
      }
    }
    for routee in abandon {
      stop_if_child(context, routee);
    }
  }
}

/// The head actor of a pool or group router.
///
/// Mirrors `org.apache.pekko.routing.RouterActor` and `RouterPoolActor`:
/// handles `GetRoutees`, `AddRoutee`, `RemoveRoutee`, `AdjustPoolSize` (pool
/// only), and `Terminated`, stops itself once all routees have been removed,
/// preserves children across restarts, and reports unknown head messages as
/// unhandled.
struct RouterHeadActor {
  routed: Option<Arc<RoutedEndpoint>>,
  mode: RouterHeadMode,
}

impl crate::kernel::actor::Actor for RouterHeadActor {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) {
    if let Some(routed) = &self.routed {
      if message.is::<GetRoutees>() {
        let sender = context.sender();
        context.tell(&sender, Routees::new(routed.routees()));
        return;
      }
      if let Some(add) = message.downcast_ref::<AddRoutee>() {
        let routee = add.routee().clone();
        if let Routee::ActorRef(actor_ref) = &routee {
          context.watch(actor_ref);
        }
        routed.add_routee(routee);
        return;
      }
      if let Some(remove) = message.downcast_ref::<RemoveRoutee>() {
        let routee = remove.routee().clone();
        if let Routee::ActorRef(actor_ref) = &routee {
          context.unwatch(actor_ref);
        }
        let empty = routed.remove_routee(&routee);
        stop_if_child(context, &routee);
        stop_if_all_routees_removed(context, routed, empty);
        return;
      }
      if let Some(terminated) = message.downcast_ref::<Terminated>() {
        let removed = Routee::ActorRef(terminated.target().clone());
        let empty = routed.remove_routee(&removed);
        stop_if_all_routees_removed(context, routed, empty);
        return;
      }
      if let (Some(pool), RouterHeadMode::Pool { routee_props, .. }) = (routed.resizable(), &self.mode) {
        if message.is::<Resize>() {
          pool.resize_in_progress(|resizer| {
            let requested = resizer.resize(&routed.routees());
            change_pool_size(context, routed, routee_props, requested);
          });
          return;
        }
        if let Some(adjust) = message.downcast_ref::<AdjustPoolSize>() {
          let current_size = i32::try_from(routed.routees().len()).unwrap_or(i32::MAX);
          let clamped = pool.resizer().clamp(current_size.wrapping_add(adjust.change()));
          change_pool_size(context, routed, routee_props, clamped.wrapping_sub(current_size));
          return;
        }
      }
      if let Some(adjust) = message.downcast_ref::<AdjustPoolSize>() {
        if let RouterHeadMode::Pool { routee_props, .. } = &self.mode {
          let change = adjust.change();
          if change > 0 {
            let add_count = change as usize;
            let mut added = Vec::with_capacity(add_count);
            for _ in 0..add_count {
              let child = context.spawn_pool_routee(Props::clone(routee_props));
              context.watch(&child);
              added.push(Routee::ActorRef(child));
            }
            routed.add_routees(added);
          } else if change < 0 {
            let current = routed.routees();
            let current_size = current.len();
            if current_size > 1 {
              let keep_len = current_size.saturating_sub(change.unsigned_abs() as usize).max(1);
              let kept = current[..keep_len].to_vec();
              let abandon = &current[keep_len..];
              routed.set_routees(kept.clone());
              for (idx, routee) in abandon.iter().enumerate() {
                if !kept.contains(routee) && !abandon[..idx].contains(routee) {
                  if let Routee::ActorRef(actor_ref) = routee {
                    context.unwatch(actor_ref);
                  }
                  stop_if_child(context, routee);
                }
              }
            }
          }
          return;
        }
      }
      if !RoutedEndpoint::is_management_message(&message) {
        routed.route_buffered_message(&context.self_ref(), message, context.sender());
        return;
      }
    }
    context.unhandled(message);
  }

  fn post_stop(&mut self) {
    if let Some(routed) = &self.routed {
      routed.set_routees(Vec::new());
    }
  }

  fn supervisor_strategy(&self) -> SupervisorStrategy {
    self.mode.supervisor_strategy()
  }

  fn pre_restart(
    &mut self,
    _context: &mut ActorContext<'_>,
    _reason: &(dyn core::any::Any + Send),
    _message: Option<&Message>,
  ) {
  }
}

/// Builds the [`RoutingLogic`] for pool kinds implemented so far.
fn routing_logic_for_pool(pool: &PoolKind) -> Option<Arc<dyn RoutingLogic>> {
  match pool {
    | PoolKind::Broadcast => Some(Arc::new(BroadcastRoutingLogic::new())),
    | PoolKind::RoundRobin => Some(Arc::new(RoundRobinRoutingLogic::new())),
    | PoolKind::Random => Some(Arc::new(RandomRoutingLogic::new())),
    | PoolKind::SmallestMailbox => Some(Arc::new(SmallestMailboxRoutingLogic::new())),
    | PoolKind::ScatterGatherFirstCompleted { within } => {
      Some(Arc::new(ScatterGatherFirstCompletedRoutingLogic::new(*within)))
    },
    | PoolKind::Balancing | PoolKind::ConsistentHashing { .. } | PoolKind::TailChopping { .. } => None,
  }
}

/// Builds the [`RoutingLogic`] for group kinds implemented so far.
fn routing_logic_for_group(kind: &GroupKind) -> Option<Arc<dyn RoutingLogic>> {
  match kind {
    | GroupKind::Broadcast => Some(Arc::new(BroadcastRoutingLogic::new())),
    | GroupKind::RoundRobin => Some(Arc::new(RoundRobinRoutingLogic::new())),
    | GroupKind::Random => Some(Arc::new(RandomRoutingLogic::new())),
    | GroupKind::ScatterGatherFirstCompleted { within } => {
      Some(Arc::new(ScatterGatherFirstCompletedRoutingLogic::new(*within)))
    },
    | GroupKind::TailChopping { .. } | GroupKind::ConsistentHashing { .. } => None,
  }
}

/// Validates one actor name the way every creation entry point must.
///
/// Mirrors `Children.checkName` together with
/// `ActorPath.validatePathElement`: the entry point itself refuses
/// only the empty name (Pekko also refuses null, which a Rust `&str`
/// cannot hold), and every other refusal is the one message of
/// `validate_path_element`.
pub(crate) fn validate_actor_name(name: &str) -> Result<(), InvalidActorNameException> {
  if name.is_empty() {
    return Err(InvalidActorNameException::empty_name());
  }
  ActorPath::validate_path_element(name).map_err(InvalidActorNameException::invalid_name)
}

/// Creates actors of one shard, runs their messages, and owns their state.
///
/// Mirrors the role of `org.apache.pekko.actor.ActorCell` together with a
/// dispatcher a caller drives by hand: every actor has its own mailbox, a
/// mailbox that has work waits in the [`ManualExecutor`], and a
/// `ShardBoundary` carries what has no mailbox. The executor alone owns the actors' entries; a
/// caller only holds `ActorRef` handles.
///
/// The executor also owns whether the system has been terminated. Keeping that
/// one fact here lets every entry that starts a new actor, including the ones
/// that reach the executor through a weak handle, refuse the request with the
/// same cause as Pekko.
/// The receive timeout deadline index: `(deadline, seq)` to the
/// actor and the version of its timeout state. The `seq` is drawn
/// from the counter the FSM timer index shares, so the two kinds of
/// rows stand in one scheduling order.
type ReceiveTimeoutIndex = BTreeMap<(Duration, u64), (ActorKey, u32)>;

/// The reverse of [`ReceiveTimeoutIndex`]: the row an actor stands in.
type ReceiveTimeoutIndexed = BTreeMap<ActorKey, (Duration, u64)>;

/// The watch change a published unsubscriber debug event carries,
/// applied under a fresh borrow once the event has been published.
///
/// Whether the change still applies is read again from the bus at
/// that moment: a subscription made after the notice was delivered
/// keeps the watch its own register earned, and a registration whose
/// subscription is already gone earns no watch.
#[derive(Clone)]
pub(crate) struct UnsubscriberFollowUp {
  bus: EventStreamBus,
  unsubscriber: ActorRef,
  subscriber: ActorRef,
  register: bool,
}

/// The debug recipients a publication still owes, shared between the
/// executor's lane for the unsubscriber and the publication itself:
/// emptying it from the executor's side (the system stops) ends a
/// publication that is still being sent, without waiting for it.
type DebugRecipients = Arc<LockCell<alloc::vec::IntoIter<ActorRef>>>;

/// The mailbox and stash capacities an actor's mailbox was built with, and the mailbox.
type BuiltMailbox = ((CapacityLimit, CapacityLimit), Arc<Mailbox<ActorCell>>);

/// The default executor factory, throughput, and optional pinned-capable
/// factory inherited by configured dispatchers that do not register an
/// executor of their own (#1753, #1754). The third element is `None` when the
/// default executor is a `BootstrapSetup` `ExecutionContextExecutor`, which
/// cannot guarantee a dedicated single thread per pinned actor.
type DefaultExecutorFallback =
  (Arc<dyn DispatcherExecutorFactory>, Throughput, Option<Arc<dyn DispatcherExecutorFactory>>);

/// The pool of a system's dispatchers, the slot and throughput of each
/// dispatcher with an executor of its own, how to make the executor of each
/// actor of a pinned dispatcher, and the default executor fallback for
/// config-only dispatchers (#256, #1753, #1754).
type MadePool = (
  DispatcherPool,
  BTreeMap<String, (usize, Throughput)>,
  BTreeMap<String, Arc<dyn DispatcherExecutorFactory>>,
  Option<DefaultExecutorFallback>,
);

/// Where a mailbox runs among its system's pools: the slot of its executor,
/// the throughput of its runs, and whether the executor is its own.
type PoolPlace = (usize, Throughput, bool);

/// One unsubscriber's debug publication in progress: the watch change
/// it ends with, the notices of the same unsubscriber that wait
/// behind it, and the recipients it still owes.
struct DebugLane {
  follow_up: UnsubscriberFollowUp,
  waiting: Vec<Envelope>,
  recipients: DebugRecipients,
}

/// The `Terminated` notices an unsubscriber, which has no cell, has not
/// been handed yet, and the subscription table whose notices they wait
/// for.
///
/// Pekko's `EventStream` tells its unsubscriber actor each Register and
/// unregister at once, so the actor takes them in the order they were
/// sent, and the death of a subscriber it watches reaches it after the
/// notices sent before that death (EventStreamUnsubscriber.scala:39-65).
/// The port posts the notices to the shard boundary instead, where they
/// wait for a driver. A `Terminated` for the unsubscriber therefore waits
/// here while a notice the stream has posted is not handled yet, or while
/// a debug publication of the unsubscriber is open, and is handed over
/// once neither holds.
struct UnsubscriberDeaths {
  unsubscriber: ActorRef,
  bus: EventStreamBusWeak,
  held: Vec<Envelope>,
  /// Whether a driver is handing the held deaths over. Only that driver
  /// takes them, so two drivers never hand them over out of order.
  releasing: bool,
}

/// A `watching` or `unwatching` debug event one unsubscriber is
/// publishing, recipient by recipient, outside any borrow of the
/// executor.
///
/// Publishing delivers to the stream's subscribers at once, and a
/// subscriber's handler can reach back into the same system - making
/// a function reference, for one - which borrows the executor again.
/// Sending the event outside the borrow keeps that re-entry outside
/// it, the way Pekko's unsubscriber is a separate actor whose
/// publication never runs inside the registration it answers. The
/// recipients are the ones the bus would reach, taken when the
/// notice was delivered; the dispatcher is held weakly, so a
/// publication outlives neither the system nor its own sending.
pub(crate) struct PendingUnsubscriberDebug {
  manual: Weak<ManualExecutor<ActorCell>>,
  unsubscriber: ActorRef,
  recipients: DebugRecipients,
  event: Message,
}

/// What a publication leaves behind when it cannot finish on the
/// spot: an unwind out of a subscriber's handler, or an executor
/// another driver holds, puts the remaining work at the head of the
/// dispatcher - the completion when every recipient was sent, the
/// unsent rest otherwise - for the next driver to take up.
struct PublicationGuard(Option<PendingUnsubscriberDebug>);

impl Drop for PublicationGuard {
  fn drop(&mut self) {
    let Some(work) = self.0.take() else {
      return;
    };
    if let Some(manual) = work.manual.upgrade() {
      if work.recipients.with(|recipients| recipients.len() == 0) {
        manual.prepend(ManualTask::CompleteDebug(work.unsubscriber));
      } else {
        manual.prepend(ManualTask::ResumeDebug(work));
      }
    }
  }
}

/// Holds back the runs of calling-thread mailboxes on the sender's thread
/// while a calling-thread test actor is spawned (#259), and then runs the
/// runs it parked. A spawn or a parked run that unwinds queues the runs left
/// instead of running them inside the unwind, so that none keeps its
/// mailbox's scheduled bit without a run to clear it.
#[cfg(feature = "test-support")]
struct ParkedRunsHold<'a> {
  executor: &'a SharedTables,
  gate: &'a GatedExecutor,
  hold: Option<CallingThreadHold<'a>>,
  parked: VecDeque<MailboxRun<ActorCell>>,
}

#[cfg(feature = "test-support")]
impl<'a> ParkedRunsHold<'a> {
  fn new(executor: &'a SharedTables, gate: &'a GatedExecutor) -> Self {
    Self { executor, gate, hold: Some(gate.hold_calling_thread_runs()), parked: VecDeque::new() }
  }

  /// Ends the hold and takes the runs parked under it, unless another spawn
  /// still holds them back.
  fn release(&mut self) {
    drop(self.hold.take());
    self.parked.extend(self.executor.take_parked_calling_thread_runs(self.gate));
  }

  /// Ends the hold and runs the parked runs on this thread, as the sends
  /// that reserved them would have.
  fn run_parked(&mut self, weak_gate: &Weak<GatedExecutor>) {
    self.release();
    while let Some(run) = self.parked.pop_front() {
      if let Some(run) = SharedTables::run_on_calling_thread(weak_gate, run) {
        self.executor.manual.submit_queued(ManualTask::Run(run));
      }
    }
  }
}

#[cfg(feature = "test-support")]
impl Drop for ParkedRunsHold<'_> {
  fn drop(&mut self) {
    if self.hold.is_some() {
      self.release();
    }
    for run in self.parked.drain(..) {
      self.executor.manual.submit_queued(ManualTask::Run(run));
    }
  }
}

impl PendingUnsubscriberDebug {
  /// Sends the event to the recipients that remain, one at a time,
  /// holding no lock while a recipient's handler runs, and then
  /// finishes the publication under a fresh borrow of `executor`
  /// when it can be borrowed at once.
  ///
  /// The unsubscriber of the original publishes `watching` before it
  /// watches (EventStreamUnsubscriber.scala:40-47), and a watch on a
  /// target that has already ended tells the unsubscriber at once,
  /// whose own publications would overtake this one if the watch went
  /// first; the watch change therefore applies only after the last
  /// recipient. Returns whether the publication finished here: when
  /// another driver holds the executor, the guard above leaves the
  /// completion at the head of the dispatcher and the caller stops
  /// driving. A recipient that panics unwinds to the caller, with
  /// the unsent recipients left for the next driver.
  pub(crate) fn publish(self, executor: Option<&GatedExecutor>) -> bool {
    let mut guard = PublicationGuard(Some(self));
    if let Some(work) = guard.0.as_ref() {
      loop {
        let recipient = work.recipients.with(Iterator::next);
        let Some(recipient) = recipient else {
          break;
        };
        recipient.tell(work.event.clone(), recipient.no_sender());
      }
    }
    if let Some(executor) = executor {
      return Executor::try_lend(executor, |lent| {
        if let Some(work) = guard.0.take() {
          lent.complete_debug(&work.unsubscriber);
        }
      })
      .is_some();
    }
    false
  }
}

/// Mutable system-wide tables guarded by [`SharedTables`]'s rank-2 lock.
///
/// Methods on `ExecutorState` never touch [`ActorTree`], [`Mailbox`],
/// [`ActorRef`] sending, event publication, or user callbacks, so holding the
/// lock across those operations is prevented by construction.
#[cfg(feature = "test-support")]
struct SyncFrameEntry {
  id: u64,
  target: ActorKey,
  stopped: bool,
}

/// The callback a scatter-gather timeout runs once it leaves the executor.
type ScatterGatherTimeout = Box<dyn FnOnce() + Send>;

/// The fewest deadlines outside the timer table a system keeps before it
/// forgets the gone ones.
#[cfg(feature = "blocking-api")]
const SYSTEM_BOUND_PRUNE_MIN: usize = 16;

struct ExecutorState {
  actors: BTreeMap<ActorKey, ActorEntry>,
  ref_parents: Vec<ParentEntry>,
  in_run_depth: usize,
  run_returned: Option<Arc<AtomicBool>>,
  /// The runs of calling-thread mailboxes parked while a test actor is being
  /// spawned, drained once it is registered (#259).
  held_calling_thread_runs: Vec<MailboxRun<ActorCell>>,
  /// The registrations of watchers without a cell: their `watching` table.
  non_cell_watching: Vec<NonCellWatch>,
  /// The watchers of a watched actor without a cell: its `watched_by` table.
  non_cell_watched_by: Vec<(ActorRef, ActorRef)>,
  function_refs: Vec<ActorRef>,
  catcher: Option<Arc<dyn FailureCatcher>>,
  event_stream: Option<EventStream>,
  running: Vec<ActorKey>,
  termination_callbacks: Vec<TerminationCallback>,
  termination_callback_queue: VecDeque<(ActorRef, Vec<TerminationCallback>)>,
  driving_termination_callbacks: bool,
  /// The value the first termination callback that failed in the current
  /// outermost call raised, kept until that call returns.
  termination_callback_failure: Option<Box<dyn core::any::Any + Send>>,
  system_termination_callbacks: SystemTerminationCallbacks,
  drained_system_callbacks: Vec<SystemTerminationCallback>,
  dead_letter_listener: Option<ActorRef>,
  hook_child_creation_refused: bool,
  clock: Option<Arc<dyn Clock>>,
  clock_generation: ClockGeneration,
  dispatch_settings: DispatchSettings,
  deployer: Deployer,
  scheduler_tick_duration: Duration,
  /// The warning Pekko's scheduler logs when it raised the tick, held until
  /// the event stream is installed.
  tick_duration_warning: Option<String>,
  debug: DebugSettings,
  function_parents: Vec<(ActorRef, ActorRef)>,
  function_watching: Vec<(ActorRef, ActorRef)>,
  termination_cause: Option<TerminationFailure>,
  lifecycle: SystemLifecycle,
  guardian_strategy: SupervisorStrategy,
  root_guardian_failure_claimed: bool,
  system_guardian_failure_claimed: bool,
  user_guardian_pending_watches: BTreeMap<WatchKey, (u64, Option<Message>)>,
  user_guardian_watch_serial: u64,
  user_guardian_watch_commands: VecDeque<(ActorRef, SystemMessage)>,
  draining_user_guardian_watch_commands: bool,
  /// The sender of the last failure `/user` handled or incurred. Its
  /// child-terminated hooks read it as Pekko reads `currentMessage`.
  user_guardian_last_sender: Option<ActorRef>,
  user_guardian_sender_generation: UserGuardianSenderGeneration,
  pending_unsubscriber_debug: Option<PendingUnsubscriberDebug>,
  debug_lanes: Vec<DebugLane>,
  unsubscriber_deaths: Vec<UnsubscriberDeaths>,
  termination_hooks: Vec<ActorRef>,
  waiting_function_refs: Vec<ActorRef>,
  /// The numbers of the parents without an entry of their own: the built-in
  /// guardians, the function references, and a pool head until it is
  /// registered.
  entryless_child_names: BTreeMap<ActorKey, ChildNames>,
  dispatchers: Dispatchers,
  /// The slot among the pools of each dispatcher that has an executor of
  /// its own, and the throughput of its runs (#256).
  pool_slots: BTreeMap<String, (usize, Throughput)>,
  /// How to make the executor of each actor of a pinned dispatcher (#256).
  pinned_factories: BTreeMap<String, Arc<dyn DispatcherExecutorFactory>>,
  /// How to make a fallback executor for a configured dispatcher that has no
  /// explicit executor registration, matching `defaultDispatcherConfig` (#1753).
  default_executor_factory: Option<DefaultExecutorFallback>,
  self_handle: Option<Weak<GatedExecutor>>,
  self_shared: Weak<SharedTables>,
  receive_timeouts: BTreeMap<ActorKey, ReceiveTimeoutState>,
  receive_timeout_index: ReceiveTimeoutIndex,
  receive_timeout_indexed: ReceiveTimeoutIndexed,
  fsm_timers: BTreeMap<(ActorKey, FsmTimerSlot), FsmScheduledTimer>,
  fsm_timer_index: BTreeMap<(Duration, u64), (ActorKey, FsmTimerSlot)>,
  #[cfg(feature = "test-support")]
  fsm_state_extra_slots: BTreeMap<ActorKey, Vec<FsmTimerSlot>>,
  scatter_gather_timeouts: BTreeMap<(Duration, ScatterGatherTimeoutKey), ScatterGatherTimeout>,
  scatter_gather_timeout_deadlines: BTreeMap<ScatterGatherTimeoutKey, Duration>,
  /// The keys of the scatter-gather deadlines the system's termination
  /// discarded before they were due, which never run. Cancelling one still
  /// succeeds, so that a reply or a stop can end its reply address, as Pekko's
  /// scheduler drops an ask's timeout at close and leaves its
  /// `PromiseActorRef` pending (`LightArrayRevolverScheduler.scala` L188-210).
  discarded_scatter_gather_timeouts: BTreeSet<ScatterGatherTimeoutKey>,
  /// The deadlines outside the timer table that the system's termination
  /// ends, those of the asks to its actors.
  #[cfg(feature = "blocking-api")]
  system_bound_deadlines: Vec<Box<dyn SystemBoundDeadline>>,
  /// The length at which registering a deadline first forgets the gone ones.
  #[cfg(feature = "blocking-api")]
  system_bound_prune_at: usize,
  timer_seq: u64,
  #[cfg(feature = "test-support")]
  next_fsm_state_extra: u64,
  #[cfg(feature = "test-support")]
  sync_frame_seq: u64,
  #[cfg(feature = "test-support")]
  sync_frames: Vec<SyncFrameEntry>,
  /// Identifiers drawn ahead for the next actor created at a path, as a
  /// creation on another thread draws its identifier before it reserves
  /// the path (#1952).
  #[cfg(feature = "test-support")]
  ids_drawn_ahead: Vec<(ActorPath, u64)>,
}

#[derive(Clone, Copy)]
enum ExecutorTimer {
  ReceiveTimeout,
  Fsm,
  ScatterGather(ScatterGatherTimeoutKey),
}

impl ExecutorState {
  fn can_settle_termination(&self) -> bool {
    self.in_run_depth == 0 && !self.driving_termination_callbacks
  }

  fn next_timer(&self) -> Option<(Duration, ExecutorTimer)> {
    [
      self.receive_timeout_index.keys().next().map(|&key| (key, ExecutorTimer::ReceiveTimeout)),
      self.fsm_timer_index.keys().next().map(|&key| (key, ExecutorTimer::Fsm)),
      self
        .scatter_gather_timeouts
        .keys()
        .next()
        .map(|&(deadline, key)| ((deadline, key.sequence()), ExecutorTimer::ScatterGather(key))),
    ]
    .into_iter()
    .flatten()
    .min_by_key(|&(order, _)| order)
    .map(|((deadline, _), timer)| (deadline, timer))
  }

  fn rebase_scatter_gather_timeouts(&mut self, previous_now: Duration, installed_now: Duration) {
    for ((deadline, key), expire) in core::mem::take(&mut self.scatter_gather_timeouts) {
      let remaining = deadline.saturating_sub(previous_now);
      let deadline = installed_now.saturating_add(remaining);
      self.scatter_gather_timeout_deadlines.insert(key, deadline);
      self.scatter_gather_timeouts.insert((deadline, key), expire);
    }
  }

  fn remove_scatter_gather_timeout(
    &mut self,
    key: (Duration, ScatterGatherTimeoutKey),
  ) -> Option<ScatterGatherTimeout> {
    let expire = self.scatter_gather_timeouts.remove(&key)?;
    self.scatter_gather_timeout_deadlines.remove(&key.1);
    Some(expire)
  }

  fn replace_user_guardian_failure_sender(&mut self, sender: &ActorRef) -> Option<ActorRef> {
    self.user_guardian_sender_generation.advance();
    self.user_guardian_last_sender.replace(sender.clone())
  }

  fn entry(&self, target: &ActorRef) -> Option<&ActorEntry> {
    self.actors.get(&target.key())
  }

  fn parent_entry(&self, parent: &ActorRef) -> Option<&ParentEntry> {
    match self.actors.get(&parent.key()) {
      | Some(entry) => entry.supervision.as_ref(),
      | None => self.ref_parents.iter().find(|entry| &entry.parent == parent),
    }
  }

  fn parent_entry_mut(&mut self, parent: &ActorRef) -> Option<&mut ParentEntry> {
    match self.actors.get_mut(&parent.key()) {
      | Some(entry) => entry.supervision.as_mut(),
      | None => self.ref_parents.iter_mut().find(|entry| &entry.parent == parent),
    }
  }

  fn restart_history_mut(&mut self, parent: Option<&ActorRef>, child: &ActorRef) -> Option<&mut RestartHistory> {
    match parent {
      | Some(parent) => self.parent_entry_mut(parent)?.child_record_mut(child).map(|record| &mut record.history),
      | None => self.actors.get_mut(&child.key()).map(|entry| &mut entry.restart_history),
    }
  }

  fn insert_parent_entry(&mut self, record: ParentEntry) {
    match self.actors.get_mut(&record.parent.key()) {
      | Some(entry) => entry.supervision = Some(record),
      | None => self.ref_parents.push(record),
    }
  }

  fn sync_receive_timeout_index(&mut self, key: ActorKey) {
    if let Some((old_deadline, old_seq)) = self.receive_timeout_indexed.remove(&key) {
      self.receive_timeout_index.remove(&(old_deadline, old_seq));
    }
    if let Some(state) = self.receive_timeouts.get(&key) {
      if let Some((deadline, _)) = state.scheduled() {
        self.timer_seq += 1;
        let seq = self.timer_seq;
        self.receive_timeout_index.insert((deadline, seq), (key, state.version()));
        self.receive_timeout_indexed.insert(key, (deadline, seq));
      }
    }
  }

  fn remove_fsm_timer(&mut self, key: ActorKey, slot: &FsmTimerSlot) -> Option<FsmScheduledTimer> {
    let old = self.fsm_timers.remove(&(key, slot.clone()));
    if let Some(ref removed) = old {
      self.fsm_timer_index.remove(&(removed.deadline, removed.seq));
    }
    #[cfg(feature = "test-support")]
    if matches!(slot, FsmTimerSlot::StateExtra { .. }) {
      self.untrack_state_extra(key, slot);
    }
    old
  }

  #[cfg(feature = "test-support")]
  fn track_state_extra(&mut self, key: ActorKey, slot: &FsmTimerSlot) {
    let slots = self.fsm_state_extra_slots.entry(key).or_default();
    if !slots.contains(slot) {
      slots.push(slot.clone());
    }
  }

  #[cfg(feature = "test-support")]
  fn untrack_state_extra(&mut self, key: ActorKey, slot: &FsmTimerSlot) {
    let empty = match self.fsm_state_extra_slots.get_mut(&key) {
      | Some(slots) => {
        slots.retain(|held| held != slot);
        slots.is_empty()
      },
      | None => false,
    };
    if empty {
      self.fsm_state_extra_slots.remove(&key);
    }
  }
}

/// Thread-safe shared tables of one actor system, lent by shared reference to
/// [`ActorContext`] and [`MailboxCell`] so an actor run does not hold `&mut Executor`.
pub(crate) struct SharedTables {
  id: ExecutorId,
  /// The system's uid, drawn at startup (Pekko's `provider.systemUid`).
  system_uid: crate::kernel::actor::actor_system::SystemUid,
  boundary: Arc<dyn ShardBoundary>,
  manual: Arc<ManualExecutor<ActorCell>>,
  tree: Arc<ActorTree>,
  arrivals: Option<Arc<ArrivalNotice>>,
  root: ActorPath,
  event_sink: Arc<LockCell<Option<Arc<dyn EventSink>>>>,
  control_messages: Arc<LockCell<BTreeSet<core::any::TypeId>>>,
  dead_letters: Arc<ActorRef>,
  dead_letters_shared: Arc<DeadLettersShared>,
  scheduler: Arc<LightArrayRevolverScheduler>,
  default_task_executor: Arc<dyn TaskExecutor>,
  dispatcher_task_executor: Arc<DispatcherTaskExecutor>,
  internal_task_executor: Arc<InternalTaskExecutor>,
  not_influence_receive_timeout: Arc<LockCell<BTreeSet<core::any::TypeId>>>,
  routes_closed: Arc<AtomicBool>,
  fatal: AtomicBool,
  fatal_error_settings: FatalErrorSettings,
  #[cfg(target_has_atomic = "64")]
  next_delivery: AtomicU64,
  #[cfg(not(target_has_atomic = "64"))]
  next_delivery: IdAllocator,
  /// The `Terminated` notices already queued for a local watcher, counted so
  /// the system termination can deliver them before the next branch stops.
  queued_notices: AtomicUsize,
  root_guardian: ActorRef,
  /// The `/user` handle: the built-in guardian's handle, set at creation, or
  /// the cell of a provided guardian, set once by `install_user_guardian`.
  user_guardian: spin::Once<ActorRef>,
  system_guardian: ActorRef,
  termination: TerminationFuture,
  reservations: Arc<ReservationTracker>,
  inner: LockCell<ExecutorState>,
}

/// The driver handle of one actor system's executor, owning the shared tables.
pub(crate) struct Executor {
  shared: Arc<SharedTables>,
}

impl core::ops::Deref for Executor {
  type Target = SharedTables;

  fn deref(&self) -> &Self::Target {
    &self.shared
  }
}

/// The slot of one FSM timer of one actor in the executor's FSM table.
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord)]
enum FsmTimerSlot {
  /// The state timer.
  State,
  /// One more state timer armed beside the standing one by a
  /// synchronous `set_state`, told apart from every other such
  /// reservation by the number the executor handed it.
  #[cfg(feature = "test-support")]
  StateExtra {
    /// The number that tells this reservation apart.
    id: u64,
  },
  /// A named timer, keyed by the instance that armed it as well as
  /// by its name: a restarted instance's timers run apart from the
  /// old instance's timers of the same name, as Pekko's `timers`
  /// table is per instance.
  Named {
    /// The instance that armed the timer.
    instance_id: u64,
    /// The name the timer runs under.
    name: String,
  },
}

impl FsmTimerSlot {
  /// Returns the name of a named timer, and `None` for a state timer.
  fn timer_name(&self) -> Option<&str> {
    match self {
      | Self::State => None,
      #[cfg(feature = "test-support")]
      | Self::StateExtra { .. } => None,
      | Self::Named { name, .. } => Some(name),
    }
  }
}

/// The monotonic time source of an executor, read by a handler that
/// wants to record when it asked for a timer.
///
/// It holds only the cloned handles of the executor's clock and
/// boundary, so reading it takes no lock and needs no `std`. The read
/// order is the one the executor itself uses when it arms a timer:
/// the installed clock first, the boundary otherwise, and nothing when
/// neither exists.
#[derive(Clone)]
pub(crate) struct FsmClockSource {
  clock: Option<Arc<dyn Clock>>,
  boundary: Arc<dyn ShardBoundary>,
}

impl FsmClockSource {
  pub(crate) fn now_opt(&self) -> Option<Duration> {
    self.clock.as_ref().map(|clock| clock.monotonic()).or_else(|| self.boundary.monotonic_time())
  }
}

/// One FSM timer registration, before the executor assigns its
/// deadline and sequence.
pub(crate) struct FsmTimerRequest {
  pub(crate) mode: FsmTimerMode,
  pub(crate) message: Message,
  pub(crate) delay: Duration,
  /// When the handler asked for the timer, when it recorded it: the
  /// deadline counts from here instead of from the moment the request
  /// reaches the executor. A state timer arms at once and leaves it
  /// empty.
  pub(crate) started_at: Option<Duration>,
  pub(crate) instance_id: u64,
  pub(crate) generation: u64,
}

/// One FSM timer the executor holds for an actor.
struct FsmScheduledTimer {
  deadline: Duration,
  delay: Duration,
  expected_run_nanos: i128,
  seq: u64,
  mode: FsmTimerMode,
  message: Message,
  instance_id: u64,
  generation: u64,
  /// The actor this timer fires at, kept so that a timer left behind
  /// by a stopped actor can still be sent to it once, which the
  /// system's dead letters then report.
  target: ActorRef,
}

/// Answers a `Watch` addressed to a target whose owning `SharedTables` has
/// already been dropped.
fn fallback_closed_system_message(message: SystemMessage) {
  if let SystemMessage::Watch { watchee, watcher } = message {
    if !watchee.is_dead_letters() && !watcher.is_dead_letters() {
      drop(watcher.send_system_message(SystemMessage::DeathWatchNotification {
        actor: watchee,
        existence_confirmed: false,
        address_terminated: false,
      }));
    }
  }
}

impl Executor {
  pub(crate) fn new_with_scheduler(
    root: ActorPath,
    boundary: Arc<dyn ShardBoundary>,
    scheduler_settings: SchedulerSettings,
    failure_catcher: Option<Arc<dyn FailureCatcher>>,
    fatal_error_settings: FatalErrorSettings,
    user_guardian_provided: bool,
  ) -> Self {
    let (scheduler_settings, tick_duration_warning) = scheduler_settings.verified();
    let dead_letters_shared = Arc::new(DeadLettersShared::new());
    dead_letters_shared.set_dead_letter_trampoline(Arc::new(SharedTrampoline::new()));
    let owner: Arc<spin::Once<Weak<SharedTables>>> = Arc::new(spin::Once::new());
    let dead_letters = Arc::new(SharedTables::create_dead_letters(&root, dead_letters_shared.clone(), owner.clone()));
    // The guardians are handles without cells: Pekko's guardians are
    // real actors, but this port keeps no actor behind them, so a
    // message addressed to a guardian path is reported as unhandled
    // (see `deliver` and `deliver_selection`). The top-level names
    // register in the shared `ActorTree`, apart from the parent registry,
    // whose entries belong to actors that can stop.
    let guardian_route: SystemRoute = {
      let slot = Arc::clone(&owner);
      Arc::new(move |message, recipient| {
        if let Some(shared) = slot.get().and_then(Weak::upgrade) {
          shared.route_non_cell_system_message(&recipient, message);
        } else {
          fallback_closed_system_message(message);
        }
      })
    };
    // The guardians post to the boundary the system was created with, so
    // their sends pass the system's gate: once the system has terminated,
    // a send is dropped whatever the boundary's own `close` did.
    let routes_closed = Arc::new(AtomicBool::new(false));
    let termination = TerminationFuture::new();
    let gate = BoundaryGate::new(Arc::clone(&routes_closed)).with_owner(Arc::clone(&owner));
    let gate = gate.with_dead_letters(Arc::downgrade(&dead_letters));
    #[cfg(feature = "blocking-api")]
    let gate = gate.with_wait_drivers(Arc::clone(termination.wait_drivers()));
    let root_guardian = next_actor_ref(root.clone(), boundary.clone())
      .with_kind(ActorRefKind::RootGuardian)
      .with_boundary_gate(gate.clone())
      .with_system_route(Arc::clone(&guardian_route));
    let user_guardian = next_actor_ref(root.with_child("user"), boundary.clone())
      .with_kind(ActorRefKind::Child)
      .with_boundary_gate(gate.clone())
      .with_system_route(Arc::clone(&guardian_route));
    let system_guardian = next_actor_ref(root.with_child("system"), boundary.clone())
      .with_kind(ActorRefKind::Child)
      .with_boundary_gate(gate)
      .with_system_route(guardian_route);
    let signal = boundary.wake_signal();
    let key = Arc::as_ptr(&boundary) as *const () as usize;
    let manual = ManualExecutor::new(key, signal.clone(), &SpinLockFactory);
    let manual = if user_guardian_provided { manual } else { manual.with_user_guardian(user_guardian.key()) };
    let manual = manual.with_owner(Arc::clone(&owner));
    let manual = manual.with_dead_letters(Arc::downgrade(&dead_letters));
    #[cfg(feature = "blocking-api")]
    let manual = manual.with_wait_drivers(Arc::clone(termination.wait_drivers()));
    let manual = Arc::new(manual);
    let arrivals = signal.map(|signal| Arc::new(ArrivalNotice::new(signal)));
    let function_refs = alloc::vec![dead_letters.as_ref().clone()];
    let scheduler = Arc::new(LightArrayRevolverScheduler::new_with_catcher(
      scheduler_settings,
      Arc::clone(&boundary),
      failure_catcher.clone(),
    ));
    let event_sink = Arc::new(LockCell::new(SpinLockFactory.new_lock(), "SharedTables::event_sink", None));
    let dispatcher_task_executor = Arc::new(DispatcherTaskExecutor::new(Arc::clone(&event_sink)));
    let default_task_executor: Arc<dyn TaskExecutor> = dispatcher_task_executor.clone();
    let internal_task_executor =
      InternalTaskExecutor::new(Arc::downgrade(&manual), Arc::downgrade(&dispatcher_task_executor));
    let state = ExecutorState {
      actors: BTreeMap::new(),
      ref_parents: Vec::new(),
      in_run_depth: 0,
      run_returned: None,
      held_calling_thread_runs: Vec::new(),
      non_cell_watching: Vec::new(),
      non_cell_watched_by: Vec::new(),
      function_refs,
      catcher: failure_catcher,
      event_stream: None,
      running: Vec::new(),
      termination_callbacks: Vec::new(),
      termination_callback_queue: VecDeque::new(),
      driving_termination_callbacks: false,
      termination_callback_failure: None,
      system_termination_callbacks: SystemTerminationCallbacks::new(),
      drained_system_callbacks: Vec::new(),
      dead_letter_listener: None,
      hook_child_creation_refused: false,
      clock: None,
      clock_generation: ClockGeneration::initial(),
      dispatch_settings: DispatchSettings::default(),
      deployer: Deployer::default(),
      scheduler_tick_duration: scheduler_settings.tick_duration(),
      tick_duration_warning,
      debug: DebugSettings::defaults(),
      function_parents: Vec::new(),
      function_watching: Vec::new(),
      termination_cause: None,
      lifecycle: SystemLifecycle::new(),
      guardian_strategy: SupervisorStrategy::default_strategy(),
      root_guardian_failure_claimed: false,
      system_guardian_failure_claimed: false,
      user_guardian_pending_watches: BTreeMap::new(),
      user_guardian_watch_serial: 0,
      user_guardian_watch_commands: VecDeque::new(),
      draining_user_guardian_watch_commands: false,
      user_guardian_last_sender: None,
      user_guardian_sender_generation: UserGuardianSenderGeneration::initial(),
      pending_unsubscriber_debug: None,
      debug_lanes: Vec::new(),
      unsubscriber_deaths: Vec::new(),
      termination_hooks: Vec::new(),
      waiting_function_refs: Vec::new(),
      entryless_child_names: BTreeMap::new(),
      dispatchers: Dispatchers::with_defaults(),
      pool_slots: BTreeMap::new(),
      pinned_factories: BTreeMap::new(),
      default_executor_factory: None,
      self_handle: None,
      self_shared: Weak::new(),
      receive_timeouts: BTreeMap::new(),
      receive_timeout_index: BTreeMap::new(),
      receive_timeout_indexed: BTreeMap::new(),
      fsm_timers: Default::default(),
      fsm_timer_index: BTreeMap::new(),
      #[cfg(feature = "test-support")]
      fsm_state_extra_slots: BTreeMap::new(),
      scatter_gather_timeouts: BTreeMap::new(),
      scatter_gather_timeout_deadlines: BTreeMap::new(),
      discarded_scatter_gather_timeouts: BTreeSet::new(),
      #[cfg(feature = "blocking-api")]
      system_bound_deadlines: Vec::new(),
      #[cfg(feature = "blocking-api")]
      system_bound_prune_at: SYSTEM_BOUND_PRUNE_MIN,
      timer_seq: 0,
      #[cfg(feature = "test-support")]
      next_fsm_state_extra: 0,
      #[cfg(feature = "test-support")]
      sync_frame_seq: 0,
      #[cfg(feature = "test-support")]
      sync_frames: Vec::new(),
      #[cfg(feature = "test-support")]
      ids_drawn_ahead: Vec::new(),
    };
    let tree = Arc::new(ActorTree::new(&SpinLockFactory));
    tree.insert_guardian(None, None, root_guardian.clone());
    let user_guardian_slot = spin::Once::new();
    if !user_guardian_provided {
      tree.insert_guardian(Some(&root), Some(String::from("user")), user_guardian.clone());
      user_guardian_slot.call_once(|| user_guardian);
    }
    tree.insert_guardian(Some(&root), Some(String::from("system")), system_guardian.clone());
    tree.insert_function_ref(&root, String::from("deadLetters"), dead_letters.as_ref().clone());
    let shared = Arc::new(SharedTables {
      id: ExecutorId::next(),
      system_uid: crate::kernel::actor::actor_system::SystemUid::draw(),
      boundary,
      manual,
      tree,
      arrivals,
      root,
      event_sink,
      control_messages: Arc::new(LockCell::new(
        SpinLockFactory.new_lock(),
        "SharedTables::control_messages",
        BTreeSet::new(),
      )),
      dead_letters,
      dead_letters_shared,
      scheduler,
      default_task_executor,
      dispatcher_task_executor,
      internal_task_executor,
      not_influence_receive_timeout: Arc::new(LockCell::new(
        SpinLockFactory.new_lock(),
        "SharedTables::not_influence_receive_timeout",
        BTreeSet::new(),
      )),
      routes_closed,
      fatal: AtomicBool::new(false),
      fatal_error_settings,
      #[cfg(target_has_atomic = "64")]
      next_delivery: AtomicU64::new(0),
      #[cfg(not(target_has_atomic = "64"))]
      next_delivery: IdAllocator::new(0),
      queued_notices: AtomicUsize::new(0),
      root_guardian,
      user_guardian: user_guardian_slot,
      system_guardian,
      termination,
      reservations: Arc::new(ReservationTracker::new()),
      inner: LockCell::new(SpinLockFactory.new_lock(), "SharedTables::inner", state),
    });
    let weak_shared = Arc::downgrade(&shared);
    owner.call_once(|| weak_shared.clone());
    let log_owner = weak_shared.clone();
    shared.scheduler.set_timer_task_log(Arc::new(move |message, cause_type, payload| {
      if let Some(shared) = log_owner.upgrade() {
        shared.publish_timer_task_failure(message, cause_type, payload);
      }
    }));
    shared.inner.with(|s| s.self_shared = weak_shared);
    Self { shared }
  }
}

impl SharedTables {
  /// Returns the root guardian's handle.
  pub(crate) fn root_guardian(&self) -> &ActorRef {
    &self.root_guardian
  }

  /// Returns the `/user` handle.
  ///
  /// # Panics
  ///
  /// Panics when a provided guardian has not been installed yet; the system
  /// installs it before anything reaches `/user`.
  pub(crate) fn user_guardian(&self) -> &ActorRef {
    self.user_guardian.get().expect("the /user guardian is installed while the system starts")
  }

  /// Returns the `/user` handle while it is the built-in guardian, whose
  /// behavior the executor itself carries out.
  fn builtin_user_guardian(&self) -> Option<&ActorRef> {
    (!self.has_provided_user_guardian()).then(|| self.user_guardian())
  }

  /// Returns the `/system` handle.
  pub(crate) fn system_guardian_handle(&self) -> ActorRef {
    self.system_guardian.clone()
  }

  /// Returns whether `/user` is a guardian the system was given, a cell of its
  /// own, rather than the built-in guardian without a cell.
  pub(crate) fn has_provided_user_guardian(&self) -> bool {
    self.user_guardian().mailbox_endpoint().is_some()
  }

  /// Returns a cloned strong handle to `SharedTables` from its weak self slot.
  fn self_shared(&self) -> Weak<SharedTables> {
    self.inner.with(|s| s.self_shared.clone())
  }

  /// Returns a strong handle to `SharedTables` for running a mailbox.
  fn shared_arc(&self) -> Arc<SharedTables> {
    self.self_shared().upgrade().expect("SharedTables is alive while borrowed")
  }

  /// Returns whether `target` currently has an entry in the actor table.
  fn has_entry(&self, target: &ActorRef) -> bool {
    self.inner.with(|s| s.actors.contains_key(&target.key()))
  }

  /// Returns the mailbox of `target`, while the actor has not stopped.
  fn mailbox_of(&self, target: &ActorRef) -> Option<Arc<Mailbox<ActorCell>>> {
    self.inner.with(|s| s.actors.get(&target.key()).map(|entry| Arc::clone(&entry.mailbox)))
  }

  /// Returns whether the cell of `target` is in its mailbox: the actor has
  /// not stopped, and neither a run nor the executor has the cell out.
  fn has_cell(&self, target: &ActorRef) -> bool {
    self.mailbox_of(target).is_some_and(|mailbox| mailbox.has_cell())
  }

  /// Returns every child in the table of `parent`, by name, from its
  /// creation until `parent` has handled its `ChildTerminated` (Pekko's
  /// `children`, which walks a `TreeMap` keyed by name).
  pub(crate) fn children_of(&self, parent: &ActorRef) -> Vec<ActorRef> {
    self.tree.children_of(&parent.path())
  }

  /// Returns whether `child` is in the table of `parent`, by the identifier
  /// and the generation of its handle (Pekko's `getChildByRef`).
  fn is_child_in_table(&self, parent: &ActorRef, child: &ActorRef) -> bool {
    self.inner.with(|s| s.parent_entry(parent).is_some_and(|entry| entry.holds(child)))
  }

  /// Returns whether `parent` is stopping: it has handled its `Terminate`
  /// (Pekko's `isTerminating`). It refuses every new child.
  fn is_terminating(&self, parent: &ActorRef) -> bool {
    self.inner.with(|s| s.parent_entry(parent).is_some_and(ParentEntry::is_terminating))
  }

  /// Returns whether `target` waits for its children, for any reason.
  fn is_waiting(&self, target: &ActorRef) -> bool {
    self.inner.with(|s| s.parent_entry(target).is_some_and(|entry| entry.waiting.is_some()))
  }

  /// Sends `message` to the mailbox of `target`. A closed mailbox hands
  /// the message back, and it goes to dead letters through
  /// [`route_closed_system_message`](Self::route_closed_system_message);
  /// a target without a mailbox has nowhere to route it from and the
  /// message is dropped.
  fn send_system(&self, target: &ActorRef, message: SystemMessage) {
    self.send_system_message(target, message);
  }

  /// Sends each of `sends` in order.
  fn send_all(&self, sends: SupervisionSends) {
    for (target, message) in sends.into_sends() {
      self.send_system(&target, message);
    }
  }

  /// Sends one system message to the actor or reference `target`.
  ///
  /// Any handle with a mailbox or boundary system route delivers directly to
  /// its own target (whether local or belonging to another system). Only an
  /// unrouted boundary that declines a non-DeathWatch system message falls
  /// back to this executor's non-cell table.
  pub(crate) fn send_system_message(&self, target: &ActorRef, message: SystemMessage) {
    if let Err(message) = target.send_system_message(message) {
      self.route_non_cell_system_message(target, message);
    }
  }

  /// Returns a system-message route targeting this executor's non-cell table.
  fn non_cell_system_route(&self) -> SystemRoute {
    let weak_shared = self.self_shared();
    Arc::new(move |message, recipient| {
      if let Some(shared) = weak_shared.upgrade() {
        shared.route_non_cell_system_message(&recipient, message);
      } else {
        fallback_closed_system_message(message);
      }
    })
  }

  /// Routes a system message whose delivery met a closed mailbox.
  ///
  /// Mirrors the dead letter mailbox's `systemEnqueue`: a `Watch` answers
  /// the watcher with a `DeathWatchNotification` that reports the target as
  /// not existing, an `Unwatch` is silent, and every other kind follows the
  /// dead letter rules.
  fn route_closed_system_message(&self, message: SystemMessage, recipient: ActorRef) {
    if let SystemMessage::Supervise { child } = &message {
      self.abort_unstarted_child(child.key());
    }
    match message {
      | SystemMessage::Watch { watchee, watcher } => {
        if watchee != *self.dead_letters && watcher != *self.dead_letters {
          self.send_system_message(
            &watcher,
            SystemMessage::DeathWatchNotification {
              actor: watchee,
              existence_confirmed: false,
              address_terminated: false,
            },
          );
        }
      },
      | SystemMessage::Unwatch { .. } => {},
      | SystemMessage::DeathWatchNotification { actor, existence_confirmed, address_terminated } => {
        // A notice for a watcher that has already stopped is published as
        // the `Terminated` itself, which the dead letter rules suppress: the
        // internal system message never surfaces as a dead letter's payload.
        let notice = Terminated::new(actor, existence_confirmed, address_terminated);
        self.route_undeliverable(Message::new(notice), recipient.clone(), recipient);
      },
      | other => {
        let dead_letters = self.dead_letters.as_ref().clone();
        self.dead_letters_shared.route_system_undeliverable(other, recipient, &dead_letters);
      },
    }
  }

  /// Routes a system message that had been enqueued in a local mailbox before
  /// the mailbox closed, releasing its pending DeathWatch count if it was a
  /// `DeathWatchNotification`.
  fn route_drained_system_message(&self, message: SystemMessage, recipient: ActorRef) {
    if matches!(&message, SystemMessage::DeathWatchNotification { .. }) {
      self.manual.dec_pending_dwms();
    }
    self.route_closed_system_message(message, recipient);
  }

  /// Routes a system message addressed to a target without a local mailbox.
  fn route_non_cell_system_message(&self, target: &ActorRef, message: SystemMessage) {
    match message {
      | SystemMessage::Watch { watchee, watcher } if target == &watcher && self.owns(target) => {
        self.add_external_watch(target, &watchee);
      },
      | SystemMessage::Unwatch { watchee, watcher } if target == &watcher && self.owns(target) => {
        self.unwatch(target, &watchee);
      },
      | SystemMessage::Watch { watchee, watcher } => self.non_cell_add_watcher(target, watchee, watcher),
      | SystemMessage::Unwatch { watchee, watcher } => self.non_cell_rem_watcher(target, watchee, watcher),
      | SystemMessage::DeathWatchNotification { actor, existence_confirmed, address_terminated } => {
        self.deliver_non_cell_notice(target, &actor, existence_confirmed, address_terminated);
      },
      | other => {
        let dead_letters = self.dead_letters.as_ref().clone();
        self.dead_letters_shared.route_system_undeliverable(other, target.clone(), &dead_letters);
      },
    }
  }

  /// Handles a `Watch` for a target without a local mailbox.
  fn non_cell_add_watcher(&self, target: &ActorRef, watchee: ActorRef, watcher: ActorRef) {
    if watchee == *self.dead_letters {
      return;
    }
    if target.is_detached() {
      return;
    }
    let answer_dwn = self.inner.with(|s| {
      let live_function = s.function_refs.contains(target) || s.waiting_function_refs.contains(target);
      let untold_guardian = (self.builtin_user_guardian() == Some(target) && !s.lifecycle.is_told(Guardian::User))
        || (target == &self.system_guardian && !s.lifecycle.is_told(Guardian::System))
        || (target == &self.root_guardian && !s.lifecycle.is_told(Guardian::Root));
      if live_function || untold_guardian {
        if watchee != watcher
          && !s
            .non_cell_watched_by
            .iter()
            .any(|(held, held_watcher)| Self::same_watch_target(held, &watchee) && held_watcher == &watcher)
        {
          s.non_cell_watched_by.push((watchee.clone(), watcher.clone()));
        }
        false
      } else {
        watcher != *self.dead_letters
      }
    });
    if answer_dwn {
      self.send_system_message(
        &watcher,
        SystemMessage::DeathWatchNotification { actor: watchee, existence_confirmed: false, address_terminated: false },
      );
    }
  }

  /// Handles an `Unwatch` for a target without a local mailbox: only a live
  /// function reference or an untold guardian holds a table to change, and
  /// every other target ignores the message.
  fn non_cell_rem_watcher(&self, target: &ActorRef, watchee: ActorRef, watcher: ActorRef) {
    let removed: Vec<(ActorRef, ActorRef)> = self.inner.with(|s| {
      let live_function = s.function_refs.contains(target) || s.waiting_function_refs.contains(target);
      let untold_guardian = (self.builtin_user_guardian() == Some(target) && !s.lifecycle.is_told(Guardian::User))
        || (target == &self.system_guardian && !s.lifecycle.is_told(Guardian::System))
        || (target == &self.root_guardian && !s.lifecycle.is_told(Guardian::Root));
      if live_function || untold_guardian {
        let mut kept = Vec::with_capacity(s.non_cell_watched_by.len());
        let mut dropped = Vec::new();
        for pair in core::mem::take(&mut s.non_cell_watched_by) {
          if Self::same_watch_target(&pair.0, &watchee) && pair.1 == watcher {
            dropped.push(pair);
          } else {
            kept.push(pair);
          }
        }
        s.non_cell_watched_by = kept;
        dropped
      } else {
        Vec::new()
      }
    });
    drop(removed);
  }

  /// Delivers a `DeathWatchNotification` to a watcher without a cell.
  fn deliver_non_cell_notice(
    &self,
    target: &ActorRef,
    actor: &ActorRef,
    existence_confirmed: bool,
    address_terminated: bool,
  ) {
    if self.is_user_guardian(target) {
      let notice = Terminated::new(actor.clone(), existence_confirmed, address_terminated);
      if let Some(delivery) = self.prepare_user_guardian_watch_delivery(notice) {
        self.post_user_guardian_watch_delivery(delivery);
      }
      return;
    }
    let (is_live_function, through_function_table, registration) = self.inner.with(|s| {
      let is_live_function = s.function_refs.contains(target) || s.waiting_function_refs.contains(target);
      let through_function_table =
        s.function_watching.iter().any(|(held, watched)| held == target && Self::same_watch_target(watched, actor));
      let position = s
        .non_cell_watching
        .iter()
        .position(|entry| &entry.watcher == target && Self::same_watch_target(&entry.watchee, actor));
      let registration = position.map(|index| s.non_cell_watching.remove(index));
      (is_live_function, through_function_table, registration)
    });
    if registration.is_some() {
      // Only a local target can notify this system's dedicated function table directly.
      if through_function_table && self.owns(actor) {
        return;
      }
      let message = Message::new(Terminated::new(actor.clone(), existence_confirmed, address_terminated));
      self.send_terminated_to_non_cell(target, message, actor.clone());
    } else if is_live_function || through_function_table {
      // Mirrors Pekko's `FunctionRef.sendSystemMessage(DeathWatchNotification)`
      // (`ActorRef.scala:879-880`): a live `FunctionRef` delivers `Terminated`
      // directly even when the watch was registered from another system or via
      // `function_ref_watch`, while preserving `function_watching`.
      let message = Message::new(Terminated::new(actor.clone(), existence_confirmed, address_terminated));
      self.send_terminated_to_non_cell(target, message, actor.clone());
    }
  }

  /// Identifies the built-in /user handle by its identity and delivery
  /// endpoint. A provided guardian is an ordinary cell, so no handle is the
  /// built-in guardian then.
  pub(crate) fn is_user_guardian(&self, actor: &ActorRef) -> bool {
    !self.has_provided_user_guardian() && Self::same_watch_target(actor, self.user_guardian())
  }

  /// Holds the watch beyond this invocation of the guardian's hook.
  ///
  /// # Panics
  ///
  /// Panics, as Pekko's `checkWatchingSame` throws, when the guardian
  /// already watches `target` with a different notice. The comparison runs
  /// the message type's own `PartialEq`, so it runs after the lock is
  /// released; the decision is then taken only if the registration it read
  /// is still the one in the table, and otherwise the registration is read
  /// again.
  pub(crate) fn watch_as_user_guardian(&self, target: &ActorRef, mut notice: Option<WatchNotice>) {
    if self.is_user_guardian(target) {
      return;
    }
    loop {
      let Some(previous) = self.register_as_user_guardian(target, &mut notice) else {
        break;
      };
      let same = WatchNotice::is_same(previous.as_ref(), notice.as_ref());
      if !self.user_guardian_registration_is(target, previous.as_ref()) {
        continue;
      }
      if !same {
        WatchNotice::fail_watching_same(self.user_guardian(), target, previous.as_ref(), notice.as_ref());
      }
      break;
    }
    self.drain_user_guardian_watch_commands();
  }

  /// Registers the guardian's watch of `target` with `notice`, or returns
  /// the notice of the registration it already has.
  fn register_as_user_guardian(&self, target: &ActorRef, notice: &mut Option<WatchNotice>) -> Option<Option<Message>> {
    self.inner.with(|s| {
      if s.lifecycle.is_down(Guardian::User) {
        return None;
      }
      if let Some(previous) = self.user_guardian_registration(s, target) {
        return Some(previous.message.clone());
      }
      let watcher = self.user_guardian().clone();
      s.non_cell_watching.push(NonCellWatch {
        watcher: watcher.clone(),
        watchee: target.clone(),
        message: notice.take().map(WatchNotice::into_message),
      });
      s.user_guardian_watch_commands
        .push_back((target.clone(), SystemMessage::Watch { watchee: target.clone(), watcher }));
      None
    })
  }

  /// Returns whether the guardian still watches `target` with the very
  /// notice `expected`.
  fn user_guardian_registration_is(&self, target: &ActorRef, expected: Option<&Message>) -> bool {
    self.inner.with(|s| {
      self.user_guardian_registration(s, target).is_some_and(|entry| match (entry.message.as_ref(), expected) {
        | (None, None) => true,
        | (Some(registered), Some(expected)) => registered.is_same_instance(expected),
        | _ => false,
      })
    })
  }

  fn user_guardian_registration<'a>(&self, s: &'a ExecutorState, target: &ActorRef) -> Option<&'a NonCellWatch> {
    s.non_cell_watching
      .iter()
      .find(|entry| self.is_user_guardian(&entry.watcher) && Self::same_watch_target(&entry.watchee, target))
  }

  fn unwatch_as_user_guardian(&self, target: &ActorRef) {
    let detached = self.inner.with(|s| {
      let pending = s.user_guardian_pending_watches.remove(&target.watch_key());
      let position = s
        .non_cell_watching
        .iter()
        .position(|entry| self.is_user_guardian(&entry.watcher) && Self::same_watch_target(&entry.watchee, target));
      let registration = position.map(|index| s.non_cell_watching.remove(index));
      if registration.is_some() {
        self.queue_user_guardian_unwatch(s, target);
      }
      (pending, registration)
    });
    drop(detached);
    self.drain_user_guardian_watch_commands();
  }

  fn queue_user_guardian_unwatch(&self, state: &mut ExecutorState, watchee: &ActorRef) {
    state.user_guardian_watch_commands.push_back((
      watchee.clone(),
      SystemMessage::Unwatch { watchee: watchee.clone(), watcher: self.user_guardian().clone() },
    ));
  }

  /// Serializes the target-side sends even when a removed custom value or an
  /// immediate DWN reenters the guardian's DeathWatch path.
  fn drain_user_guardian_watch_commands(&self) {
    let already_draining = self.inner.with(|s| core::mem::replace(&mut s.draining_user_guardian_watch_commands, true));
    if already_draining {
      return;
    }
    while let Some((target, message)) = self.inner.with(|s| {
      let next = s.user_guardian_watch_commands.pop_front();
      if next.is_none() {
        s.draining_user_guardian_watch_commands = false;
      }
      next
    }) {
      self.send_system_message(&target, message);
    }
  }

  fn prepare_user_guardian_watch_delivery(&self, notice: Terminated) -> Option<UserGuardianWatchDelivery> {
    let target = notice.target();
    let key = target.watch_key();
    let (serial, detached) = self.inner.with(|s| {
      if s.lifecycle.is_down(Guardian::User) {
        return (None, None);
      }
      let position = s
        .non_cell_watching
        .iter()
        .position(|entry| self.is_user_guardian(&entry.watcher) && Self::same_watch_target(&entry.watchee, target));
      let Some(mut registration) = position.map(|index| s.non_cell_watching.remove(index)) else {
        return (None, None);
      };
      let entry = s.user_guardian_pending_watches.entry(key);
      let alloc::collections::btree_map::Entry::Vacant(entry) = entry else {
        return (None, Some(registration));
      };
      s.user_guardian_watch_serial += 1;
      let serial = s.user_guardian_watch_serial;
      entry.insert((serial, registration.message.take()));
      (Some(serial), Some(registration))
    });
    drop(detached);
    serial.map(|serial| UserGuardianWatchDelivery { notice, serial })
  }

  fn post_user_guardian_watch_delivery(&self, delivery: UserGuardianWatchDelivery) {
    let sender = delivery.notice.target().clone();
    self.user_guardian().send_message(Message::new(delivery), sender);
  }

  fn receive_user_guardian_watch_delivery(&self, delivery: &UserGuardianWatchDelivery, sender: ActorRef) -> bool {
    let key = delivery.notice.target().watch_key();
    let pending = self.inner.with(|s| {
      let serial_matches =
        s.user_guardian_pending_watches.get(&key).is_some_and(|(serial, _)| *serial == delivery.serial);
      if serial_matches {
        s.user_guardian_pending_watches.remove(&key)
      } else {
        None
      }
    });
    match pending {
      | Some((_, Some(custom))) => self.publish_unhandled(custom, sender, self.user_guardian().clone()),
      | Some((_, None)) => self.guardian_stopped(self.user_guardian()),
      | None => return false,
    }
    true
  }

  /// Closes the outgoing watches without removing any watcher of /user.
  fn close_user_guardian_watch(&self) {
    let detached = self.inner.with(|s| {
      s.lifecycle.mark_down(Guardian::User);
      let watches: Vec<_> = s.non_cell_watching.extract_if(.., |entry| self.is_user_guardian(&entry.watcher)).collect();
      for watch in &watches {
        self.queue_user_guardian_unwatch(s, &watch.watchee);
      }
      (watches, core::mem::take(&mut s.user_guardian_pending_watches))
    });
    drop(detached);
    self.drain_user_guardian_watch_commands();
  }

  /// Installs the trampoline the dead letter routing rules publish
  /// through, replacing the kernel's own trampoline the executor was
  /// created with.
  pub(crate) fn set_dead_letter_trampoline(&self, trampoline: Arc<dyn DeadLetterTrampoline>) {
    self.dead_letters_shared.set_dead_letter_trampoline(trampoline);
  }

  /// Takes one from the suspend count of `target` and reserves its mailbox,
  /// which may now have normal messages to run.
  fn resume_mailbox(&self, target: &ActorRef) {
    if let Some(mailbox) = self.mailbox_of(target) {
      mailbox.resume();
      Mailbox::schedule(&mailbox);
    }
  }

  /// Returns whether `target` belongs to this system: its mailbox is run by
  /// this executor, or it posts to this system's boundary.
  fn is_local(&self, target: &ActorRef) -> bool {
    target.system_key() == self.manual.key()
  }

  /// Returns whether this executor created `target`.
  ///
  /// A stopped function reference still carries its creator's identifier.
  pub(crate) fn owns(&self, target: &ActorRef) -> bool {
    self.is_local(target) || target.owner_executor() == Some(self.id)
  }

  /// Takes the running dead letter listener, if there is one, leaving
  /// none in its place.
  pub(crate) fn take_dead_letter_listener(&self) -> Option<ActorRef> {
    self.inner.with(|s| s.dead_letter_listener.take())
  }

  /// Creates the boundary of a function reference, which tells a waiting
  /// caller when its handler has run.
  fn function_boundary(&self, boundary: FunctionBoundary) -> Arc<dyn ShardBoundary> {
    match &self.arrivals {
      | Some(arrivals) => Arc::new(boundary.with_arrivals(Arc::clone(arrivals))),
      | None => Arc::new(boundary),
    }
  }

  /// Registers `callback` to run with the handle of every actor that stops.
  pub(crate) fn on_termination<F>(&self, callback: F)
  where
    F: Fn(&ActorRef) + Send + 'static,
  {
    let wrapped: TerminationCallback =
      Arc::new(LockCell::new(SpinLockFactory.new_lock(), "TerminationCallback::slot", Some(Box::new(callback))));
    self.inner.with(|s| s.termination_callbacks.push(wrapped));
  }

  /// Registers `callback` to run once when the system terminates.
  ///
  /// A refused callback comes back with the refusal, without running. The
  /// caller drops it once it has let go of the executor, so a capture whose
  /// `Drop` calls the system back does not wait for a lock its own thread
  /// holds.
  pub(crate) fn register_system_termination<F>(
    &self,
    callback: F,
  ) -> Result<(), (RejectedExecutionException, SystemTerminationCallback)>
  where
    F: FnOnce() + Send + 'static,
  {
    self.inner.with(|s| s.system_termination_callbacks.register(Box::new(callback)))
  }

  /// Returns the handle that absorbs messages which no actor takes.
  pub(crate) fn dead_letters(&self) -> ActorRef {
    self.dead_letters.as_ref().clone()
  }

  /// Returns a non-owning handle to the dead letters handle of the system,
  /// for the system handles to read it without borrowing the executor.
  pub(crate) fn dead_letters_weak(&self) -> Weak<ActorRef> {
    Arc::downgrade(&self.dead_letters)
  }

  /// Records the weak handle of the system this executor runs, which
  /// the system hands in once it has built the executor's shared cell.
  pub(crate) fn set_self_handle(&self, handle: Weak<GatedExecutor>) {
    let runner = handle.clone();
    self.manual.install_calling_thread(CallingThreadRunner::new(move |run| Self::run_on_calling_thread(&runner, run)));
    let previous = self.inner.with(|s| s.self_handle.replace(handle));
    drop(previous);
  }

  /// Runs `run`, a reserved run of a calling-thread mailbox, on the current
  /// thread when it can hold the permit of the system behind `gate`, as
  /// `CallingThreadDispatcher.runQueue` runs on the sender's thread
  /// (`CallingThreadDispatcher.scala:258-338`). Hands `run` back when
  /// another thread holds the permit: waiting for it could wait for a thread
  /// that waits for this one (#1257). The run then waits for the next
  /// thread that drives the system, where Pekko's sender waits for the actor
  /// and runs it itself (`CallingThreadDispatcher.scala:144-150`, `:310-330`):
  /// a temporary difference, #1831.
  fn run_on_calling_thread(gate: &Weak<GatedExecutor>, run: MailboxRun<ActorCell>) -> Option<MailboxRun<ActorCell>> {
    let Some(gate) = gate.upgrade() else {
      return Some(run);
    };
    // Checked and parked under one lock, which the spawn that releases the
    // hold also takes to collect the parked runs: a run parked after that
    // collection would wait for the next spawn.
    let run = gate.executor().inner.with(|s| {
      if gate.calling_thread_runs_held() {
        s.held_calling_thread_runs.push(run);
        None
      } else {
        Some(run)
      }
    })?;
    let slot = core::cell::Cell::new(Some(run));
    let pending = Executor::try_lend_calling_thread(&gate, |executor| {
      if let Some(run) = slot.take() {
        executor.drain_calling_thread(run);
      }
      executor.take_unsubscriber_debug()
    });
    match pending {
      | Some(publication) => {
        if let Some(publication) = publication {
          publication.publish(Some(&gate));
        }
        None
      },
      | None => slot.take(),
    }
  }

  /// Runs a calling-thread mailbox until it has nothing left, on this
  /// thread: a run that finds more work after it gave the mailbox back runs
  /// again here instead of waiting for a driver (`process`,
  /// `CallingThreadDispatcher.scala:279-306`).
  fn drain_calling_thread(&self, run: MailboxRun<ActorCell>) {
    let mut next = Some(run);
    while let Some(run) = next.take() {
      let fatal = FatalOnUnwind::delivery(self);
      let in_run = InRunGuard::enter(self);
      let mut env = self.shared_arc();
      let report = run.run(&mut env, None);
      if let MailboxOutcome::Again(again) = report.outcome {
        next = Some(again);
      }
      self.finish_run();
      let run_ready = in_run.finish();
      self.settle_after_run();
      if run_ready && !self.is_terminated() {
        self.manual.notify();
      }
      fatal.disarm();
    }
  }

  /// Returns the uid the system drew at startup.
  pub(crate) fn system_uid(&self) -> i64 {
    self.system_uid.value()
  }

  /// Returns a non-owning handle to the system this executor runs.
  ///
  /// # Panics
  ///
  /// Panics when the system never handed its handle in, which no
  /// system built through `ActorSystem` does.
  pub(crate) fn weak_system(&self) -> crate::kernel::actor::actor_system::WeakActorSystem {
    let handle =
      self.inner.with(|s| s.self_handle.clone()).expect("the actor system handed its handle to its executor");
    crate::kernel::actor::actor_system::WeakActorSystem::new(
      self.root.root().name().to_string(),
      handle,
      Arc::downgrade(&self.boundary),
      self.dead_letters_weak(),
      self.scheduler_weak(),
      self.default_task_executor_weak(),
    )
  }

  fn create_dead_letters(
    root: &ActorPath,
    shared: Arc<DeadLettersShared>,
    owner: Arc<spin::Once<Weak<SharedTables>>>,
  ) -> ActorRef {
    let path = root.with_child("deadLetters");
    // The handler routes through the shared state, which the executor fills
    // with the event stream's table once the system is built. The routing
    // rules name the handle itself as the processing reference, so the
    // handler rebuilds it from the identifier, the path, and the boundary.
    // The boundary is held weakly: a strong slot would cycle handle ->
    // boundary -> handler -> handle, and dropping a system would leak the
    // boundary, the handler, and the shared routing state with it. The
    // slot is filled in once, here, so it sits in a `spin::Once` that the
    // handler reads without a lock, and it holds the path in an `Arc`, so
    // rebuilding the handle for one message clones no path.
    type HandleParts = (u64, Arc<ActorPath>, Weak<DeadLettersEndpoint>);
    let slot: Arc<spin::Once<HandleParts>> = Arc::new(spin::Once::new());
    let slot_in_handler = slot.clone();
    let handler = Arc::new(move |sender: &ActorRef, message: Message| {
      if let Some((id, path, endpoint)) = slot_in_handler.get() {
        if let Some(endpoint) = endpoint.upgrade() {
          let dead_letters = ActorRef::for_dead_letters(*id, path.clone(), endpoint);
          shared.route_at_dead_letters(message, sender.clone(), &dead_letters);
        }
      }
    });
    let boundary: Arc<dyn crate::kernel::executor::ShardBoundary> =
      Arc::new(crate::kernel::executor::FunctionBoundary::new(handler));
    let endpoint = Arc::new(DeadLettersEndpoint { boundary, owner });
    let id = next_actor_id();
    let path = Arc::new(path);
    slot.call_once(|| (id, path.clone(), Arc::downgrade(&endpoint)));
    ActorRef::for_dead_letters(id, path, endpoint)
  }

  /// Builds the route a refused envelope takes (issue #286): the dead
  /// letter rules, run on the sender's thread, as Pekko's dead letter
  /// mailbox sends `DeadLetter(message, sender, receiver)` to `deadLetters`
  /// from its `enqueue`. The route captures the routing state and the dead
  /// letters handle once, when the actor is spawned, and a routing passes
  /// the handle by reference, so routing one envelope clones no handle of
  /// the executor's and walks no way back.
  ///
  /// The route stays open after the system has terminated, as Pekko's dead
  /// letter mailbox does: a stopped cell keeps it (`AbstractDispatcher.scala:282`)
  /// and its `enqueue` tells `deadLetters`, which publishes whatever the
  /// system's state (`Mailboxes.scala:54-55`, `ActorRef.scala:705-714`, #2017).
  fn dead_letter_route(&self) -> Arc<dyn Fn(Envelope) + Send + Sync> {
    let shared = self.dead_letters_shared.clone();
    let dead_letters = self.dead_letters.as_ref().clone();
    Arc::new(move |envelope: Envelope| {
      let (recipient, message, sender) = envelope.into_parts();
      #[cfg(feature = "test-support")]
      if message.is::<ActorControl>() {
        return;
      }
      if let Some(recipient) = recipient {
        shared.route_undeliverable(message, sender, recipient, &dead_letters);
      }
    })
  }

  /// Routes an envelope that the gate of this terminated system turned away
  /// through the dead letter rules, as a reference of a terminated Pekko
  /// system sends what it is told to dead letters: a selection resolves to
  /// an empty reference, and anything else is a dead letter addressed to its
  /// recipient (#2017). The notices the event stream posts to its
  /// unsubscriber are the system's own bookkeeping and end with it.
  pub(crate) fn route_after_termination(&self, envelope: Envelope) {
    let (recipient, message, sender) = envelope.into_parts();
    if message.downcast_ref::<crate::kernel::event::UnsubscriberNotice>().is_some() {
      return;
    }
    if let Some(selection) = message.downcast_ref::<ActorSelectionMessage>() {
      self.deliver_selection(selection.clone());
      return;
    }
    if let Some(recipient) = recipient {
      self.route_undeliverable(message, sender, recipient);
    }
  }

  /// Routes `message` to dead letters through the shared rules, with the
  /// executor's dead letters handle as the destination of the routing.
  fn route_undeliverable(&self, message: Message, sender: ActorRef, recipient: ActorRef) {
    #[cfg(feature = "test-support")]
    if message.is::<ActorControl>() {
      return;
    }
    self.dead_letters_shared.route_undeliverable(message, sender, recipient, &self.dead_letters);
  }

  /// Records the subscription table the dead letter routing rules publish
  /// to, once the system has built its event stream.
  pub(crate) fn set_dead_letter_bus(&self, bus: crate::kernel::event::EventStreamBusWeak) {
    self.dead_letters_shared.set_bus(bus);
  }

  /// Registers a payload type for dead letter suppression.
  ///
  /// Mirrors the run-time half of Pekko's `DeadLetterSuppression` marker:
  /// Rust cannot test trait membership at run time, so the system records
  /// the type's identity here.
  pub(crate) fn register_dead_letter_suppression(&self, id: core::any::TypeId) {
    self.dead_letters_shared.register_suppression(id);
  }

  /// Returns the event stream of the system, if one is set.
  pub(crate) fn event_stream(&self) -> Option<EventStream> {
    self.inner.with(|s| s.event_stream.clone())
  }

  /// Publishes `event` on the event stream of the system, if one is set.
  pub(crate) fn publish_event<E: core::any::Any + Send + Sync>(&self, event: E) {
    let stream = self.inner.with(|s| s.event_stream.clone());
    if let Some(stream) = stream {
      stream.publish(event);
    }
  }

  /// Creates a selection for `path` on this shard.
  ///
  /// The selection captures the shard boundary and the dead letters handle
  /// (which carries envelopes addressed to it), so it never borrows the
  /// executor when it sends.
  pub(crate) fn actor_selection(&self, path: ActorPath) -> ActorSelection {
    ActorSelection::new(
      self.boundary.clone(),
      self.boundary_gate(),
      self.dead_letters.as_ref().clone(),
      self.root_guardian.clone(),
      path,
      Arc::downgrade(&self.tree),
    )
  }

  /// Starts the guardian the system was given as the cell of `/user`, as
  /// `LocalActorRefProvider.guardian` creates it from `guardianProps`
  /// (`ActorRefProvider.scala:565-591`): directly, without a deployment or a
  /// router, below the root guardian, whose strategy stops it on any failure
  /// (`ActorRefProvider.scala:525-529`). The system calls this once while it
  /// starts, before anything reaches `/user`. The guardian does not run yet:
  /// [`start_user_guardian`](Self::start_user_guardian) starts it once the
  /// system has been built, as Pekko's guardian starts on its dispatcher
  /// apart from the construction of the system.
  pub(crate) fn install_user_guardian(&self, props: Props) {
    let path = self.root.with_child("user");
    // `LocalActorRefProvider.guardian` looks the guardian's mailbox up with
    // `mailboxes.lookup(props.mailbox)` (`ActorRefProvider.scala:578-585`),
    // which throws for a mailbox that is not configured, so the system is not
    // created. The guardian is built directly, never as a router, so nothing
    // else of an actor's creation is checked.
    let mailbox = props.mailbox();
    assert!(
      self.inner.with(|s| Self::has_mailbox_in(s, mailbox)),
      "Mailbox Type [{}] not configured",
      mailbox.unwrap_or_default()
    );
    let (capacities, mailbox) =
      match self.build_actor_mailbox(props.dispatcher(), props.mailbox(), props.mailbox_requirement(), true) {
        | Ok(built) => built,
        | Err(payload) => crate::kernel::execution_host::resume_panic(payload),
      };
    let guardian = ActorRef::for_mailbox(next_actor_id(), Arc::new(path.clone()), Arc::clone(&mailbox))
      .with_kind(ActorRefKind::Child)
      .with_parent(&self.root_guardian);
    self.user_guardian.call_once(|| guardian.clone());
    let root_strategy = SupervisorStrategy::default_strategy().with_decider(|_, _| Directive::Stop);
    self
      .install_actor(
        guardian,
        mailbox,
        path,
        props,
        Some(self.root_guardian.clone()),
        root_strategy,
        SpawnOrigin::External,
        ActorRefKind::Child,
        false,
        capacities,
      )
      .expect("a starting system has no other actor named /user");
  }

  /// Starts the guardian the system was given: its `Create` is queued, so the
  /// next drive runs its `pre_start`. Does nothing for the built-in guardian.
  pub(crate) fn start_user_guardian(&self) {
    if self.has_provided_user_guardian() {
      self.point_child(self.user_guardian().key());
    }
  }

  /// Refuses a top-level actor created from outside a system whose `/user`
  /// is a guardian it was given, as `ActorSystemImpl.actorOf` does
  /// (`ActorSystem.scala:944-967`), before the name is checked.
  pub(crate) fn refuse_outside_top_level(&self, name: Option<&str>) -> Result<(), ActorCreationError> {
    if self.has_provided_user_guardian() {
      return Err(UnsupportedOperationException::outside_top_level(name).into());
    }
    Ok(())
  }

  /// Starts the dead letter listener with `settings` and returns its
  /// handle.
  pub(crate) fn start_dead_letter_listener(&self, settings: DeadLetterSettings) -> ActorRef {
    let shared = self.dead_letters_shared.clone();
    let dead_letters = self.dead_letters.as_ref().clone();
    let (clock, bus, strategy) = self.inner.with(|s| {
      (s.clock.clone(), s.event_stream.as_ref().map(|stream| stream.downgrade()), s.guardian_strategy.clone())
    });
    let boundary = self.boundary.clone();
    let sink = self.event_sink.clone();
    let props = Props::new(move || DeadLetterListenerActor {
      listener: DeadLetterListener::new(settings, dead_letters.clone()),
      shared: shared.clone(),
      clock: clock.clone(),
      boundary: boundary.clone(),
      bus: bus.clone(),
      sink: sink.clone(),
    });
    let path = self.root.with_child("system").with_child("deadLetterListener");
    let parent = self.system_guardian.clone();
    let listener = self
      .try_spawn_at_with_capacities(
        props,
        path,
        Some(parent),
        strategy,
        SpawnOrigin::Inherited,
        ActorRefKind::Child,
        false,
        (CapacityLimit::Unlimited, CapacityLimit::Unlimited),
      )
      .expect("system dead letter listener spawn cannot conflict on child name");
    let previous = self.inner.with(|s| s.dead_letter_listener.replace(listener.clone()));
    drop(previous);
    listener
  }

  pub(crate) fn function_ref<H>(&self, name: &str, handler: H) -> ActorRef
  where
    H: Fn(Option<&ActorRef>, Message) + Send + Sync + 'static,
  {
    self.assert_running();
    let path = self.root.with_child("system").with_child(name);
    let dead_letters = self.dead_letters();
    let boundary = self.function_boundary(FunctionBoundary::new_naming_recipient(
      FunctionBoundary::function_handler(handler),
      dead_letters,
    ));
    let reference = next_actor_ref(path, boundary)
      .with_uid(next_actor_uid())
      .with_owner_executor(self.id)
      .with_system_route(self.non_cell_system_route())
      .with_owner_tables(self.self_shared())
      .with_parent(&self.system_guardian);
    self.inner.with(|s| s.function_refs.push(reference.clone()));
    self.tree.insert_function_ref(&self.system_guardian.path(), name.to_string(), reference.clone());
    reference
  }

  pub(crate) fn set_failure_catcher(&self, catcher: Arc<dyn FailureCatcher>) {
    self.scheduler.set_failure_catcher(Some(Arc::clone(&catcher)));
    let previous = self.inner.with(|s| s.catcher.replace(catcher));
    drop(previous);
  }

  pub(crate) fn failure_catcher(&self) -> Option<Arc<dyn FailureCatcher>> {
    self.inner.with(|state| state.catcher.clone())
  }

  /// Returns the identifier of an actor about to be created at `path`: the
  /// one drawn ahead for it, or a fresh one.
  #[cfg(feature = "test-support")]
  fn spawn_actor_id(inner: &LockCell<ExecutorState>, path: &ActorPath) -> u64 {
    let drawn = inner.with(|s| {
      let index = s.ids_drawn_ahead.iter().position(|(at, _)| at == path)?;
      Some(s.ids_drawn_ahead.remove(index).1)
    });
    drawn.unwrap_or_else(next_actor_id)
  }

  /// Returns the identifier of an actor about to be created at a path.
  #[cfg(not(feature = "test-support"))]
  fn spawn_actor_id(_inner: &LockCell<ExecutorState>, _path: &ActorPath) -> u64 {
    next_actor_id()
  }

  /// Removes the failure catcher, so the panics of this system's actors
  /// unwind to the caller instead of reaching a supervisor.
  #[cfg(feature = "test-support")]
  pub(crate) fn clear_failure_catcher(&self) {
    self.scheduler.set_failure_catcher(None);
    let previous = self.inner.with(|s| s.catcher.take());
    drop(previous);
  }

  pub(crate) fn set_event_sink(&self, sink: Arc<dyn EventSink>) {
    #[cfg(feature = "test-support")]
    self.dead_letters_shared.set_event_sink(sink.clone());
    // The replaced sink is dropped after the lock is released, so a sink
    // whose drop reads the system's sink does not spin on this lock.
    let replaced = self.event_sink.with(|slot| slot.replace(sink));
    drop(replaced);
  }

  /// Installs the monotonic clock that a time-windowed strategy reads.
  pub(crate) fn set_clock(&self, clock: Arc<dyn Clock>) {
    let previous_now = self.now_opt();
    let installed_now = clock.monotonic();
    let retired = self.inner.with(|s| {
      let old_scheduler_clock =
        self.scheduler.replace_clock(Arc::clone(&clock), previous_now.unwrap_or(Duration::ZERO), installed_now);
      let old_clock = s.clock.replace(clock);
      s.clock_generation.advance();
      let mut dropped = Vec::new();
      if let Some(previous_now) = previous_now {
        let delta_nanos = (installed_now.as_nanos() as i128).saturating_sub(previous_now.as_nanos() as i128);
        let keys: alloc::vec::Vec<ActorKey> = s.receive_timeout_indexed.keys().copied().collect();
        for key in keys {
          let moved = match s.receive_timeouts.get_mut(&key) {
            | Some(state) => match state.scheduled() {
              | Some((deadline, _)) => {
                let remaining = deadline.saturating_sub(previous_now);
                match installed_now.checked_add(remaining) {
                  | Some(new_deadline) => state.move_deadline(new_deadline),
                  | None => state.cancel_task(),
                }
                true
              },
              | None => false,
            },
            | None => false,
          };
          if moved {
            s.sync_receive_timeout_index(key);
          }
        }
        let rows: Vec<((ActorKey, FsmTimerSlot), Duration, u64)> =
          s.fsm_timers.iter().map(|(id, timer)| (id.clone(), timer.deadline, timer.seq)).collect();
        for ((key, slot), deadline, seq) in rows {
          let remaining = deadline.saturating_sub(previous_now);
          match installed_now.checked_add(remaining) {
            | Some(new_deadline) => {
              s.fsm_timer_index.remove(&(deadline, seq));
              if let Some(timer) = s.fsm_timers.get_mut(&(key, slot.clone())) {
                timer.deadline = new_deadline;
                timer.expected_run_nanos = timer.expected_run_nanos.saturating_add(delta_nanos);
              }
              s.fsm_timer_index.insert((new_deadline, seq), (key, slot));
            },
            | None => {
              if let Some(old) = s.remove_fsm_timer(key, &slot) {
                dropped.push(old);
              }
            },
          }
        }
        s.rebase_scatter_gather_timeouts(previous_now, installed_now);
      }
      (old_clock, old_scheduler_clock, dropped)
    });
    drop(retired);
  }

  /// Returns the monotonic time that a finite restart window uses.
  fn now(&self) -> Duration {
    self.now_opt().expect("a finite restart window needs a monotonic clock")
  }

  fn require_restart_clock(&self, strategy: &SupervisorStrategy) {
    if let Some((limit, Some(_))) = strategy.restart_permission() {
      if !limit.forbids_restart() {
        self.now();
      }
    }
  }

  /// Returns the monotonic time of the installed clock, or of the
  /// boundary when no clock is installed, or `None` when neither exists.
  fn now_opt(&self) -> Option<Duration> {
    let clock = self.inner.with(|s| s.clock.clone());
    self.clock_now(clock.as_deref())
  }

  fn clock_now(&self, clock: Option<&dyn Clock>) -> Option<Duration> {
    clock.map(Clock::monotonic).or_else(|| self.boundary.monotonic_time())
  }

  /// Returns the time source a handler reads to record when it asked
  /// for a timer.
  pub(crate) fn fsm_clock_source(&self) -> FsmClockSource {
    let clock = self.inner.with(|s| s.clock.clone());
    FsmClockSource { clock, boundary: self.boundary.clone() }
  }

  /// Panics when a finite receive timeout cannot be timed.
  pub(crate) fn require_receive_timeout_clock(&self) {
    assert!(self.now_opt().is_some(), "a finite receive timeout needs a monotonic clock, but this system has none");
  }

  /// Registers a payload type whose messages do not influence the receive
  /// timeout, as `register_dead_letter_suppression` does for its table.
  pub(crate) fn register_not_influence_receive_timeout(&self, id: core::any::TypeId) {
    self.not_influence_receive_timeout.with(|table| table.insert(id));
  }

  /// Registers a payload type prioritized by control-aware mailboxes.
  pub(crate) fn register_control_message(&self, id: core::any::TypeId) {
    self.control_messages.with(|table| table.insert(id));
  }

  /// Returns whether `message` does not influence the receive timeout.
  pub(crate) fn is_not_influence_receive_timeout(&self, message: &Message) -> bool {
    message.is::<Identify>()
      || message.is::<NotInfluenceReceiveTimeoutTimerMsg>()
      || self.not_influence_receive_timeout.with(|table| table.contains(&message.payload_type_id()))
  }

  /// Returns a shared predicate checking whether a user message does not
  /// influence the receive timeout.
  pub(crate) fn not_influence_check(&self) -> Arc<dyn Fn(&Message) -> bool + Send + Sync> {
    let registry = Arc::clone(&self.not_influence_receive_timeout);
    Arc::new(move |message: &Message| {
      message.is::<Identify>()
        || message.is::<NotInfluenceReceiveTimeoutTimerMsg>()
        || registry.with(|table| table.contains(&message.payload_type_id()))
    })
  }

  /// Records the receive timeout `key`'s actor set last.
  pub(crate) fn set_receive_timeout(&self, key: ActorKey, timeout: ReceiveTimeoutSetting) {
    self.inner.with(|s| {
      match s.receive_timeouts.get_mut(&key) {
        | Some(state) => state.set_receive_timeout(timeout),
        | None => {
          s.receive_timeouts.insert(key, ReceiveTimeoutState::new(timeout));
        },
      }
      s.sync_receive_timeout_index(key);
    });
  }

  /// Returns the receive timeout `key`'s actor set last, or
  /// [`ReceiveTimeoutSetting::Undefined`] when it never set one.
  pub(crate) fn receive_timeout_setting(&self, key: ActorKey) -> ReceiveTimeoutSetting {
    self.inner.with(|s| s.receive_timeouts.get(&key).map_or(ReceiveTimeoutSetting::Undefined, |state| state.setting()))
  }

  /// Runs `cancelReceiveTimeoutIfNeeded` for the handling of one message
  /// of `key`'s actor and returns the version from before the handling.
  fn receive_timeout_before(&self, key: ActorKey, influences: bool) -> u32 {
    self.inner.with(|s| {
      let version = match s.receive_timeouts.get_mut(&key) {
        | Some(state) => {
          if influences {
            state.cancel_task();
          }
          state.version()
        },
        | None => 0,
      };
      s.sync_receive_timeout_index(key);
      version
    })
  }

  /// Runs `checkReceiveTimeoutIfNeeded` after one handling of `key`'s actor.
  fn receive_timeout_after(&self, key: ActorKey, influences: bool, before: u32) -> Result<(), String> {
    let (present, changed) = self.inner.with(|s| {
      let changed = s.receive_timeouts.get(&key).map_or(0, |state| state.version()) != before;
      (s.receive_timeouts.contains_key(&key), changed)
    });
    if present || changed {
      self.check_receive_timeout(key, influences || changed)
    } else {
      Ok(())
    }
  }

  /// Runs `checkReceiveTimeout` for `key`'s actor.
  fn check_receive_timeout(&self, key: ActorKey, reschedule: bool) -> Result<(), String> {
    let (zero_timeout, finite) = self.inner.with(|s| {
      let setting = s.receive_timeouts.get(&key).map(|state| state.setting());
      (
        matches!(setting, Some(ReceiveTimeoutSetting::Finite(timeout)) if timeout == Duration::ZERO),
        matches!(setting, Some(ReceiveTimeoutSetting::Finite(_))),
      )
    });
    if zero_timeout {
      let send_target = self.inner.with(|s| {
        let send_now = match s.receive_timeouts.get_mut(&key) {
          | Some(state) => state.check_zero_timeout(reschedule),
          | None => false,
        };
        s.sync_receive_timeout_index(key);
        if send_now {
          s.actors.get(&key).map(|entry| entry.self_ref.clone())
        } else {
          None
        }
      });
      if let Some(target) = send_target {
        let sender = self.dead_letters();
        target.send_message(Message::new(ReceiveTimeout::new(Duration::ZERO)), sender);
      }
      return Ok(());
    }
    let now = if finite {
      match self.now_opt() {
        | Some(now) => now,
        | None => return Ok(()),
      }
    } else {
      Duration::ZERO
    };
    self.inner.with(|s| {
      let mut rejection = None;
      let mut scheduled_timeout = None;
      let tick_duration = s.scheduler_tick_duration;
      if let Some(state) = s.receive_timeouts.get_mut(&key) {
        if state.needs_schedule(reschedule) {
          state.clear_scheduled();
          let timeout = match state.setting() {
            | ReceiveTimeoutSetting::Finite(timeout) => timeout,
            | _ => Duration::ZERO,
          };
          if let Err(message) = check_max_delay(tick_duration, timeout) {
            rejection = Some(message);
          } else {
            scheduled_timeout = Some(timeout);
          }
        }
      }
      if let Some(message) = rejection {
        s.sync_receive_timeout_index(key);
        return Err(message);
      }
      let deadline = scheduled_timeout.and_then(|timeout| {
        let origin = self.scheduler.wheel_origin_nanos(now);
        wheel_deadline_rounded(origin, now, timeout, tick_duration)
      });
      if let Some(state) = s.receive_timeouts.get_mut(&key) {
        state.check(reschedule, deadline);
      }
      s.sync_receive_timeout_index(key);
      Ok(())
    })
  }

  /// Reports a receive timeout the scheduler rejected after `cell` handled
  /// a message.
  fn report_receive_timeout_rejection(&self, cell: &ActorCell, message: String) {
    let has_catcher = self.inner.with(|s| s.catcher.is_some());
    if has_catcher {
      self.publish_child_failure(&cell.self_ref(), ILLEGAL_ARGUMENT_CAUSE, Some(&message), None);
    } else {
      panic!("{message}");
    }
  }

  /// Drops the receive timeout state of `key`'s actor.
  fn clear_receive_timeout(&self, key: ActorKey) {
    self.inner.with(|s| {
      s.receive_timeouts.remove(&key);
      s.sync_receive_timeout_index(key);
    });
  }

  fn insert_fsm_timer(
    &self,
    key: ActorKey,
    slot: FsmTimerSlot,
    request: FsmTimerRequest,
  ) -> Result<(), alloc::string::String> {
    let FsmTimerRequest { mode, message, delay, started_at, instance_id, generation } = request;
    let old = self.inner.with(|s| s.remove_fsm_timer(key, &slot));
    drop(old);
    let Some(now) = self.now_opt() else {
      return Err(alloc::string::String::from(
        "FSM timer: a finite FSM timer needs a monotonic clock, but this system has none",
      ));
    };
    if delay == Duration::ZERO {
      let target = self.inner.with(|s| s.actors.get(&key).map(|entry| entry.self_ref.clone()));
      let Some(target) = target else {
        return Ok(());
      };
      if message.is::<PoisonPill>() || message.is::<Kill>() || message.is::<Identify>() {
        let sender = self.dead_letters();
        target.send_message(message, sender);
        return Ok(());
      }
      let mark = match slot.timer_name() {
        | None => FsmTimerMark::StateTimeout { instance_id, generation },
        | Some(name) => FsmTimerMark::Named { instance_id, name: String::from(name), generation },
      };
      let sender = match slot.timer_name() {
        | None => target.clone(),
        | Some(_) => self.dead_letters(),
      };
      target.send_message(Message::new(mark), sender);
      return Ok(());
    }
    let base_time = started_at.unwrap_or(now);
    let expected_run_nanos = (base_time.as_nanos() as i128).saturating_add(delay.as_nanos() as i128);
    let replaced = self.inner.with(|s| {
      let entry = s.actors.get(&key)?;
      let target = entry.self_ref.clone();
      let origin = self.scheduler.wheel_origin_nanos(base_time);
      let deadline = wheel_deadline_rounded(origin, base_time, delay, s.scheduler_tick_duration)?;
      s.timer_seq += 1;
      let seq = s.timer_seq;
      let prev = s.fsm_timers.insert(
        (key, slot.clone()),
        FsmScheduledTimer { deadline, delay, expected_run_nanos, seq, mode, message, instance_id, generation, target },
      );
      s.fsm_timer_index.insert((deadline, seq), (key, slot.clone()));
      #[cfg(feature = "test-support")]
      if matches!(slot, FsmTimerSlot::StateExtra { .. }) {
        s.track_state_extra(key, &slot);
      }
      prev
    });
    drop(replaced);
    Ok(())
  }

  /// Registers a named FSM timer of `key`'s actor.
  pub(crate) fn schedule_fsm_named_timer(
    &self,
    key: ActorKey,
    name: &str,
    request: FsmTimerRequest,
  ) -> Result<(), alloc::string::String> {
    let slot = FsmTimerSlot::Named { instance_id: request.instance_id, name: name.to_string() };
    self.insert_fsm_timer(key, slot, request)
  }

  /// Registers the state timer of `key`'s actor.
  pub(crate) fn schedule_fsm_state_timer(
    &self,
    key: ActorKey,
    generation: u64,
    delay: Duration,
    instance_id: u64,
  ) -> Result<(), alloc::string::String> {
    let request = FsmTimerRequest {
      mode: FsmTimerMode::Single,
      message: Message::new(crate::kernel::actor::StateTimeout),
      delay,
      started_at: None,
      instance_id,
      generation,
    };
    self.insert_fsm_timer(key, FsmTimerSlot::State, request)
  }

  /// Registers one more state timer of `key`'s actor beside the one
  /// that already stands, for a synchronous `set_state`.
  #[cfg(feature = "test-support")]
  pub(crate) fn schedule_fsm_state_timer_additional(
    &self,
    key: ActorKey,
    generation: u64,
    delay: Duration,
    instance_id: u64,
  ) -> Result<(), alloc::string::String> {
    let request = FsmTimerRequest {
      mode: FsmTimerMode::Single,
      message: Message::new(crate::kernel::actor::StateTimeout),
      delay,
      started_at: None,
      instance_id,
      generation,
    };
    let id = self.inner.with(|s| {
      s.next_fsm_state_extra += 1;
      s.next_fsm_state_extra
    });
    self.insert_fsm_timer(key, FsmTimerSlot::StateExtra { id }, request)
  }

  /// Cancels a named FSM timer of `key`'s actor.
  /// Returns the names of the named FSM timers of `target`'s actor that the
  /// executor holds a deadline for, sorted, whichever instance armed them.
  #[cfg(feature = "test-support")]
  pub(crate) fn scheduled_fsm_timer_names(&self, target: &ActorRef) -> Vec<String> {
    let key = target.key();
    let mut names: Vec<String> = self.inner.with(|s| {
      s.fsm_timers
        .keys()
        .filter(|(owner, _)| *owner == key)
        .filter_map(|(_, slot)| slot.timer_name().map(String::from))
        .collect()
    });
    names.sort();
    names.dedup();
    names
  }

  pub(crate) fn cancel_fsm_named_timer(&self, key: ActorKey, name: &str, instance_id: u64) {
    let removed =
      self.inner.with(|s| s.remove_fsm_timer(key, &FsmTimerSlot::Named { instance_id, name: name.to_string() }));
    drop(removed);
  }

  /// Cancels the state timer of `key`'s actor.
  pub(crate) fn cancel_fsm_state_timer(&self, key: ActorKey) {
    let removed = self.inner.with(|s| {
      #[cfg(feature = "test-support")]
      if let Some(extras) = s.fsm_state_extra_slots.get(&key).cloned() {
        let mut latest: Option<(u64, FsmTimerSlot)> = None;
        for slot in core::iter::once(FsmTimerSlot::State).chain(extras) {
          if let Some(timer) = s.fsm_timers.get(&(key, slot.clone())) {
            if latest.as_ref().is_none_or(|(seq, _)| timer.seq > *seq) {
              latest = Some((timer.seq, slot));
            }
          }
        }
        return latest.and_then(|(_, slot)| s.remove_fsm_timer(key, &slot));
      }
      s.remove_fsm_timer(key, &FsmTimerSlot::State)
    });
    drop(removed);
  }

  /// Arms a one-shot deadline and returns its clock-independent cancellation key.
  pub(crate) fn arm_scatter_gather_timeout(
    &self,
    within: Duration,
    expire: ScatterGatherTimeout,
  ) -> Option<ScatterGatherTimeoutKey> {
    let mut expire = expire;
    while !self.routes_closed.load(Ordering::Acquire) {
      let (clock, generation) = self.inner.with(|state| (state.clock.clone(), state.clock_generation));
      let deadline = self.clock_now(clock.as_deref())?.saturating_add(within);
      let armed = self.inner.with(move |state| {
        if state.clock_generation != generation || self.routes_closed.load(Ordering::Acquire) {
          return Err(expire);
        }
        state.timer_seq += 1;
        let key = ScatterGatherTimeoutKey::new(state.timer_seq);
        state.scatter_gather_timeout_deadlines.insert(key, deadline);
        let dropped = state.scatter_gather_timeouts.insert((deadline, key), expire);
        Ok((key, dropped))
      });
      let (key, dropped) = match armed {
        | Ok(armed) => armed,
        | Err(refused) => {
          expire = refused;
          continue;
        },
      };
      drop(dropped);
      if let Some(arrivals) = &self.arrivals {
        arrivals.notify();
      }
      return Some(key);
    }
    None
  }

  /// Registers `deadline` to end with this system.
  ///
  /// # Errors
  ///
  /// A system that has already terminated keeps nothing and refuses the
  /// deadline with [`ScheduleError::SchedulerShutDown`], as Pekko's
  /// `scheduleOnce` throws on a scheduler that has stopped
  /// (`LightArrayRevolverScheduler.scala` L180-186, L225-238).
  #[cfg(feature = "blocking-api")]
  pub(crate) fn register_system_bound_deadline(
    &self,
    deadline: Box<dyn SystemBoundDeadline>,
  ) -> Result<(), ScheduleError> {
    let registered = self.inner.with(|state| {
      if self.routes_closed.load(Ordering::Acquire) {
        return Err(deadline);
      }
      let mut forgotten = Vec::new();
      if state.system_bound_deadlines.len() >= state.system_bound_prune_at {
        let (gone, kept): (Vec<_>, Vec<_>) =
          core::mem::take(&mut state.system_bound_deadlines).into_iter().partition(|d| d.is_gone());
        state.system_bound_deadlines.extend(kept);
        forgotten = gone;
        state.system_bound_prune_at = (state.system_bound_deadlines.len() * 2).max(SYSTEM_BOUND_PRUNE_MIN);
      }
      state.system_bound_deadlines.push(deadline);
      Ok(forgotten)
    });
    match registered {
      | Ok(forgotten) => {
        drop(forgotten);
        Ok(())
      },
      | Err(refused) => {
        drop(refused);
        Err(ScheduleError::SchedulerShutDown(String::from("cannot enqueue after timer shutdown")))
      },
    }
  }

  /// Ends the deadlines registered to end with this system, outside the
  /// executor's lock and under `catcher`, and adds the expiries of the due
  /// ones to `due` for the caller to run once every deadline is judged.
  #[cfg(feature = "blocking-api")]
  fn judge_system_bound_deadlines(
    &self,
    mut due: Vec<ScatterGatherTimeout>,
    catcher: Option<&Arc<dyn FailureCatcher>>,
  ) -> Vec<ScatterGatherTimeout> {
    let bound = self.inner.with(|state| core::mem::take(&mut state.system_bound_deadlines));
    for deadline in &bound {
      let mut judge = || due.extend(deadline.end_with_system());
      match catcher {
        | Some(catcher) => drop(catcher.run(&mut judge)),
        | None => judge(),
      }
    }
    drop(bound);
    due
  }

  /// Cancels an unexpired deadline. Fires an overdue timeout and returns false.
  /// A deadline the system's termination discarded is cancelled too.
  pub(crate) fn cancel_scatter_gather_timeout(&self, key: ScatterGatherTimeoutKey) -> bool {
    loop {
      let (clock, generation) = self.inner.with(|state| (state.clock.clone(), state.clock_generation));
      let Some(now) = self.clock_now(clock.as_deref()) else {
        // Without a clock no armed deadline can be judged, but a discarded
        // one is cancelled all the same.
        return self.inner.with(|state| state.discarded_scatter_gather_timeouts.remove(&key));
      };
      let removed = self.inner.with(|state| {
        // Checked in the same section as the armed deadlines, so a
        // termination that discards the deadline meanwhile is seen here.
        if state.discarded_scatter_gather_timeouts.remove(&key) {
          return Ok(Some(None));
        }
        if state.clock_generation != generation {
          return Err(());
        }
        let Some(&deadline) = state.scatter_gather_timeout_deadlines.get(&key) else {
          return Ok(None);
        };
        Ok(state.remove_scatter_gather_timeout((deadline, key)).map(|expire| Some((deadline, expire))))
      });
      let Ok(removed) = removed else {
        continue;
      };
      let Some(armed) = removed else {
        return false;
      };
      let Some((deadline, expire)) = armed else {
        return true;
      };
      if deadline <= now {
        expire();
        return false;
      }
      drop(expire);
      return true;
    }
  }

  fn earliest_timer_deadline(&self) -> Option<Duration> {
    self.inner.with(|state| state.next_timer().map(|(deadline, _)| deadline))
  }

  pub(crate) fn time_until_next_timer(&self) -> Option<Duration> {
    let deadline = self.earliest_timer_deadline()?;
    self.now_opt().map(|now| deadline.saturating_sub(now))
  }

  /// Fires the actor and scatter-gather timers that are due.
  fn fire_due_timers(&self) {
    let Some(mut next) = self.inner.with(|state| state.next_timer()) else {
      return;
    };
    let Some(now) = self.now_opt() else {
      return;
    };
    loop {
      let (deadline, kind) = next;
      if deadline > now {
        return;
      }
      match kind {
        | ExecutorTimer::ReceiveTimeout => {
          self.fire_one_receive_timeout(now);
        },
        | ExecutorTimer::Fsm => {
          self.fire_one_fsm_timer(now);
        },
        | ExecutorTimer::ScatterGather(key) => {
          let expire = self.inner.with(|state| state.remove_scatter_gather_timeout((deadline, key)));
          if let Some(expire) = expire {
            expire();
          }
        },
      }
      let Some(timer) = self.inner.with(|state| state.next_timer()) else {
        return;
      };
      next = timer;
    }
  }

  /// Fires the earliest FSM timer when its deadline has come by `now`.
  fn fire_one_fsm_timer(&self, now: Duration) -> bool {
    let outcome = self.inner.with(|s| {
      let (&(deadline, seq), _) = s.fsm_timer_index.iter().next()?;
      if deadline > now {
        return None;
      }
      let (key, slot) = s.fsm_timer_index.remove(&(deadline, seq))?;
      #[cfg(feature = "test-support")]
      if matches!(slot, FsmTimerSlot::StateExtra { .. }) {
        s.untrack_state_extra(key, &slot);
      }
      let Some(timer) = s.fsm_timers.remove(&(key, slot.clone())) else {
        return Some(None);
      };
      let alive = s.actors.contains_key(&key);
      if alive {
        let origin = self.scheduler.wheel_origin_nanos(now);
        let tick_duration = s.scheduler_tick_duration;
        let next_schedule = match timer.mode {
          | FsmTimerMode::Single => None,
          | FsmTimerMode::FixedDelay => {
            wheel_deadline_rounded(origin, now, timer.delay, tick_duration).map(|d| (d, timer.expected_run_nanos))
          },
          | FsmTimerMode::FixedRate => {
            fixed_rate_next_deadline(origin, now, timer.delay, timer.expected_run_nanos, tick_duration)
          },
        };
        if let Some((next, next_expected_run_nanos)) = next_schedule {
          s.timer_seq += 1;
          let new_seq = s.timer_seq;
          s.fsm_timer_index.insert((next, new_seq), (key, slot.clone()));
          s.fsm_timers.insert(
            (key, slot.clone()),
            FsmScheduledTimer {
              deadline: next,
              delay: timer.delay,
              expected_run_nanos: next_expected_run_nanos,
              seq: new_seq,
              mode: timer.mode,
              message: timer.message.clone(),
              instance_id: timer.instance_id,
              generation: timer.generation,
              target: timer.target.clone(),
            },
          );
          #[cfg(feature = "test-support")]
          if matches!(slot, FsmTimerSlot::StateExtra { .. }) {
            s.track_state_extra(key, &slot);
          }
        }
      }
      Some(Some((slot, timer)))
    });
    let Some(entry) = outcome else {
      return false;
    };
    let Some((slot, timer)) = entry else {
      return true;
    };
    let mark = match slot.timer_name() {
      | None => FsmTimerMark::StateTimeout { instance_id: timer.instance_id, generation: timer.generation },
      | Some(name) => {
        FsmTimerMark::Named { instance_id: timer.instance_id, name: String::from(name), generation: timer.generation }
      },
    };
    if timer.message.is::<PoisonPill>() || timer.message.is::<Kill>() || timer.message.is::<Identify>() {
      let sender = self.dead_letters();
      timer.target.send_message(timer.message, sender);
      return true;
    }
    let sender = match slot.timer_name() {
      | None => timer.target.clone(),
      | Some(_) => self.dead_letters(),
    };
    timer.target.send_message(Message::new(mark), sender);
    true
  }

  /// Returns the text a log event carries for a failure's `message`.
  ///
  /// Pekko's event carries `getMessage` as it is, `null` included; a log
  /// event's message here is text, so a failure without one is logged with
  /// empty text.
  fn log_text(message: Option<&str>) -> &str {
    message.unwrap_or_default()
  }

  /// Publishes a warning that names `source` as its source.
  pub(crate) fn publish_warning(&self, source: &ActorRef, message: &str) {
    let warning = Warning::new(source.path().to_string(), ACTOR_LOG_CLASS, message);
    let stream = self.inner.with(|s| s.event_stream.clone());
    if let Some(stream) = stream {
      stream.publish(warning.clone());
    }
    let sink = self.event_sink.with(|sink| sink.clone());
    if let Some(sink) = sink {
      sink.publish(&warning);
    }
  }

  /// Publishes an error without a cause that names `source` as its source.
  pub(crate) fn publish_error(&self, source: &ActorRef, message: &str) {
    let error = Error::new(source.path().to_string(), ACTOR_LOG_CLASS, message);
    let stream = self.inner.with(|s| s.event_stream.clone());
    if let Some(stream) = stream {
      stream.publish(error.clone());
    }
    let sink = self.event_sink.with(|sink| sink.clone());
    if let Some(sink) = sink {
      sink.publish(&error);
    }
  }

  /// Publishes the failure of a task the scheduler ran while it closed to
  /// the system's log, with the panic as its cause, as Pekko's
  /// `LightArrayRevolverScheduler.close` logs
  /// `log.error(e, "exception while executing timer task")`
  /// (`LightArrayRevolverScheduler.scala:190-197`).
  fn publish_timer_task_failure(&self, message: Option<String>, cause_type: &'static str, payload: FailurePayload) {
    let source = self.root_guardian.path().to_string();
    let text = "exception while executing timer task";
    let mut error = match message {
      | Some(message) => Error::with_cause_and_message(cause_type.to_string(), message, source, ACTOR_LOG_CLASS, text),
      | None => Error::with_cause_name(cause_type, source, ACTOR_LOG_CLASS, text),
    };
    if let Some(payload) = payload {
      error = error.with_captured_cause(ErrorCause::from_payload(payload));
    }
    let stream = self.inner.with(|s| s.event_stream.clone());
    if let Some(stream) = stream {
      stream.publish(error.clone());
    }
    let sink = self.event_sink.with(|sink| sink.clone());
    if let Some(sink) = sink {
      sink.publish(&error);
    }
  }

  /// Publishes a debug event that names `source` as its source, as an actor
  /// cell does.
  pub(crate) fn publish_debug(&self, source: &ActorRef, message: &str) {
    let debug = Debug::new(source.path().to_string(), ACTOR_LOG_CLASS, message)
      .with_diagnostics(empty_mdc(), self.actor_log_class(source));
    self.publish_as_cell(debug);
  }

  /// Publishes a log `event` of an actor cell or of a supervisor strategy to
  /// the system's event stream and to an installed sink.
  ///
  /// Mirrors `ActorCell.publish` (ActorCell.scala:747-750) and
  /// `SupervisorStrategy.publish` (FaultHandling.scala:424-427), which drop
  /// what the event stream throws: a subscriber called on the spot that
  /// fails fails neither the actor that logs nor the system, and the
  /// subscribers after it miss the event, as `EventBus.publish` stops at the
  /// one that threw. Without a failure catcher the kernel cannot catch, and
  /// the failure unwinds as any actor's does. A log event Pekko publishes
  /// straight to `system.eventStream` goes through
  /// [`Self::publish_failure_event`] instead, which drops nothing.
  fn publish_as_cell<E: LogEvent + Clone + Send + Sync + 'static>(&self, event: E) {
    let (stream, catcher) = self.inner.with(|s| (s.event_stream.clone(), s.catcher.clone()));
    if let Some(stream) = stream {
      match catcher {
        | Some(catcher) => {
          let mut pending = Some(event.clone());
          let outcome = catcher.run(&mut || {
            if let Some(pending) = pending.take() {
              stream.publish(pending);
            }
          });
          // The failure is dropped outside every lock, its payload under the
          // catcher, so a value whose `Drop` panics does not unwind either.
          if let RunOutcome::Failed { payload: Some(payload), .. } = outcome {
            Self::drop_caught(payload, catcher.as_ref());
          }
        },
        | None => stream.publish(event.clone()),
      }
    }
    let sink = self.event_sink.with(|sink| sink.clone());
    if let Some(sink) = sink {
      sink.publish(&event);
    }
  }

  /// Returns the class of the actor `source` names, while it has an entry.
  pub(crate) fn actor_log_class(&self, source: &ActorRef) -> Option<ActorLogClass> {
    self.inner.with(|s| s.actors.get(&source.key()).map(|entry| entry.log_class))
  }

  /// Returns the live child of `parent` named `name`, if any.
  pub(crate) fn child_of(&self, parent: &ActorRef, name: &str) -> Option<ActorRef> {
    self.tree.child_of(&parent.path(), name)
  }

  /// Fires the earliest receive timeout when its deadline has come by `now`.
  fn fire_one_receive_timeout(&self, now: Duration) -> bool {
    let outcome = self.inner.with(|s| {
      let (&(deadline, seq), &(key, version)) = s.receive_timeout_index.iter().next()?;
      if deadline > now {
        return None;
      }
      s.receive_timeout_index.remove(&(deadline, seq));
      s.receive_timeout_indexed.remove(&key);
      let fired = match s.receive_timeouts.get_mut(&key) {
        | Some(state) => match state.scheduled() {
          | Some((scheduled_deadline, timeout)) if scheduled_deadline == deadline && state.version() == version => {
            state.mark_fired();
            Some(timeout)
          },
          | _ => None,
        },
        | None => None,
      };
      let send = fired.and_then(|timeout| s.actors.get(&key).map(|entry| (entry.self_ref.clone(), timeout)));
      Some(send)
    });
    let Some(send) = outcome else {
      return false;
    };
    if let Some((target, timeout)) = send {
      let sender = self.dead_letters();
      target.send_message(Message::new(ReceiveTimeout::new(timeout)), sender);
    }
    true
  }

  /// Installs the event stream the system publishes its own events to.
  pub(crate) fn set_event_stream(&self, stream: EventStream) {
    self.dispatcher_task_executor.set_event_stream(stream.clone());
    let (previous, tick_duration_warning) =
      self.inner.with(|s| (s.event_stream.replace(stream), s.tick_duration_warning.take()));
    drop(previous);
    if let Some(warning) = tick_duration_warning {
      self.publish_warning(&self.root_guardian, &warning);
    }
  }

  pub(crate) fn event_sink(&self) -> Option<Arc<dyn EventSink>> {
    self.event_sink.with(|sink| sink.clone())
  }

  /// Takes the dispatchers of `setup`, with the default dispatcher run on
  /// the execution context its `BootstrapSetup` gives, if any (#256).
  ///
  /// The default dispatcher is the one an actor that names none runs on: the
  /// default id, or what an alias of it in the system's `DispatchSettings`
  /// leads to. The context is registered for that dispatcher (#1630), unless
  /// it is an alias's target with an executor of its own.
  ///
  /// # Panics
  ///
  /// Panics when the default dispatcher is a pinned one: the system's own
  /// actors run on it and do not run pinned yet (#1566), as
  /// [`Dispatchers::with_pinned`] refuses the default id itself. Panics when
  /// an alias of the default dispatcher leads to the empty name, which names
  /// no dispatcher: Pekko's `defaultGlobalDispatcher` throws
  /// `ConfigurationException` when the system starts.
  pub(crate) fn apply_dispatch_setup(&self, setup: &crate::kernel::actor::setup::ActorSystemSetup) {
    let mut dispatchers = setup.get::<Dispatchers>().cloned().unwrap_or_default();
    let default = self.default_dispatcher_under(&dispatchers);
    assert!(!default.is_empty(), "the default dispatcher [{DEFAULT_DISPATCHER_ID}] leads to the empty dispatcher name");
    let pinned =
      dispatchers.executor_registrations().iter().any(|registration| registration.pinned && registration.id == default);
    assert!(!pinned, "the default dispatcher [{DEFAULT_DISPATCHER_ID}] leads to the pinned dispatcher [{default}]");
    // The dispatcher an alias of the default one leads to keeps an executor
    // of its own, as Pekko gives the default execution context only to a
    // dispatcher whose executor is the `default-executor`
    // (`DefaultExecutorServiceConfigurator`). The default id itself takes the
    // context over what `Dispatchers` registers for it, as before.
    let has_executor = default != DEFAULT_DISPATCHER_ID
      && dispatchers.executor_registrations().iter().any(|registration| registration.id == default);
    let context = setup
      .get::<crate::kernel::actor::setup::BootstrapSetup>()
      .and_then(|bootstrap| bootstrap.default_execution_context())
      .filter(|_| !has_executor);
    let prior_default_factory = dispatchers
      .executor_registrations()
      .iter()
      .find(|registration| !registration.pinned && registration.id == default)
      .map(|registration| Arc::clone(&registration.factory));
    let mut bootstrap_executor = None;
    if let Some(context) = context {
      let executor = Arc::new(ExecutionContextExecutor::new(Arc::clone(context)));
      bootstrap_executor = Some(Arc::clone(&executor));
      dispatchers = dispatchers.with_executor(&default, executor, Throughput::new(DEFAULT_THROUGHPUT));
    }
    self.install_dispatchers(dispatchers, bootstrap_executor.is_some(), prior_default_factory);
    if let Some(executor) = bootstrap_executor {
      if let Some(pool) = self.manual.pool() {
        pool.set_default_execution_context(executor);
      }
    }
  }

  /// Returns the dispatcher an actor that names none runs on when the system
  /// has `dispatchers`: the default id, or the dispatcher an alias of it in
  /// the system's `DispatchSettings` leads to, as
  /// [`resolve_dispatcher_id_in`](Self::resolve_dispatcher_id_in) resolves
  /// it once `dispatchers` is installed. An alias that leads nowhere leaves
  /// the default id, which creation then refuses.
  fn default_dispatcher_under(&self, dispatchers: &Dispatchers) -> String {
    self.inner.with(|s| {
      match s
        .dispatch_settings
        .resolve_dispatcher_with_fallback(DEFAULT_DISPATCHER_ID, |target| dispatchers.has_dispatcher(target))
      {
        | Ok(Some((resolved, _))) => resolved.to_string(),
        | Ok(None) | Err(_) => DEFAULT_DISPATCHER_ID.to_string(),
      }
    })
  }

  /// Returns the dispatcher `id` names, following aliases, with the
  /// throughput of its mailboxes (`Dispatchers.lookup`).
  pub(crate) fn lookup_dispatcher(&self, id: &str) -> Result<MessageDispatcher, String> {
    self.inner.with(|s| match Self::resolve_dispatcher_id_in(s, id) {
      | DispatcherLookup::Configured(terminal) => {
        let kind = s.dispatchers.kind_of(terminal);
        let own_settings = Self::configured_executor_settings_in(s, terminal);
        let throughput = Self::resolve_throughput_in(s, terminal, kind, own_settings);
        Ok(MessageDispatcher::new(terminal.to_string(), throughput))
      },
      | DispatcherLookup::Undefined => Err(alloc::format!("Dispatcher [{id}] not configured")),
      | DispatcherLookup::Broken(error) => Err(error.to_string()),
    })
  }

  /// Installs the dispatcher registry that creation verifies against.
  fn install_dispatchers(
    &self,
    dispatchers: Dispatchers,
    bootstrap_context: bool,
    prior_default_factory: Option<Arc<dyn DispatcherExecutorFactory>>,
  ) {
    let pool = self.make_pool(&dispatchers, bootstrap_context, prior_default_factory);
    let previous = self.inner.with(|s| core::mem::replace(&mut s.dispatchers, dispatchers));
    drop(previous);
    if let Some((pool, slots, pinned, default_fallback)) = pool {
      let previous = self.inner.with(|s| {
        (
          core::mem::replace(&mut s.pool_slots, slots),
          core::mem::replace(&mut s.pinned_factories, pinned),
          core::mem::replace(&mut s.default_executor_factory, default_fallback),
        )
      });
      drop(previous);
      self.manual.install_pool(pool);
    }
  }

  /// Makes the executor of each dispatcher of `dispatchers` that registers
  /// one, its threads named `<system name>-<dispatcher id>` as Pekko's
  /// `MonitorableThreadFactory` names them, and the pool that hands them
  /// the system's tasks (#256).
  ///
  /// # Panics
  ///
  /// Panics when the system's setup does not hold `DispatcherPrerequisites`:
  /// a pool thread that runs a mailbox must be able to wait for the permit.
  fn make_pool(
    &self,
    dispatchers: &Dispatchers,
    bootstrap_context: bool,
    prior_default_factory: Option<Arc<dyn DispatcherExecutorFactory>>,
  ) -> Option<MadePool> {
    let registrations = dispatchers.executor_registrations();
    if registrations.is_empty() {
      return None;
    }
    let gate = self.inner.with(|s| s.self_handle.clone()).expect("the actor system handed its handle to its executor");
    assert!(
      gate.upgrade().is_some_and(|gate| gate.waits()),
      "a system whose dispatchers have executors needs DispatcherPrerequisites in its setup"
    );
    let system = self.root.root().address().system().to_string();
    let mut executors: Vec<Arc<dyn DispatcherExecutor>> = Vec::new();
    let mut slots = BTreeMap::new();
    let pinned = registrations
      .iter()
      .filter(|registration| registration.pinned)
      .map(|registration| (registration.id.clone(), Arc::clone(&registration.factory)))
      .collect();
    for registration in registrations.iter().filter(|registration| !registration.pinned) {
      slots.insert(registration.id.clone(), (executors.len(), registration.throughput));
      executors.push(Arc::from(registration.factory.create(&alloc::format!("{system}-{}", registration.id))));
    }
    // The work of no mailbox, such as the user guardian's turns, runs where
    // an actor that names no dispatcher runs (#1630).
    let default_id = self.default_dispatcher_under(dispatchers);
    let default_slot = slots.get(default_id.as_str()).map(|(slot, _)| *slot);
    let default_fallback = registrations
      .iter()
      .find(|registration| !registration.pinned && registration.id == default_id)
      .map(|registration| {
        let pinned_factory =
          if bootstrap_context { prior_default_factory.clone() } else { Some(Arc::clone(&registration.factory)) };
        (Arc::clone(&registration.factory), registration.throughput, pinned_factory)
      });
    let ticket_gate = gate.clone();
    let ticket = Box::new(move |slot: usize| -> Ticket {
      let gate = ticket_gate.clone();
      Box::new(move || {
        if let Some(gate) = gate.upgrade() {
          Executor::run_pooled_ticket(&gate, slot);
        }
      })
    });
    let rejected = Box::new(move || {
      if let Some(gate) = gate.upgrade() {
        Executor::lend(&gate, |executor| {
          if let Some(pool) = executor.manual.pool() {
            pool.publish_once(|| executor.publish_rejected_registration());
          }
        });
      }
    });
    Some((DispatcherPool::new(executors, default_slot, ticket, rejected), slots, pinned, default_fallback))
  }

  /// Runs the first runnable task of the executor `slot` of the pools, on a
  /// thread of that executor (#256).
  fn run_ticket(&self, slot: usize) {
    self.fire_due_timers();
    match self.manual.pop_for(slot) {
      | Some(task) => {
        self.run_task(task, None);
      },
      | None => self.manual.park_ticket(slot),
    }
  }

  /// Publishes that an executor refused a mailbox twice, as Pekko's
  /// `Dispatcher.registerForExecution` publishes
  /// `Error(e, getClass.getName, getClass, "registerForExecution was rejected twice!")`.
  fn publish_rejected_registration(&self) {
    let error = Error::new(
      String::from("org.apache.pekko.dispatch.Dispatcher"),
      ACTOR_LOG_CLASS,
      "registerForExecution was rejected twice!",
    );
    let stream = self.inner.with(|s| s.event_stream.clone());
    if let Some(stream) = stream {
      stream.publish(error.clone());
    }
    let sink = self.event_sink.with(|sink| sink.clone());
    if let Some(sink) = sink {
      sink.publish(&error);
    }
  }

  /// Returns whether a dispatcher of `kind` inherits the system's shared
  /// default executor fallback. `Manual`, `CallingThread`, and `Pinned`
  /// dispatchers never fall back to a shared pool.
  fn inherits_default_executor(kind: Option<DispatcherKind>) -> bool {
    !matches!(kind, Some(DispatcherKind::Manual | DispatcherKind::CallingThread | DispatcherKind::Pinned))
  }

  /// Layers the executor parameters and throughput configured for `terminal`
  /// across `Dispatchers`, `DispatchSettings`, and deployment `pool-dispatcher`
  /// sections (`Dispatchers.config`: `appConfig.withFallback(defaultDispatcherConfig)`, #2025).
  fn configured_executor_settings_in(state: &ExecutorState, terminal: &str) -> DispatcherExecutorSettings {
    let from_dispatchers = state.dispatchers.executor_settings_of(terminal).unwrap_or_default();
    let from_settings = state.dispatch_settings.dispatcher_executor_settings(terminal).unwrap_or_default();
    let from_pool_dispatcher = state.deployer.pool_dispatcher_settings(terminal).unwrap_or_default();
    from_dispatchers.with_fallback(from_settings).with_fallback(from_pool_dispatcher)
  }

  /// Resolves the effective throughput of a configured dispatcher `terminal`
  /// using [`FallbackThroughputChoice`] so `lookup_dispatcher` and
  /// `build_placed_mailbox` always agree (#2025).
  fn resolve_throughput_in(
    state: &ExecutorState,
    terminal: &str,
    kind: Option<DispatcherKind>,
    own_settings: DispatcherExecutorSettings,
  ) -> Throughput {
    let has_existing_pool = state.pool_slots.contains_key(terminal);
    let has_pinned = state.pinned_factories.contains_key(terminal)
      || (state.default_executor_factory.as_ref().is_some_and(|(_, _, pinned)| pinned.is_some())
        && kind == Some(DispatcherKind::Pinned));
    let choice = FallbackThroughputChoice::decide(
      has_existing_pool,
      has_pinned,
      Self::inherits_default_executor(kind),
      state.default_executor_factory.is_some(),
      own_settings.throughput.is_some(),
    );
    match choice {
      | FallbackThroughputChoice::ExistingPool => {
        state.pool_slots.get(terminal).map_or(Throughput::new(MANUAL_THROUGHPUT), |(_, throughput)| *throughput)
      },
      | FallbackThroughputChoice::PinnedMax => Throughput::new(u32::MAX),
      | FallbackThroughputChoice::OwnThroughput => {
        own_settings.throughput.unwrap_or(Throughput::new(MANUAL_THROUGHPUT))
      },
      | FallbackThroughputChoice::DefaultThroughput => state
        .default_executor_factory
        .as_ref()
        .map_or(Throughput::new(MANUAL_THROUGHPUT), |(_, throughput, _)| *throughput),
      | FallbackThroughputChoice::ManualDefault => Throughput::new(MANUAL_THROUGHPUT),
    }
  }

  /// Returns whether `id` is configured either in `Dispatchers` or as a
  /// deployment `pool-dispatcher` section in `Deployer` (#1754).
  fn has_configured_dispatcher_in(state: &ExecutorState, id: &str) -> bool {
    state.dispatchers.has_dispatcher(id) || state.deployer.has_pool_dispatcher(id)
  }

  /// Resolves `id` against `DispatchSettings` (allowing alias chains to
  /// terminate at a dispatcher registered in `Dispatchers` or a deployment
  /// `pool-dispatcher`) and then against `Dispatchers` / `Deployer` directly.
  fn resolve_dispatcher_id_in<'a>(state: &'a ExecutorState, id: &'a str) -> DispatcherLookup<'a> {
    match state
      .dispatch_settings
      .resolve_dispatcher_with_fallback(id, |target| Self::has_configured_dispatcher_in(state, target))
    {
      | Ok(Some((resolved, _))) => return DispatcherLookup::Configured(resolved),
      | Ok(None) => {},
      | Err(error) => return DispatcherLookup::Broken(error),
    }
    if Self::has_configured_dispatcher_in(state, id) {
      DispatcherLookup::Configured(id)
    } else {
      DispatcherLookup::Undefined
    }
  }

  fn has_mailbox_in(state: &ExecutorState, id: Option<&str>) -> bool {
    let Some(id) = id.filter(|id| !id.is_empty()) else {
      return true;
    };
    id == DEFAULT_MAILBOX_ID || state.dispatch_settings.resolve_mailbox(id).is_ok_and(|definition| definition.is_some())
  }

  /// Resolves the dispatcher a recipe names for verification.
  ///
  /// An explicit empty name first resolves the raw empty key of the
  /// system's `DispatchSettings`, so a definition or alias registered
  /// under the empty key takes precedence even when the default id is
  /// broken. Only when the empty key is undefined does the name fall
  /// back to the default id, which is the port's treatment of "no
  /// dispatcher". An omitted name uses the default id directly. The
  /// capacity resolution still receives the raw name, so this check
  /// never changes which capacities a valid recipe selects.
  fn lookup_dispatcher_in<'a>(state: &'a ExecutorState, id: Option<&'a str>) -> DispatcherLookup<'a> {
    match id {
      | None => Self::resolve_dispatcher_id_in(state, DEFAULT_DISPATCHER_ID),
      | Some(id) if id.is_empty() => {
        match state
          .dispatch_settings
          .resolve_dispatcher_with_fallback(id, |target| Self::has_configured_dispatcher_in(state, target))
        {
          | Ok(Some((resolved, _))) => DispatcherLookup::Configured(resolved),
          | Err(error) => DispatcherLookup::Broken(error),
          | Ok(None) => Self::resolve_dispatcher_id_in(state, DEFAULT_DISPATCHER_ID),
        }
      },
      | Some(id) => Self::resolve_dispatcher_id_in(state, id),
    }
  }

  /// Returns the kind of the dispatcher `id` names. An alias that leads to
  /// the calling-thread dispatcher is followed to it (#259); any other name
  /// keeps the kind of the name itself, as before, so that an alias to a
  /// dispatcher the settings define reads as the default one.
  #[cfg(feature = "test-support")]
  fn dispatcher_kind_in(state: &ExecutorState, id: Option<&str>) -> Option<DispatcherKind> {
    let resolved = match Self::lookup_dispatcher_in(state, id) {
      | DispatcherLookup::Configured(terminal) => state.dispatchers.kind_of(terminal),
      | _ => None,
    };
    match resolved {
      | Some(DispatcherKind::CallingThread) => resolved,
      | _ => state.dispatchers.kind_of(Self::effective_dispatcher(id)),
    }
  }

  /// Returns the dispatcher id a name selects, treating the empty
  /// string as the default id Pekko uses for an unspecified name.
  fn effective_dispatcher(id: Option<&str>) -> &str {
    match id {
      | Some(id) if !id.is_empty() => id,
      | _ => DEFAULT_DISPATCHER_ID,
    }
  }

  /// Returns the mailbox id a name selects, treating the empty string
  /// as the default id Pekko uses for an unspecified name.
  fn effective_mailbox(id: Option<&str>) -> &str {
    match id {
      | Some(id) if !id.is_empty() => id,
      | _ => DEFAULT_MAILBOX_ID,
    }
  }

  /// Builds the outer `ConfigurationException` matching
  /// `ActorRefProvider.scala:723-725` with `inner` attached as its source.
  fn configuration_problem(path: &ActorPath, dispatcher: &str, mailbox: &str, inner: String) -> ConfigurationException {
    ConfigurationException::with_source(
      alloc::format!(
        "configuration problem while creating [{path}] with dispatcher [{dispatcher}] and mailbox [{mailbox}]"
      ),
      ConfigurationException::new(inner),
    )
  }

  /// Builds the message of `ActorRefProvider.scala:723-725` for a queue
  /// factory that threw while creating the actor at `path`.
  fn queue_problem(path: &ActorPath, props: &Props) -> String {
    let dispatcher = Self::effective_dispatcher(props.dispatcher());
    let mailbox = Self::effective_mailbox(props.mailbox());
    alloc::format!(
      "configuration problem while creating [{path}] with dispatcher [{dispatcher}] and mailbox [{mailbox}]"
    )
  }

  /// Builds the message of the router branch of
  /// `ActorRefProvider.scala:754-761` for a creation at `path`.
  fn router_problem(path: &ActorPath, head: Option<&str>, routee: Option<&str>, mailbox: &str) -> String {
    let head = Self::effective_dispatcher(head);
    let routee = Self::effective_dispatcher(routee);
    alloc::format!(
      "configuration problem while creating [{path}] with router dispatcher [{head}] and mailbox [{mailbox}] and routee dispatcher [{routee}] and mailbox [{mailbox}]"
    )
  }

  /// Builds the message of `ActorRefProvider.scala:759-761` for a queue
  /// factory that threw while creating the router at `path` from `props`.
  fn router_queue_problem(path: &ActorPath, props: &Props) -> String {
    let head = props
      .router()
      .map(|router| router.router_dispatcher.as_deref())
      .or_else(|| props.group_router().map(|group| group.router_dispatcher.as_deref()))
      .flatten();
    Self::router_problem(path, head, props.dispatcher(), Self::effective_mailbox(props.mailbox()))
  }

  /// Answers a queue factory that threw while creating an actor: the
  /// creation is refused with a `ConfigurationException` that keeps the
  /// thrown value as its cause (`ActorRefProvider.scala:720-725`).
  fn refuse_queue(problem: String, payload: PanicPayload) -> ConfigurationException {
    ConfigurationException::with_thrown(problem, ErrorCause::from_payload(payload))
  }

  /// Builds the refusal of a router taken from a deployment that names
  /// none: `FromConfig.verifyConfig`'s exception, wrapped as the router
  /// branch of `ActorRefProvider.scala:754-759` wraps it.
  fn missing_router_configuration(
    path: &ActorPath,
    head: Option<&str>,
    routee: Option<&str>,
    mailbox: &str,
  ) -> ConfigurationException {
    ConfigurationException::with_source(
      Self::router_problem(path, head, routee, mailbox),
      ConfigurationException::new(alloc::format!(
        "Configuration missing for router [{path}] in 'pekko.actor.deployment' section."
      )),
    )
  }

  /// Verifies the configuration of a creation at `path`, in Pekko's
  /// order: the dispatcher, then the mailbox, then a router left to be
  /// taken from a deployment that names none.
  fn verify_configuration(&self, props: &Props, path: &ActorPath) -> Result<(), ConfigurationException> {
    self.inner.with(|s| {
      let routee = props.dispatcher();
      let routee_name = routee.unwrap_or(DEFAULT_DISPATCHER_ID);
      let mailbox = props.mailbox();
      let mailbox_name = Self::effective_mailbox(mailbox);
      let head = props
        .router()
        .map(|router| router.router_dispatcher.as_deref())
        .or_else(|| props.group_router().map(|group| group.router_dispatcher.as_deref()))
        .or_else(|| props.router_from_config().map(|from_config| from_config.router_dispatcher.as_deref()))
        .or_else(|| props.custom_router().map(|_| None));
      if props.group_router().is_none() {
        match Self::lookup_dispatcher_in(s, routee) {
          | DispatcherLookup::Configured(_) => {},
          | DispatcherLookup::Undefined => {
            let target = if head.is_some() { "routees of" } else { "path" };
            return Err(ConfigurationException::new(alloc::format!(
              "Dispatcher [{routee_name}] not configured for {target} {path}"
            )));
          },
          | DispatcherLookup::Broken(error) => {
            return Err(Self::configuration_problem(path, routee_name, mailbox_name, error.to_string()));
          },
        }
      }
      if let Some(head) = head {
        Self::verify_router_dispatcher(s, head, routee, mailbox_name, path)?;
      }
      if !Self::has_mailbox_in(s, mailbox) {
        let mailbox = mailbox.unwrap_or_default();
        return Err(Self::configuration_problem(
          path,
          Self::effective_dispatcher(routee),
          mailbox,
          alloc::format!("Mailbox Type [{mailbox}] not configured"),
        ));
      }
      if let Some(head) = head {
        let head = Some(head.unwrap_or(DEFAULT_DISPATCHER_ID));
        Self::verify_mailbox_configuration(s, head, mailbox, None, path)?;
      }
      if props.group_router().is_none() {
        Self::verify_mailbox_configuration(s, routee, mailbox, props.mailbox_requirement(), path)?;
      }
      if props.router_from_config().is_some() {
        return Err(Self::missing_router_configuration(path, head.flatten(), routee, mailbox_name));
      }
      Ok(())
    })
  }

  fn verify_router_dispatcher(
    state: &ExecutorState,
    head: Option<&str>,
    routee: Option<&str>,
    mailbox: &str,
    path: &ActorPath,
  ) -> Result<(), ConfigurationException> {
    let resolved = match Self::lookup_dispatcher_in(state, head) {
      | DispatcherLookup::Configured(resolved) => resolved,
      | DispatcherLookup::Undefined => {
        let routee_dispatcher = Self::effective_dispatcher(routee);
        return Err(ConfigurationException::new(alloc::format!(
          "Dispatcher [{routee_dispatcher}] not configured for router of {path}"
        )));
      },
      | DispatcherLookup::Broken(error) => {
        let head = head.unwrap_or(DEFAULT_DISPATCHER_ID);
        return Err(Self::configuration_problem(path, head, mailbox, error.to_string()));
      },
    };
    if state.dispatchers.kind_of(resolved) == Some(DispatcherKind::Balancing) {
      return Err(ConfigurationException::new(alloc::format!(
        "Configuration for {path} is invalid - you can not use a 'BalancingDispatcher' as a Router's dispatcher, you can however use it for the routees."
      )));
    }
    Ok(())
  }

  fn verify_mailbox_configuration(
    state: &ExecutorState,
    dispatcher: Option<&str>,
    mailbox: Option<&str>,
    requirement: Option<&MailboxRequirement>,
    path: &ActorPath,
  ) -> Result<(), ConfigurationException> {
    Self::select_actor_mailbox(state, dispatcher, mailbox, requirement).map(|_| ()).map_err(|error| {
      Self::configuration_problem(path, Self::effective_dispatcher(dispatcher), Self::effective_mailbox(mailbox), error)
    })
  }

  /// Resolves `path` to a handle, as `ActorRefProvider.resolveActorRef` does.
  pub(crate) fn resolve_actor_ref(&self, path: &ActorPath) -> ActorRef {
    if path.root() != self.root.root() {
      return self.dead_letters.as_ref().clone();
    }
    if let Some(guardian) = self.guardian_for_path(path) {
      return guardian;
    }
    let listener = self.inner.with(|s| s.dead_letter_listener.clone());
    if let Some(listener) = listener.filter(|listener| listener.has_path(path) && self.is_live(listener)) {
      return listener;
    }
    if let Some(reference) = self.live_actor_at(path) {
      return reference;
    }
    if let Some(reference) = self.inner.with(|s| s.function_refs.iter().find(|r| r.has_path(path)).cloned()) {
      return reference;
    }
    next_actor_ref(path.clone(), self.boundary.clone())
      .with_boundary_gate(self.boundary_gate())
      .with_kind(ActorRefKind::Empty)
  }

  /// Returns the guardian handle for a guardian `path`, when it is one.
  fn guardian_for_path(&self, path: &ActorPath) -> Option<ActorRef> {
    if *path == self.root {
      Some(self.root_guardian.clone())
    } else if *path == self.root.with_child("user") {
      Some(self.user_guardian().clone())
    } else if *path == self.root.with_child("system") {
      Some(self.system_guardian.clone())
    } else {
      None
    }
  }

  /// Installs the deployments that override the dispatcher and mailbox
  /// of a creation, from the system's [`Deployer`] setup.
  pub(crate) fn set_deployer(&self, deployer: Deployer) {
    let previous = self.inner.with(|s| core::mem::replace(&mut s.deployer, deployer));
    drop(previous);
  }

  /// Returns `props` as the deployment for `path` overrides them.
  ///
  /// The deployment is applied after the executor's lock is released, since
  /// a consistent-hashing section over another router panics as Pekko's
  /// `withFallback` throws.
  fn deployed_props(&self, props: Props, path: &ActorPath) -> Props {
    match self.inner.with(|s| s.deployer.deployment_for(path)) {
      | Some(deploy) => deploy.applied_props(props),
      | None => props,
    }
  }

  /// Installs the dispatcher and mailbox definitions that spawn-time
  /// resolution reads, from the system's [`DispatchSettings`] setup.
  pub(crate) fn set_dispatch_settings(&self, settings: DispatchSettings) {
    let previous = self.inner.with(|s| core::mem::replace(&mut s.dispatch_settings, settings));
    drop(previous);
  }

  /// Returns the scheduler tick duration the timers are measured against.
  pub(crate) fn scheduler_tick_duration(&self) -> Duration {
    self.inner.with(|s| s.scheduler_tick_duration)
  }

  /// Returns the system's scheduler trait object.
  pub(crate) fn scheduler(&self) -> Arc<dyn Scheduler> {
    Arc::clone(&self.scheduler) as Arc<dyn Scheduler>
  }

  /// Returns the system's concrete revolving-wheel scheduler.
  pub(crate) fn revolver_scheduler(&self) -> Arc<LightArrayRevolverScheduler> {
    Arc::clone(&self.scheduler)
  }

  /// Returns a weak handle to the system's scheduler.
  pub(crate) fn scheduler_weak(&self) -> Weak<LightArrayRevolverScheduler> {
    Arc::downgrade(&self.scheduler)
  }

  /// Returns the system's default task executor for scheduled tasks.
  pub(crate) fn default_task_executor(&self) -> Arc<dyn TaskExecutor> {
    Arc::clone(&self.default_task_executor)
  }

  /// Returns a weak handle to the system's default task executor.
  pub(crate) fn default_task_executor_weak(&self) -> Weak<dyn TaskExecutor> {
    Arc::downgrade(&self.default_task_executor)
  }

  /// Returns the system's internal task executor for non-reentrant
  /// continuations such as `CoordinatedShutdown`.
  pub(crate) fn internal_task_executor(&self) -> Arc<dyn TaskExecutor> {
    Arc::clone(&self.internal_task_executor) as Arc<dyn TaskExecutor>
  }

  /// Drains queued internal tasks outside the system's permit.
  pub(crate) fn drain_internal_tasks(&self) {
    self.internal_task_executor.drain();
  }

  /// Drops queued internal tasks that have not started yet, without waiting
  /// for tasks already running on another thread (for `Drop`).
  pub(crate) fn clear_pending_internal_tasks(&self) {
    self.internal_task_executor.clear_pending();
  }

  /// Returns whether queued internal tasks await draining.
  pub(crate) fn has_internal_tasks(&self) -> bool {
    self.internal_task_executor.has_pending()
  }

  /// Installs the `pekko.actor.debug` settings of the system.
  pub(crate) fn set_debug_settings(&self, debug: DebugSettings) {
    self.inner.with(|s| s.debug = debug);
  }

  /// Returns the `pekko.actor.debug` settings of the system.
  pub(crate) fn debug_settings(&self) -> DebugSettings {
    self.inner.with(|s| s.debug)
  }

  /// Returns whether actor lifecycle debug events are published.
  fn is_debug_lifecycle(&self) -> bool {
    self.debug_settings().lifecycle()
  }

  /// Installs the strategy the user guardian applies to the top-level actors.
  pub(crate) fn set_guardian_strategy(&self, strategy: SupervisorStrategy) {
    let previous = self.inner.with(|s| core::mem::replace(&mut s.guardian_strategy, strategy));
    drop(previous);
  }

  fn guardian_is_down(&self, guardian: &ActorRef) -> bool {
    self.inner.with(|s| {
      if guardian == &self.root_guardian {
        s.lifecycle.is_down(Guardian::Root)
      } else if guardian == &self.system_guardian {
        s.lifecycle.is_down(Guardian::System)
      } else {
        s.lifecycle.is_down(Guardian::User)
      }
    })
  }

  /// Returns every top-level actor, in name order, from the unified
  /// [`ActorTree`].
  fn top_level_actors(&self) -> Vec<ActorRef> {
    self.tree.children_of(&self.user_guardian().path())
  }

  /// Stops the user guardian: every top-level actor is asked to stop the
  /// ordinary way, and the end of the system is reserved when none is left.
  fn stop_user_guardian(&self) {
    let already = self.inner.with(|s| !s.lifecycle.begin_stopping_user_guardian());
    if already {
      return;
    }
    self.close_user_guardian_watch();
    let actors = self.top_level_actors();
    if actors.is_empty() {
      self.reserve_termination();
      return;
    }
    for actor in &actors {
      self.stop(actor);
    }
  }

  /// Marks the end of the guardian branches at the point one of them has
  /// finished: `/system` hands the stop to `/user` once its branch is
  /// complete, and the end of the system is reserved once the user branch
  /// is empty. Nothing is decided while the ordinary termination already
  /// drives the branches itself.
  fn check_guardian_branch_progress(&self) {
    let (ending, system_ready, user_stopping) = self.inner.with(|s| {
      (
        s.lifecycle.end().is_some(),
        s.lifecycle.is_system_guardian_stopping() && !s.lifecycle.is_told(Guardian::System),
        s.lifecycle.is_user_guardian_stopping(),
      )
    });
    if ending {
      return;
    }
    if system_ready && self.branch_complete(&self.system_guardian) {
      let system = self.system_guardian.clone();
      self.tell_guardian(&system);
      self.stop_user_guardian();
      return;
    }
    if user_stopping && !self.tree.has_cell_children(&self.user_guardian().path()) {
      self.reserve_termination();
    }
  }

  /// Marks `guardian` and the guardians that go down with it, following
  /// the suspends of the original: the root takes both others with it, and
  /// each of the other two goes down alone, so the branch of the other one
  /// keeps running until it is asked to stop. When the system guardian
  /// itself is going down, any registered termination hooks are dropped
  /// and unwatched so shutdown never stalls waiting on replies that a down
  /// guardian would route to dead letters.
  fn mark_guardian_down(&self, guardian: &ActorRef) {
    let abandoned_hooks = self.inner.with(|s| {
      if guardian == &self.root_guardian {
        s.lifecycle.mark_down(Guardian::Root);
        s.lifecycle.mark_down(Guardian::System);
        core::mem::take(&mut s.termination_hooks)
      } else if guardian == &self.system_guardian {
        s.lifecycle.mark_down(Guardian::System);
        core::mem::take(&mut s.termination_hooks)
      } else {
        Vec::new()
      }
    });
    if guardian == &self.root_guardian || self.is_user_guardian(guardian) {
      self.close_user_guardian_watch();
    }
    if !abandoned_hooks.is_empty() {
      let system = self.system_guardian.clone();
      for hook in &abandoned_hooks {
        self.unwatch(&system, hook);
      }
    }
  }

  /// Stops the branch below the guardian that failed or stopped, in the
  /// order the original uses: a failure or stop of `/user` keeps the
  /// ordinary order even after `/user` has started to go down, and any
  /// other guardian stops the system branch first.
  fn stop_guardian(&self, guardian: &ActorRef) {
    let user_already_stopping =
      self.inner.with(|s| s.lifecycle.is_user_guardian_stopping() || s.lifecycle.is_told(Guardian::User));
    if guardian == self.user_guardian() || user_already_stopping {
      self.stop_user_guardian();
    } else {
      self.inner.with(|s| s.lifecycle.order_system_first());
      self.stop_system_guardian();
    }
  }

  /// Stops the system guardian: every actor and function reference below
  /// `/system` is asked to stop, and the user guardian follows once the
  /// branch has finished. A second call does nothing.
  fn stop_system_guardian(&self) {
    let already = self.inner.with(|s| !s.lifecycle.begin_stopping_system_guardian());
    if already {
      return;
    }
    let system = self.system_guardian.clone();
    self.stop_branch(&system);
    if self.branch_complete(&system) {
      self.tell_guardian(&system);
      self.stop_user_guardian();
    }
  }

  /// Claims a non-user guardian failure before publishing to reentrant sinks.
  /// Down flags and termination hooks still change after notification.
  fn claim_guardian_failure(&self, guardian: &ActorRef) -> bool {
    let root = Self::same_watch_target(guardian, &self.root_guardian);
    let system = Self::same_watch_target(guardian, &self.system_guardian);
    self.inner.with(|s| {
      if root {
        !s.lifecycle.is_down(Guardian::Root) && !core::mem::replace(&mut s.root_guardian_failure_claimed, true)
      } else if system {
        !s.lifecycle.is_down(Guardian::System) && !core::mem::replace(&mut s.system_guardian_failure_claimed, true)
      } else {
        !s.lifecycle.is_down(Guardian::User)
      }
    })
  }

  /// Fails `guardian` with `cause_name` and `message`, publishing the
  /// events the original publishes, and stops the guardian.
  fn guardian_failed(
    &self,
    guardian: &ActorRef,
    cause_name: &str,
    message: Option<&str>,
    cause_payload: Option<ErrorCause>,
  ) {
    if !self.claim_guardian_failure(guardian) {
      return;
    }
    self.publish_guardian_failure(guardian, cause_name, message, cause_payload, None);
    self.mark_guardian_down(guardian);
    self.stop_guardian(guardian);
  }

  /// Fails `guardian` with the cause of `failure`, keeping the wrapper a
  /// failure of a restart itself carries, and stops the guardian.
  ///
  /// A guardian whose strategy escalates passes the child's original cause
  /// to the root supervisor, or to the provider for a failure of the root itself.
  fn guardian_failed_with_failure(&self, guardian: &ActorRef, failure: &Failure) {
    if !self.claim_guardian_failure(guardian) {
      return;
    }
    self.publish_guardian_failure(
      guardian,
      failure.cause_name,
      failure.message.as_deref(),
      failure.cause_payload.clone(),
      Some(failure),
    );
    self.mark_guardian_down(guardian);
    self.stop_guardian(guardian);
  }

  /// Publishes the events a failing `guardian` raises: the shutdown notice
  /// of the provider, and the guardian's own failure.
  ///
  /// When a child failure was escalated, the second event keeps the
  /// exception wrapper of that failure.
  fn publish_guardian_failure(
    &self,
    guardian: &ActorRef,
    cause_name: &str,
    message: Option<&str>,
    cause_payload: Option<ErrorCause>,
    failure: Option<&Failure>,
  ) {
    if guardian == &self.root_guardian {
      self.inner.with(|s| {
        if s.termination_cause.is_none() {
          s.termination_cause = Some(TerminationFailure::new(cause_name, message));
        }
      });
      let text = alloc::format!("guardian Actor[{}] failed, shutting down!", guardian.path());
      let source = "LocalActorRefProvider".to_string();
      let mut event = match failure {
        | Some(failure) => Error::with_cause_and_message(
          cause_name.to_string(),
          Self::root_guardian_cause_message(failure),
          source,
          ACTOR_LOG_CLASS,
          &text,
        ),
        | None => Error::with_cause_name(cause_name, source, ACTOR_LOG_CLASS, &text),
      };
      if let Some(cause) = cause_payload {
        event = event.with_captured_cause(cause);
      }
      self.publish_failure_event(event);
      return;
    }
    let mut first = Error::with_cause_name(
      cause_name,
      "LocalActorRefProvider".to_string(),
      ACTOR_LOG_CLASS,
      "guardian failed, shutting down system",
    );
    if let Some(cause) = cause_payload.clone() {
      first = first.with_captured_cause(cause);
    }
    self.publish_failure_event(first);
    // The root guardian's strategy logs `guardian failed` through its
    // LoggingAdapter and then the `Stop` through `logFailure`
    // (ActorRefProvider.scala:525-529, FaultHandling.scala:404-427).
    match failure {
      | Some(failure) => self.publish_supervision_failure(guardian, failure),
      | None => self.publish_cell_failure(guardian, cause_name, message, cause_payload),
    }
  }

  /// Stops `guardian` without an event, as a `PoisonPill` does.
  fn guardian_stopped(&self, guardian: &ActorRef) {
    if self.guardian_is_down(guardian) {
      return;
    }
    self.mark_guardian_down(guardian);
    self.stop_guardian(guardian);
  }

  /// Handles one message addressed to `guardian` and says how it was
  /// taken: a message for a guardian that is going down goes to dead
  /// letters, a `Kill` fails the guardian, and a `PoisonPill` stops it. A
  /// message for the system guardian is handed to its own phases: hooks
  /// register while the user guardian runs, and the guardian waits for
  /// them while terminating.
  fn handle_guardian_message(
    &self,
    guardian: &ActorRef,
    message: Message,
    sender: ActorRef,
    started_with: Option<UserGuardianSenderGeneration>,
  ) -> GuardianReceipt {
    if let Some(delivery) =
      message.downcast_ref::<UserGuardianWatchDelivery>().filter(|_| self.is_user_guardian(guardian))
    {
      // The notice a watch of /user carries is logged as it arrives, before
      // a custom message replaces it, as for an actor with a cell.
      if !self.guardian_is_down(guardian) && self.debug_settings().autoreceive() {
        self.publish_auto_receive_from(|| ((), guardian.clone()), &Message::new(delivery.notice.clone()), &sender);
      }
      if self.receive_user_guardian_watch_delivery(delivery, sender) {
        return GuardianReceipt::Completed;
      }
      return GuardianReceipt::Discarded;
    }
    if self.guardian_is_down(guardian) {
      self.route_undeliverable(message, sender, guardian.clone());
      return GuardianReceipt::Discarded;
    }
    // The guardian is an actor in Pekko, whose cell logs what it receives
    // itself; the port's guardian has no cell, so it logs here.
    self.publish_auto_receive_from(|| ((), guardian.clone()), &message, &sender);
    if message.is::<Kill>() {
      self.record_user_guardian_receive_failure(started_with, &sender);
      self.guardian_failed(guardian, ACTOR_KILLED_CAUSE, Some(ACTOR_KILLED_MESSAGE), None);
      return GuardianReceipt::Discarded;
    }
    if message.is::<PoisonPill>() {
      self.guardian_stopped(guardian);
      return GuardianReceipt::Completed;
    }
    if let Some(stop_child) = message.downcast_ref::<StopChild>().filter(|_| guardian == self.user_guardian()) {
      self.stop_from_context(guardian, &stop_child.child);
      return GuardianReceipt::Completed;
    }
    if let Some(identify) = message.downcast_ref::<Identify>() {
      let mut identity =
        Some(Message::new(ActorIdentity::from_message(identify.message_id().clone(), Some(guardian.clone()))));
      let catcher = self.inner.with(|s| s.catcher.clone());
      let outcome = match catcher.as_deref() {
        | Some(catcher) => catcher.run(&mut || {
          if let Some(identity) = identity.take() {
            sender.send_message(identity, guardian.clone());
          }
        }),
        | None => {
          if let Some(identity) = identity.take() {
            sender.send_message(identity, guardian.clone());
          }
          RunOutcome::Completed
        },
      };
      if let RunOutcome::Failed { message, cause_type, payload } = outcome {
        self.record_user_guardian_receive_failure(started_with, &sender);
        self.guardian_failed(guardian, cause_type, message.as_deref(), payload.map(ErrorCause::from_payload));
        return GuardianReceipt::Discarded;
      }
      return GuardianReceipt::Completed;
    }
    if guardian == &self.system_guardian && self.handle_system_guardian_message(message, sender) {
      return GuardianReceipt::Completed;
    }
    GuardianReceipt::Unhandled
  }

  /// Reads which failure sender `/user` holds as it starts a receive.
  fn user_guardian_sender_generation(&self) -> UserGuardianSenderGeneration {
    self.inner.with(|s| s.user_guardian_sender_generation)
  }

  /// Keeps the failed receive's sender unless the receive recorded a newer failure.
  fn record_user_guardian_receive_failure(
    &self,
    started_with: Option<UserGuardianSenderGeneration>,
    sender: &ActorRef,
  ) {
    let Some(started_with) = started_with else {
      return;
    };
    let previous_sender = self.inner.with(|s| {
      if s.user_guardian_sender_generation.matches(started_with) {
        s.replace_user_guardian_failure_sender(sender)
      } else {
        None
      }
    });
    drop(previous_sender);
  }

  /// Ends the failure sender `/user` held when a receive started, as Pekko
  /// clears `currentMessage` once an ordinary receive returns. A failure
  /// recorded during the receive, even for the same child, is kept.
  fn complete_user_guardian_receive(&self, started_with: UserGuardianSenderGeneration) {
    let finished = self.inner.with(|s| {
      let unchanged = s.user_guardian_sender_generation.matches(started_with);
      s.user_guardian_last_sender.take_if(|_| unchanged)
    });
    drop(finished);
  }

  /// Handles one message the system guardian receives, as Pekko's
  /// `SystemGuardian.receive` and `SystemGuardian.terminating` do: a hook
  /// registers while the user guardian runs, a hook that dies is forgotten,
  /// and the terminating guardian waits until every registered hook has
  /// answered or has stopped.
  fn handle_system_guardian_message(&self, message: Message, sender: ActorRef) -> bool {
    let phase = self.inner.with(|s| s.lifecycle.system_guardian_phase());
    match phase {
      | SystemGuardianPhase::Active => {
        if let Some(stop_child) = message.downcast_ref::<StopChild>() {
          self.stop_from_context(&self.system_guardian, &stop_child.child);
          return true;
        }
        if message.is::<RegisterTerminationHook>() {
          if sender.is_dead_letters() {
            return false;
          }
          if !self.can_register_termination_hook(&sender) {
            return true;
          }
          self.inner.with(|s| {
            if !s.termination_hooks.contains(&sender) {
              s.termination_hooks.push(sender.clone());
            }
          });
          let guardian = self.system_guardian.clone();
          self.watch(&guardian, &sender);
          return true;
        }
        if let Some(terminated) = message.downcast_ref::<Terminated>() {
          let target = terminated.target().clone();
          self.remove_termination_hook(&target);
          return true;
        }
        false
      },
      | SystemGuardianPhase::Terminating => {
        if message.is::<TerminationHookDone>() {
          self.remove_termination_hook(&sender);
          return true;
        }
        if let Some(terminated) = message.downcast_ref::<Terminated>() {
          let target = terminated.target().clone();
          self.remove_termination_hook(&target);
          return true;
        }
        // A function reference below `/system` stops at once from
        // `WeakActorSystem::stop` in every phase, so the `StopChild` that
        // `WeakActorSystem::stop_through_guardian` sends for one stops it
        // here too. It stands for a test actor that Pekko stops from its own
        // mailbox while the hooks run (#1191); an actor keeps waiting (#634).
        if let Some(stop_child) = message.downcast_ref::<StopChild>() {
          if self.inner.with(|s| s.function_refs.contains(&stop_child.child)) {
            self.stop(&stop_child.child);
            return true;
          }
        }
        false
      },
      | SystemGuardianPhase::Stopped => false,
    }
  }

  /// Returns whether `sender` is a live actor that can still answer a
  /// `TerminationHook` or emit a `Terminated` notice.
  fn can_register_termination_hook(&self, sender: &ActorRef) -> bool {
    if sender == &self.system_guardian {
      return false;
    }
    if let Some(mailbox) = sender.mailbox_endpoint() {
      if mailbox.is_closed() {
        return false;
      }
    }
    if self.is_local(sender) {
      return self.is_live(sender) || self.is_untold_guardian(sender);
    }
    !sender.is_detached()
  }

  /// Forgets `hook`, whether it answered or died, and stops watching it.
  fn remove_termination_hook(&self, hook: &ActorRef) {
    self.inner.with(|s| s.termination_hooks.retain(|registered| registered != hook));
    let guardian = self.system_guardian.clone();
    self.unwatch(&guardian, hook);
  }

  /// Enters the terminating phase once the user branch has ended, notifying
  /// every registered hook. With no hook registered or with the system
  /// guardian already going down, the phase becomes stopped at once, as
  /// Pekko's `stopWhenAllTerminationHooksDone` does.
  fn begin_system_guardian_terminating(&self) {
    let hooks = self.inner.with(|s| {
      if s.lifecycle.is_down(Guardian::System) || s.termination_hooks.is_empty() {
        s.lifecycle.set_system_guardian_phase(SystemGuardianPhase::Stopped);
        s.termination_hooks.clear();
        return Vec::new();
      }
      s.lifecycle.set_system_guardian_phase(SystemGuardianPhase::Terminating);
      s.termination_hooks.clone()
    });
    let guardian = self.system_guardian.clone();
    for hook in hooks {
      hook.send_message(Message::new(TerminationHook), guardian.clone());
    }
  }

  /// Returns the (mailbox, stash) capacities resolved for `owner` when
  /// it was spawned, both unlimited when no definition applied.
  /// Publishes a [`DeadLetter`] for `message` on the event stream and
  /// hands the message to the dead letters handle.
  fn publish_dead_letter(&self, message: Message, sender: ActorRef, recipient: &ActorRef) {
    #[cfg(feature = "test-support")]
    if message.is::<ActorControl>() {
      return;
    }
    let wrapped = DeadLetter::from_message(message, sender.clone(), recipient.clone());
    let dead_letters = self.dead_letters();
    dead_letters.send_message(Message::new(wrapped), sender);
  }

  /// Starts a top-level actor after both the name checks and the
  /// configuration checks, as the user guardian's own `context.actorOf`
  /// does (`async = false`).
  pub(crate) fn try_spawn_user(&self, props: Props, name: Option<&str>) -> Result<ActorRef, ActorCreationError> {
    self.try_start_user(props, name, SpawnOrigin::Explicit)
  }

  /// Attaches a top-level actor, as `ActorSystem.actorOf` does through the
  /// user guardian's `attachChild` (`async = true`,
  /// `dungeon/Children.scala:63-66`).
  ///
  /// The name, state and configuration checks refuse the actor here, as
  /// `makeChild` and `LocalActorRefProvider.actorOf` throw to the caller. A
  /// guardian that has begun to stop refuses it under the lock that
  /// registers it, so every attached actor is either among the actors the
  /// stopping guardian stops or refused (Pekko's `isTerminating`).
  /// The handle then returns at once, and the guardian starts the actor
  /// when it takes the `Supervise` in its turn (`ActorCell.scala:730-733`).
  /// A mailbox queue that throws fails the actor's initialization there
  /// instead of refusing it (`RepointableActorRef.scala:112-121`).
  pub(crate) fn try_attach_user(&self, props: Props, name: Option<&str>) -> Result<ActorRef, ActorCreationError> {
    let child = self.try_start_user(props, name, SpawnOrigin::Attach)?;
    self.manual.enqueue_user_supervise(ManualTask::UserGuardianSupervise(child.clone()));
    Ok(child)
  }

  /// Handles a child's `Supervise` in `guardian`'s turn (Pekko's
  /// `ActorCell.supervise`): a guardian that is down leaves the child
  /// unstarted, and any other starts it. A guardian that has not begun to
  /// stop logs `now supervising` there.
  fn supervise_attached(&self, guardian: &ActorRef, child: &ActorRef) {
    if self.is_terminated() || self.guardian_is_down(guardian) {
      self.abort_unstarted_child(child.key());
      return;
    }
    self.point_child(child.key());
    // A pool whose routee was refused failed the guardian inside the turn,
    // as Pekko's `handleSupervise` throws before the log.
    let stopping = guardian == self.user_guardian() && self.inner.with(|s| s.lifecycle.is_user_guardian_stopping());
    if !stopping && !self.guardian_is_down(guardian) {
      self.publish_now_supervising(guardian, child);
    }
  }

  fn try_start_user(
    &self,
    props: Props,
    name: Option<&str>,
    origin: SpawnOrigin,
  ) -> Result<ActorRef, ActorCreationError> {
    self.refuse_outside_top_level(name)?;
    if let Some(name) = name {
      validate_actor_name(name)?;
    }
    if self.is_terminated() {
      return Err(IllegalStateException::terminating().into());
    }
    let (user_guardian_down, guardian_strategy) =
      self.inner.with(|s| (s.lifecycle.is_down(Guardian::User), s.guardian_strategy.clone()));
    if user_guardian_down {
      return Err(IllegalStateException::terminating().into());
    }
    self.require_restart_clock(&guardian_strategy);
    let label = match name {
      | Some(name) => name.to_string(),
      | None => self.next_child_name(self.user_guardian()),
    };
    let path = self.root.with_child("user").with_child(&label);
    if name.is_some() && self.tree.has_child_name(&self.user_guardian().path(), &label) {
      return Err(InvalidActorNameException::name_taken(&label).into());
    }
    let props = self.deployed_props(props, &path);
    self.verify_configuration(&props, &path)?;
    if props.has_router() {
      return self.try_spawn_router(props, path, None, SupervisorStrategy::default_strategy(), origin, name.is_some());
    }
    self.try_spawn_at(
      props,
      path,
      None,
      SupervisorStrategy::default_strategy(),
      origin,
      ActorRefKind::TopLevel,
      name.is_some(),
    )
  }

  /// Starts an actor below `parent`, using `name` when one is given.
  pub(crate) fn spawn_child(
    &self,
    parent: &ActorRef,
    props: Props,
    name: Option<&str>,
    strategy: SupervisorStrategy,
  ) -> ActorRef {
    self.assert_can_spawn_under(parent);
    match self.try_spawn_child_with_origin(parent, props, name, strategy, SpawnOrigin::Explicit) {
      | Ok(child) => child,
      | Err(ActorCreationError::Configuration(error)) => panic!("{error}"),
      | Err(error) => panic!("spawn cannot conflict on child name: {error:?}"),
    }
  }

  /// Starts a routee that the pool `head` adds while it runs.
  ///
  /// As the original's `context.actorOf` in the head, the deployment for
  /// the routee's path overrides `props`, and a refused configuration fails
  /// the head.
  pub(crate) fn spawn_pool_routee(&self, head: &ActorRef, props: Props) -> ActorRef {
    self.try_spawn_pool_routee(head, props).unwrap_or_else(|error| panic!("{error}"))
  }

  /// Starts a routee of the pool `head`, or returns the configuration
  /// problem that refuses it.
  fn try_spawn_pool_routee(&self, head: &ActorRef, props: Props) -> Result<ActorRef, ConfigurationException> {
    self.assert_can_spawn_under(head);
    let path = head.path().with_child(&self.next_child_name(head));
    let props = self.deployed_props(props, &path);
    self.verify_configuration(&props, &path)?;
    match self.spawn_child_at(head, props, path, SupervisorStrategy::default_strategy(), SpawnOrigin::Inherited) {
      | Ok(routee) => Ok(routee),
      | Err(ActorCreationError::Configuration(error)) => Err(error),
      | Err(error) => panic!("spawn cannot conflict on child name: {error:?}"),
    }
  }

  fn assert_can_spawn_under(&self, parent: &ActorRef) {
    assert!(!self.is_terminating(parent), "{TERMINATED_MESSAGE}");
    assert!(
      !(parent == self.user_guardian() && self.inner.with(|s| s.lifecycle.is_down(Guardian::User))),
      "{TERMINATED_MESSAGE}"
    );
    self.assert_running();
  }

  /// Creates a child under `parent`, using the start and strategy rules of
  /// `origin`, after the deployment for its path has overridden `props` and
  /// the result has been verified.
  fn try_spawn_child_with_origin(
    &self,
    parent: &ActorRef,
    props: Props,
    name: Option<&str>,
    strategy: SupervisorStrategy,
    origin: SpawnOrigin,
  ) -> Result<ActorRef, ActorCreationError> {
    let path = match name {
      | Some(name) => parent.path().with_child(name),
      | None => parent.path().with_child(&self.next_child_name(parent)),
    };
    let props = self.deployed_props(props, &path);
    self.verify_configuration(&props, &path)?;
    self.spawn_child_at(parent, props, path, strategy, origin)
  }

  /// Creates a child at `path` with `props` as given.
  fn spawn_child_at(
    &self,
    parent: &ActorRef,
    props: Props,
    path: ActorPath,
    strategy: SupervisorStrategy,
    origin: SpawnOrigin,
  ) -> Result<ActorRef, ActorCreationError> {
    self.require_restart_clock(&strategy);
    if props.has_router() {
      return self.try_spawn_router(props, path, Some(parent.clone()), strategy, origin, false);
    }
    self.try_spawn_at(props, path, Some(parent.clone()), strategy, origin, ActorRefKind::Child, false)
  }

  /// Creates a selection for the string `path`, resolving a relative path
  /// from `lookup_root`.
  ///
  /// Mirrors `ActorRefFactory.actorSelection(path: String)`
  /// (`ActorRefProvider.scala:262-271`): a relative path with no elements
  /// selects dead letters, one starting with `/` (and the empty string,
  /// whose only element is empty) is anchored at the root guardian, any other
  /// relative path at `lookup_root`, and an absolute path at the root
  /// guardian of its address. A string that is neither selects dead letters.
  pub(crate) fn actor_selection_from_string(&self, lookup_root: &ActorRef, path: &str) -> ActorSelection {
    if let Some(elements) = RelativeActorPath::try_apply(path) {
      return match elements.split_first() {
        | None => self.anchored_selection(self.dead_letters.as_ref().clone(), Vec::new()),
        | Some((head, tail)) if head.is_empty() => self.anchored_selection(self.root_guardian.clone(), tail.to_vec()),
        | Some(_) => self.anchored_selection(lookup_root.clone(), elements),
      };
    }
    match ActorPathExtractor::try_apply(path) {
      | Some((address, mut elements)) => {
        elements.retain(|element| !element.is_empty());
        self.actor_selection(ActorPath::new(RootActorPath::new(address), elements))
      },
      | None => self.anchored_selection(self.dead_letters.as_ref().clone(), Vec::new()),
    }
  }

  /// Creates a selection of `elements` below `anchor`, dropping the empty
  /// elements as `ActorSelection.apply(anchorRef, elements)` does, so a
  /// trailing `/` selects and compares as the path without it.
  pub(crate) fn anchored_selection(&self, anchor: ActorRef, mut elements: Vec<String>) -> ActorSelection {
    elements.retain(|element| !element.is_empty());
    ActorSelection::new(
      self.boundary.clone(),
      self.boundary_gate(),
      self.dead_letters.as_ref().clone(),
      anchor,
      ActorPath::new(self.root.root().clone(), elements),
      Arc::downgrade(&self.tree),
    )
  }

  fn try_spawn_router(
    &self,
    props: Props,
    path: ActorPath,
    parent: Option<ActorRef>,
    strategy: SupervisorStrategy,
    origin: SpawnOrigin,
    require_unique_name: bool,
  ) -> Result<ActorRef, ActorCreationError> {
    let deferred = origin.is_deferred();
    let head = if let Some(group_config) = props.group_router() {
      let head_dispatcher =
        group_config.router_dispatcher.clone().unwrap_or_else(|| String::from(DEFAULT_DISPATCHER_ID));
      let router = routing_logic_for_group(&group_config.kind).map(|logic| Router::new(logic, Vec::new()));
      Some((head_dispatcher, router, group_config.paths.clone()))
    } else if let Some(custom) = props.custom_router() {
      // The original creates the router in `RoutedActorCell.start`, inside the
      // `try` of `ActorRefProvider.scala:745-762`, so a throw refuses the creation.
      let router = match crate::kernel::execution_host::catch_unwind(|| custom.create_router()) {
        | Ok(router) => router,
        | Err(payload) => return Err(Self::refuse_queue(Self::router_queue_problem(&path, &props), payload).into()),
      };
      Some((String::from(DEFAULT_DISPATCHER_ID), Some(router), Vec::new()))
    } else {
      None
    };
    if let Some((head_dispatcher, router, paths)) = head {
      let head_dispatcher = head_dispatcher.as_str();
      let Some(router) = router else {
        let problem = Self::router_queue_problem(&path, &props);
        let head_props =
          props.for_router_head(head_dispatcher, || RouterHeadActor { routed: None, mode: RouterHeadMode::Group });
        return self.try_spawn_at_reporting(
          head_props,
          path,
          parent,
          strategy,
          origin,
          ActorRefKind::RouterHead,
          require_unique_name,
          Some(problem),
        );
      };
      let (capacities, mailbox) = match self.build_spawn_mailbox(Some(head_dispatcher), props.mailbox(), None, origin) {
        | Ok(built) => built,
        | Err(payload) => return Err(Self::refuse_queue(Self::router_queue_problem(&path, &props), payload).into()),
      };
      let routed = Arc::new(RoutedEndpoint::new(Arc::clone(&mailbox), router, self.dead_letters()));
      let head_props = props.for_router_head(head_dispatcher, {
        let routed = Arc::clone(&routed);
        move || RouterHeadActor { routed: Some(Arc::clone(&routed)), mode: RouterHeadMode::Group }
      });
      let head_props = Self::head_failing_with_queue(head_props, &mailbox);
      let head_ref =
        ActorRef::for_routed(Self::spawn_actor_id(&self.inner, &path), Arc::new(path.clone()), Arc::clone(&routed));
      let head_ref = self.install_actor(
        head_ref,
        Arc::clone(&mailbox),
        path,
        head_props,
        parent,
        strategy,
        origin,
        ActorRefKind::RouterHead,
        require_unique_name,
        capacities,
      )?;
      let group_routees = paths
        .iter()
        .map(|path_str| Routee::ActorSelection(self.actor_selection_from_string(&head_ref, path_str)))
        .collect();
      routed.add_routees(group_routees);
      return Ok(head_ref);
    }

    let router_config = props.router().cloned().expect("try_spawn_router requires a router config");
    let head_dispatcher = router_config.router_dispatcher.as_deref().unwrap_or(DEFAULT_DISPATCHER_ID);
    let routee_props = router_config.enrich_with_pool_dispatcher(props.without_router(), &path);
    let routee_strategy = router_config.routee_supervisor_strategy();
    let Some(logic) = routing_logic_for_pool(&router_config.pool) else {
      let problem = Self::router_queue_problem(&path, &props);
      let head_props = props.for_router_head(head_dispatcher, move || RouterHeadActor {
        routed: None,
        mode: RouterHeadMode::Pool { routee_props: Box::new(routee_props.clone()), strategy: routee_strategy.clone() },
      });
      return self.try_spawn_at_reporting(
        head_props,
        path,
        parent,
        strategy,
        origin,
        ActorRefKind::RouterHead,
        require_unique_name,
        Some(problem),
      );
    };
    let (capacities, mailbox) = match self.build_spawn_mailbox(Some(head_dispatcher), props.mailbox(), None, origin) {
      | Ok(built) => built,
      | Err(payload) => return Err(Self::refuse_queue(Self::router_queue_problem(&path, &props), payload).into()),
    };
    let routees = if origin == SpawnOrigin::Attach {
      Vec::new()
    } else {
      match self.prepare_pool_routees(&path, &props, head_dispatcher, &routee_props, router_config.nr_of_instances) {
        | Ok(routees) => routees,
        | Err(error) => {
          drop(mailbox.close());
          return Err(error.into());
        },
      }
    };
    let problem = Self::router_queue_problem(&path, &props);
    let plan_props = deferred.then(|| (props.clone(), routee_props.clone()));
    let prepared_routee_props = routee_props.clone();
    let parent_for_plan = parent.clone();
    let endpoint = RoutedEndpoint::new(Arc::clone(&mailbox), Router::new(logic, Vec::new()), self.dead_letters());
    let routed = match router_config.shared_resizer() {
      | Some(resizer) => endpoint.with_resizer(Arc::clone(resizer)),
      | None => endpoint,
    };
    let routed = Arc::new(routed);
    let head_props = props.for_router_head(head_dispatcher, {
      let routed = Arc::clone(&routed);
      move || RouterHeadActor {
        routed: Some(Arc::clone(&routed)),
        mode: RouterHeadMode::Pool { routee_props: Box::new(routee_props.clone()), strategy: routee_strategy.clone() },
      }
    });
    let head_props = Self::head_failing_with_queue(head_props, &mailbox);
    let head_ref =
      ActorRef::for_routed(Self::spawn_actor_id(&self.inner, &path), Arc::new(path.clone()), Arc::clone(&routed));
    let head_key = head_ref.key();
    // The head's entry takes these numbers when it is registered, so a
    // routee it adds later goes on after the first ones, including those an
    // attached pool creates in the user guardian's turn.
    let first_routees = if origin == SpawnOrigin::Attach { router_config.nr_of_instances } else { routees.len() };
    self.inner.with(|s| s.entryless_child_names.insert(head_key, ChildNames::after(first_routees)));
    let installed = self.install_actor(
      head_ref,
      Arc::clone(&mailbox),
      path,
      head_props,
      parent,
      strategy,
      origin,
      ActorRefKind::RouterHead,
      require_unique_name,
      capacities,
    );
    let head_ref = match installed {
      | Ok(head_ref) => head_ref,
      | Err(error) => {
        self.inner.with(|s| s.entryless_child_names.remove(&head_key));
        return Err(error);
      },
    };
    if deferred {
      let (props, routee_props) = plan_props.expect("deferred router keeps its plan props");
      let plan = Box::new(PoolPlan {
        guardian: parent_for_plan.unwrap_or_else(|| self.user_guardian().clone()),
        endpoint: Arc::clone(&routed),
        props,
        head_dispatcher: head_dispatcher.to_string(),
        routee_props,
        count: router_config.nr_of_instances,
      });
      let pool = if origin == SpawnOrigin::Attach {
        DeferredPool::OnSupervise(plan)
      } else {
        DeferredPool::Prepared(
          PoolRoutees { endpoint: routed, routees, routee_props: Box::new(prepared_routee_props), problem },
          plan,
        )
      };
      let displaced = self.inner.with(|s| match s.actors.get_mut(&head_ref.key()) {
        | Some(entry) => entry.deferred_pool.replace(pool),
        | None => Some(pool),
      });
      drop(displaced);
    } else {
      let pool = PoolRoutees { endpoint: routed, routees, routee_props: Box::new(prepared_routee_props), problem };
      if let Err(error) = self.start_pool_routees(&head_ref, pool) {
        self.stop(&head_ref);
        return Err(error.into());
      }
    }
    Ok(head_ref)
  }

  /// Names the first routees of a pool at `head_path`, lets the deployment
  /// for each routee's path override `routee_props`, verifies the result and
  /// builds the routee's mailbox, before the head is registered.
  ///
  /// The original creates the routees with the head's `context.actorOf`,
  /// which refuses a routee whose configuration does not verify or whose
  /// queue factory throws, and fails the router's creation with a
  /// `ConfigurationException` that names both the router's and the routees'
  /// configuration (`ActorRefProvider.scala:745-762`). The port refuses the
  /// pool before anything is registered.
  fn prepare_pool_routees(
    &self,
    head_path: &ActorPath,
    props: &Props,
    head_dispatcher: &str,
    routee_props: &Props,
    count: usize,
  ) -> Result<Vec<PreparedRoutee>, ConfigurationException> {
    let routees = (0_u64..).take(count).map(|number| {
      let path = head_path.with_child(&ChildNames::child_name(number));
      let deployed = self.deployed_props(routee_props.clone(), &path);
      self
        .verify_configuration(&deployed, &path)
        .and_then(|()| {
          self
            .build_actor_mailbox(deployed.dispatcher(), deployed.mailbox(), deployed.mailbox_requirement(), false)
            .map_err(|payload| Self::refuse_queue(Self::queue_problem(&path, &deployed), payload))
        })
        .map(|mailbox| PreparedRoutee { path, props: deployed, mailbox })
        .map_err(|routee| {
          ConfigurationException::with_source(
            alloc::format!(
              "configuration problem while creating [{head_path}] with router dispatcher [{head_dispatcher}] and \
                 mailbox [{}] and routee dispatcher [{}] and mailbox [{}]",
              Self::effective_mailbox(props.mailbox()),
              Self::effective_dispatcher(routee_props.dispatcher()),
              Self::effective_mailbox(routee_props.mailbox()),
            ),
            routee,
          )
        })
    });
    let mut prepared = Vec::with_capacity(count);
    for routee in routees {
      match routee {
        | Ok(routee) => prepared.push(routee),
        | Err(error) => {
          // A mailbox that never reached the table lets its own executor go
          // here, as a pinned routee's does when it closes (#256).
          for routee in prepared {
            drop(routee.mailbox.1.close());
          }
          return Err(error);
        },
      }
    }
    Ok(prepared)
  }

  fn start_pool_routees(&self, head: &ActorRef, pool: PoolRoutees) -> Result<(), ConfigurationException> {
    let endpoint = Arc::clone(&pool.endpoint);
    let problem = pool.problem.clone();
    endpoint.hold_until_started(head);
    if let Err(error) = self.start_held_pool_routees(head, pool) {
      endpoint.abandon_holding();
      return Err(error);
    }
    if let Err(payload) = crate::kernel::execution_host::catch_unwind(|| endpoint.started()) {
      endpoint.abandon_holding();
      self.abandon_initial_routees(head, &endpoint);
      return Err(Self::refuse_queue(problem, payload));
    }
    Ok(())
  }

  /// Starts the first routees of `pool` and runs its initial resize, while
  /// its endpoint holds what is sent to the pool.
  fn start_held_pool_routees(&self, head: &ActorRef, pool: PoolRoutees) -> Result<(), ConfigurationException> {
    let mut initial_routees = Vec::with_capacity(pool.routees.len());
    for PreparedRoutee { path, props, mailbox: (capacities, mailbox) } in pool.routees {
      let routee_ref =
        ActorRef::for_mailbox(Self::spawn_actor_id(&self.inner, &path), Arc::new(path.clone()), Arc::clone(&mailbox));
      let result = self.install_actor(
        routee_ref,
        mailbox,
        path,
        props,
        Some(head.clone()),
        SupervisorStrategy::default_strategy(),
        SpawnOrigin::Inherited,
        ActorRefKind::Child,
        false,
        capacities,
      );
      let Ok(routee_ref) = result else {
        pool.endpoint.set_routees(initial_routees);
        return Ok(());
      };
      self.watch(head, &routee_ref);
      initial_routees.push(Routee::ActorRef(routee_ref));
    }
    pool.endpoint.set_routees(initial_routees);
    self.initial_resize(head, &pool.endpoint, &pool.routee_props, pool.problem)
  }

  /// Runs the initial resize of a pool with a resizer, after its first
  /// routees and before it starts.
  ///
  /// Mirrors `ResizablePoolCell.preSuperStart`, which calls
  /// `resize(initial = true)` from `RoutedActorCell.start` once the
  /// `nrOfInstances` routees are added. The resizer runs outside every lock.
  fn initial_resize(
    &self,
    head: &ActorRef,
    endpoint: &RoutedEndpoint,
    routee_props: &Props,
    problem: String,
  ) -> Result<(), ConfigurationException> {
    let Some(pool) = endpoint.resizable() else {
      return Ok(());
    };
    if !pool.take_initial_resize() {
      return Ok(());
    }
    // The original's `start` runs `preSuperStart` inside the `try` of
    // `ActorRefProvider.scala:745-762`, so a resizer that throws in
    // `isTimeForResize(0)` or `resize`, or a routee it asks for that is
    // refused, refuses the router.
    let due = match crate::kernel::execution_host::catch_unwind(|| pool.resizer().is_time_for_resize(0)) {
      | Ok(due) => due,
      | Err(payload) => {
        self.abandon_initial_routees(head, endpoint);
        return Err(Self::refuse_queue(problem, payload));
      },
    };
    if !due {
      return Ok(());
    }
    let current = endpoint.routees();
    let requested = match crate::kernel::execution_host::catch_unwind(|| pool.resizer().resize(&current)) {
      | Ok(requested) => requested,
      | Err(payload) => {
        self.abandon_initial_routees(head, endpoint);
        return Err(Self::refuse_queue(problem, payload));
      },
    };
    if requested > 0 {
      for _ in 0..requested {
        match self.try_spawn_pool_routee(head, routee_props.clone()) {
          | Ok(routee) => {
            self.watch(head, &routee);
            endpoint.add_routee(Routee::ActorRef(routee));
          },
          | Err(error) => {
            self.abandon_initial_routees(head, endpoint);
            return Err(error);
          },
        }
      }
    } else if requested < 0 {
      let abandon = RoutedEndpoint::abandoned(&current, requested);
      endpoint.remove_routees(abandon);
      for routee in abandon {
        if let Routee::ActorRef(actor_ref) = routee {
          self.unwatch(head, actor_ref);
          actor_ref.tell(PoisonPill, head.clone());
        }
      }
    }
    Ok(())
  }

  /// Stops the routees a pool whose start is refused has made.
  fn abandon_initial_routees(&self, head: &ActorRef, endpoint: &RoutedEndpoint) {
    let started = endpoint.routees();
    endpoint.set_routees(Vec::new());
    for routee in started {
      if let Routee::ActorRef(actor_ref) = routee {
        self.unwatch(head, &actor_ref);
        actor_ref.tell(PoisonPill, head.clone());
      }
    }
  }

  #[allow(clippy::too_many_arguments)]
  fn try_spawn_at(
    &self,
    props: Props,
    path: ActorPath,
    parent: Option<ActorRef>,
    strategy: SupervisorStrategy,
    origin: SpawnOrigin,
    kind: ActorRefKind,
    require_unique_name: bool,
  ) -> Result<ActorRef, ActorCreationError> {
    self.try_spawn_at_reporting(props, path, parent, strategy, origin, kind, require_unique_name, None)
  }

  /// Starts the actor at `path`, reporting a queue factory that throws with
  /// `router_problem` when the actor is a router head.
  #[allow(clippy::too_many_arguments)]
  fn try_spawn_at_reporting(
    &self,
    props: Props,
    path: ActorPath,
    parent: Option<ActorRef>,
    strategy: SupervisorStrategy,
    origin: SpawnOrigin,
    kind: ActorRefKind,
    require_unique_name: bool,
    router_problem: Option<String>,
  ) -> Result<ActorRef, ActorCreationError> {
    let built = self.build_spawn_mailbox(props.dispatcher(), props.mailbox(), props.mailbox_requirement(), origin);
    let (capacities, mailbox) = match built {
      | Ok(built) => built,
      | Err(payload) => {
        let problem = router_problem.unwrap_or_else(|| Self::queue_problem(&path, &props));
        return Err(Self::refuse_queue(problem, payload).into());
      },
    };
    let props = if kind == ActorRefKind::RouterHead { Self::head_failing_with_queue(props, &mailbox) } else { props };
    let self_ref =
      ActorRef::for_mailbox(Self::spawn_actor_id(&self.inner, &path), Arc::new(path.clone()), Arc::clone(&mailbox));
    let installed = self.install_actor(
      self_ref,
      Arc::clone(&mailbox),
      path,
      props,
      parent,
      strategy,
      origin,
      kind,
      require_unique_name,
      capacities,
    )?;
    Ok(installed)
  }

  /// Returns where a mailbox of the default dispatcher runs: its executor's
  /// slot and throughput, or `None` when a caller drives it by hand.
  /// The default dispatcher is resolved as for an actor that names none, so
  /// an alias of it leads to the executor of its target.
  fn default_place(&self) -> Option<(usize, Throughput, bool)> {
    self.inner.with(|s| match Self::lookup_dispatcher_in(s, None) {
      | DispatcherLookup::Configured(terminal) => {
        s.pool_slots.get(terminal).map(|(slot, throughput)| (*slot, *throughput, false))
      },
      | _ => None,
    })
  }

  /// Makes the recipe of an attached router head fail once its guardian
  /// found its queue throwing (`Props::failing_router_head_when`).
  fn head_failing_with_queue(props: Props, mailbox: &Mailbox<ActorCell>) -> Props {
    match mailbox.unstarted_queue() {
      | Some(queue) => {
        let queue = Arc::clone(queue);
        props.failing_router_head_when(move || queue.has_failed())
      },
      | None => props,
    }
  }

  /// Keeps what the queue of an attached actor threw, for its `Create` to
  /// raise as the failure of its initialization.
  fn hold_creation_failure(mailbox: &Mailbox<ActorCell>, creation_failure: Option<PanicPayload>) {
    if let Some(payload) = creation_failure {
      let unheld = mailbox.fail_cell_creation(payload);
      debug_assert!(unheld.is_none(), "an attached actor waits unstarted with its cell in the mailbox");
      drop(unheld);
    }
  }

  #[allow(clippy::too_many_arguments)]
  fn try_spawn_at_with_capacities(
    &self,
    props: Props,
    path: ActorPath,
    parent: Option<ActorRef>,
    strategy: SupervisorStrategy,
    origin: SpawnOrigin,
    kind: ActorRefKind,
    require_unique_name: bool,
    capacities: (CapacityLimit, CapacityLimit),
  ) -> Result<ActorRef, ActorCreationError> {
    self.assert_running();
    let default_place = self.default_place();
    let default_limits =
      RunLimits::new(default_place.map_or(Throughput::new(MANUAL_THROUGHPUT), |(_, throughput, _)| throughput));
    let (capacities, mailbox) =
      match self.build_mailbox_for(capacities, MailboxKind::Unbounded, false, false, default_place, default_limits) {
        | Ok(built) => built,
        | Err(payload) => crate::kernel::execution_host::resume_panic(payload),
      };
    let self_ref =
      ActorRef::for_mailbox(Self::spawn_actor_id(&self.inner, &path), Arc::new(path.clone()), Arc::clone(&mailbox));
    self.install_actor(self_ref, mailbox, path, props, parent, strategy, origin, kind, require_unique_name, capacities)
  }

  fn build_actor_mailbox(
    &self,
    dispatcher: Option<&str>,
    mailbox_name: Option<&str>,
    requirement: Option<&MailboxRequirement>,
    deferred: bool,
  ) -> Result<BuiltMailbox, PanicPayload> {
    self.build_placed_mailbox(dispatcher, mailbox_name, requirement, deferred, false)
  }

  /// Builds the mailbox of an actor of `dispatcher`, run on that
  /// dispatcher's executor when it has one: the shared one of a pool, or
  /// one of its own for a pinned dispatcher (#256).
  fn build_placed_mailbox(
    &self,
    dispatcher: Option<&str>,
    mailbox_name: Option<&str>,
    requirement: Option<&MailboxRequirement>,
    deferred: bool,
    attached: bool,
  ) -> Result<BuiltMailbox, PanicPayload> {
    let (capacities, kind, pool, pinned, fallback, manual_throughput, calling_thread) = self.inner.with(|s| {
      let (kind, capacities) =
        Self::select_actor_mailbox(s, dispatcher, mailbox_name, requirement).unwrap_or_else(|error| panic!("{error}"));
      let (pool, pinned, fallback, manual_throughput, calling_thread) = match Self::lookup_dispatcher_in(s, dispatcher)
      {
        | DispatcherLookup::Configured(terminal) => {
          let kind = s.dispatchers.kind_of(terminal);
          let own_settings = Self::configured_executor_settings_in(s, terminal);
          let throughput = Self::resolve_throughput_in(s, terminal, kind, own_settings);
          let pool = s.pool_slots.get(terminal).copied();
          let pinned_factory = s.pinned_factories.get(terminal).cloned().or_else(|| {
            (pool.is_none() && kind == Some(DispatcherKind::Pinned))
              .then(|| {
                s.default_executor_factory
                  .as_ref()
                  .and_then(|(_, _, pinned_factory)| pinned_factory.as_ref().map(Arc::clone))
              })
              .flatten()
          });
          let choice = FallbackExecutorChoice::decide(
            pool.is_some(),
            pinned_factory.is_some(),
            Self::inherits_default_executor(kind),
            s.default_executor_factory.is_some(),
            own_settings.executor.is_some(),
            s.default_executor_factory.as_ref().is_some_and(|(_, _, pool_factory)| pool_factory.is_some()),
          );
          let pinned = (choice == FallbackExecutorChoice::Pinned)
            .then(|| pinned_factory.map(|factory| (terminal.to_string(), factory)))
            .flatten();
          let fallback = match (choice, s.default_executor_factory.as_ref()) {
            | (FallbackExecutorChoice::OwnConfigOnPoolFactory, Some((_, _, Some(pool_factory)))) => {
              Some((terminal.to_string(), Arc::clone(pool_factory), own_settings.executor, throughput))
            },
            | (FallbackExecutorChoice::OwnConfigOnDefaultFactory, Some((default_factory, _, _))) => {
              Some((terminal.to_string(), Arc::clone(default_factory), own_settings.executor, throughput))
            },
            | (FallbackExecutorChoice::DefaultFactory, Some((default_factory, _, _))) => {
              Some((terminal.to_string(), Arc::clone(default_factory), None, throughput))
            },
            | _ => None,
          };
          let calling_thread = kind == Some(DispatcherKind::CallingThread);
          (pool, pinned, fallback, throughput, calling_thread)
        },
        | _ => (None, None, None, Throughput::new(MANUAL_THROUGHPUT), false),
      };
      (capacities, kind.into_owned(), pool, pinned, fallback, manual_throughput, calling_thread)
    });
    if let Some((id, factory)) = pinned {
      let system = self.root.root().address().system().to_string();
      let executor: Arc<dyn DispatcherExecutor> = Arc::from(factory.create_pinned(&alloc::format!("{system}-{id}")));
      let pool = self.manual.pool().expect("a system with a pinned dispatcher has pools");
      let slot = pool.add(executor);
      let place = Some((slot, Throughput::new(u32::MAX), true));
      let built =
        self.build_mailbox_for(capacities, kind, deferred, attached, place, RunLimits::new(Throughput::new(u32::MAX)));
      if built.is_err() {
        pool.remove(slot);
      }
      return built;
    }
    let place = match (pool, fallback) {
      | (Some((slot, throughput)), _) => Some((slot, throughput, false)),
      | (None, Some((id, factory, executor_config, throughput))) => {
        Some(self.ensure_fallback_pool(id, factory, executor_config, throughput))
      },
      | (None, None) => None,
    };
    let limits = if calling_thread {
      RunLimits::calling_thread()
    } else {
      RunLimits::new(place.map_or(manual_throughput, |(_, throughput, _)| throughput))
    };
    self.build_mailbox_for(capacities, kind, deferred, attached, place, limits)
  }

  /// Lazily creates and caches a shared executor for a configured dispatcher
  /// `id`, applying its own `executor_config` when set or inheriting the
  /// system's default executor factory (#1753, #1754, #2025).
  fn ensure_fallback_pool(
    &self,
    id: String,
    factory: Arc<dyn DispatcherExecutorFactory>,
    executor_config: Option<DispatcherExecutorConfig>,
    throughput: Throughput,
  ) -> PoolPlace {
    let system = self.root.root().address().system().to_string();
    let thread_name = alloc::format!("{system}-{id}");
    let executor: Arc<dyn DispatcherExecutor> = match executor_config {
      | Some(config) => Arc::from(factory.create_with_config(&thread_name, &config)),
      | None => Arc::from(factory.create(&thread_name)),
    };
    let pool = self.manual.pool().expect("a system with a default executor has pools");
    let slot = pool.add(executor);
    let (chosen, duplicate) = self.inner.with(|s| {
      if let Some(&existing) = s.pool_slots.get(&id) {
        (existing, true)
      } else {
        s.pool_slots.insert(id, (slot, throughput));
        ((slot, throughput), false)
      }
    });
    if duplicate {
      pool.remove(slot);
    }
    (chosen.0, chosen.1, false)
  }

  /// Builds a mailbox of `kind`. The queue of an `attached` actor is built
  /// later, in its guardian's turn ([`UnstartedQueue`]). The mailbox runs on
  /// the executor `pool` names, with its throughput, or by hand when it
  /// names none.
  fn build_mailbox_for(
    &self,
    mut capacities: (CapacityLimit, CapacityLimit),
    kind: MailboxKind,
    deferred: bool,
    attached: bool,
    pool: Option<PoolPlace>,
    limits: RunLimits,
  ) -> Result<BuiltMailbox, PanicPayload> {
    let bounded_capacity = match capacities.0 {
      | CapacityLimit::Limited(bound) => bound.get(),
      | CapacityLimit::Unlimited => DEFAULT_BOUNDED_MAILBOX_CAPACITY,
    };
    match &kind {
      | MailboxKind::Bounded | MailboxKind::BoundedDeque | MailboxKind::BoundedControlAware => {
        if capacities.0 == CapacityLimit::Unlimited {
          capacities.0 = CapacityLimit::from_count(DEFAULT_BOUNDED_MAILBOX_CAPACITY);
        }
      },
      | MailboxKind::Unbounded
      | MailboxKind::UnboundedDeque
      | MailboxKind::UnboundedControlAware
      | MailboxKind::Logger => {
        capacities.0 = CapacityLimit::Unlimited;
      },
      | MailboxKind::Custom(_, _) => {},
    }
    let is_logger_queue = matches!(kind, MailboxKind::Logger);
    let has_bounded_deque = matches!(
      kind,
      MailboxKind::Bounded | MailboxKind::BoundedDeque | MailboxKind::Custom(_, MailboxSemantics::BoundedDeque)
    );
    let control = Arc::clone(&self.control_messages);
    let build = move || Self::new_queue(&kind, bounded_capacity, &control);
    let (queue, unstarted) = if attached {
      let unstarted = Arc::new(UnstartedQueue::new(Box::new(build)));
      (Arc::clone(&unstarted) as Arc<dyn MessageQueue>, Some(unstarted))
    } else {
      (crate::kernel::execution_host::catch_unwind(build)?, None)
    };
    let mailbox =
      Mailbox::for_actor(queue, limits, &SpinLockFactory, Arc::downgrade(&self.manual), self.dead_letter_route());
    let mailbox = match unstarted {
      | Some(unstarted) => mailbox.with_unstarted_queue(unstarted),
      | None => mailbox,
    };
    let mailbox = match pool {
      | Some((slot, _, true)) => mailbox.with_pinned_slot(slot),
      | place => mailbox.with_pool_slot(place.map(|(slot, _, _)| slot)),
    };
    Ok((capacities, self.finish_mailbox(mailbox, deferred, is_logger_queue, has_bounded_deque)))
  }

  /// Builds the queue a mailbox of `kind` names. A queue factory of the
  /// user's may throw.
  fn new_queue(
    kind: &MailboxKind,
    bounded_capacity: usize,
    control: &Arc<LockCell<BTreeSet<core::any::TypeId>>>,
  ) -> Arc<dyn MessageQueue> {
    match kind {
      | MailboxKind::Unbounded | MailboxKind::UnboundedDeque => Arc::new(UnboundedQueue::new(&SpinLockFactory)),
      | MailboxKind::Bounded | MailboxKind::BoundedDeque => {
        Arc::new(BoundedQueue::new(bounded_capacity, &SpinLockFactory))
      },
      | MailboxKind::UnboundedControlAware => {
        let table = Arc::clone(control);
        Arc::new(ControlAwareQueue::new(
          move |message| table.with(|table| table.contains(&message.payload_type_id())),
          &SpinLockFactory,
        ))
      },
      | MailboxKind::BoundedControlAware => {
        let table = Arc::clone(control);
        Arc::new(BoundedControlAwareQueue::new(
          bounded_capacity,
          move |message| table.with(|table| table.contains(&message.payload_type_id())),
          &SpinLockFactory,
        ))
      },
      | MailboxKind::Logger => Arc::new(LoggerQueue::new(&SpinLockFactory)),
      | MailboxKind::Custom(factory, _) => factory.create_queue(&SpinLockFactory),
    }
  }

  /// Gives a new mailbox the routes and the reservation tracker of this
  /// system.
  fn finish_mailbox(
    &self,
    mailbox: Mailbox<ActorCell>,
    deferred: bool,
    is_logger_queue: bool,
    has_bounded_deque: bool,
  ) -> Arc<Mailbox<ActorCell>> {
    let weak_shared = self.self_shared();
    let refused_system_route: Arc<dyn Fn(SystemMessage, ActorRef) + Send + Sync> =
      Arc::new(move |message, recipient| {
        if let Some(shared) = weak_shared.upgrade() {
          shared.route_closed_system_message(message, recipient);
        } else {
          fallback_closed_system_message(message);
        }
      });
    let mailbox = mailbox
      .with_deferred_start(deferred)
      .with_reservations(Arc::clone(&self.reservations))
      .with_refused_system_route(refused_system_route)
      .with_logger_queue(is_logger_queue)
      .with_bounded_deque(has_bounded_deque);
    Arc::new(mailbox)
  }

  /// Builds the mailbox of an actor created through `origin`. An attached
  /// actor waits with an unstarted queue, and its guardian builds the queue
  /// its mailbox type names in its turn, as `newCell` does inside `point`
  /// (`RepointableActorRef.scala:112-121`).
  fn build_spawn_mailbox(
    &self,
    dispatcher: Option<&str>,
    mailbox_name: Option<&str>,
    requirement: Option<&MailboxRequirement>,
    origin: SpawnOrigin,
  ) -> Result<BuiltMailbox, PanicPayload> {
    if origin != SpawnOrigin::Attach {
      return self.build_actor_mailbox(dispatcher, mailbox_name, requirement, origin.is_deferred());
    }
    self.build_placed_mailbox(dispatcher, mailbox_name, requirement, true, true)
  }

  fn select_actor_mailbox<'a>(
    state: &'a ExecutorState,
    dispatcher: Option<&str>,
    mailbox_name: Option<&str>,
    actor_requirement: Option<&MailboxRequirement>,
  ) -> Result<(Cow<'a, MailboxKind>, (CapacityLimit, CapacityLimit)), String> {
    let settings = &state.dispatch_settings;
    let (capacity, stash_capacity) = settings
      .resolve_capacities_with_fallback(dispatcher, mailbox_name, |target| {
        Self::has_configured_dispatcher_in(state, target)
      })
      .map_err(|error| error.to_string())?;
    let dispatcher_kind = dispatcher.and_then(|name| match Self::resolve_dispatcher_id_in(state, name) {
      | DispatcherLookup::Configured(terminal) => settings.dispatcher_mailbox_kind(terminal),
      | _ => None,
    });
    let dispatcher_requirement = match Self::lookup_dispatcher_in(state, dispatcher) {
      | DispatcherLookup::Configured(terminal) => settings.dispatcher_mailbox_requirement(
        terminal,
        state.dispatchers.kind_of(terminal) == Some(DispatcherKind::Balancing),
      )?,
      | _ => None,
    };
    let (kind, capacity) =
      settings.select_mailbox(mailbox_name, dispatcher_kind, actor_requirement, dispatcher_requirement, capacity)?;
    Ok((kind, (capacity, stash_capacity)))
  }

  #[allow(clippy::too_many_arguments)]
  fn install_actor(
    &self,
    self_ref: ActorRef,
    mailbox: Arc<Mailbox<ActorCell>>,
    path: ActorPath,
    props: Props,
    parent: Option<ActorRef>,
    strategy: SupervisorStrategy,
    origin: SpawnOrigin,
    kind: ActorRefKind,
    require_unique_name: bool,
    capacities: (CapacityLimit, CapacityLimit),
  ) -> Result<ActorRef, ActorCreationError> {
    // A top-level actor is created without a parent handle; the user
    // guardian is the parent that creates it.
    let creator = parent.as_ref().unwrap_or_else(|| self.user_guardian());
    let self_ref = self_ref.with_kind(kind).with_parent(creator);
    let label = path.name().to_string();
    let parent_path = match parent.as_ref() {
      | Some(parent_ref) => parent_ref.path(),
      | None => path.parent(),
    };
    let deferred = origin.is_deferred();
    let parent_endpoint = parent.as_ref().and_then(ActorRef::mailbox_endpoint);
    if deferred {
      // Queue inherited suspends before a parent can see the child and send Resume.
      let inherited = parent_endpoint.map_or(0, |mailbox| mailbox.suspend_count());
      for _ in 0..inherited {
        mailbox.system_enqueue(SystemMessage::Suspend).ok();
      }
    }
    let log_class = props.actor_log_class();
    let cell = ActorCell::pending(self_ref.clone(), parent.clone(), props, capacities);
    #[cfg(feature = "test-support")]
    let cell = cell.with_strategy(strategy.clone());
    mailbox.put_back_cell(Box::new(cell));
    let mut entry = ActorEntry {
      self_ref: self_ref.clone(),
      mailbox: Arc::clone(&mailbox),
      log_class,
      supervision: None,
      restart_history: RestartHistory::new(),
      deferred_pool: None,
      child_names: ChildNames::default(),
    };
    if require_unique_name {
      if self.tree.try_insert_cell(&parent_path, label.clone(), self_ref.clone()).is_err() {
        drop(mailbox.close());
        return Err(InvalidActorNameException::name_taken(&label).into());
      }
    } else {
      self.tree.insert_cell(&parent_path, label.clone(), self_ref.clone());
    }
    let commit_result = self.inner.with(|s| {
      if self.is_terminated() {
        return Err(IllegalStateException::terminating());
      }
      if deferred && parent_endpoint.is_some_and(|mailbox| mailbox.is_closed()) {
        return Err(IllegalStateException::terminating());
      }
      if require_unique_name || deferred {
        if let Some(parent_ref) = parent.as_ref() {
          if let Some(parent_entry) = s.parent_entry(parent_ref) {
            if parent_entry.is_terminating() {
              s.hook_child_creation_refused = true;
              return Err(IllegalStateException::terminating());
            }
          } else {
            #[cfg(feature = "test-support")]
            let allow_live_unregistered_parent = deferred || kind == ActorRefKind::TestActor;
            #[cfg(not(feature = "test-support"))]
            let allow_live_unregistered_parent = deferred;
            if !allow_live_unregistered_parent
              || (!s.actors.contains_key(&parent_ref.key())
                && !s.function_refs.contains(parent_ref)
                && !self.is_guardian(parent_ref))
            {
              return Err(IllegalStateException::terminating());
            }
          }
        } else if s.lifecycle.is_down(Guardian::User)
          || (origin == SpawnOrigin::Attach && s.lifecycle.is_user_guardian_stopping())
        {
          return Err(IllegalStateException::terminating());
        }
      }
      if let Some(parent_ref) = parent.as_ref() {
        if s.parent_entry(parent_ref).is_none() {
          s.insert_parent_entry(ParentEntry::new(parent_ref.clone(), strategy.clone()));
        }
        if let Some(parent_entry) = s.parent_entry_mut(parent_ref) {
          let spawn_strategy = if origin == SpawnOrigin::Inherited { None } else { Some(strategy.clone()) };
          parent_entry.children.push(ChildRecord {
            name: label.clone(),
            child: self_ref.clone(),
            history: RestartHistory::new(),
            spawn_strategy,
          });
        }
      }
      if let Some(names) = s.entryless_child_names.remove(&self_ref.key()) {
        entry.child_names = names;
      }
      s.actors.insert(self_ref.key(), entry);
      Ok(parent.as_ref().and_then(|parent_ref| s.entry(parent_ref).map(|entry| Arc::clone(&entry.mailbox))))
    });
    let parent_mailbox = match commit_result {
      | Ok(parent_mailbox) => parent_mailbox,
      | Err(error) => {
        self.tree.remove_cell(&parent_path, &self_ref);
        drop(mailbox.close());
        return Err(error.into());
      },
    };
    if !deferred {
      // The inherited suspends are queued behind `Create` before the mailbox
      // is scheduled, as Pekko's `makeChild` suspends the child before
      // `actor.start()` (`dungeon/Children.scala:339-349`): a calling-thread
      // child runs on this thread at once, and must not take a message
      // before it is suspended (#259).
      mailbox.system_enqueue(SystemMessage::Create).ok();
      let parent_has_cell = parent_mailbox.is_some();
      if let Some(parent_mailbox) = parent_mailbox {
        let inherited = parent_mailbox.suspend_count();
        for _ in 0..inherited {
          mailbox.system_enqueue(SystemMessage::Suspend).ok();
        }
      }
      Mailbox::schedule(&mailbox);
      // Pekko's `ActorCell.init` sends the parent `Supervise` after `Create`.
      // The child's mailbox is already pointed, so the parent's turn only logs
      // it; a guardian has no turn and logs it here.
      match parent {
        | Some(parent) if parent_has_cell => {
          self.send_system(&parent, SystemMessage::Supervise { child: self_ref.clone() });
        },
        | _ => {
          if let Some(guardian) = self.guardian_at(&parent_path) {
            self.publish_now_supervising(&guardian, &self_ref);
          }
        },
      }
    }
    Ok(self_ref)
  }

  /// Ensures `parent` has a parent table entry before its constructor runs so
  /// `ActorContext::actor_of` can create children during construction.
  pub(crate) fn ensure_parent_entry(&self, parent: ActorRef) {
    self.inner.with(|s| {
      if s.parent_entry(&parent).is_none() {
        s.insert_parent_entry(ParentEntry::new(parent, SupervisorStrategy::default_strategy()));
      }
    });
  }

  /// Records the strategy `parent` applies to the children it starts.
  pub(crate) fn register_parent_strategy(&self, parent: ActorRef, strategy: SupervisorStrategy) {
    self.require_restart_clock(&strategy);
    let previous = self.inner.with(|s| match s.parent_entry_mut(&parent) {
      | Some(entry) => Some(core::mem::replace(&mut entry.strategy, strategy)),
      | None => {
        s.insert_parent_entry(ParentEntry::new(parent, strategy));
        None
      },
    });
    drop(previous);
  }

  /// Starts a named child of `parent` under the parent's strategy.
  pub(crate) fn spawn_named_child(
    &self,
    parent: &ActorRef,
    props: Props,
    name: &str,
  ) -> Result<ActorRef, ActorCreationError> {
    // The user guardian keeps no table of its own for the actor handle it
    // is, so a named child it starts is a top-level actor and goes through
    // the top-level entry point. A guardian that is stopping, or that is
    // already down, refuses the child as `attachChild` does; the refusal is
    // recorded so a child-terminated hook that tried it fails the guardian.
    // A provided guardian is a cell with a table of its own.
    if self.builtin_user_guardian() == Some(parent) {
      let user_down = self.inner.with(|s| s.lifecycle.is_down(Guardian::User));
      if self.is_terminated() || user_down {
        self.inner.with(|s| s.hook_child_creation_refused = true);
        return Err(IllegalStateException::terminating().into());
      }
      let guardian_strategy = self.inner.with(|s| s.guardian_strategy.clone());
      self.require_restart_clock(&guardian_strategy);
      return self.try_spawn_user(props, Some(name));
    }
    let Some(strategy) = self.inner.with(|s| s.parent_entry(parent).map(|entry| entry.strategy.clone())) else {
      return Err(IllegalStateException::terminating().into());
    };
    self.spawn_named_child_under(parent, props, name, strategy, SpawnOrigin::Inherited)
  }

  /// Starts a named child once the checks shared by every named entry pass.
  fn spawn_named_child_under(
    &self,
    parent: &ActorRef,
    props: Props,
    name: &str,
    strategy: SupervisorStrategy,
    origin: SpawnOrigin,
  ) -> Result<ActorRef, ActorCreationError> {
    let (has_entry, parent_terminating, name_taken_in_parent) = self.inner.with(|s| match s.parent_entry(parent) {
      | Some(entry) => (true, entry.is_terminating(), entry.children.has_name(name)),
      | None => (false, false, false),
    });
    if !has_entry && !origin.is_deferred() {
      return Err(IllegalStateException::terminating().into());
    }
    if self.is_terminated() || parent_terminating {
      self.inner.with(|s| s.hook_child_creation_refused = true);
      return Err(IllegalStateException::terminating().into());
    }
    validate_actor_name(name)?;
    if name_taken_in_parent || self.tree.has_child_name(&parent.path(), name) {
      return Err(InvalidActorNameException::name_taken(name).into());
    }
    let path = parent.path().with_child(name);
    let props = self.deployed_props(props, &path);
    if !origin.is_deferred() {
      self.verify_configuration(&props, &path)?;
    }
    self.require_restart_clock(&strategy);
    if props.has_router() {
      return self.try_spawn_router(props, path, Some(parent.clone()), strategy, origin, true);
    }
    self.try_spawn_at(props, path, Some(parent.clone()), strategy, origin, ActorRefKind::Child, true)
  }

  /// Starts a child for a caller that only holds a non-owning handle and
  /// wants a refusal as a value.
  pub(crate) fn try_spawn_child_from_weak(
    &self,
    parent: &ActorRef,
    props: Props,
    name: Option<&str>,
    strategy: SupervisorStrategy,
  ) -> Result<ActorRef, ActorCreationError> {
    if let Some(name) = name {
      validate_actor_name(name)?;
    }
    if self.is_terminated() {
      return Err(IllegalStateException::terminating().into());
    }
    if self.is_guardian(parent) {
      if self.guardian_is_down(parent) {
        return Err(IllegalStateException::terminating().into());
      }
      if self.builtin_user_guardian() == Some(parent) {
        let guardian_strategy = self.inner.with(|s| s.guardian_strategy.clone());
        self.require_restart_clock(&guardian_strategy);
      }
    }
    let parent_check = self.inner.with(|s| match s.parent_entry(parent) {
      | Some(entry) => {
        if entry.is_terminating() {
          Some(Err(IllegalStateException::terminating().into()))
        } else if let Some(name) = name {
          if entry.children.has_name(name) {
            Some(Err(InvalidActorNameException::name_taken(name).into()))
          } else {
            Some(Ok(()))
          }
        } else {
          Some(Ok(()))
        }
      },
      | None => None,
    });
    match parent_check {
      | Some(Err(error)) => return Err(error),
      | Some(Ok(())) => {},
      | None => {
        if !self.is_live(parent) && !self.is_guardian(parent) {
          return Err(IllegalStateException::terminating().into());
        }
      },
    }
    if parent == self.user_guardian() || parent == &self.system_guardian {
      if let Some(name) = name {
        if self.tree.has_child_name(&parent.path(), name) {
          return Err(InvalidActorNameException::name_taken(name).into());
        }
      }
    }
    // A guardian without a cell attaches the child as `attachChild` does
    // (`async = true`, `dungeon/Children.scala:63-66`): the handle returns at
    // once and the guardian starts the child in its own turn.
    let attached_to = if self.builtin_user_guardian() == Some(parent) || parent == &self.system_guardian {
      Some(parent.clone())
    } else {
      None
    };
    let origin = if attached_to.is_some() { SpawnOrigin::Attach } else { SpawnOrigin::External };
    let child = match name {
      | Some(name) => {
        let path = parent.path().with_child(name);
        let props = self.deployed_props(props, &path);
        self.verify_configuration(&props, &path)?;
        self.spawn_named_child_under(parent, props, name, strategy, origin)?
      },
      | None => self.try_spawn_child_with_origin(parent, props, None, strategy, origin)?,
    };
    if let Some(guardian) = attached_to {
      if guardian == self.system_guardian {
        self.manual.enqueue_system_supervise(ManualTask::SystemGuardianSupervise(child.clone()), guardian.key());
      } else {
        self.manual.enqueue_user_supervise(ManualTask::UserGuardianSupervise(child.clone()));
      }
    } else if parent.mailbox_endpoint().is_some() {
      self.send_system(parent, SystemMessage::Supervise { child: child.clone() });
    } else {
      self.point_child(child.key());
      if self.is_guardian(parent) {
        self.publish_now_supervising(parent, &child);
      }
    }
    Ok(child)
  }

  /// Starts a named actor below `/system`, as `systemActorOf` attaches a
  /// child to the system guardian (`ActorSystem.scala:941-942`). The system
  /// guardian supervises it with the default strategy, as Pekko's
  /// `systemGuardianStrategy` does (`ActorRefProvider.scala:539`).
  pub(crate) fn try_spawn_system_actor(&self, props: Props, name: &str) -> Result<ActorRef, ActorCreationError> {
    let system_guardian = self.system_guardian.clone();
    self.try_spawn_child_from_weak(&system_guardian, props, Some(name), SupervisorStrategy::default_strategy())
  }

  /// Starts an actor a test wraps, attaching `handle` to its cell.
  #[cfg(feature = "test-support")]
  pub(crate) fn try_spawn_test_actor(
    &self,
    supervisor: Option<&ActorRef>,
    props: Props,
    name: Option<&str>,
    handle: ActorHandle,
  ) -> Result<ActorRef, ActorCreationError> {
    // A calling-thread actor starts once it is registered with its handle,
    // on this thread, as `CallingThreadDispatcher.register` runs the queue
    // after `super.register` (`CallingThreadDispatcher.scala:183-191`, #259).
    // Only a calling-thread test actor holds the runs back: another test
    // actor's sends run as they would without the spawn. The hold covers
    // every calling-thread mailbox of the system, so a send to another one
    // from inside the spawn returns before it is handled, where Pekko's
    // `dispatch` runs it on the sender's thread
    // (`CallingThreadDispatcher.scala:232-246`): a temporary difference,
    // #1831.
    let (weak_gate, calling_thread) = self.inner.with(|s| {
      (s.self_handle.clone(), Self::dispatcher_kind_in(s, props.dispatcher()) == Some(DispatcherKind::CallingThread))
    });
    let weak_gate = weak_gate.filter(|_| calling_thread);
    let gate = weak_gate.as_ref().and_then(Weak::upgrade);
    let mut hold = gate.as_deref().map(|gate| ParkedRunsHold::new(self, gate));
    let spawned = self.try_spawn_registered_test_actor(supervisor, props, name, handle);
    if let (Some(hold), Some(weak_gate)) = (hold.as_mut(), weak_gate.as_ref()) {
      hold.run_parked(weak_gate);
    }
    drop(hold);
    spawned
  }

  /// Takes the runs parked while calling-thread runs were held back, once no
  /// spawn holds them back any more. The check and the take share one lock
  /// with the parking (`run_on_calling_thread`).
  #[cfg(feature = "test-support")]
  fn take_parked_calling_thread_runs(&self, gate: &GatedExecutor) -> Vec<MailboxRun<ActorCell>> {
    self.inner.with(|s| {
      if gate.calling_thread_runs_held() {
        Vec::new()
      } else {
        core::mem::take(&mut s.held_calling_thread_runs)
      }
    })
  }

  /// Spawns the test actor of [`try_spawn_test_actor`](Self::try_spawn_test_actor)
  /// and attaches its handle.
  #[cfg(feature = "test-support")]
  fn try_spawn_registered_test_actor(
    &self,
    supervisor: Option<&ActorRef>,
    props: Props,
    name: Option<&str>,
    handle: ActorHandle,
  ) -> Result<ActorRef, ActorCreationError> {
    if let Some(name) = name {
      validate_actor_name(name)?;
    }
    if self.is_terminated() {
      return Err(IllegalStateException::terminating().into());
    }
    let parent = supervisor.cloned().unwrap_or_else(|| self.user_guardian().clone());
    // A provided guardian is a cell, so a test actor below it is an
    // ordinary child, as `TestActorRef` takes `system.guardian` as its
    // supervisor (`TestActorRef.scala:176`).
    let builtin_parent = self.builtin_user_guardian() == Some(&parent);
    if builtin_parent {
      let (down, guardian_strategy) =
        self.inner.with(|s| (s.lifecycle.is_down(Guardian::User), s.guardian_strategy.clone()));
      if down {
        return Err(IllegalStateException::terminating().into());
      }
      self.require_restart_clock(&guardian_strategy);
    }
    let dispatcher_kind = self.inner.with(|s| Self::dispatcher_kind_in(s, props.dispatcher()));
    if builtin_parent {
      let label = match name {
        | Some(name) => name.to_string(),
        | None => ChildNames::test_actor_name(next_test_actor_number()),
      };
      let path = self.root.with_child("user").with_child(&label);
      if name.is_some() && self.tree.has_child_name(&self.user_guardian().path(), &label) {
        return Err(InvalidActorNameException::name_taken(&label).into());
      }
      self.verify_configuration(&props, &path)?;
      handle.set_dispatcher_kind(dispatcher_kind);
      handle.set_dead_letters(self.dead_letters());
      let child = self.try_spawn_at(
        props,
        path,
        None,
        SupervisorStrategy::default_strategy(),
        SpawnOrigin::Explicit,
        ActorRefKind::TestActor,
        name.is_some(),
      )?;
      self.attach_test_handle(&child, handle);
      return Ok(child);
    }
    let parent_check = self.inner.with(|s| match s.parent_entry(&parent) {
      | Some(entry) => {
        if entry.is_terminating() {
          Some(Err(IllegalStateException::terminating().into()))
        } else if let Some(name) = name {
          if entry.children.has_name(name) {
            Some(Err(InvalidActorNameException::name_taken(name).into()))
          } else {
            Some(Ok(()))
          }
        } else {
          Some(Ok(()))
        }
      },
      | None => None,
    });
    match parent_check {
      | Some(Err(error)) => return Err(error),
      | Some(Ok(())) => {},
      | None => {
        if !self.is_live(&parent) && !self.is_guardian(&parent) {
          return Err(IllegalStateException::terminating().into());
        }
      },
    }
    if self.is_terminating(&parent) {
      return Err(IllegalStateException::terminating().into());
    }
    let (is_function_ref, existing_strategy) = self
      .inner
      .with(|s| (s.function_refs.contains(&parent), s.parent_entry(&parent).map(|entry| entry.strategy.clone())));
    let (strategy, origin) = if is_function_ref {
      match existing_strategy {
        | Some(strategy) => (strategy, SpawnOrigin::Inherited),
        | None => (SupervisorStrategy::default_strategy(), SpawnOrigin::Explicit),
      }
    } else {
      // A provided guardian is started with the system, as Pekko's
      // `LocalActorRef` is, so only an unstarted top-level actor is refused
      // (`TestActorRef.scala:37-41` refuses only a `RepointableActorRef`).
      let provided_guardian = self.has_provided_user_guardian() && &parent == self.user_guardian();
      if let Some(created) = self.mailbox_of(&parent).and_then(|mailbox| mailbox.cell_is_created()) {
        assert!(created || self.is_running(&parent) || provided_guardian, "cannot attach a TestActor to an unstarted top-level actor, ensure that it is started by sending a message and observing the reply");
      }
      let strategy = match existing_strategy {
        | Some(strategy) => strategy,
        | None => self
          .mailbox_of(&parent)
          .and_then(|mailbox| mailbox.cell_strategy())
          .unwrap_or_else(SupervisorStrategy::default_strategy),
      };
      (strategy, SpawnOrigin::Inherited)
    };
    let path = match name {
      | Some(name) => parent.path().with_child(name),
      | None => parent.path().with_child("$generated"),
    };
    self.verify_configuration(&props, &path)?;
    handle.set_dispatcher_kind(dispatcher_kind);
    handle.set_dead_letters(self.dead_letters());
    let label = match name {
      | Some(name) => name.to_string(),
      | None => ChildNames::test_actor_name(next_test_actor_number()),
    };
    let path = parent.path().with_child(&label);
    let child =
      self.try_spawn_at(props, path, Some(parent), strategy, origin, ActorRefKind::TestActor, name.is_some())?;
    self.attach_test_handle(&child, handle);
    Ok(child)
  }

  /// Attaches `handle` to the cell of `child`, which `spawn_at` has
  /// just put into its mailbox.
  #[cfg(feature = "test-support")]
  fn attach_test_handle(&self, child: &ActorRef, handle: ActorHandle) {
    let refused = match self.mailbox_of(child) {
      | Some(mailbox) => mailbox.attach_handle(handle),
      | None => Some(handle),
    };
    drop(refused);
  }

  /// Runs `target`'s behaviour once with `message`, outside its mailbox.
  #[cfg(feature = "test-support")]
  pub(crate) fn receive_directly(&self, target: &ActorRef, message: Message, sender: ActorRef) -> RunOutcome {
    let in_run = InRunGuard::enter(self);
    let outcome = self.receive_directly_in_run(target, message, sender);
    let ready = in_run.finish();
    self.settle_after_run();
    if ready && !self.is_terminated() {
      self.manual.notify();
    }
    outcome
  }

  /// Hands `message` to the actor of `target` on the calling thread, counted
  /// as a run so that a run nested in its `receive` leaves the end of the
  /// system to this call.
  #[cfg(feature = "test-support")]
  fn receive_directly_in_run(&self, target: &ActorRef, message: Message, sender: ActorRef) -> RunOutcome {
    assert!(!self.is_actor_terminated(target), "underlying actor is terminated");
    let mailbox = self.mailbox_of(target);
    let Some(AcquireCell::Acquired(cell)) = mailbox.as_ref().map(|mailbox| mailbox.acquire_cell_for_run()) else {
      panic!("cannot receive directly while the actor cell is outside its mailbox");
    };
    self.receive_taken(target, mailbox, cell, message, sender)
  }

  /// Takes an existing instance while its mailbox is suspended. This includes
  /// a stop or restart waiting for children. The normal mailbox turn keeps
  /// ownership of a cell that cannot take a direct call.
  #[cfg(feature = "test-support")]
  fn take_suspended_cell(&self, target: &ActorRef) -> Option<(Arc<Mailbox<ActorCell>>, Box<ActorCell>)> {
    let mailbox = self.mailbox_of(target)?;
    if !mailbox.is_suspended() || mailbox.cell_is_created() != Some(true) {
      return None;
    }
    let AcquireCell::Acquired(cell) = mailbox.acquire_cell_for_run() else {
      return None;
    };
    if mailbox.is_suspended() && cell.is_created() {
      return Some((mailbox, cell));
    }
    drop(mailbox.release_cell(cell));
    None
  }

  /// Runs the behaviour of the taken `cell` once with `message` and puts
  /// the cell back. A failure is returned instead of reaching the
  /// supervisor.
  #[cfg(feature = "test-support")]
  fn receive_taken(
    &self,
    target: &ActorRef,
    mailbox: Option<Arc<Mailbox<ActorCell>>>,
    mut cell: Box<ActorCell>,
    message: Message,
    sender: ActorRef,
  ) -> RunOutcome {
    let fatal = FatalOnUnwind::new(self);
    if !cell.is_created() {
      if let Some(mailbox) = &mailbox {
        self.handle_create(&mut cell, mailbox);
      }
      if !cell.is_created() {
        if let Some(mailbox) = &mailbox {
          drop(mailbox.release_cell(cell));
        }
        fatal.disarm();
        self.finish_run();
        return RunOutcome::Failed {
          message: Some("the actor failed to start".to_string()),
          cause_type: core::any::type_name::<ActorInitializationException>(),
          payload: None,
        };
      }
    }
    let catcher = self.inner.with(|s| s.catcher.clone());
    let frame = self.enter_frame(target);
    let (outcome, _sender, death_pact) = cell.receive(self, message, sender, catcher.as_deref());
    let outcome = match (outcome, death_pact) {
      | (RunOutcome::Failed { .. }, Some(exception)) => RunOutcome::Failed {
        message: Some(String::from(exception.message())),
        cause_type: core::any::type_name::<DeathPactException>(),
        payload: Some(Box::new(exception)),
      },
      | (outcome, _) => outcome,
    };
    drop(frame);
    if let Some(mailbox) = &mailbox {
      // A direct call on a suspended instance leaves supervision and
      // child termination messages queued for the actor's mailbox turn.
      let kind = cell.handle().and_then(ActorHandle::dispatcher_kind);
      let run_calling_thread =
        kind == Some(DispatcherKind::CallingThread) && !mailbox.is_suspended() && !self.is_waiting(target);
      if run_calling_thread {
        let mut env = self.shared_arc();
        mailbox.process_all_system_messages(&mut cell, &mut env);
      }
      drop(mailbox.release_cell(cell));
      if run_calling_thread {
        Mailbox::schedule(mailbox);
      }
    }
    fatal.disarm();
    self.finish_run();
    outcome
  }

  /// Reads `target`'s retained instance into its handle while the actor
  /// waits for its parent's decision on a failure, as Pekko's
  /// `underlyingActor` returns the failed instance without a turn of
  /// the parent. Two more held instances are read the same way: an
  /// actor below a failed ancestor that waits for a decision, which the
  /// ancestor's failure suspends with the whole subtree, and a suspended
  /// actor whose restart failed fatally, which keeps the fresh instance.
  /// Answers `true` only when it wrote the handle, and `false`, reading
  /// nothing, when neither the actor nor an ancestor awaits a decision,
  /// the actor has no instance or no test handle, or a run has its cell
  /// out; the caller then reads through a probe. The read sends no probe, fires no timer
  /// and leaves the receive timeout deadline alone.
  #[cfg(feature = "test-support")]
  pub(crate) fn read_failed_directly(&self, target: &ActorRef) -> bool {
    let Some(mailbox) = self.mailbox_of(target) else {
      return false;
    };
    let Some((own, parent)) = mailbox.cell_failure_decision() else {
      return false;
    };
    // A failure suspends the whole subtree below the failed actor and keeps
    // its instances until the decision. The ancestors' cells are read
    // outside this actor's gate lock.
    let parent_held = || self.ancestor_awaits_failure_decision(parent.clone());
    if !own && !parent_held() {
      return false;
    }
    // The gate is read again on the taken cell: a run may have handled
    // the decision between the two locks.
    let AcquireCell::Acquired(cell) = mailbox.acquire_cell_for_run() else {
      return false;
    };
    let held = mailbox.awaits_failure_decision(&cell) || (cell.is_created() && parent_held());
    let Some(handle) = cell.handle().filter(|_| held) else {
      drop(mailbox.release_cell(cell));
      return false;
    };
    let fatal = FatalOnUnwind::new(self);
    let snapshot = self.caught_probe_snapshot(&cell);
    handle.note_read(snapshot, self.receive_timeout_setting(target.key()));
    drop(mailbox.release_cell(cell));
    fatal.disarm();
    true
  }

  /// Returns whether the nearest ancestor from `parent` upwards that has
  /// recorded a failure waits for its own parent's decision with its
  /// instance in place, not for children it stops. An ancestor whose
  /// cell a run has out ends the search with `false`.
  #[cfg(feature = "test-support")]
  fn ancestor_awaits_failure_decision(&self, parent: Option<ActorRef>) -> bool {
    let mut next = parent;
    while let Some(actor) = next {
      let Some(mailbox) = self.mailbox_of(&actor) else {
        return false;
      };
      let Some((failed, parent)) = mailbox.cell_failure_decision() else {
        return false;
      };
      if failed {
        return !self.is_waiting(&actor);
      }
      next = parent;
    }
    false
  }

  /// Runs one synchronous `set_state` request on `target` and settles
  /// its result in this borrow.
  #[cfg(feature = "test-support")]
  pub(crate) fn receive_sync_set_state(
    &self,
    target: &ActorRef,
    ack: &portable_atomic::AtomicBool,
    message: Message,
    reply: Arc<LockCell<SyncSetStateReply>>,
  ) -> Result<Option<Duration>, String> {
    if self.is_actor_terminated(target) {
      return Err(String::from("underlying actor is terminated"));
    }
    if !ack.load(portable_atomic::Ordering::Acquire) {
      return Err(String::from("the machine did not acknowledge what was sent before this call"));
    }
    let sender = self.dead_letters();
    let sync_frame = self.enter_sync_frame(target.key());
    let outcome = self.receive_directly(target, message, sender);
    self.settle_sync_set_state(target, sync_frame, outcome, &reply)
  }

  /// Runs `set_state` on the suspended machine's retained instance, as
  /// Pekko's `TestFSMRef.setState` applies it on `underlyingActor`. A failure
  /// goes to the caller. Returns the untouched request when there is no
  /// suspended instance available, so the caller can use the mailbox probe.
  #[cfg(feature = "test-support")]
  pub(crate) fn receive_sync_set_state_on_suspended(
    &self,
    target: &ActorRef,
    message: Message,
    reply: Arc<LockCell<SyncSetStateReply>>,
  ) -> Result<Result<Option<Duration>, String>, Message> {
    if self.is_actor_terminated(target) {
      return Ok(Err(String::from("underlying actor is terminated")));
    }
    let Some((mailbox, cell)) = self.take_suspended_cell(target) else {
      return Err(message);
    };
    let sender = self.dead_letters();
    let sync_frame = self.enter_sync_frame(target.key());
    let outcome = self.receive_taken(target, Some(mailbox), cell, message, sender);
    Ok(self.settle_sync_set_state(target, sync_frame, outcome, &reply))
  }

  /// Settles a synchronous `set_state` request from its run's outcome,
  /// its frame and its own reply slot.
  #[cfg(feature = "test-support")]
  fn settle_sync_set_state(
    &self,
    target: &ActorRef,
    sync_frame: SyncFrameGuard<'_>,
    outcome: RunOutcome,
    reply: &LockCell<SyncSetStateReply>,
  ) -> Result<Option<Duration>, String> {
    let frame_stopped = sync_frame.finish();
    if let RunOutcome::Failed { message, .. } = outcome {
      return Err(message.unwrap_or_default());
    }
    let reply = reply.with(|reply| reply.clone());
    match reply {
      | SyncSetStateReply::Failed(message) => Err(message),
      // Pekko's setState with an explicit stop reason returns normally.
      | SyncSetStateReply::Stopped => Ok(None),
      | _ if frame_stopped || self.is_actor_terminated(target) => Err(String::from("underlying actor is terminated")),
      | SyncSetStateReply::Processed(over) => Ok(over),
      | SyncSetStateReply::Unprocessed => Err(String::from("the machine did not carry out the synchronous set_state")),
    }
  }

  /// Marks the start of one synchronous `set_state` frame for `target`.
  #[cfg(feature = "test-support")]
  fn enter_sync_frame(&self, target: ActorKey) -> SyncFrameGuard<'_> {
    let id = self.inner.with(|s| {
      s.sync_frame_seq = s.sync_frame_seq.wrapping_add(1);
      let id = s.sync_frame_seq;
      s.sync_frames.push(SyncFrameEntry { id, target, stopped: false });
      id
    });
    SyncFrameGuard { shared: self, id, finished: false }
  }

  /// Marks the start of one actor execution frame.
  fn enter_frame(&self, target: &ActorRef) -> FrameGuard<'_> {
    let key = target.key();
    self.inner.with(|s| s.running.push(key));
    FrameGuard { shared: self, key }
  }

  /// Marks the end of one actor execution frame for `key`.
  fn exit_frame(&self, key: ActorKey) {
    self.inner.with(|s| {
      if let Some(position) = s.running.iter().rposition(|&held| held == key) {
        s.running.remove(position);
      }
    });
  }

  /// Returns whether `target` runs a frame: its cell is out of its mailbox
  /// while it handles a message or runs a hook.
  #[cfg(feature = "test-support")]
  fn is_running(&self, target: &ActorRef) -> bool {
    let key = target.key();
    self.inner.with(|s| s.running.contains(&key))
  }

  /// Handles a system message in the run of `cell` (Pekko's
  /// `ActorCell.systemInvoke`).
  fn system_invoke(&self, cell: &mut ActorCell, mailbox: &Mailbox<ActorCell>, message: SystemMessage) {
    let self_ref = cell.self_ref();
    let mut queue: VecDeque<SystemMessage> = VecDeque::new();
    queue.push_back(message);
    while let Some(message) = queue.pop_front() {
      if self.should_stash(cell, mailbox, &message) {
        cell.push_system_stash(message);
        continue;
      }
      let before = self.stash_state(cell, mailbox);
      self.handle_system(cell, mailbox, message);
      if !self.has_entry(&self_ref) {
        // The actor has finished: what it had set aside dies with its
        // cell (Pekko's `clearFieldsForTermination` calls `unstashAll()`
        // and discards the result at `ActorCell.scala:742`). The rest of
        // the local replay queue still goes to dead letters, as Pekko's
        // `invokeAll` sends the remaining `todo` through
        // `sendAllToDeadLetters` (`ActorCell.scala:506-513, 550`).
        self.send_all_system_to_dead_letters(queue);
        return;
      }
      if self.stash_state(cell, mailbox) < before {
        let stashed = cell.drain_system_stash();
        for message in stashed.into_iter().rev() {
          queue.push_front(message);
        }
      }
    }
  }

  /// Sends every remaining system message of a terminated actor's local
  /// replay queue to dead letters in the order they came (Pekko's
  /// `ActorCell.sendAllToDeadLetters`, `ActorCell.scala:506-513`). Pekko
  /// has no sender in scope there, so each message reaches the dead letters
  /// handle as both sender and recipient.
  fn send_all_system_to_dead_letters(&self, mut messages: VecDeque<SystemMessage>) {
    let dead_letters = self.dead_letters.as_ref().clone();
    while let Some(message) = messages.pop_front() {
      self.route_drained_system_message(message, dead_letters.clone());
    }
  }

  /// Returns how much of its system queue `cell` must set aside.
  fn stash_state(&self, cell: &ActorCell, mailbox: &Mailbox<ActorCell>) -> u8 {
    let waits = self.inner.with(|s| s.parent_entry(&cell.self_ref()).is_some_and(ParentEntry::waits_for_children));
    if waits {
      2
    } else if mailbox.suspend_count() > 0 {
      1
    } else {
      0
    }
  }

  /// Returns whether `message` is set aside in the state `cell` is in.
  ///
  /// `Watch`, `Unwatch`, and `DeathWatchNotification` are never set aside:
  /// Pekko's versions implement neither `StashWhenFailed` nor
  /// `StashWhenWaitingForChildren`, so a suspended actor still takes them.
  fn should_stash(&self, cell: &ActorCell, mailbox: &Mailbox<ActorCell>, message: &SystemMessage) -> bool {
    match self.stash_state(cell, mailbox) {
      | 0 => false,
      | 1 => matches!(message, SystemMessage::Failed(_)),
      | _ => matches!(
        message,
        SystemMessage::Suspend
          | SystemMessage::Resume { .. }
          | SystemMessage::Recreate { .. }
          | SystemMessage::Failed(_)
      ),
    }
  }

  /// Handles one system message that the run of `cell` takes.
  fn handle_system(&self, cell: &mut ActorCell, mailbox: &Mailbox<ActorCell>, message: SystemMessage) {
    match message {
      | SystemMessage::Create => self.handle_create(cell, mailbox),
      | SystemMessage::Suspend => self.fault_suspend(cell, mailbox),
      | SystemMessage::Resume { cause } => self.fault_resume(cell, mailbox, cause),
      | SystemMessage::Recreate { cause } => self.fault_recreate(cell, mailbox, cause),
      | SystemMessage::Failed(failure) => self.handle_failed(cell, mailbox, *failure),
      | SystemMessage::Terminate => self.handle_terminate(cell, mailbox),
      | SystemMessage::Supervise { child } => self.handle_supervise(&cell.self_ref(), &child),
      | SystemMessage::Watch { watchee, watcher } => self.add_watcher(cell, watchee, watcher),
      | SystemMessage::Unwatch { watchee, watcher } => self.rem_watcher(cell, watchee, watcher),
      | SystemMessage::DeathWatchNotification { actor, existence_confirmed, address_terminated } => {
        self.watched_actor_terminated(cell, mailbox, actor, existence_confirmed, address_terminated);
      },
    }
  }

  fn handle_supervise(&self, parent: &ActorRef, child: &ActorRef) {
    if self.is_terminating(parent) {
      self.abort_unstarted_child(child.key());
    } else {
      self.point_child(child.key());
      self.publish_now_supervising(parent, child);
    }
  }

  /// Publishes `now supervising` for `parent` when lifecycle debugging is on
  /// (`ActorCell.supervise`).
  fn publish_now_supervising(&self, parent: &ActorRef, child: &ActorRef) {
    if self.is_debug_lifecycle() {
      self.publish_debug(parent, &alloc::format!("now supervising {child}"));
    }
  }

  fn point_child(&self, child: ActorKey) {
    let pending = self.inner.with(|s| {
      let entry = s.actors.get_mut(&child)?;
      Some((entry.self_ref.clone(), Arc::clone(&entry.mailbox), entry.deferred_pool.take()))
    });
    if let Some((child, mailbox, pool)) = pending {
      // The guardian builds the queue before it starts the head's routees,
      // as `newCell` runs before `cell.start()` (`RepointableActorRef.scala:112-131`).
      // A queue that throws leaves the actor a plain cell whose `Create`
      // fails (`initWithFailure`): a router head gets no routees and routes
      // nothing, so what is sent to it dies with it.
      let refused = |envelope: Envelope| {
        let (_, message, sender) = envelope.into_parts();
        self.route_undeliverable(message, sender, child.clone());
      };
      if let Some(failure) = mailbox.build_unstarted_queue(refused) {
        Self::hold_creation_failure(&mailbox, Some(failure));
        drop(pool);
        child.clear_routed_routees();
        Mailbox::point_and_enqueue_create(&mailbox);
        return;
      }
      match pool {
        | Some(DeferredPool::Prepared(pool, retry)) => {
          // A routee that the initial resize cannot create fails the head's
          // creation, as a queue that throws does. Keep the plan so a parent's
          // `Restart` retries pool initialization once the failed attempt's
          // children have stopped.
          if let Err(error) = self.start_pool_routees(&child, pool) {
            Self::hold_creation_failure(&mailbox, Some(Box::new(error)));
            child.clear_routed_routees();
            let displaced = self.inner.with(|s| match s.actors.get_mut(&child.key()) {
              | Some(entry) => entry.deferred_pool.replace(DeferredPool::Retry(retry)),
              | None => Some(DeferredPool::Retry(retry)),
            });
            drop(displaced);
            Mailbox::point_and_enqueue_create(&mailbox);
            return;
          }
        },
        | Some(DeferredPool::OnSupervise(plan)) => {
          let guardian = plan.guardian.clone();
          if let Err(error) = self.start_planned_pool(&child, *plan) {
            self.fail_guardian_for_routees(&guardian, &child, error);
            return;
          }
        },
        | Some(DeferredPool::Retry(plan)) => {
          let displaced = self.inner.with(|s| match s.actors.get_mut(&child.key()) {
            | Some(entry) => entry.deferred_pool.replace(DeferredPool::Retry(plan)),
            | None => Some(DeferredPool::Retry(plan)),
          });
          drop(displaced);
        },
        | None => {},
      }
      child.open_routing_if_empty();
      Mailbox::point_and_enqueue_create(&mailbox);
    }
  }

  /// Prepares and starts the first routees of an attached pool in its
  /// guardian's turn, with the deployment for each routee's path applied.
  fn start_planned_pool(&self, head: &ActorRef, plan: PoolPlan) -> Result<(), ConfigurationException> {
    let PoolPlan { endpoint, props, head_dispatcher, routee_props, count, .. } = plan;
    let routees = self.prepare_pool_routees(&head.path(), &props, &head_dispatcher, &routee_props, count)?;
    let problem = Self::router_queue_problem(&head.path(), &props);
    self.start_pool_routees(head, PoolRoutees { endpoint, routees, routee_props: Box::new(routee_props), problem })
  }

  /// Fails `guardian` for a routee of an attached pool that was refused:
  /// Pekko's `RoutedActorCell.start` throws outside the `catchFailures` of
  /// `point`, so the guardian's `systemInvoke` fails and the root guardian
  /// stops it (`RepointableActorRef.scala:112-131`,
  /// `ActorRefProvider.scala:525-529`). The head never started, so it is
  /// released as unstarted before the guardian stops.
  fn fail_guardian_for_routees(&self, guardian: &ActorRef, head: &ActorRef, error: ConfigurationException) {
    self.abort_unstarted_child(head.key());
    let message = error.to_string();
    let cause = ErrorCause::from_payload(Box::new(error));
    self.guardian_failed(guardian, CONFIGURATION_CAUSE, Some(&message), Some(cause));
  }

  /// Releases a child whose parent stopped before processing `Supervise`.
  fn abort_unstarted_child(&self, child: ActorKey) {
    let entry = self.inner.with(|s| {
      s.actors.get(&child).filter(|entry| !entry.mailbox.is_started())?;
      s.actors.remove(&child)
    });
    let Some(mut entry) = entry else {
      return;
    };
    if let Some(DeferredPool::Prepared(pool, _)) = entry.deferred_pool.take() {
      for routee in pool.routees {
        drop(routee.mailbox.1.close());
      }
    }
    let child = &entry.self_ref;
    let mut drain = entry.mailbox.close();
    let parent = drain.cell.as_ref().and_then(|cell| cell.parent());
    if let Some(parent) = parent {
      let removed = self.inner.with(|s| s.parent_entry_mut(&parent).and_then(|entry| entry.remove_child(child)));
      drop(removed);
    }
    self.tree.remove_cell(&child.path().parent(), child);
    child.clear_routed_routees();
    drop(self.notify_function_watchers(child, false, false));
    if let Some(mut cell) = drain.cell.take() {
      self.unwatch_watched_actors(&mut cell);
    }
    for message in drain.system {
      self.route_drained_system_message(message, child.clone());
    }
    self.publish_envelopes_to_dead_letters(drain.messages, child);
    self.run_termination_callbacks(child);
    self.check_guardian_branch_progress();
  }

  /// Handles `Watch` in the run of `cell` (Pekko's `DeathWatch.addWatcher`).
  fn add_watcher(&self, cell: &mut ActorCell, watchee: ActorRef, watcher: ActorRef) {
    let self_ref = cell.self_ref();
    let watchee_self = watchee == self_ref;
    let watcher_self = watcher == self_ref;
    if watchee_self && !watcher_self {
      let previous = cell.death_watch_mut().insert_watched_by(watcher.watch_key(), watcher.clone());
      if previous.is_none() && self.is_debug_lifecycle() {
        self.publish_debug(&self_ref, &alloc::format!("now watched by {watcher}"));
      }
    } else if !watchee_self && watcher_self {
      self.cell_watch(cell, &watchee);
    }
  }

  /// Handles `Unwatch` in the run of `cell` (Pekko's `DeathWatch.remWatcher`).
  fn rem_watcher(&self, cell: &mut ActorCell, watchee: ActorRef, watcher: ActorRef) {
    let self_ref = cell.self_ref();
    let watchee_self = watchee == self_ref;
    let watcher_self = watcher == self_ref;
    if watchee_self && !watcher_self {
      let removed = cell.death_watch_mut().remove_watched_by(&watcher.watch_key());
      if removed.is_some() && self.is_debug_lifecycle() {
        self.publish_debug(&self_ref, &alloc::format!("no longer watched by {watcher}"));
      }
    } else if !watchee_self && watcher_self {
      self.cell_unwatch(cell, &watchee);
    }
  }

  /// Registers `cell` as a watcher of `watchee` and sends the `Watch`.
  ///
  /// # Panics
  ///
  /// Panics, as Pekko's `checkWatchingSame` throws, when `cell` already
  /// watches `watchee` with a custom notice.
  fn cell_watch(&self, cell: &mut ActorCell, watchee: &ActorRef) {
    let self_ref = cell.self_ref();
    if watchee == &self_ref {
      return;
    }
    let key = watchee.watch_key();
    if let Some((_, previous)) = cell.death_watch_mut().watching_entry(&key) {
      WatchNotice::check_watching_same(&self_ref, watchee, previous.as_ref(), None);
      return;
    }
    cell.death_watch_mut().insert_watching(key, watchee.clone(), None);
    self.send_system_message(watchee, SystemMessage::Watch { watchee: watchee.clone(), watcher: self_ref });
  }

  /// Removes `cell`'s watch on `watchee` and sends the `Unwatch`.
  fn cell_unwatch(&self, cell: &mut ActorCell, watchee: &ActorRef) {
    let self_ref = cell.self_ref();
    let key = watchee.watch_key();
    let watching = (watchee != &self_ref).then(|| cell.death_watch_mut().remove_watching(&key)).flatten();
    let notice = cell.death_watch_mut().take_terminated(&key);
    self.account_for_removed_notice(notice.as_ref());
    if watching.is_some() {
      self.send_system_message(watchee, SystemMessage::Unwatch { watchee: watchee.clone(), watcher: self_ref });
    }
  }

  /// Handles `DeathWatchNotification` while the caller owns the cell.
  /// The current mailbox run can deliver accepted notices. A CallingThread
  /// direct receive schedules them after returning the cell.
  fn watched_actor_terminated(
    &self,
    cell: &mut ActorCell,
    mailbox: &Mailbox<ActorCell>,
    actor: ActorRef,
    existence_confirmed: bool,
    address_terminated: bool,
  ) {
    let self_ref = cell.self_ref();
    self.manual.dec_pending_dwms();
    let key = actor.watch_key();
    if let Some((_, mut custom)) = cell.death_watch_mut().remove_watching(&key) {
      if !self.is_terminating(&self_ref) {
        let notice = Terminated::new(actor.clone(), existence_confirmed, address_terminated);
        let envelope = Envelope::without_recipient(Message::new(notice), actor.clone());
        match mailbox.enqueue(envelope) {
          | Ok(()) => {
            if cell.death_watch_mut().queue_terminated(key, &mut custom) {
              self.queued_notices.fetch_add(1, Ordering::Relaxed);
            }
          },
          | Err(refused) => {
            if !mailbox.is_closed() {
              cell.death_watch_mut().retain_rejected(key, &mut custom);
            }
            mailbox.route_refused(refused.with_recipient(self_ref.clone()));
          },
        }
      }
    }
    if self.is_child_in_table(&self_ref, &actor) {
      self.handle_child_terminated(cell, mailbox, &actor);
    }
  }

  /// Handles `Create` (Pekko's `ActorCell.create`).
  fn handle_create(&self, cell: &mut ActorCell, mailbox: &Mailbox<ActorCell>) {
    let self_ref = cell.self_ref();
    if cell.is_created() || cell.has_failed_start() || self.is_waiting(&self_ref) {
      return;
    }
    self.create_now(cell, mailbox);
  }

  /// Builds the instance of `cell` and runs its `pre_start` under the catcher.
  fn create_now(&self, cell: &mut ActorCell, mailbox: &Mailbox<ActorCell>) {
    let self_ref = cell.self_ref();
    let catcher = self.inner.with(|s| s.catcher.clone());
    let mut stack = cell.take_stack();
    let mut local = cell.take_local_state();
    local.reset_incarnation();
    let frame = self.enter_frame(&self_ref);
    let dead_letters = self.dead_letters();
    let mut creation_failure = cell.take_creation_failure();
    let wrapper =
      if creation_failure.is_some() { InitializationWrapper::CellCreation } else { InitializationWrapper::Creation };
    let outcome = {
      let mut context = ActorContext::new(&self_ref, dead_letters, self, &mut stack, &mut local);
      let mut create = || match creation_failure.take() {
        | Some(payload) => crate::kernel::execution_host::resume_panic(payload),
        | None => cell.create(&mut context),
      };
      match catcher {
        | Some(catcher) => catcher.run(&mut create),
        | None => {
          create();
          RunOutcome::Completed
        },
      }
    };
    cell.restore_local_state(local);
    drop(frame);
    match outcome {
      | RunOutcome::Completed => match self.check_receive_timeout(self_ref.key(), true) {
        | Ok(()) => {
          cell.restore_stack(stack);
          if self.is_debug_lifecycle() {
            let created = self.actor_log_class(&self_ref).map_or("", |class| class.type_name());
            self.publish_debug(&self_ref, &alloc::format!("started ({created})"));
          }
        },
        | Err(message) => {
          let has_catcher = self.inner.with(|s| s.catcher.is_some());
          if has_catcher {
            cell.local.reset_incarnation();
            self.clear_receive_timeout(self_ref.key());
            cell.record_start_failure();
            let failure = Failure {
              child: self_ref.clone(),
              kind: FailureKind::Initialization,
              cause_name: ACTOR_INITIALIZATION_CAUSE,
              message: Some(message),
              cause_type: core::any::type_name::<ActorInitializationException>(),
              cause_payload: None,
              original_actor: None,
              initialization_path: Some(Arc::new(CauseOrigin::new(self_ref.path(), wrapper))),
              restart_cause: None,
              escalation: false,
            };
            self.handle_invoke_failure(cell, mailbox, failure, &[]);
          } else {
            cell.local.reset_incarnation();
            panic!("{message}");
          }
        },
      },
      | RunOutcome::Failed { message, payload, .. } => {
        cell.local.reset_incarnation();
        self.clear_receive_timeout(self_ref.key());
        cell.record_start_failure();
        let failure = Failure {
          child: self_ref.clone(),
          kind: FailureKind::Initialization,
          cause_name: ACTOR_INITIALIZATION_CAUSE,
          message,
          cause_type: core::any::type_name::<ActorInitializationException>(),
          cause_payload: payload.map(ErrorCause::from_payload),
          original_actor: None,
          initialization_path: Some(Arc::new(CauseOrigin::new(self_ref.path(), wrapper))),
          restart_cause: None,
          escalation: false,
        };
        self.handle_invoke_failure(cell, mailbox, failure, &[]);
      },
    }
  }

  /// Asks every child of `parent` to stop and records the wait for started children.
  fn stop_children_and_wait(&self, parent: &ActorRef, reason: WaitReason) -> bool {
    let (children, waits, displaced) = self.inner.with(|s| {
      let Some(entry) = s.parent_entry(parent) else {
        return (Vec::new(), false, None);
      };
      let children: Vec<_> = entry.children.iter().map(|record| record.child.clone()).collect();
      let dying: Vec<_> = children
        .iter()
        .filter(|child| child.mailbox_endpoint().is_none_or(|mailbox| mailbox.is_started()))
        .cloned()
        .collect();
      let waits = !dying.is_empty();
      let displaced = s.parent_entry_mut(parent).and_then(|entry| entry.wait_for_children(reason, dying));
      (children, waits, displaced)
    });
    drop(displaced);
    for child in &children {
      self.stop(child);
    }
    waits
  }

  /// Completes system work for calling-thread children that a calling-thread
  /// parent is stopping, in the order the parent's table walks them, which is
  /// the order of the `Terminate` sends. Their termination notices return to
  /// the parent's active mailbox run. Children on other dispatchers keep their
  /// queued turns. This is the child-stop path of Pekko's
  /// `CallingThreadDispatcher.systemDispatch`.
  #[cfg(feature = "test-support")]
  fn run_calling_thread_child_stops(&self, parent: &ActorCell) {
    if parent.handle().and_then(ActorHandle::dispatcher_kind) != Some(DispatcherKind::CallingThread) {
      return;
    }
    let target = parent.self_ref();
    let children: Vec<_> = self.inner.with(|s| {
      s.parent_entry(&target)
        .map(|entry| {
          entry.children.iter().map(|record| record.child.key()).filter(|key| entry.dying.contains(key)).collect()
        })
        .unwrap_or_default()
    });
    let mut env = self.shared_arc();
    for child_key in children {
      let Some(mailbox) = self.inner.with(|s| s.actors.get(&child_key).map(|entry| Arc::clone(&entry.mailbox))) else {
        continue;
      };
      let kind = mailbox.cell_dispatcher_kind();
      if kind != Some(DispatcherKind::CallingThread) {
        continue;
      }
      if let AcquireCell::Acquired(mut cell) = mailbox.acquire_cell_for_run() {
        mailbox.process_all_system_messages(&mut cell, &mut env);
        mailbox.put_back_cell(cell);
      }
    }
  }

  /// Asks the actor, function reference, or temporary reply address to stop.
  ///
  /// Mirrors Pekko's `InternalActorRef.stop`: an actor gets a `Terminate`
  /// on its system queue, which its own run handles, and no table is marked.
  /// Marking a child that is to die is `stop_from_context`. An actor of this
  /// system that has already stopped gets its `Terminate` routed to the dead
  /// letters as a suppressed letter, as Pekko's closed mailbox hands the
  /// message to `system.deadLetters`. A temporary reply address handles
  /// `Terminate` on its own route. The executor closes a local function
  /// reference's boundary, stops its children, and tells its watchers once
  /// the last child has gone.
  pub(crate) fn stop(&self, target: &ActorRef) {
    #[cfg(feature = "test-support")]
    self.inner.with(|s| {
      let key = target.key();
      for frame in &mut s.sync_frames {
        if frame.target == key {
          frame.stopped = true;
        }
      }
    });
    if target.is_temporary_reply() {
      self.send_system_message(target, SystemMessage::Terminate);
      return;
    }
    let is_function_ref = self.inner.with(|s| s.function_refs.contains(target));
    if is_function_ref {
      self.stop_function_ref(target);
      return;
    }
    if self.is_guardian(target) {
      if !self.is_terminated() {
        self.guardian_stopped(target);
      }
      return;
    }
    let Some(mailbox) = self.mailbox_of(target) else {
      if self.is_local(target) && target.mailbox_is_closed() {
        self.route_closed_system_message(SystemMessage::Terminate, target.clone());
      }
      return;
    };
    if let Err(message) = Mailbox::system_send(&mailbox, SystemMessage::Terminate) {
      self.route_closed_system_message(message, target.clone());
    }
  }

  /// Asks `target` to stop on behalf of the system, as `ActorSystem::stop`
  /// does.
  ///
  /// Mirrors `ActorSystem.scala:970-979`: a top-level child (`/user/*` or
  /// `/system/*`) is stopped by its guardian, which takes a [`StopChild`] as
  /// an ordinary message, so a message the child already holds runs first and
  /// a guardian that has stopped answers with a `DeadLetter` instead. While
  /// the system guardian waits for termination hooks, it leaves `StopChild`
  /// unhandled. Every other target, the guardians themselves included, gets
  /// `Terminate` directly, as `case _` does. A `/system/<name>` function
  /// reference has no mailbox and is closed here and now, as `stop` does.
  pub(crate) fn stop_from_system(&self, target: &ActorRef) {
    if self.inner.with(|s| s.function_refs.contains(target)) {
      self.stop(target);
      return;
    }
    let parent = target.path().parent();
    let guardian = if parent == self.user_guardian().path() {
      Some(self.user_guardian().clone())
    } else if parent == self.system_guardian.path() {
      Some(self.system_guardian.clone())
    } else {
      None
    };
    if let Some(guardian) = guardian {
      let sender = self.dead_letters();
      let message = Message::new(StopChild { child: target.clone() });
      // A guardian that has stopped takes the message as a `DeadLetter` the
      // way a closed mailbox does, at the send, so the stop is reported even
      // when the system ends before the boundary is polled again.
      if self.guardian_is_down(&guardian) {
        self.route_undeliverable(message, sender, guardian);
        return;
      }
      guardian.send_message(message, sender);
      return;
    }
    self.stop(target);
  }

  /// Sends [`StopChild`] for `target` to its guardian, when `target` is a
  /// child of `/user` or `/system`, and returns whether it did.
  ///
  /// It reads only the guardians and the dead letters handle, which are
  /// fixed when the executor is created, and posts to the guardian's
  /// boundary, so the caller does not need the permit. A guardian that has
  /// stopped takes the message as a `DeadLetter` when it is delivered. Once
  /// the system has closed its routes, the guardian's gate drops the message.
  pub(crate) fn tell_guardian_to_stop(&self, target: &ActorRef) -> bool {
    let parent = target.path().parent();
    let guardian = if parent == self.user_guardian().path() {
      self.user_guardian()
    } else if parent == self.system_guardian.path() {
      &self.system_guardian
    } else {
      return false;
    };
    guardian.send_message(Message::new(StopChild { child: target.clone() }), self.dead_letters());
    true
  }

  /// Asks `target` to stop on behalf of `owner`, marking a started child in
  /// `owner`'s table first.
  pub(crate) fn stop_from_context(&self, owner: &ActorRef, target: &ActorRef) {
    if target.mailbox_endpoint().is_none_or(|mailbox| mailbox.is_started()) {
      self.inner.with(|s| {
        if let Some(entry) = s.parent_entry_mut(owner) {
          entry.mark_dying(target);
        }
      });
    }
    self.stop(target);
  }

  /// Handles `Terminate` (Pekko's `FaultHandling.terminate`).
  fn handle_terminate(&self, cell: &mut ActorCell, mailbox: &Mailbox<ActorCell>) {
    let self_ref = cell.self_ref();
    let was_terminating = self.is_terminating(&self_ref);
    self.clear_receive_timeout(self_ref.key());
    self.unwatch_watched_actors(cell);
    if self.stop_children_and_wait(&self_ref, WaitReason::Termination) {
      if !was_terminating {
        mailbox.suspend();
        if !cell.is_failed_fatally() {
          cell.set_perpetrator(Some(self_ref.clone()));
        }
        if self.is_debug_lifecycle() {
          self.publish_debug(&self_ref, "stopping");
        }
      }
      #[cfg(feature = "test-support")]
      self.run_calling_thread_child_stops(cell);
      return;
    }
    self.finish_terminate(cell);
  }

  /// Finishes the stop of `cell` (Pekko's `finishTerminate`).
  fn finish_terminate(&self, cell: &mut ActorCell) {
    let target = cell.self_ref();
    let sender = cell.failed_sender();
    let parent = cell.parent();
    // Every actor without a parent in this port is a top-level actor, so
    // its parent is the user guardian; the children spawned under the
    // guardian handle itself are top-level actors too. Both are the
    // children Pekko's `/user` cell sees in its own table.
    let under_user_guardian = parent.as_ref().is_none_or(|parent| self.builtin_user_guardian() == Some(parent));
    self.run_post_stop(cell, sender);
    target.clear_routed_routees();
    self.stop_function_refs_of(&target);
    self.queued_to_dead_letters(cell);
    let parent_notified_via_dwn = match parent {
      | Some(parent) => {
        if self.has_entry(&parent) {
          self.send_system_message(
            &parent,
            SystemMessage::DeathWatchNotification {
              actor: target.clone(),
              existence_confirmed: true,
              address_terminated: false,
            },
          );
          true
        } else {
          self.child_ended_under(&parent, &target);
          false
        }
      },
      | None => {
        self.tree.remove_cell(&target.path().parent(), &target);
        false
      },
    };
    let cleared_listener = self.inner.with(|s| {
      if s.dead_letter_listener.as_ref() == Some(&target) {
        s.dead_letter_listener.take()
      } else {
        None
      }
    });
    drop(cleared_listener);
    // The table has freed the name first, as `removeChildAndGetStateChange`
    // does, so the guardian's hook sees the remaining siblings without this
    // child and can start a successor under the freed name. The hook runs
    // before the watchers are told of the end, as `finishTerminate` orders
    // the parent's `ChildTerminated` before `tellWatchersWeDied`.
    if under_user_guardian {
      let delivery = self.prepare_user_guardian_watch_delivery(Terminated::new(target.clone(), true, false));
      self.run_user_guardian_child_terminated_hook(&target);
      if let Some(delivery) = delivery {
        self.post_user_guardian_watch_delivery(delivery);
      }
    }
    #[cfg(feature = "test-support")]
    if let Some(handle) = cell.handle() {
      handle.mark_terminated();
    }
    self.tell_watchers_we_died(cell, parent_notified_via_dwn, under_user_guardian);
    self.unwatch_watched_actors(cell);
    if self.is_debug_lifecycle() {
      self.publish_debug(&target, "stopped");
    }
    self.run_termination_callbacks(&target);
    Self::flush_deferred_replies(cell);
    self.clear_receive_timeout(target.key());
    let (removed_entry, removed_parents) = self.inner.with(|s| {
      let entry = s.actors.remove(&target.key());
      let mut kept = Vec::with_capacity(s.ref_parents.len());
      let mut dropped = Vec::new();
      for parent in core::mem::take(&mut s.ref_parents) {
        if parent.parent == target {
          dropped.push(parent);
        } else {
          kept.push(parent);
        }
      }
      s.ref_parents = kept;
      (entry, dropped)
    });
    drop(removed_entry);
    drop(removed_parents);
    // A provided guardian is watched by `/system` in the original, which
    // starts the end of the system once `/user` has terminated
    // (`ActorRefProvider.scala:346-357`).
    if self.has_provided_user_guardian() && &target == self.user_guardian() {
      self.guardian_stopped(&target);
    }
    self.check_guardian_branch_progress();
  }

  /// Frees the name of `child` under `parent`, a parent without a mailbox.
  fn child_ended_under(&self, parent: &ActorRef, child: &ActorRef) {
    let (removed, is_waiting_fn) = self.inner.with(|s| {
      let removed = s.parent_entry_mut(parent).and_then(|entry| entry.remove_child(child));
      (removed, s.waiting_function_refs.contains(parent))
    });
    self.tree.remove_cell(&parent.path(), child);
    let ended = removed.and_then(|(_, reason)| reason);
    if matches!(ended, Some(WaitReason::Termination)) {
      if is_waiting_fn {
        if !self.owned_refs_pending(parent) {
          self.finish_function_ref(parent);
        }
        return;
      }
      self.notify_non_cell_watchers(parent, true, false);
      self.run_termination_callbacks(parent);
      let dropped: Vec<ParentEntry> = self.inner.with(|s| {
        let mut kept = Vec::with_capacity(s.ref_parents.len());
        let mut dropped = Vec::new();
        for entry in core::mem::take(&mut s.ref_parents) {
          if &entry.parent == parent {
            dropped.push(entry);
          } else {
            kept.push(entry);
          }
        }
        s.ref_parents = kept;
        dropped
      });
      drop(dropped);
    }
  }

  /// Handles the `DeathWatchNotification` of a child.
  fn handle_child_terminated(&self, cell: &mut ActorCell, mailbox: &Mailbox<ActorCell>, child: &ActorRef) {
    let self_ref = cell.self_ref();
    let Some((record, next)) =
      self.inner.with(|s| s.parent_entry_mut(&self_ref).and_then(|entry| entry.remove_child(child)))
    else {
      return;
    };
    self.tree.remove_cell(&self_ref.path(), child);
    drop(record);
    if let Some((cause_name, cause_type, message, cause_payload)) = self.run_child_terminated_hook(cell, child) {
      // The hook's failure is reported here once, and then fails the
      // parent in this run with the failure the hook itself raised, so
      // the decision above the parent reports that failure, and not
      // this report, a second time.
      let cause_payload = cause_payload.map(ErrorCause::from_payload);
      self.publish_cell_failure(
        &self_ref,
        HANDLE_CHILD_TERMINATED_FAILED_CAUSE,
        Some(HANDLE_CHILD_TERMINATED_FAILED_MESSAGE),
        cause_payload.clone(),
      );
      let failure = Failure {
        child: self_ref,
        kind: FailureKind::MessageHandling,
        cause_name,
        message,
        cause_type,
        cause_payload,
        original_actor: None,
        initialization_path: None,
        restart_cause: None,
        escalation: false,
      };
      self.handle_invoke_failure(cell, mailbox, failure, &[]);
    }
    match next {
      | Some(WaitReason::Termination) => self.finish_terminate(cell),
      | Some(WaitReason::Creation) => self.finish_create(cell, mailbox),
      | Some(WaitReason::Recreation(cause)) => self.finish_recreate(cell, mailbox, cause),
      | None => {},
    }
  }

  /// Runs the child-terminated hook of the parent `cell` for `child`, and
  /// returns the failure the hook raised when it failed.
  ///
  /// Mirrors `FaultHandling.handleChildTerminated`: the parent's strategy hook
  /// runs with the parent's context, so it may start a replacement child.
  /// The hook gets every child the parent still holds (Pekko's `children`),
  /// including a child that is running a message and a child that has stopped
  /// but whose notice the parent has not handled yet.
  /// Its `sender()` comes from the parent's retained [`FailedMessage`]. A
  /// child's `Failed` records that child as the sender even when a different
  /// child terminates. The hook sees dead letters when the record is empty,
  /// including while the parent waits for children during restart.
  ///
  /// A hook that throws fails with the panic it raised; a hook that tries to
  /// create a child while the parent is terminating fails with the refusal
  /// Pekko's `attachChild` throws. The hook does not run for a parent that
  /// never finished starting, matching Pekko's `if (actor != null)` guard.
  fn run_child_terminated_hook(&self, cell: &mut ActorCell, child: &ActorRef) -> Option<HookFailure> {
    let parent = cell.self_ref();
    if !cell.is_created() {
      return None;
    }
    let strategy = self.inner.with(|s| {
      let entry = s.parent_entry(&parent)?;
      if !entry.strategy.has_child_terminated() {
        return None;
      }
      Some(entry.strategy.clone())
    })?;
    let siblings = self.children_of(&parent);
    let mut stack = cell.take_stack();
    let mut local = cell.take_local_state();
    // An outer hook on this thread (a calling-thread actor stopped from its
    // hook ends here, #259) keeps what it recorded: its record is put back.
    let (outer_refused, catcher) =
      self.inner.with(|s| (core::mem::replace(&mut s.hook_child_creation_refused, false), s.catcher.clone()));
    let frame = self.enter_frame(&parent);
    let hook_sender = cell.failed_sender().unwrap_or_else(|| self.dead_letters());
    let outcome = {
      let mut context = ActorContext::new(&parent, hook_sender, self, &mut stack, &mut local);
      match catcher {
        | Some(catcher) => catcher.run(&mut || strategy.handle_child_terminated(&mut context, child, &siblings)),
        | None => {
          strategy.handle_child_terminated(&mut context, child, &siblings);
          RunOutcome::Completed
        },
      }
    };
    cell.restore_local_state(local);
    drop(frame);
    cell.restore_stack(stack);
    let refused = self.inner.with(|s| core::mem::replace(&mut s.hook_child_creation_refused, outer_refused));
    match outcome {
      | RunOutcome::Failed { message, cause_type, payload } => Some((cause_type, cause_type, message, payload)),
      | RunOutcome::Completed if refused => Some((
        HANDLE_CHILD_TERMINATED_FAILED_CAUSE,
        core::any::type_name::<IllegalStateException>(),
        Some(TERMINATED_MESSAGE.to_string()),
        None,
      )),
      | RunOutcome::Completed => None,
    }
  }

  /// Runs the user guardian's child-terminated hook for `child`.
  ///
  /// Mirrors `FaultHandling.handleChildTerminated` for Pekko's `/user`
  /// guardian, whose strategy is user-configurable. The child's name has
  /// already left both top-level tables, so the hook sees the remaining
  /// top-level actors as its siblings and may start a successor under the
  /// freed name. Its `sender()` reads the failure sender the guardian holds
  /// without clearing it, or uses dead letters when the guardian holds none.
  /// A hook that throws, or that tries to start a child while the guardian
  /// is stopping, publishes `handleChildTerminated failed` and fails the
  /// guardian, which shuts the system down through the guardian failure
  /// path unless the guardian is already down.
  fn run_user_guardian_child_terminated_hook(&self, child: &ActorRef) {
    // An outer hook on this thread keeps what it recorded, as in
    // `run_child_terminated_hook`.
    let (outer_refused, recorded_sender, strategy, catcher) = self.inner.with(|s| {
      if !s.guardian_strategy.has_child_terminated() {
        return (false, None, None, None);
      }
      let outer_refused = core::mem::replace(&mut s.hook_child_creation_refused, false);
      (outer_refused, s.user_guardian_last_sender.clone(), Some(s.guardian_strategy.clone()), s.catcher.clone())
    });
    let Some(strategy) = strategy else {
      return;
    };
    let siblings = self.top_level_actors();
    let user = self.user_guardian().clone();
    let mut stack = BehaviorStack::new();
    let mut local = super::actor_cell::CellLocalState::new((CapacityLimit::Unlimited, CapacityLimit::Unlimited));
    let frame = self.enter_frame(&user);
    let hook_sender = recorded_sender.unwrap_or_else(|| self.dead_letters());
    let outcome = {
      let mut context = ActorContext::new(&user, hook_sender, self, &mut stack, &mut local);
      match catcher {
        | Some(catcher) => catcher.run(&mut || strategy.handle_child_terminated(&mut context, child, &siblings)),
        | None => {
          strategy.handle_child_terminated(&mut context, child, &siblings);
          RunOutcome::Completed
        },
      }
    };
    drop(frame);
    let refused = self.inner.with(|s| core::mem::replace(&mut s.hook_child_creation_refused, outer_refused));
    let (cause_name, message, cause_payload) = match outcome {
      | RunOutcome::Failed { message, cause_type, payload } => {
        (cause_type, message, payload.map(ErrorCause::from_payload))
      },
      | RunOutcome::Completed if refused => {
        (HANDLE_CHILD_TERMINATED_FAILED_CAUSE, Some(TERMINATED_MESSAGE.to_string()), None)
      },
      | RunOutcome::Completed => return,
    };
    self.publish_cell_failure(
      &user,
      HANDLE_CHILD_TERMINATED_FAILED_CAUSE,
      Some(HANDLE_CHILD_TERMINATED_FAILED_MESSAGE),
      cause_payload.clone(),
    );
    self.guardian_failed(&user, cause_name, message.as_deref(), cause_payload);
  }

  /// Runs `postStop` on the behaviour of `cell`, publishing an error when it
  /// throws.
  fn run_post_stop(&self, cell: &mut ActorCell, sender: Option<ActorRef>) {
    let self_ref = cell.self_ref();
    let hook_sender = sender.unwrap_or_else(|| self.dead_letters());
    let mut stack = BehaviorStack::new();
    let mut local = cell.take_local_state();
    local.cancel_all_timers();
    let frame = self.enter_frame(&self_ref);
    let catcher = self.inner.with(|s| s.catcher.clone());
    match catcher {
      | Some(catcher) => {
        let ran = {
          let mut context = ActorContext::new(&self_ref, hook_sender, self, &mut stack, &mut local);
          catcher.run(&mut || cell.post_stop_with_context(&mut context))
        };
        if let RunOutcome::Failed { message, cause_type, payload } = ran {
          self.publish_cell_failure(&self_ref, cause_type, message.as_deref(), payload.map(ErrorCause::from_payload));
        }
      },
      | None => {
        let mut context = ActorContext::new(&self_ref, hook_sender, self, &mut stack, &mut local);
        cell.post_stop_with_context(&mut context);
      },
    }
    local.reset_incarnation();
    cell.restore_local_state(local);
    drop(frame);
  }

  /// Returns a number that tells one delivery apart from every other.
  pub(crate) fn next_delivery_id(&self) -> u64 {
    #[cfg(target_has_atomic = "64")]
    {
      self.next_delivery.fetch_add(1, Ordering::Relaxed) + 1
    }
    #[cfg(not(target_has_atomic = "64"))]
    {
      self.next_delivery.next() + 1
    }
  }

  /// Publishes every envelope in `envelopes` as a dead letter for
  /// `recipient`, preserving each envelope's original sender.
  fn publish_envelopes_to_dead_letters(&self, envelopes: impl IntoIterator<Item = Envelope>, recipient: &ActorRef) {
    for envelope in envelopes {
      let (message, sender) = envelope.into_message();
      self.publish_dead_letter(message, sender, recipient);
    }
  }

  /// Applies `mailbox_capacity` to a returning stash against `queued_backlog`.
  fn split_stash_overflow(
    capacities: (CapacityLimit, CapacityLimit),
    stash: Vec<(u64, Envelope)>,
    queued_backlog: usize,
  ) -> (Vec<Envelope>, Vec<Envelope>) {
    let (mailbox_capacity, _) = capacities;
    let room = mailbox_capacity.bound().map(|bound| bound.saturating_sub(queued_backlog)).unwrap_or(usize::MAX);
    let total = stash.len();
    let mut envelopes = stash.into_iter().map(|(_, envelope)| envelope);
    if total > room {
      let victims: Vec<_> = envelopes.by_ref().take(total - room).collect();
      let victims: Vec<_> = victims.into_iter().rev().collect();
      return (victims, envelopes.collect());
    }
    (Vec::new(), envelopes.collect())
  }

  /// Sends the envelopes still queued locally for the stopped `cell` to dead
  /// letters, in queue order.
  fn queued_to_dead_letters(&self, cell: &mut ActorCell) {
    let target = cell.self_ref();
    let Some(mailbox) = self.mailbox_of(&target) else {
      return;
    };
    let backlog = mailbox.number_of_messages();
    let stash = cell.take_stash();
    let (overflow, remaining) = Self::split_stash_overflow(cell.capacities(), stash, backlog);
    self.publish_envelopes_to_dead_letters(overflow, &target);
    self.tree.remove_from_lookup(&target);
    let drain = mailbox.close();
    let runs = self.manual.take_runs_of(&mailbox);
    drop(runs);
    drop(drain.cell);
    for message in drain.system {
      self.route_drained_system_message(message, target.clone());
    }
    self.publish_envelopes_to_dead_letters(remaining, &target);
    if mailbox.is_logger_queue() {
      let log_level = self.inner.with(|s| s.event_stream.clone()).and_then(|stream| stream.log_level());
      let sink = self.event_sink();
      LoggerQueue::flush_envelopes(drain.messages, log_level, sink.as_deref());
    } else {
      for envelope in drain.messages {
        let (message, sender) = envelope.into_message();
        self.publish_dead_letter(message, sender, &target);
      }
    }
  }

  /// Returns `stash` to the front of `owner`'s mailbox queue.
  pub(crate) fn unstash_envelopes(
    &self,
    owner: &ActorRef,
    death_watch: &mut DeathWatch,
    capacities: (CapacityLimit, CapacityLimit),
    stash: Vec<(u64, Envelope)>,
  ) {
    if stash.is_empty() {
      return;
    }
    let mailbox = self.mailbox_of(owner);
    let backlog = mailbox.as_ref().map_or(0, |mailbox| mailbox.number_of_messages());
    let watch_key =
      |envelope: &Envelope| envelope.message().downcast_ref::<Terminated>().map(|notice| notice.target().watch_key());
    let mut queued_terminations = BTreeMap::new();
    for key in stash.iter().filter_map(|(_, envelope)| watch_key(envelope)) {
      *queued_terminations.entry(key).or_insert(0_usize) += 1;
    }
    let mut count_refusals = |envelopes: &[Envelope]| {
      for key in envelopes.iter().filter_map(watch_key) {
        if let Some(count) = queued_terminations.get_mut(&key) {
          *count = count.saturating_sub(1);
        }
      }
    };
    let (overflow, remaining) = Self::split_stash_overflow(capacities, stash, backlog);
    count_refusals(&overflow);
    self.publish_envelopes_to_dead_letters(overflow, owner);
    let refused = match &mailbox {
      | Some(mailbox) => Mailbox::send_first(mailbox, remaining).err().unwrap_or_default(),
      | None => remaining,
    };
    count_refusals(&refused);
    self.publish_envelopes_to_dead_letters(refused, owner);

    let Some(mailbox) = mailbox.filter(|mailbox| !mailbox.is_closed()) else {
      return;
    };
    // Pekko's StashSupport.enqueueFirst calls terminatedQueuedFor even after an overflow.
    for (key, count) in queued_terminations {
      if count == 0 {
        if mailbox.has_bounded_deque() {
          death_watch.retain_rejected(key, &mut None);
        }
      } else if death_watch.queue_terminated(key, &mut None) {
        self.queued_notices.fetch_add(1, Ordering::Relaxed);
      }
    }
  }

  /// Returns `cell`'s stash to the front of its mailbox queue.
  fn unstash_cell(&self, cell: &mut ActorCell) {
    let owner = cell.self_ref();
    let capacities = cell.capacities();
    let stash = cell.take_stash();
    self.unstash_envelopes(&owner, cell.death_watch_mut(), capacities, stash);
  }

  /// Sends the replies that `cell` deferred when it stopped.
  fn flush_deferred_replies(cell: &mut ActorCell) {
    let ready = cell.take_deferred_replies();
    // The reply mirrors `future pipeTo replyTo` inside the actor, whose
    // sender is the actor's implicit `self` (`actor/Actor.scala` L518,
    // `pattern/PipeToSupport.scala` L31): the recipient sees the stopped
    // actor as `sender()`.
    let sender = cell.self_ref();
    for DeferredReply { reply_to, message } in ready {
      reply_to.send_message(message, sender.clone());
    }
  }

  /// Registers a function reference below `parent`, running `handler`
  /// for each message it receives.
  pub(crate) fn add_function_ref<H>(&self, parent: &ActorRef, handler: H) -> FunctionRef
  where
    H: Fn(Option<&ActorRef>, Message) + Send + Sync + 'static,
  {
    self.add_function_ref_with_name(parent, "", handler)
  }

  /// Registers a function reference below `parent` with an optional name
  /// suffix, running `handler` for each message it receives.
  pub(crate) fn add_function_ref_with_name<H>(&self, parent: &ActorRef, name_suffix: &str, handler: H) -> FunctionRef
  where
    H: Fn(Option<&ActorRef>, Message) + Send + Sync + 'static,
  {
    self.assert_running();
    let base = self.next_function_ref_name(parent);
    let name = if name_suffix.is_empty() { base } else { alloc::format!("{base}-{name_suffix}") };
    let path = parent.path().with_child(&name);
    let dead_letters = self.dead_letters();
    let boundary = self.function_boundary(FunctionBoundary::new_with_dead_letters(
      FunctionBoundary::function_handler(handler),
      dead_letters,
    ));
    let reference = next_actor_ref(path, boundary)
      .with_uid(next_actor_uid())
      .with_owner_executor(self.id)
      .with_system_route(self.non_cell_system_route())
      .with_owner_tables(self.self_shared())
      .with_parent(parent);
    self.inner.with(|s| {
      s.function_refs.push(reference.clone());
      s.function_parents.push((reference.clone(), parent.clone()));
    });
    self.tree.insert_function_ref(&parent.path(), name, reference.clone());
    FunctionRef::new(reference)
  }

  /// Removes the function reference `target` that `parent` created.
  pub(crate) fn remove_function_ref(&self, parent: &ActorRef, target: &FunctionRef) {
    let target = target.as_actor_ref();
    assert!(
      target.path().parent() == parent.path(),
      "removeFunctionRef: {} is not a function ref of {}",
      target.path(),
      parent.path()
    );
    let present = self.inner.with(|s| s.function_refs.contains(&target));
    if present {
      self.stop_function_ref(&target);
    }
  }

  /// Removes `target` if it is a live function reference registered under
  /// `parent`, returning `true` when it was removed.
  pub(crate) fn try_remove_function_ref(&self, parent: &ActorRef, target: &ActorRef) -> bool {
    if target.path().parent() != parent.path() {
      return false;
    }
    let present = self.inner.with(|s| s.function_refs.contains(target));
    if present {
      self.stop_function_ref(target);
      return true;
    }
    false
  }

  /// Removes `target` from the live function reference table and closes
  /// its boundary. Returns `false` when another stop took it first.
  fn close_function_ref(&self, target: &ActorRef) -> bool {
    let reference = self.inner.with(|s| {
      s.entryless_child_names.remove(&target.key());
      s.function_refs.iter().position(|reference| reference == target).map(|index| s.function_refs.remove(index))
    });
    let Some(reference) = reference else {
      return false;
    };
    self.tree.remove_function_ref(&target.path().parent(), target);
    if let Some(boundary) = reference.boundary() {
      boundary.close();
    }
    true
  }

  /// Clears every watch the cell `cell` holds as a watcher.
  fn unwatch_watched_actors(&self, cell: &mut ActorCell) {
    let watcher = cell.self_ref();
    let notices = cell.death_watch_mut().take_terminated_notices();
    self.subtract_queued_notices(notices.values().filter(|notice| notice.is_queued()).count());
    for (watchee, _) in cell.death_watch_mut().take_watching() {
      let target_ref = watchee.clone();
      self.send_system_message(&target_ref, SystemMessage::Unwatch { watchee, watcher: watcher.clone() });
    }
    drop(notices);
    let dropped: Vec<(ActorRef, ActorRef)> = self.inner.with(|s| {
      let mut kept = Vec::with_capacity(s.function_watching.len());
      let mut dropped = Vec::new();
      for pair in core::mem::take(&mut s.function_watching) {
        if pair.0 == watcher {
          dropped.push(pair);
        } else {
          kept.push(pair);
        }
      }
      s.function_watching = kept;
      dropped
    });
    for (held_watcher, watchee) in dropped {
      if !self.owns(&watchee) && !watchee.is_detached() {
        let target_ref = watchee.clone();
        self.send_system_message(&target_ref, SystemMessage::Unwatch { watchee, watcher: held_watcher });
      }
    }
  }

  /// Clears every watch a watcher without a cell holds, sending `Unwatch` for each.
  fn unwatch_non_cell(&self, watcher: &ActorRef) {
    let (ordinary, functions) = self.inner.with(|s| {
      let ordinary = s.non_cell_watching.extract_if(.., |entry| &entry.watcher == watcher).collect();
      let functions = s.function_watching.extract_if(.., |(held, _)| held == watcher).collect();
      (ordinary, functions)
    });
    self.release_non_cell_watches(ordinary, functions);
  }

  /// Releases the target-side registration shared by both watch APIs.
  fn release_non_cell_watches(&self, ordinary: Vec<NonCellWatch>, functions: Vec<(ActorRef, ActorRef)>) {
    let mut released = BTreeSet::new();
    for NonCellWatch { watcher, watchee, message } in ordinary {
      if released.insert((watcher.watch_key(), watchee.watch_key())) {
        self.remove_target_side_now(&watchee, &watcher);
      }
      drop(message);
    }
    for (watcher, watchee) in functions {
      if !self.owns(&watchee) && released.insert((watcher.watch_key(), watchee.watch_key())) {
        self.remove_target_side_now(&watchee, &watcher);
      }
    }
  }

  /// Runs every termination callback with `target`, in the order the
  /// notices arrive.
  ///
  /// A callback that stops another reference on the same call stack, as
  /// Pekko's unsubscriber may on a `Terminated` it receives, queues the new
  /// notice; the outermost caller runs it once the running callback returns.
  ///
  /// A callback that panics under the system's catcher does not cut the stop
  /// short. Pekko tells a function reference's watchers inside
  /// `finishTerminate`, whose `try`/`finally` chain still closes the mailbox,
  /// tells the parent and the watchers, and clears the actor before the
  /// exception leaves (`dungeon/FaultHandling.scala:247-276`). The other
  /// callbacks and the queued notices run too, so every reference still ends
  /// with its parent and each notice is told once. The first value is kept
  /// and raised again when the outermost call into the system returns.
  fn run_termination_callbacks(&self, target: &ActorRef) {
    self.inner.with(|s| {
      if !s.termination_callbacks.is_empty() {
        let callbacks = s.termination_callbacks.clone();
        s.termination_callback_queue.push_back((target.clone(), callbacks));
      }
    });
    self.drive_termination_callbacks();
  }

  fn drive_termination_callbacks(&self) {
    let owns_queue = self.inner.with(|s| {
      if s.driving_termination_callbacks || s.termination_callback_queue.is_empty() {
        return false;
      }
      s.driving_termination_callbacks = true;
      true
    });
    if !owns_queue {
      return;
    }
    let mut driver = TerminationCallbackDriver { shared: self, armed: true };
    let catcher = self.inner.with(|s| s.catcher.clone());
    while let Some((target, callbacks)) = self.inner.with(|s| {
      let next = s.termination_callback_queue.pop_front();
      if next.is_none() {
        s.driving_termination_callbacks = false;
      }
      next
    }) {
      for callback in &callbacks {
        let Some(function) = callback.with(Option::take) else {
          continue;
        };
        let loan = TerminationCallbackLoan { slot: callback, function: Some(function) };
        let Some(function) = loan.function.as_ref() else {
          continue;
        };
        match catcher.as_deref() {
          | Some(catcher) => {
            if let RunOutcome::Failed { message, payload, .. } = catcher.run(&mut || function(&target)) {
              self.keep_termination_callback_failure(payload.unwrap_or_else(|| Box::new(message)), catcher);
            }
          },
          | None => function(&target),
        }
      }
    }
    driver.armed = false;
  }

  /// Keeps `payload` as the failure to raise when the outermost call
  /// returns, unless an earlier failure is kept already. A later value is
  /// dropped by [`Self::drop_caught`], outside every lock, so its own `Drop`
  /// cannot unwind through the stop.
  fn keep_termination_callback_failure(&self, payload: Box<dyn core::any::Any + Send>, catcher: &dyn FailureCatcher) {
    let later = self.inner.with(|s| match s.termination_callback_failure {
      | Some(_) => Some(payload),
      | None => {
        s.termination_callback_failure.get_or_insert(payload);
        None
      },
    });
    if let Some(later) = later {
      Self::drop_caught(later, catcher);
    }
  }

  /// Drops a caught failure's `payload` under `catcher`. A `Drop` that
  /// panics yields a new value, which is dropped the same way up to three
  /// times; the last one is let go without running its `Drop`.
  fn drop_caught(payload: Box<dyn core::any::Any + Send>, catcher: &dyn FailureCatcher) {
    let mut later = payload;
    for _ in 0..3 {
      let mut slot = Some(later);
      match catcher.run(&mut || drop(slot.take())) {
        | RunOutcome::Failed { payload: Some(next), .. } => later = next,
        | RunOutcome::Completed | RunOutcome::Failed { payload: None, .. } => return,
      }
    }
    core::mem::forget(later);
  }

  /// Ends one live function reference.
  ///
  /// Only the stop that takes `target` out of the live table goes on, as
  /// Pekko's `sendTerminated` empties `_watchedBy` once
  /// (`ActorRef.scala:899-927`): a parent's stop that reaches a reference a
  /// termination callback already stopped tells nobody again.
  fn stop_function_ref(&self, target: &ActorRef) {
    if !self.close_function_ref(target) {
      return;
    }
    self.stop_function_refs_of(target);
    self.unwatch_non_cell(target);
    if self.stop_children_and_wait(target, WaitReason::Termination) || self.owned_refs_pending(target) {
      self.inner.with(|s| {
        if !s.waiting_function_refs.contains(target) {
          s.waiting_function_refs.push(target.clone());
        }
      });
      return;
    }
    self.finish_function_ref(target);
  }

  /// Returns whether a function reference owned by `target` is still unfinished.
  fn owned_refs_pending(&self, target: &ActorRef) -> bool {
    let owned: Vec<ActorRef> = self.inner.with(|s| {
      s.function_parents
        .iter()
        .filter(|(held, owner)| owner == target && held != target)
        .map(|(held, _)| held.clone())
        .collect()
    });
    for held in owned {
      let active = self.inner.with(|s| s.function_refs.contains(&held) || s.waiting_function_refs.contains(&held));
      if active || self.tree.has_cell_children(&held.path()) {
        return true;
      }
    }
    false
  }

  /// Finishes a function reference whose children and owned references have all ended.
  fn finish_function_ref(&self, target: &ActorRef) {
    let (owner, dropped_waiting, dropped_parents) = self.inner.with(|s| {
      let mut kept_w = Vec::with_capacity(s.waiting_function_refs.len());
      let mut dropped_w = Vec::new();
      for held in core::mem::take(&mut s.waiting_function_refs) {
        if &held == target {
          dropped_w.push(held);
        } else {
          kept_w.push(held);
        }
      }
      s.waiting_function_refs = kept_w;
      let owner = s.function_parents.iter().find(|(held, _)| held == target).map(|(_, owner)| owner.clone());
      let mut kept_p = Vec::with_capacity(s.function_parents.len());
      let mut dropped_p = Vec::new();
      for pair in core::mem::take(&mut s.function_parents) {
        if &pair.0 == target {
          dropped_p.push(pair);
        } else {
          kept_p.push(pair);
        }
      }
      s.function_parents = kept_p;
      (owner, dropped_w, dropped_p)
    });
    drop(dropped_waiting);
    drop(dropped_parents);
    self.notify_non_cell_watchers(target, true, false);
    self.run_termination_callbacks(target);
    let dropped_ref_parents: Vec<ParentEntry> = self.inner.with(|s| {
      let mut kept = Vec::with_capacity(s.ref_parents.len());
      let mut dropped = Vec::new();
      for entry in core::mem::take(&mut s.ref_parents) {
        if &entry.parent == target {
          dropped.push(entry);
        } else {
          kept.push(entry);
        }
      }
      s.ref_parents = kept;
      dropped
    });
    drop(dropped_ref_parents);
    if let Some(owner) = owner {
      let owner_waiting = self.inner.with(|s| s.waiting_function_refs.contains(&owner));
      if owner_waiting && !self.tree.has_cell_children(&owner.path()) && !self.owned_refs_pending(&owner) {
        self.finish_function_ref(&owner);
      }
    }
    self.check_guardian_branch_progress();
  }

  /// Ends every function reference `parent` created.
  fn stop_function_refs_of(&self, parent: &ActorRef) {
    let owned: Vec<ActorRef> = self.inner.with(|s| {
      s.function_parents
        .iter()
        .filter(|(_, owner)| owner == parent)
        .map(|(reference, _)| reference.clone())
        .filter(|reference| s.function_refs.contains(reference))
        .collect()
    });
    for reference in owned {
      self.stop_function_ref(&reference);
    }
  }

  /// Returns whether this executor created the function reference `watcher`
  /// and has since stopped it. A function reference from another executor is
  /// never judged stopped here, since only its owner knows.
  fn is_stopped_own_function(&self, s: &ExecutorState, watcher: &ActorRef) -> bool {
    watcher.owner_executor() == Some(self.id) && !s.function_refs.contains(watcher)
  }

  /// Registers the function reference `watcher` to receive the
  /// `Terminated` of `target` as a message.
  pub(crate) fn function_ref_watch(&self, watcher: &FunctionRef, target: &ActorRef) -> ActorRef {
    let watcher = watcher.as_actor_ref();
    if target.is_detached() || self.is_live(target) || self.is_untold_guardian(target) {
      self.inner.with(|s| {
        if !self.is_stopped_own_function(s, &watcher)
          && !s
            .function_watching
            .iter()
            .any(|(held, watched)| held == &watcher && Self::same_watch_target(watched, target))
        {
          s.function_watching.push((watcher, target.clone()));
        }
      });
    } else if !self.owns(target) {
      let inserted = self.inner.with(|s| {
        if self.is_stopped_own_function(s, &watcher)
          || s
            .function_watching
            .iter()
            .any(|(held, watched)| held == &watcher && Self::same_watch_target(watched, target))
        {
          false
        } else {
          s.function_watching.push((watcher.clone(), target.clone()));
          true
        }
      });
      if inserted {
        self.send_system_message(target, SystemMessage::Watch { watchee: target.clone(), watcher });
      }
    } else {
      let notice = Terminated::new(target.clone(), false, false);
      watcher.send_message(Message::new(notice), target.clone());
    }
    target.clone()
  }

  /// Stops the function reference `watcher` from watching `target`.
  pub(crate) fn function_ref_unwatch(&self, watcher: &FunctionRef, target: &ActorRef) -> ActorRef {
    let watcher = watcher.as_actor_ref();
    let (dropped, still_watched) = self.inner.with(|s| {
      let mut kept = Vec::with_capacity(s.function_watching.len());
      let mut dropped = Vec::new();
      for pair in core::mem::take(&mut s.function_watching) {
        if pair.0 == watcher && Self::same_watch_target(&pair.1, target) {
          dropped.push(pair);
        } else {
          kept.push(pair);
        }
      }
      s.function_watching = kept;
      let still_watched = s
        .non_cell_watching
        .iter()
        .any(|entry| entry.watcher == watcher && Self::same_watch_target(&entry.watchee, target));
      (dropped, still_watched)
    });
    let removed = !dropped.is_empty();
    drop(dropped);
    if removed && !still_watched && !self.owns(target) && !target.is_detached() {
      self.send_system_message(target, SystemMessage::Unwatch { watchee: target.clone(), watcher });
    }
    target.clone()
  }

  /// Returns whether the function reference `watcher` watches `target`.
  pub(crate) fn function_ref_is_watching(&self, watcher: &FunctionRef, target: &ActorRef) -> bool {
    let watcher = watcher.as_actor_ref();
    self.inner.with(|s| {
      s.function_watching.iter().any(|(held, watched)| held == &watcher && Self::same_watch_target(watched, target))
    })
  }

  /// Registers `watcher` to receive the `Terminated` notice of `target`.
  pub(crate) fn watch(&self, watcher: &ActorRef, target: &ActorRef) {
    if watcher != target && !self.owns(watcher) {
      self.send_system_message(watcher, SystemMessage::Watch { watchee: target.clone(), watcher: watcher.clone() });
      return;
    }
    self.add_external_watch(watcher, target);
  }

  fn add_external_watch(&self, watcher: &ActorRef, target: &ActorRef) {
    if self.is_user_guardian(watcher) {
      self.watch_as_user_guardian(target, None);
      return;
    }
    if watcher == target {
      return;
    }
    if self.is_local(watcher) {
      if let Some(mailbox) = watcher.mailbox_endpoint() {
        let mailbox = Arc::clone(mailbox);
        let key = target.watch_key();
        let existing = mailbox.watching_entry(&key);
        let Some(existing) = existing else {
          self.send_system_message(watcher, SystemMessage::Watch { watchee: target.clone(), watcher: watcher.clone() });
          return;
        };
        if let Some((_, previous)) = existing {
          WatchNotice::check_watching_same(watcher, target, previous.as_ref(), None);
          return;
        }
        mailbox.insert_watching(key, target);
        if !self.register_target_side_now(target, watcher) {
          self.send_system_message(target, SystemMessage::Watch { watchee: target.clone(), watcher: watcher.clone() });
        }
        return;
      }
    }
    let registered = self.inner.with(|s| {
      if self.is_stopped_own_function(s, watcher)
        || s
          .non_cell_watching
          .iter()
          .any(|entry| &entry.watcher == watcher && Self::same_watch_target(&entry.watchee, target))
      {
        return false;
      }
      s.non_cell_watching.push(NonCellWatch { watcher: watcher.clone(), watchee: target.clone(), message: None });
      true
    });
    if !registered {
      return;
    }
    if !self.register_target_side_now(target, watcher) {
      self.send_system_message(target, SystemMessage::Watch { watchee: target.clone(), watcher: watcher.clone() });
    }
  }

  /// Records `watcher` in the `watched_by` table of `target` when that table
  /// can be written now, and returns whether it did.
  fn register_target_side_now(&self, target: &ActorRef, watcher: &ActorRef) -> bool {
    if self.is_local(target) {
      if let Some(mailbox) = target.mailbox_endpoint() {
        if mailbox.is_closed() || !mailbox.is_started() {
          return false;
        }
        let mailbox = Arc::clone(mailbox);
        let previous = mailbox.insert_watched_by(watcher.watch_key(), watcher);
        if let Some(previous) = previous {
          if previous.is_none() && self.is_debug_lifecycle() {
            self.publish_debug(target, &alloc::format!("now watched by {watcher}"));
          }
          return true;
        }
        return false;
      }
    }
    if target.is_detached() {
      return true;
    }
    self.inner.with(|s| {
      let live_function = s.function_refs.contains(target) || s.waiting_function_refs.contains(target);
      let untold_guardian = [
        (self.user_guardian(), s.lifecycle.is_told(Guardian::User) || self.has_provided_user_guardian()),
        (&self.system_guardian, s.lifecycle.is_told(Guardian::System)),
        (&self.root_guardian, s.lifecycle.is_told(Guardian::Root)),
      ]
      .iter()
      .any(|(guardian, told)| !*told && Self::same_watch_target(target, guardian));
      if live_function || untold_guardian {
        if watcher != target
          && !s
            .non_cell_watched_by
            .iter()
            .any(|(held, held_watcher)| Self::same_watch_target(held, target) && held_watcher == watcher)
        {
          s.non_cell_watched_by.push((target.clone(), watcher.clone()));
        }
        return true;
      }
      false
    })
  }

  /// Returns whether `target` is one of this executor's three guardians and
  /// its watchers have not been told yet.
  fn is_untold_guardian(&self, target: &ActorRef) -> bool {
    self.inner.with(|s| {
      [
        (self.user_guardian(), s.lifecycle.is_told(Guardian::User) || self.has_provided_user_guardian()),
        (&self.system_guardian, s.lifecycle.is_told(Guardian::System)),
        (&self.root_guardian, s.lifecycle.is_told(Guardian::Root)),
      ]
      .iter()
      .any(|(guardian, told)| !*told && Self::same_watch_target(target, guardian))
    })
  }

  /// Tells `guardian` to its watchers at the point its branch has finished.
  /// The first call tells the watchers and a later one does nothing.
  fn tell_guardian(&self, guardian: &ActorRef) {
    let already_told = self.inner.with(|s| {
      let told = if guardian == self.user_guardian() {
        Some(Guardian::User)
      } else if guardian == &self.system_guardian {
        Some(Guardian::System)
      } else if guardian == &self.root_guardian {
        Some(Guardian::Root)
      } else {
        None
      };
      told.is_some_and(|guardian| s.lifecycle.mark_told(guardian))
    });
    // A provided guardian is a cell, which told its watchers as it ended.
    if already_told || (self.has_provided_user_guardian() && guardian == self.user_guardian()) {
      return;
    }
    self.notify_non_cell_watchers(guardian, true, false);
  }

  /// Returns whether `watcher` watches `target`, reading the watcher's own
  /// `watching` table.
  pub(crate) fn is_watching(&self, watcher: &ActorRef, target: &ActorRef) -> bool {
    if let Some(watching) = watcher.mailbox_endpoint().and_then(|mailbox| mailbox.is_watching(&target.watch_key())) {
      return watching;
    }
    self.inner.with(|s| {
      s.non_cell_watching
        .iter()
        .any(|entry| &entry.watcher == watcher && Self::same_watch_target(&entry.watchee, target))
    })
  }

  /// Stops `watcher` from receiving the notice of `target`.
  pub(crate) fn unwatch(&self, watcher: &ActorRef, target: &ActorRef) {
    if watcher != target && !self.owns(watcher) {
      self.send_system_message(watcher, SystemMessage::Unwatch { watchee: target.clone(), watcher: watcher.clone() });
      return;
    }
    if self.is_user_guardian(watcher) {
      self.unwatch_as_user_guardian(target);
      return;
    }
    if self.is_local(watcher) {
      if let Some(mailbox) = watcher.mailbox_endpoint() {
        let mailbox = Arc::clone(mailbox);
        let key = target.watch_key();
        let removed = mailbox.remove_watching(&key);
        if let Some((watching, notice)) = removed {
          self.account_for_removed_notice(notice.as_ref());
          self.remove_target_side_now(target, watcher);
          drop((watching, notice));
          return;
        }
        self.send_system_message(watcher, SystemMessage::Unwatch { watchee: target.clone(), watcher: watcher.clone() });
        return;
      }
    }
    let (dropped, still_watched) = self.inner.with(|s| {
      let mut kept = Vec::with_capacity(s.non_cell_watching.len());
      let mut dropped = Vec::new();
      for entry in core::mem::take(&mut s.non_cell_watching) {
        if &entry.watcher == watcher && Self::same_watch_target(&entry.watchee, target) {
          dropped.push(entry);
        } else {
          kept.push(entry);
        }
      }
      s.non_cell_watching = kept;
      let still_watched =
        s.function_watching.iter().any(|(held, watched)| held == watcher && Self::same_watch_target(watched, target));
      (dropped, still_watched)
    });
    drop(dropped);
    if !still_watched || self.owns(target) {
      self.remove_target_side_now(target, watcher);
    }
  }

  /// Removes `watcher` from the `watched_by` table of `target` when it can be
  /// written now, and otherwise sends the `Unwatch` so the target removes it.
  fn remove_target_side_now(&self, target: &ActorRef, watcher: &ActorRef) {
    if self.is_local(target) {
      if let Some(mailbox) = target.mailbox_endpoint() {
        if !mailbox.is_closed() {
          let mailbox = Arc::clone(mailbox);
          let removed = mailbox.remove_watched_by(&watcher.watch_key());
          if let Some(removed) = removed {
            if removed.is_some() && self.is_debug_lifecycle() {
              self.publish_debug(target, &alloc::format!("no longer watched by {watcher}"));
            }
            return;
          }
        }
      }
    }
    if target.is_detached() {
      return;
    }
    let (handled, dropped) = self.inner.with(|s| {
      let live_function = s.function_refs.contains(target) || s.waiting_function_refs.contains(target);
      let untold_guardian = [
        (self.user_guardian(), s.lifecycle.is_told(Guardian::User) || self.has_provided_user_guardian()),
        (&self.system_guardian, s.lifecycle.is_told(Guardian::System)),
        (&self.root_guardian, s.lifecycle.is_told(Guardian::Root)),
      ]
      .iter()
      .any(|(guardian, told)| !*told && Self::same_watch_target(target, guardian));
      if live_function || untold_guardian {
        let mut kept = Vec::with_capacity(s.non_cell_watched_by.len());
        let mut dropped = Vec::new();
        for pair in core::mem::take(&mut s.non_cell_watched_by) {
          if Self::same_watch_target(&pair.0, target) && &pair.1 == watcher {
            dropped.push(pair);
          } else {
            kept.push(pair);
          }
        }
        s.non_cell_watched_by = kept;
        (true, dropped)
      } else {
        (false, Vec::new())
      }
    });
    drop(dropped);
    if handled {
      return;
    }
    self.send_system_message(target, SystemMessage::Unwatch { watchee: target.clone(), watcher: watcher.clone() });
  }

  /// Runs every mailbox that has work, and delivers every envelope that is
  /// waiting at the boundary, until nothing is left.
  pub(crate) fn run_until_idle(&self) {
    loop {
      self.fire_due_timers();
      let polled = self.take_one_from_boundary();
      // With no work left, the end of the system moves on; a stage it
      // starts can give the drive more work.
      let next = self.manual.pop().or_else(|| {
        self.advance_termination();
        self.manual.pop()
      });
      let Some(task) = next else {
        if polled {
          continue;
        }
        return;
      };
      self.run_task(task, None);
      if self.inner.with(|s| s.pending_unsubscriber_debug.is_some()) {
        return;
      }
    }
  }

  /// Runs every task that is left, also one an executor of the pools runs,
  /// until nothing is left, as a caller that must finish the end itself does.
  pub(crate) fn run_end_until_idle(&self) {
    loop {
      self.fire_due_timers();
      let polled = self.take_one_from_boundary();
      // With no work left, the end of the system moves on; a stage it
      // starts can give the drive more work.
      let next = self.manual.pop_any().or_else(|| {
        self.advance_termination();
        self.manual.pop_any()
      });
      let Some(task) = next else {
        if polled {
          continue;
        }
        return;
      };
      self.run_task(task, None);
      if self.inner.with(|s| s.pending_unsubscriber_debug.is_some()) {
        return;
      }
    }
  }

  /// Takes the unsubscriber debug event waiting to be published, if one is waiting.
  pub(crate) fn take_unsubscriber_debug(&self) -> Option<PendingUnsubscriberDebug> {
    self.inner.with(|s| s.pending_unsubscriber_debug.take())
  }

  /// Completes the debug publication of `unsubscriber`.
  fn complete_debug(&self, unsubscriber: &ActorRef) {
    // The lane stays open while the watch change is decided, so a death that
    // arrives meanwhile is held rather than handed over before the change.
    let follow_up = self.inner.with(|s| {
      s.debug_lanes.iter().find(|lane| &lane.follow_up.unsubscriber == unsubscriber).map(|lane| lane.follow_up.clone())
    });
    let Some(follow_up) = follow_up else {
      return;
    };
    if !self.is_terminated() {
      let subscribed = follow_up.bus.has_subscriptions(&follow_up.subscriber);
      if follow_up.register {
        if subscribed && !self.holds_death_of(&follow_up.unsubscriber, &follow_up.subscriber) {
          self.watch(&follow_up.unsubscriber, &follow_up.subscriber);
        }
      } else if !subscribed {
        self.unwatch(&follow_up.unsubscriber, &follow_up.subscriber);
      }
    }
    drop(follow_up);
    let lane = self.inner.with(|s| {
      s.debug_lanes
        .iter()
        .position(|lane| &lane.follow_up.unsubscriber == unsubscriber)
        .map(|pos| s.debug_lanes.remove(pos))
    });
    let Some(lane) = lane else {
      return;
    };
    let unsubscriber = lane.follow_up.unsubscriber.clone();
    for envelope in lane.waiting.into_iter().rev() {
      self.manual.prepend(ManualTask::Envelope(envelope));
    }
    self.release_deaths_when_idle(&unsubscriber);
  }

  /// Records the subscription table whose notices `unsubscriber` takes.
  ///
  /// The stream records its own unsubscriber when it creates it, before any
  /// watch exists; an unsubscriber handed to `init_unsubscriber` is recorded
  /// when the executor takes its first notice.
  pub(crate) fn record_unsubscriber(&self, unsubscriber: &ActorRef, bus: &EventStreamBusWeak) {
    self.inner.with(|s| {
      if !s.unsubscriber_deaths.iter().any(|deaths| &deaths.unsubscriber == unsubscriber) {
        s.unsubscriber_deaths.push(UnsubscriberDeaths {
          unsubscriber: unsubscriber.clone(),
          bus: bus.clone(),
          held: Vec::new(),
          releasing: false,
        });
      }
    });
  }

  /// Returns whether `unsubscriber` has a `Terminated` of `subscriber` waiting.
  fn holds_death_of(&self, unsubscriber: &ActorRef, subscriber: &ActorRef) -> bool {
    self.inner.with(|s| {
      s.unsubscriber_deaths.iter().filter(|deaths| &deaths.unsubscriber == unsubscriber).any(|deaths| {
        deaths.held.iter().any(|death| {
          death.message().downcast_ref::<Terminated>().is_some_and(|terminated| terminated.target() == subscriber)
        })
      })
    })
  }

  /// Returns whether the unsubscriber of `deaths` is busy with notices sent
  /// before now: a debug publication of it is open, or its stream has posted
  /// a notice the executor has not handled yet.
  ///
  /// Read under the executor's state lock, so a death from another system's
  /// executor, which holds no permit of this one, is held or handed over in
  /// the same step as this decision, never between it and a release. The
  /// table's own lock is a leaf: nothing takes the executor's lock under it.
  fn busy_in(lanes: &[DebugLane], deaths: &UnsubscriberDeaths) -> (bool, Option<EventStreamBus>) {
    let lane_open = lanes.iter().any(|lane| lane.follow_up.unsubscriber == deaths.unsubscriber);
    let bus = deaths.bus.upgrade();
    let in_flight = bus.as_ref().map_or(0, EventStreamBus::notices_in_flight);
    (lane_open || in_flight > 0, bus)
  }

  /// Sends a `Terminated` to a watcher without a cell, unless the watcher is
  /// an unsubscriber still busy with notices sent before the death: then the
  /// notice waits until they are handled. A second death of the same target
  /// held behind the first is dropped, as an actor is told of a death once.
  fn send_terminated_to_non_cell(&self, watcher: &ActorRef, message: Message, sender: ActorRef) {
    let death = Envelope::new(watcher.clone(), message, sender);
    // The death that is not kept and the table are returned and dropped
    // after the lock is released.
    let (unheld, repeated, bus) = self.inner.with(|s| {
      let lanes = &s.debug_lanes;
      let Some(deaths) = s.unsubscriber_deaths.iter_mut().find(|deaths| &deaths.unsubscriber == watcher) else {
        return (Some(death), None, None);
      };
      let (busy, bus) = Self::busy_in(lanes, deaths);
      // Deaths held, or one a release is handing over now, go first.
      if !busy && deaths.held.is_empty() && !deaths.releasing {
        return (Some(death), None, bus);
      }
      let target = death.message().downcast_ref::<Terminated>().map(Terminated::target);
      let repeated =
        deaths.held.iter().any(|held| held.message().downcast_ref::<Terminated>().map(Terminated::target) == target);
      if repeated {
        return (None, Some(death), bus);
      }
      deaths.held.push(death);
      (None, None, bus)
    });
    drop((repeated, bus));
    match unheld {
      | Some(death) => {
        let (watcher, message, sender) = death.into_parts();
        watcher.expect("a Terminated names its watcher").send_message(message, sender);
      },
      | None => self.release_deaths_when_idle(watcher),
    }
  }

  /// Hands the held `Terminated` notices of `unsubscriber` over, in the order
  /// they arrived, once it is busy with no earlier notice. They go to the
  /// unsubscriber at once, so no death waits between the hold and its handler
  /// where a later Register could watch the stopped subscriber again.
  ///
  /// One driver at a time hands them over: a driver that finds another one
  /// releasing leaves the deaths to it. Each death leaves the table only as
  /// it is handed over, and when a handler unwinds, the rest stay held and
  /// the next driver hands them over.
  fn release_deaths_when_idle(&self, unsubscriber: &ActorRef) {
    let mut resume: Option<DeathReleaseGuard<'_>> = None;
    loop {
      let owns = resume.is_some();
      let (next, bus) = self.inner.with(|s| {
        let lanes = &s.debug_lanes;
        let Some(deaths) = s.unsubscriber_deaths.iter_mut().find(|deaths| &deaths.unsubscriber == unsubscriber) else {
          return (None, None);
        };
        if deaths.releasing && !owns {
          return (None, None);
        }
        let (busy, bus) = Self::busy_in(lanes, deaths);
        if busy || deaths.held.is_empty() {
          deaths.releasing = false;
          return (None, bus);
        }
        deaths.releasing = true;
        (Some(deaths.held.remove(0)), bus)
      });
      drop(bus);
      let Some(death) = next else {
        break;
      };
      resume.get_or_insert_with(|| DeathReleaseGuard { shared: self, unsubscriber: Some(unsubscriber.clone()) });
      let (watcher, message, sender) = death.into_parts();
      watcher.expect("a held Terminated names its unsubscriber").send_message(message, sender);
    }
    if let Some(mut resume) = resume {
      resume.unsubscriber = None;
    }
  }

  /// Hands at most one normal message to an actor, or delivers at most one
  /// envelope from the boundary, and returns whether it did.
  pub(crate) fn run_one(&self) -> bool {
    self.fire_due_timers();
    self.take_one_from_boundary();
    self.run_one_ready()
  }

  /// Tries the work that is already waiting without firing timers or polling.
  pub(crate) fn run_one_without_poll(&self) -> bool {
    self.run_one_ready()
  }

  fn run_one_ready(&self) -> bool {
    while let Some(task) = self.manual.pop() {
      if self.run_task(task, Some(Throughput::new(1))) {
        return true;
      }
      if self.inner.with(|s| s.pending_unsubscriber_debug.is_some()) {
        return false;
      }
    }
    false
  }

  fn take_one_from_boundary(&self) -> bool {
    if let Some(envelope) = self.boundary.poll() {
      self.manual.submit(ManualTask::Envelope(envelope));
      true
    } else {
      false
    }
  }

  /// Runs one piece of work and returns whether it handed a normal message to
  /// an actor or delivered an envelope.
  fn run_task(&self, (task, user_turn): ReadyTask<ActorCell>, budget: Option<Throughput>) -> bool {
    let fatal = FatalOnUnwind::delivery(self);
    let in_run = InRunGuard::enter(self);
    let delivered = match task {
      | ManualTask::Envelope(envelope) => self.deliver(envelope, budget),
      | ManualTask::Run(run) => self.run_mailbox(run, budget),
      | ManualTask::UserGuardianFailure { failure, table_parent, .. } => {
        self.decide_user_failure(*failure, table_parent.as_ref());
        false
      },
      | ManualTask::UserGuardianSupervise(child) => {
        let guardian = self.user_guardian().clone();
        self.supervise_attached(&guardian, &child);
        false
      },
      | ManualTask::SystemGuardianSupervise(child) => {
        let guardian = self.system_guardian.clone();
        self.supervise_attached(&guardian, &child);
        false
      },
      | ManualTask::ResumeDebug(work) => {
        let old = self.inner.with(|s| s.pending_unsubscriber_debug.replace(work));
        drop(old);
        false
      },
      | ManualTask::CompleteDebug(unsubscriber) => {
        self.complete_debug(&unsubscriber);
        false
      },
      | ManualTask::ReleaseDeaths(unsubscriber) => {
        self.release_deaths_when_idle(&unsubscriber);
        false
      },
    };
    let user_ready = user_turn.is_some_and(UserTurn::finish);
    let run_ready = in_run.finish();
    self.finish_requested_fatal_shutdown();
    fatal.disarm();
    // The end moves on outside the delivery's guard: a panic in a stage's
    // own work, such as a watcher a guardian tells, is not a delivery that
    // escaped, and the stage's guard marks it as the drive of the end does.
    self.advance_termination();
    if (user_ready || run_ready) && !self.is_terminated() {
      self.manual.notify();
    }
    delivered
  }

  /// Does what the end of a run owes: a requested fatal shutdown once the
  /// actor is back in its mailbox, and the next stages of the end.
  fn settle_after_run(&self) {
    self.finish_requested_fatal_shutdown();
    self.advance_termination();
  }

  /// Drives a requested fatal shutdown once no actor's cell is out.
  fn finish_requested_fatal_shutdown(&self) {
    let fatal_shutdown = self.inner.with(|s| {
      s.can_settle_termination() && s.lifecycle.is_fatal_shutdown_requested() && !s.lifecycle.is_terminating()
    });
    if fatal_shutdown {
      self.finish_fatal_termination();
    }
  }

  /// Runs one mailbox, then does what the run left.
  fn run_mailbox(&self, run: MailboxRun<ActorCell>, budget: Option<Throughput>) -> bool {
    let mut env = self.shared_arc();
    let report = run.run(&mut env, budget);
    // The rest waits for the next drive, also for a calling-thread mailbox:
    // a run with a budget (`run_one`) stops after it (#259).
    if let MailboxOutcome::Again(again) = report.outcome {
      self.manual.submit_queued(ManualTask::Run(again));
    }
    self.finish_run();
    report.delivered > 0
  }

  /// Runs `sleep`, giving the permit of the system back for its length when
  /// other callers wait for it and this call took the permit itself, not
  /// reused one further out on its stack (#256). A caller that sleeps while
  /// it holds the permit would keep every waiter asleep with it.
  fn sleep_released<R>(&self, sleep: impl FnOnce() -> R) -> R {
    match self.inner.with(|s| s.self_handle.as_ref().and_then(Weak::upgrade)) {
      | Some(gate) => gate.sleep_released(sleep),
      | None => sleep(),
    }
  }

  /// Returns how long one sleep for an arrival may last. In a system whose
  /// callers wait for the permit, several callers may sleep on the one
  /// arrival signal at once, and one that wakes takes the signal from the
  /// others; each sleep is kept short so that the others look again for
  /// work (#256).
  fn arrival_sleep(&self, wait: Duration) -> Duration {
    let shared = self.inner.with(|s| s.self_handle.as_ref().and_then(Weak::upgrade)).is_some_and(|gate| gate.waits());
    if shared {
      wait.min(SHARED_ARRIVAL_SLICE)
    } else {
      wait
    }
  }

  /// Does what a run left, now that the actor is back in its mailbox.
  fn finish_run(&self) {
    self.fire_due_timers();
  }

  /// Hands one normal message to the actor of `cell` (Pekko's `ActorCell.invoke`).
  fn invoke(&self, cell: &mut ActorCell, mailbox: &Mailbox<ActorCell>, envelope: Envelope) -> Next {
    let (message, sender) = envelope.into_message();
    cell.set_failed_message(None);
    let arrived_terminated = message.is::<Terminated>();
    // A `Terminated` is logged as it arrives, before a `watch_with` message
    // replaces it or a notice for an actor no longer watched drops it, as
    // `autoReceiveMessage` logs before `receivedTerminated`.
    if arrived_terminated {
      self.publish_auto_receive(cell, &message, &sender);
    }
    let Some(message) = self.prepare_terminated_message(cell, message) else {
      return Next::Continue;
    };
    let Some((message, sender)) = self.prepare_timer_message(cell, message, sender) else {
      return Next::Continue;
    };
    #[cfg(feature = "test-support")]
    if let Some(control) = message.downcast_ref::<ActorControl>() {
      return self.invoke_actor_control(cell, &message, control);
    }
    // A message a timer carried is logged once it is unwrapped, as Pekko's
    // `Timers.aroundReceive` hands an auto-received one to `autoReceiveMessage`.
    if !arrived_terminated {
      self.publish_auto_receive(cell, &message, &sender);
    }
    if message.is::<Kill>() {
      return self.invoke_kill(cell, mailbox, message, sender);
    }
    if message.is::<PoisonPill>() {
      return self.invoke_poison_pill(cell, mailbox);
    }
    let key = cell.key();
    let influences = !self.is_not_influence_receive_timeout(&message);
    let timeout_before = self.receive_timeout_before(key, influences);
    let catcher = self.inner.with(|s| {
      s.running.push(key);
      s.catcher.clone()
    });
    let frame = FrameGuard { shared: self, key };
    let failed_payload = message.clone();
    let (outcome, sender, death_pact) = if let Some(identify) = message.downcast_ref::<Identify>() {
      Self::invoke_identify(cell, identify, sender, catcher.as_deref())
    } else {
      cell.receive(self, message, sender, catcher.as_deref())
    };
    drop(frame);
    if let Err(message) = self.receive_timeout_after(key, influences, timeout_before) {
      self.report_receive_timeout_rejection(cell, message);
    }
    self.fire_due_timers();
    match outcome {
      | RunOutcome::Completed => Next::Continue,
      | RunOutcome::Failed { message, cause_type, payload } => {
        cell.set_failed_message(Some(FailedMessage { sender, message: failed_payload, is_child_failure: false }));
        // A stop after a reply, which the message asked for before it
        // failed, wins: its `Terminate` is queued, and no decision applies.
        if cell.has_deferred_replies() {
          return Next::Continue;
        }
        let (kind, cause_name, message, cause_type, cause_payload) = match death_pact {
          | Some(exception) => (
            FailureKind::DeathPact,
            DEATH_PACT_CAUSE,
            Some(String::from(exception.message())),
            core::any::type_name::<DeathPactException>(),
            Some(ErrorCause::from_payload(Box::new(exception))),
          ),
          | None => {
            (FailureKind::MessageHandling, cause_type, message, cause_type, payload.map(ErrorCause::from_payload))
          },
        };
        let failure = Failure {
          child: cell.self_ref(),
          kind,
          cause_name,
          message,
          cause_type,
          cause_payload,
          original_actor: None,
          initialization_path: None,
          restart_cause: None,
          escalation: false,
        };
        self.handle_invoke_failure(cell, mailbox, failure, &[]);
        Next::Continue
      },
    }
  }

  /// Intercepts an internal timer envelope, discarding stale deliveries and
  /// unwrapping valid ones (re-targeting `sender` to `self` for auto-received
  /// messages as in Pekko's `Timers.aroundReceive`).
  fn prepare_timer_message(
    &self,
    cell: &mut ActorCell,
    message: Message,
    mut sender: ActorRef,
  ) -> Option<(Message, ActorRef)> {
    let Some(header) = TimerSchedulerImpl::extract_timer_msg(&message).cloned() else {
      return Some((message, sender));
    };
    let Some(unwrapped) = cell.intercept_timer_msg(&header) else {
      let key = cell.key();
      let influences = !self.is_not_influence_receive_timeout(&message);
      let timeout_before = self.receive_timeout_before(key, influences);
      if let Err(err_message) = self.receive_timeout_after(key, influences, timeout_before) {
        self.report_receive_timeout_rejection(cell, err_message);
      }
      self.fire_due_timers();
      return None;
    };
    if unwrapped.is::<PoisonPill>() || unwrapped.is::<Kill>() {
      sender = cell.self_ref();
    }
    Some((unwrapped, sender))
  }

  /// Takes the snapshot `cell`'s instance publishes for a test's read,
  /// under the catcher when one is set; a snapshot that panics reads as
  /// none.
  #[cfg(feature = "test-support")]
  fn caught_probe_snapshot(&self, cell: &ActorCell) -> Option<Box<dyn core::any::Any + Send + Sync>> {
    match self.inner.with(|s| s.catcher.clone()) {
      | Some(catcher) => {
        let mut taken = None;
        match catcher.run(&mut || taken = cell.probe_snapshot()) {
          | RunOutcome::Completed => taken,
          | RunOutcome::Failed { .. } => None,
        }
      },
      | None => cell.probe_snapshot(),
    }
  }

  #[cfg(feature = "test-support")]
  fn invoke_actor_control(&self, cell: &mut ActorCell, message: &Message, control: &ActorControl) -> Next {
    let key = cell.key();
    let timeout_check = control.check_receive_timeout.then(|| {
      let influences = !self.is_not_influence_receive_timeout(message);
      (influences, self.receive_timeout_before(key, influences))
    });
    if let Some(handle) = cell.handle().cloned() {
      let snapshot = self.caught_probe_snapshot(cell);
      let setting = self.receive_timeout_setting(key);
      handle.note_probe(control.sequence, snapshot, setting);
    }
    if let Err(message) =
      timeout_check.map_or(Ok(()), |(influences, before)| self.receive_timeout_after(key, influences, before))
    {
      self.report_receive_timeout_rejection(cell, message);
    }
    self.fire_due_timers();
    Next::Continue
  }

  fn invoke_kill(
    &self,
    cell: &mut ActorCell,
    mailbox: &Mailbox<ActorCell>,
    message: Message,
    sender: ActorRef,
  ) -> Next {
    let key = cell.key();
    let timeout_before = self.receive_timeout_before(key, true);
    cell.set_failed_message(Some(FailedMessage { sender, message, is_child_failure: false }));
    let failure = Failure {
      child: cell.self_ref(),
      kind: FailureKind::Killed,
      cause_name: ACTOR_KILLED_CAUSE,
      message: Some(ACTOR_KILLED_MESSAGE.to_string()),
      cause_type: core::any::type_name::<ActorKilledException>(),
      cause_payload: Some(ErrorCause::from_payload(Box::new(ActorKilledException::new(ACTOR_KILLED_MESSAGE)))),
      original_actor: None,
      initialization_path: None,
      restart_cause: None,
      escalation: false,
    };
    self.handle_invoke_failure(cell, mailbox, failure, &[]);
    if let Err(message) = self.receive_timeout_after(key, true, timeout_before) {
      self.report_receive_timeout_rejection(cell, message);
    }
    self.fire_due_timers();
    Next::Continue
  }

  /// Publishes `received AutoReceiveMessage Envelope(<message>,<sender>)` from
  /// the actor of `cell` when `pekko.actor.debug.autoreceive` is on and the cell
  /// receives `message` itself (Pekko's `ActorCell.autoReceiveMessage`). The
  /// cell's handle is cloned only when the event is published.
  ///
  /// The cell is out of its mailbox here, so the event is published inside a
  /// frame of the actor: a subscriber that resolves the actor's path while the
  /// event is delivered finds it alive, as Pekko's cell is while it logs.
  fn publish_auto_receive(&self, cell: &ActorCell, message: &Message, sender: &ActorRef) {
    self.publish_auto_receive_from(
      || {
        let self_ref = cell.self_ref();
        (self.enter_frame(&self_ref), self_ref)
      },
      message,
      sender,
    );
  }

  /// Publishes the auto-received message's Debug from the actor `recipient`
  /// names, calling it only when the event is published. `recipient` also
  /// returns a scope, such as the actor's frame, held while the event is
  /// delivered.
  fn publish_auto_receive_from<G>(
    &self,
    recipient: impl FnOnce() -> (G, ActorRef),
    message: &Message,
    sender: &ActorRef,
  ) {
    let auto_received =
      message.is::<PoisonPill>() || message.is::<Kill>() || message.is::<Identify>() || message.is::<Terminated>();
    if auto_received && self.debug_settings().autoreceive() {
      let text = Self::auto_receive_text(message);
      let envelope = alloc::format!("received AutoReceiveMessage Envelope({text},{sender})");
      let (_scope, recipient) = recipient();
      self.publish_debug(&recipient, &envelope);
    }
  }

  /// Returns the text of a message the cell receives itself rather than the
  /// behaviour.
  ///
  /// No cell receives an `ActorSelectionMessage`: a selection is resolved
  /// along the tree to its targets, as Pekko's `deliverSelection` does for
  /// local actors, and an unresolved one goes to the system's carrier.
  fn auto_receive_text(message: &Message) -> String {
    if message.is::<PoisonPill>() {
      String::from("PoisonPill")
    } else if message.is::<Kill>() {
      String::from("Kill")
    } else if let Some(identify) = message.downcast_ref::<Identify>() {
      alloc::format!("Identify({})", identify.message_id().display_text())
    } else if let Some(terminated) = message.downcast_ref::<Terminated>() {
      alloc::format!("Terminated({})", terminated.target())
    } else {
      message.display_text()
    }
  }

  fn invoke_poison_pill(&self, cell: &mut ActorCell, mailbox: &Mailbox<ActorCell>) -> Next {
    let key = cell.key();
    let timeout_before = self.receive_timeout_before(key, true);
    mailbox.system_enqueue(SystemMessage::Terminate).ok();
    if let Err(message) = self.receive_timeout_after(key, true, timeout_before) {
      self.report_receive_timeout_rejection(cell, message);
    }
    self.fire_due_timers();
    Next::Continue
  }

  fn invoke_identify(
    cell: &ActorCell,
    identify: &Identify,
    sender: ActorRef,
    catcher: Option<&dyn FailureCatcher>,
  ) -> (RunOutcome, ActorRef, Option<DeathPactException>) {
    // Pekko's `autoReceiveMessage` answers `Identify` before the
    // behaviour sees it, and `NotInfluenceReceiveTimeout` keeps the
    // deadline as it was.
    let target = cell.self_ref();
    let mut identity =
      Some(Message::new(ActorIdentity::from_message(identify.message_id().clone(), Some(target.clone()))));
    let outcome = match catcher {
      | Some(catcher) => catcher.run(&mut || {
        if let Some(identity) = identity.take() {
          sender.send_message(identity, target.clone());
        }
      }),
      | None => {
        if let Some(identity) = identity.take() {
          sender.send_message(identity, target);
        }
        RunOutcome::Completed
      },
    };
    (outcome, sender, None)
  }

  /// Resolves an incoming `Terminated` against the cell's queued death-watch
  /// notices, returning `None` when the notice is dropped.
  fn prepare_terminated_message(&self, cell: &mut ActorCell, message: Message) -> Option<Message> {
    let Some(notice) = message.downcast_ref::<Terminated>() else {
      return Some(message);
    };
    let key = cell.key();
    let timeout_before = self.receive_timeout_before(key, true);
    match cell.death_watch_mut().take_terminated(&notice.target().watch_key()) {
      | None => {
        if let Err(message) = self.receive_timeout_after(key, true, timeout_before) {
          self.report_receive_timeout_rejection(cell, message);
        }
        self.fire_due_timers();
        None
      },
      | Some(notice) => {
        self.account_for_removed_notice(Some(&notice));
        Some(notice.into_custom().unwrap_or(message))
      },
    }
  }

  /// Waits at most `max` for work: a mailbox to run, an envelope at the
  /// boundary, or a message that reached a function reference.
  pub(crate) fn await_envelope(&self, max: Duration) -> bool {
    self.fire_due_timers();
    let arrived = self.arrivals.as_ref().map_or(0, |arrivals| arrivals.count());
    let has_work = |shared: &Self| {
      shared.manual.has_runnable()
        || shared.has_internal_tasks()
        || shared.boundary.has_pending()
        || shared.arrivals.as_ref().is_some_and(|arrivals| arrivals.count() != arrived)
    };
    if has_work(self) {
      return true;
    }
    let wait_cap = self.time_until_next_timer().map_or(max, |wait| max.min(wait));
    let Some(arrivals) = self.arrivals.clone() else {
      // The boundary is polled holding the permit, so that an envelope taken
      // from it is queued before another caller can take a later one; the
      // permit is handed to the callers that wait between the polls (#256).
      let started = self.now_opt();
      let mut waited = Duration::ZERO;
      while waited < wait_cap {
        let slice = (wait_cap - waited).min(POLL_SLICE);
        if let Some(envelope) = self.boundary.poll_within(slice) {
          self.manual.submit(ManualTask::Envelope(envelope));
        }
        self.sleep_released(|| ());
        waited = match (started, self.now_opt()) {
          | (Some(started), Some(now)) => now.saturating_sub(started).max(waited + slice),
          | _ => waited + slice,
        };
        self.fire_due_timers();
        if has_work(self) {
          return true;
        }
      }
      self.fire_due_timers();
      return has_work(self);
    };
    let use_boundary_clock = self.earliest_timer_deadline().is_none() && self.boundary.monotonic_time().is_some();
    let wait_clock = |shared: &Self| {
      if use_boundary_clock {
        shared.boundary.monotonic_time()
      } else {
        shared.now_opt()
      }
    };
    // A caller that sleeps without the permit (#256) may find on waking
    // that another thread set a timer it must not sleep past; it returns, and
    // its caller waits again against the new deadline.
    let first_timer = self.earliest_timer_deadline();
    let timers_moved = |shared: &Self| shared.earliest_timer_deadline() != first_timer;
    let Some(start) = wait_clock(self) else {
      while self.sleep_released(|| arrivals.wait(self.arrival_sleep(wait_cap))) {
        if has_work(self) || timers_moved(self) {
          return has_work(self);
        }
      }
      return has_work(self);
    };
    let wait_cap = match self.earliest_timer_deadline() {
      | Some(deadline) if deadline <= start => {
        self.fire_due_timers();
        return has_work(self);
      },
      | Some(deadline) => max.min(deadline - start),
      | None => max,
    };
    let deadline = start.saturating_add(wait_cap);
    let mut unchanged_waits = 0_u32;
    loop {
      let now = wait_clock(self).unwrap_or(deadline);
      if now >= deadline {
        self.fire_due_timers();
        return has_work(self);
      }
      let signaled = self.sleep_released(|| arrivals.wait(self.arrival_sleep(deadline - now)));
      self.fire_due_timers();
      if has_work(self) {
        return true;
      }
      if timers_moved(self) {
        return false;
      }
      if signaled {
        if wait_clock(self).is_some_and(|reading| reading > now) {
          unchanged_waits = 0;
        } else {
          unchanged_waits += 1;
          if unchanged_waits >= 128 {
            return has_work(self);
          }
        }
      }
      if !signaled {
        return has_work(self);
      }
    }
  }

  /// Starts the ordinary end of the system and returns at once.
  ///
  /// Mirrors Pekko's `terminate()`, which only starts the end and answers
  /// `whenTerminated` (`ActorSystem.scala:1120-1148`): the end is recorded,
  /// and the ordinary drive of the system (`run_one`, `run_until_idle`, the
  /// waits that drive it) takes it from there, stage by stage. Wherever it
  /// is called from - outside every run, inside an actor's `receive`, or
  /// inside a termination callback - the call itself never stops an actor,
  /// runs a hook or closes the system.
  pub(crate) fn begin_termination(&self) {
    if self.is_terminated() {
      return;
    }
    self.inner.with(|s| s.lifecycle.request_end());
  }

  /// Reserves the end of the system once a guardian has stopped: it starts
  /// after the work queued before it has run.
  fn reserve_termination(&self) {
    self.inner.with(|s| s.lifecycle.reserve());
  }

  /// Moves the ordinary end on as far as it can go without driving any work:
  /// each stage starts once, and the next stage follows when this one is
  /// complete. It is called wherever the drive of the system returns, so the
  /// end moves on as the branches stop, the notices arrive and the hooks
  /// answer. The last stage only marks the system ready to close; it closes
  /// at the next settle point.
  ///
  /// A reserved end starts once the work queued before it has run: a message
  /// a sender posted to a guardian that is going down must reach the dead
  /// letter rules while the subscribers that watch them are still open, as
  /// Pekko's mailbox clean-up delivers it before the branch teardown stops
  /// those subscribers.
  fn advance_termination(&self) {
    self.advance_end(false);
  }

  /// Moves the end on as [`advance_termination`](Self::advance_termination)
  /// does. A requested end starts outside every run and every termination
  /// callback; `start_now` starts it without waiting for the queued work, as
  /// a call made there does.
  fn advance_end(&self, start_now: bool) {
    // A run nested in an actor's `receive` or in a termination callback
    // leaves the end to the run that holds them, as no stage may stop what
    // the caller still runs.
    if self.is_terminated() || !self.inner.with(|s| s.can_settle_termination()) {
      return;
    }
    let started = self.inner.with(|s| {
      if s.lifecycle.is_terminating() {
        return None;
      }
      if s.lifecycle.end().is_none() {
        let reserved_ready = s.lifecycle.is_reserved() && (start_now || self.manual.is_empty());
        if !s.lifecycle.is_end_requested() && !reserved_ready {
          return None;
        }
        s.lifecycle.clear_reservation();
        let order = s.lifecycle.termination_order();
        let (first, listener) = match s.lifecycle.system_guardian_phase() {
          | SystemGuardianPhase::Active => (EndStage::first(order), s.dead_letter_listener.take()),
          | SystemGuardianPhase::Terminating => (EndStage::Hooks, None),
          | SystemGuardianPhase::Stopped => (EndStage::SystemBranch(SystemDown::AfterHooks), None),
        };
        s.lifecycle.start_end(first, order);
        s.lifecycle.begin_terminating();
        return Some(listener.map(|listener| (listener, s.event_stream.clone())));
      }
      s.lifecycle.begin_terminating();
      Some(None)
    });
    let Some(listener) = started else {
      return;
    };
    let fatal = FatalOnUnwind::new(self);
    if let Some((listener, stream)) = listener {
      // Unsubscribe before the branches stop, so the messages the stop
      // dead-letters neither log nor make new dead letters, and then stop
      // the listener itself (Pekko unsubscribes in its `postStop`).
      if let Some(stream) = stream {
        stream.unsubscribe_all(Some(listener.clone()));
      }
      self.stop(&listener);
    }
    while let Some(end) = self.inner.with(|s| s.lifecycle.end()) {
      if !end.entered {
        // The stage counts as begun only once its entry has run, so an entry
        // that unwinds is run again by the next drive.
        self.enter_end_stage(end.stage);
        self.inner.with(|s| s.lifecycle.enter_stage());
      }
      if !self.end_stage_complete(end.stage) {
        // The boundary's envelopes are work too: a registration a stopping
        // actor sends must reach its receiver before the stage moves on.
        let idle = self.manual.is_empty() && !self.boundary.has_pending();
        // A notice that waits in a suspended mailbox cannot be delivered,
        // so with no work left it does not hold back the branches after it.
        let undeliverable = idle && matches!(end.stage, EndStage::UserNotices | EndStage::SystemNotices(_));
        if !undeliverable {
          // With no work left the branch must still stop what has not been
          // asked to: a reference made after the stage began, or an actor
          // whose stop a recreation took back.
          if idle {
            self.stop_again(end.stage);
          }
          break;
        }
      }
      self.leave_end_stage(end.stage, end.order);
      match end.stage.next(end.order) {
        | Some(next) => self.inner.with(|s| s.lifecycle.move_to(next)),
        | None => break,
      }
    }
    self.inner.with(|s| s.lifecycle.end_terminating());
    fatal.disarm();
  }

  /// Starts `stage`: a branch is asked to stop, and the last stage marks the
  /// system ready to close.
  fn enter_end_stage(&self, stage: EndStage) {
    match stage {
      | EndStage::UserBranch => {
        self.close_user_guardian_watch();
        self.stop_branch(&self.user_guardian().clone());
      },
      | EndStage::SystemBranch(SystemDown::First) => {
        let loggers = self
          .inner
          .with(|s| {
            s.lifecycle.set_system_guardian_phase(SystemGuardianPhase::Stopped);
            s.lifecycle.mark_down(Guardian::System);
            s.event_stream.clone()
          })
          .as_ref()
          .map(EventStream::stop_default_loggers)
          .unwrap_or_default();
        for logger in loggers {
          self.stop(&logger);
        }
        self.stop_branch(&self.system_guardian.clone());
      },
      | EndStage::SystemBranch(SystemDown::AfterHooks) => {
        let stream = self.inner.with(|s| {
          s.lifecycle.set_system_guardian_phase(SystemGuardianPhase::Stopped);
          s.event_stream.clone()
        });
        let loggers = stream.as_ref().map(EventStream::stop_default_loggers).unwrap_or_default();
        for logger in loggers {
          self.stop(&logger);
        }
        self.inner.with(|s| s.lifecycle.mark_down(Guardian::System));
        self.stop_branch(&self.system_guardian.clone());
      },
      | EndStage::RootBranch => {
        self.inner.with(|s| s.lifecycle.mark_down(Guardian::Root));
        self.stop_branch(&self.root_guardian.clone());
      },
      | EndStage::Finish => self.inner.with(|s| s.lifecycle.ready_to_finish()),
      | EndStage::UserNotices | EndStage::Hooks | EndStage::SystemNotices(_) => {},
    }
  }

  /// Asks the branch of `stage` again to stop what it holds that is not
  /// stopping yet. An actor that waits for its children is left alone.
  fn stop_again(&self, stage: EndStage) {
    let guardian = match stage {
      | EndStage::UserBranch => self.user_guardian().clone(),
      | EndStage::SystemBranch(_) => self.system_guardian.clone(),
      | EndStage::RootBranch => self.root_guardian.clone(),
      | _ => return,
    };
    let actors: Vec<ActorRef> = self.inner.with(|s| {
      s.actors
        .values()
        .filter(|entry| Self::path_under(&entry.self_ref.path(), &guardian))
        .map(|entry| entry.self_ref.clone())
        .collect()
    });
    for actor in actors.iter().filter(|actor| !self.is_terminating(actor)) {
      self.stop(actor);
    }
    self.stop_branch_references(&guardian);
  }

  /// Returns whether `stage` is complete: its branch has stopped, the
  /// notices it queued have been delivered, or every hook has answered.
  fn end_stage_complete(&self, stage: EndStage) -> bool {
    self.manual.drive_by_hand();
    match stage {
      | EndStage::UserBranch => self.branch_complete(&self.user_guardian().clone()),
      | EndStage::SystemBranch(_) => self.branch_complete(&self.system_guardian.clone()),
      | EndStage::RootBranch => self.branch_complete(&self.root_guardian.clone()),
      | EndStage::UserNotices | EndStage::SystemNotices(_) => {
        self.queued_notices.load(Ordering::Relaxed) == 0 && self.manual.pending_dwms() == 0
      },
      | EndStage::Hooks => self.inner.with(|s| {
        if !s.termination_hooks.is_empty() {
          return false;
        }
        s.lifecycle.set_system_guardian_phase(SystemGuardianPhase::Stopped);
        true
      }),
      | EndStage::Finish => true,
    }
  }

  /// Ends `stage`: a branch that has stopped tells its guardian's watchers,
  /// and the ordinary end hands `/user`'s end to the system guardian.
  fn leave_end_stage(&self, stage: EndStage, order: TerminationOrder) {
    match stage {
      | EndStage::UserBranch => self.tell_guardian(&self.user_guardian().clone()),
      | EndStage::SystemBranch(_) => self.tell_guardian(&self.system_guardian.clone()),
      | EndStage::RootBranch => self.tell_guardian(&self.root_guardian.clone()),
      | EndStage::UserNotices if order == TerminationOrder::UserFirst => self.begin_system_guardian_terminating(),
      | EndStage::UserNotices | EndStage::Hooks | EndStage::SystemNotices(_) | EndStage::Finish => {},
    }
  }

  /// Closes the system at `_settle` once every stage of its end is done.
  ///
  /// Pekko completes `whenTerminated` only after the actors have stopped and
  /// the termination callbacks have run (`ActorSystem.scala:1335-1363`).
  /// The settle point is where the outermost holder's work has returned, so
  /// no `receive` and no termination callback of this system is still on
  /// the stack, and the notices the callbacks queued have run.
  fn finish_if_ready(&self, _settle: &SettlePoint<'_>) {
    let ready = self.inner.with(|s| {
      s.termination_callback_queue.is_empty() && !s.driving_termination_callbacks && s.lifecycle.take_finish_ready()
    });
    if ready {
      self.finish_termination();
    }
  }

  /// Returns whether `path` stands below `guardian`'s path.
  fn path_under(path: &ActorPath, guardian: &ActorRef) -> bool {
    let prefix = guardian.path().elements();
    let elements = path.elements();
    if prefix.len() == 1 && prefix[0].is_empty() {
      let first = elements.first().map(|element| element.as_str());
      return !matches!(first, Some("user") | Some("system"));
    }
    elements.len() >= prefix.len() && elements[..prefix.len()] == prefix[..]
  }

  /// Asks every live actor and function reference below `guardian` to stop.
  fn stop_branch(&self, guardian: &ActorRef) {
    let mut actors: Vec<ActorRef> = self.inner.with(|s| {
      s.actors
        .values()
        .filter(|entry| Self::path_under(&entry.self_ref.path(), guardian))
        .map(|entry| entry.self_ref.clone())
        .collect()
    });
    if guardian == self.user_guardian() {
      for actor in self.top_level_actors() {
        if !actors.contains(&actor) {
          actors.push(actor);
        }
      }
    }
    for actor in &actors {
      self.stop(actor);
    }
    self.stop_branch_references(guardian);
  }

  /// Asks every function reference below `guardian`, and the children of
  /// those that wait for them, to stop.
  fn stop_branch_references(&self, guardian: &ActorRef) {
    self.stop_function_refs_of(guardian);
    // The dead letters reference lives under the root guardian but is not
    // stopped with it: Pekko's `deadLetters` is the provider's, and goes on
    // publishing after the system has terminated (#2017).
    let (references, waiting): (Vec<ActorRef>, Vec<ActorRef>) = self.inner.with(|s| {
      let references = s
        .function_refs
        .iter()
        .filter(|reference| reference.path().parent() == guardian.path() && *reference != self.dead_letters.as_ref())
        .cloned()
        .collect();
      let waiting = s
        .waiting_function_refs
        .iter()
        .filter(|reference| Self::path_under(&reference.path(), guardian))
        .cloned()
        .collect();
      (references, waiting)
    });
    for reference in &references {
      self.stop(reference);
    }
    for reference in &waiting {
      // A child that already waits for its own children has been asked.
      for child in self.children_of(reference).iter().filter(|child| !self.is_terminating(child)) {
        self.stop(child);
      }
    }
  }

  /// Returns whether nothing below `guardian` is left.
  fn branch_complete(&self, guardian: &ActorRef) -> bool {
    self.inner.with(|s| {
      if s.actors.values().any(|entry| Self::path_under(&entry.self_ref.path(), guardian)) {
        return false;
      }
      if s
        .function_refs
        .iter()
        .any(|reference| reference != self.dead_letters.as_ref() && Self::path_under(&reference.path(), guardian))
      {
        return false;
      }
      if s.waiting_function_refs.iter().any(|reference| Self::path_under(&reference.path(), guardian)) {
        return false;
      }
      if s
        .ref_parents
        .iter()
        .any(|entry| Self::path_under(&entry.parent.path(), guardian) && !entry.children.is_empty())
      {
        return false;
      }
      true
    })
  }

  /// Closes the system: the only caller of `stop_all`, for the ordinary end
  /// and the fatal one alike.
  ///
  /// It marks the system fatal if the stop unwinds. An unwind leaves before
  /// the boundary closes, so the mark stays and the next drive runs the stop
  /// again and ends the system (#983). The mark is set after the unwind is
  /// caught, so the drop of the callbacks it discards does not run while the
  /// thread unwinds.
  fn finish_termination(&self) {
    if let Err(payload) = crate::kernel::execution_host::catch_unwind(|| self.stop_all()) {
      self.mark_fatal();
      crate::kernel::execution_host::resume_panic(payload);
    }
  }

  /// Ends the deadlines of the reply addresses when the system terminates.
  /// The scatter-gather deadlines that are due run as they would have at
  /// their time; the rest are discarded without running, and their reply
  /// addresses stay pending, as Pekko's scheduler close runs only the tasks
  /// that are `TaskRunOnClose` and an ask's timeout is not one
  /// (`LightArrayRevolverScheduler.scala` L188-210, `AskSupport.scala`
  /// L727-741). The deadlines of the asks that ride on this system end the
  /// same way. Every deadline is judged before any due one runs, so the time
  /// an expiry takes does not make a deadline due that was not due at the
  /// termination. An expiry runs outside the executor's lock, under the
  /// catcher, so an asker that panics does not cut the termination short.
  fn end_reply_deadlines_at_termination(&self) {
    let pending = self.inner.with(|state| !state.scatter_gather_timeouts.is_empty());
    let now = if pending { self.now_opt() } else { None };
    let (due, discarded, catcher) = self.inner.with(|state| {
      state.scatter_gather_timeout_deadlines.clear();
      let mut due = Vec::new();
      let mut discarded = Vec::new();
      for ((deadline, key), expire) in core::mem::take(&mut state.scatter_gather_timeouts) {
        if now.is_some_and(|now| deadline <= now) {
          due.push(expire);
        } else {
          state.discarded_scatter_gather_timeouts.insert(key);
          discarded.push(expire);
        }
      }
      (due, discarded, state.catcher.clone())
    });
    drop(discarded);
    #[cfg(feature = "blocking-api")]
    let due = self.judge_system_bound_deadlines(due, catcher.as_ref());
    for expire in due {
      let mut expire = Some(expire);
      let mut run = || {
        if let Some(expire) = expire.take() {
          expire();
        }
      };
      match &catcher {
        | Some(catcher) => drop(catcher.run(&mut run)),
        | None => run(),
      }
    }
  }

  fn stop_all(&self) {
    let was_fatal = self.fatal.swap(false, Ordering::AcqRel);
    self.routes_closed.store(true, Ordering::SeqCst);
    self.end_reply_deadlines_at_termination();
    self.close_user_guardian_watch();
    let unsubscriber_deaths = self.inner.with(|s| core::mem::take(&mut s.unsubscriber_deaths));
    drop(unsubscriber_deaths);
    let (pending, mut lanes, waiting_fn, fn_refs, fn_parents, watches, entries) = self.inner.with(|s| {
      s.lifecycle.end_terminating();
      let pending = s.system_termination_callbacks.close_and_take();
      let dropped_pending = if was_fatal {
        pending
      } else {
        if let Some(callbacks) = pending {
          s.drained_system_callbacks.extend(callbacks);
        }
        None
      };
      let lanes = core::mem::take(&mut s.debug_lanes);
      s.lifecycle.clear_reservation();
      s.lifecycle.reset_fatal_delivery();
      let waiting_fn = core::mem::take(&mut s.waiting_function_refs);
      let fn_refs = core::mem::take(&mut s.function_refs);
      let fn_parents = core::mem::take(&mut s.function_parents);
      let fn_watching = core::mem::take(&mut s.function_watching);
      let nc_watching = core::mem::take(&mut s.non_cell_watching);
      let entries = core::mem::take(&mut s.actors);
      (dropped_pending, lanes, waiting_fn, fn_refs, fn_parents, (nc_watching, fn_watching), entries)
    });
    let mut unsent = Vec::with_capacity(lanes.len());
    for lane in &mut lanes {
      unsent
        .push(lane.recipients.with(|recipients| core::mem::replace(recipients, alloc::vec::Vec::new().into_iter())));
    }
    self.scheduler.close();
    for reference in fn_refs.iter().filter(|reference| *reference != self.dead_letters.as_ref()) {
      if let Some(boundary) = reference.boundary() {
        boundary.close();
      }
    }
    let mut held = Vec::with_capacity(entries.len());
    for entry in entries.values() {
      held.push(entry.mailbox.close());
    }
    let tasks = self.manual.close();
    // Runs a spawn held back that no one ran; dropped outside the lock.
    let parked = self.inner.with(|s| core::mem::take(&mut s.held_calling_thread_runs));
    drop(parked);
    if let Some(pool) = self.manual.pool() {
      pool.shutdown();
    }
    drop(pending);
    drop(waiting_fn);
    drop(fn_refs);
    drop(fn_parents);
    let (nc_watching, fn_watching) = watches;
    self.release_non_cell_watches(nc_watching, fn_watching);
    drop(held);
    drop(tasks);
    drop(unsent);
    drop(lanes);
    drop(entries);
    self.tree.clear();
    self.queued_notices.store(0, Ordering::Relaxed);
    self.manual.clear_pending_dwms();
    let (dropped_rest, complete_now) = self.inner.with(|s| {
      let ref_parents = core::mem::take(&mut s.ref_parents);
      s.in_run_depth = 0;
      let nc_watched_by = core::mem::take(&mut s.non_cell_watched_by);
      let receive_timeouts = core::mem::take(&mut s.receive_timeouts);
      s.receive_timeout_index.clear();
      s.receive_timeout_indexed.clear();
      let fsm_timers = core::mem::take(&mut s.fsm_timers);
      s.fsm_timer_index.clear();
      #[cfg(feature = "test-support")]
      s.fsm_state_extra_slots.clear();
      s.running.clear();
      let callbacks =
        (core::mem::take(&mut s.termination_callbacks), core::mem::take(&mut s.termination_callback_queue));
      let complete_now = if s.drained_system_callbacks.is_empty() {
        true
      } else {
        s.lifecycle.defer_completion();
        false
      };
      ((ref_parents, nc_watched_by, receive_timeouts, fsm_timers, callbacks), complete_now)
    });
    drop(dropped_rest);
    // The boundary's own code (`close`, `poll`, and the `Drop` of what
    // `poll` returns) runs last: every table is already closed and released
    // and the gate already turns new sends away, so an unwind out of it
    // leaves nothing half done. On such an unwind the end still completes,
    // but the boundary is not polled again: a `poll` or an envelope's `Drop`
    // that panicked during the unwind would abort the process.
    let finish = CompleteOnUnwind { shared: self, armed: complete_now };
    self.close_boundary_once();
    while self.boundary.poll().is_some() {}
    finish.disarm();
    if complete_now {
      self.complete_termination();
    }
  }

  /// Asks the boundary the system was created with to close, once.
  ///
  /// Pekko closes its scheduler from a termination callback, which runs
  /// once, and a callback that throws is logged without keeping the system
  /// from ending (`ActorSystem.scala:1093`, `ActorSystem.scala:1354`). A
  /// system with a catcher runs the boundary's `close` under it, so a panic
  /// becomes an `Error` on the event stream and the end goes on. A system
  /// without one (the `no_std` kernel) cannot catch it, so the panic reaches
  /// the caller; the mark set before the call keeps a later recovery from
  /// trying again and keeps the unwind from counting as fatal.
  fn close_boundary_once(&self) {
    let (first, catcher) = self.inner.with(|s| (s.lifecycle.claim_boundary_close(), s.catcher.clone()));
    if !first {
      return;
    }
    let boundary = &self.boundary;
    let outcome = match catcher.as_deref() {
      | Some(catcher) => catcher.run(&mut || boundary.close()),
      | None => {
        boundary.close();
        RunOutcome::Completed
      },
    };
    if let RunOutcome::Failed { message, .. } = outcome {
      let error = match message {
        | Some(message) => alloc::format!("the shard boundary failed to close: {message}"),
        | None => String::from("the shard boundary failed to close"),
      };
      self.publish_error(&self.root_guardian, &error);
    }
  }

  /// Arms completion of the system's termination future, publishing once the
  /// last active mailbox reservation drops.
  fn complete_termination(&self) {
    let outcome = self.termination_outcome();
    self.reservations.arm_completion(self.termination.clone(), outcome);
  }

  fn termination_outcome(&self) -> TerminationOutcome {
    let cause = self.inner.with(|s| s.termination_cause.clone());
    match cause {
      | Some(failure) => Err(failure),
      | None => Ok(Terminated::new(self.root_guardian.clone(), true, true)),
    }
  }

  /// Records that a caller's thread unwound out of the executor.
  ///
  /// An unwind out of the boundary's own code at the end of `stop_all` (its
  /// `close`, its `poll`, or the `Drop` of an envelope) is not fatal: the
  /// system reaches that code only after it has closed and released
  /// everything it holds, so its state is whole, the end completes as the
  /// unwind passes, and the termination callbacks it has taken still run on
  /// the next drive.
  fn mark_fatal(&self) {
    if self.inner.with(|s| s.lifecycle.boundary_close_attempted()) {
      return;
    }
    self.fatal.store(true, Ordering::Release);
    let dropped = self.inner.with(|s| core::mem::take(&mut s.drained_system_callbacks));
    for callback in dropped {
      crate::kernel::execution_host::ignore_unwind(|| drop(callback));
    }
  }

  /// Records a delivery panic which has not yet reached an executor caller.
  fn mark_fatal_delivery(&self) {
    self.inner.with(|s| {
      if !self.is_terminated() {
        s.lifecycle.mark_delivery_escaped();
      }
    });
  }

  /// Applies the failing system's policy before resuming the panic. A
  /// reentrant drive leaves the shutdown request to the turn holding its cell.
  fn request_fatal_termination(&self) -> bool {
    let state = self.inner.with(|s| s.lifecycle.claim_escaped_delivery());
    if state != FatalDelivery::Escaped {
      return state == FatalDelivery::ShutdownRequested;
    }
    if self.exit_on_fatal_error() {
      crate::kernel::execution_host::ignore_unwind(|| self.boundary.exit_on_fatal_error());
    }
    self.inner.with(|s| {
      s.lifecycle.request_fatal_shutdown();
    });
    true
  }

  /// Drives the reserved fatal shutdown once the actor has returned its
  /// cell and the termination callbacks have returned. If the shutdown
  /// driver unwound, close its routes and run callbacks without repeating
  /// interrupted actor hooks.
  fn finish_fatal_termination(&self) {
    let interrupted = self.inner.with(|s| {
      if !s.lifecycle.is_fatal_shutdown_requested() || !s.can_settle_termination() {
        return None;
      }
      s.lifecycle.take_fatal_shutdown_request();
      Some(s.lifecycle.is_terminating())
    });
    let Some(interrupted) = interrupted else { return };
    self.fatal.store(false, Ordering::Release);
    let close_now = if interrupted {
      true
    } else if let Err(payload) = crate::kernel::execution_host::catch_unwind(|| {
      self.begin_termination();
      self.advance_end(true);
      self.run_end_until_idle();
    }) {
      crate::kernel::execution_host::ignore_unwind(|| drop(payload));
      !self.is_terminated()
    } else {
      false
    };
    if close_now {
      self.fatal.store(false, Ordering::Release);
      crate::kernel::execution_host::ignore_unwind(|| self.finish_termination());
    }
    self.inner.with(|s| s.lifecycle.reset_fatal_delivery());
  }

  /// Returns whether the system enables process exit on fatal errors.
  pub(crate) const fn exit_on_fatal_error(&self) -> bool {
    self.fatal_error_settings.exit_on_fatal_error()
  }

  /// Returns whether the system has been terminated.
  pub(crate) fn is_terminated(&self) -> bool {
    self.routes_closed.load(Ordering::SeqCst)
  }

  /// Returns the contexts whose blocking waits may drive this system.
  #[cfg(feature = "blocking-api")]
  pub(crate) fn wait_drivers(&self) -> Arc<WaitDrivers> {
    Arc::clone(self.termination.wait_drivers())
  }

  /// Returns the actor tree of this system, where an ask to an actor of the
  /// system registers its reply address under `/temp`.
  #[cfg(feature = "blocking-api")]
  pub(crate) fn temp_container_tree(&self) -> Arc<ActorTree> {
    Arc::clone(&self.tree)
  }

  /// Returns the gate a handle checks before it posts to the boundary the
  /// system was created with.
  pub(crate) fn boundary_gate(&self) -> BoundaryGate {
    let owner = Arc::new(spin::Once::new());
    if let Some(tables) = self.dead_letters.dead_letters_owner() {
      owner.call_once(|| tables.clone());
    }
    let gate = BoundaryGate::new(Arc::clone(&self.routes_closed)).with_owner(owner);
    let gate = gate.with_dead_letters(self.dead_letters_weak());
    #[cfg(feature = "blocking-api")]
    let gate = gate.with_wait_drivers(Arc::clone(self.termination.wait_drivers()));
    gate
  }

  /// Returns a handle that observes the end of this system.
  pub(crate) fn termination_future(&self) -> TerminationFuture {
    self.termination.clone()
  }

  /// Returns whether `target` no longer has a running actor behind it.
  pub(crate) fn is_actor_terminated(&self, target: &ActorRef) -> bool {
    !self.is_live(target)
  }

  pub(crate) fn stopped_noop_ref(&self, old: &ActorRef) -> ActorRef {
    assert!(
      self.is_local(old) && self.is_actor_terminated(old),
      "expected a stopped actor on this shard: {}",
      old.path()
    );
    old.detached_noop()
  }

  /// Returns the identity of the shard boundary this executor posts to.
  pub(crate) fn boundary_key(&self) -> usize {
    self.manual.key()
  }

  /// Refuses to start an actor once the system has been terminated.
  fn assert_running(&self) {
    assert!(!self.is_terminated(), "{TERMINATED_MESSAGE}");
  }

  /// Routes an unresolved selection envelope through the dead letter rules.
  fn deliver_selection(&self, selection: ActorSelectionMessage) {
    if selection.wildcard_fan_out() {
      return;
    }
    let empty = next_actor_ref(selection.unresolved_path(), self.boundary.clone());
    self.dead_letters_shared.route_unresolved(
      selection.message().clone(),
      selection.sender().clone(),
      empty,
      &self.dead_letters,
    );
  }

  /// Returns whether `target` can still be watched for its end.
  fn is_live(&self, target: &ActorRef) -> bool {
    if self.has_cell(target) {
      return true;
    }
    let key = target.key();
    self.inner.with(|s| {
      s.function_refs.contains(target)
        || s.waiting_function_refs.contains(target)
        || s.running.contains(&key)
        || s.ref_parents.iter().any(|entry| &entry.parent == target && entry.is_terminating())
    })
  }

  /// Returns the handle of the live actor at `path`, counting the one that
  /// runs a frame.
  fn live_actor_at(&self, path: &ActorPath) -> Option<ActorRef> {
    let candidates: Vec<(ActorRef, Arc<Mailbox<ActorCell>>, bool)> = self.inner.with(|s| {
      s.actors
        .values()
        .filter(|entry| entry.self_ref.has_path(path))
        .map(|entry| (entry.self_ref.clone(), Arc::clone(&entry.mailbox), s.running.contains(&entry.self_ref.key())))
        .collect()
    });
    candidates.into_iter().find(|(_, mailbox, running)| *running || mailbox.has_cell()).map(|(self_ref, _, _)| self_ref)
  }

  /// Returns the name for the next unnamed child of `parent` (Pekko's
  /// `randomName`).
  fn next_child_name(&self, parent: &ActorRef) -> String {
    self.draw_child_name(parent, ChildNames::next_child)
  }

  /// Returns the name for the next function reference of `parent`, drawn
  /// from the numbers of its children.
  fn next_function_ref_name(&self, parent: &ActorRef) -> String {
    self.draw_child_name(parent, ChildNames::next_function_ref)
  }

  /// Draws a name from the numbers of `parent`, which its entry keeps, or
  /// the table of parents without one.
  fn draw_child_name(&self, parent: &ActorRef, draw: fn(&mut ChildNames) -> String) -> String {
    self.inner.with(|s| match s.actors.get_mut(&parent.key()) {
      | Some(entry) => draw(&mut entry.child_names),
      | None => draw(s.entryless_child_names.entry(parent.key()).or_default()),
    })
  }

  /// Returns whether `target` is one of the system's guardians.
  fn is_guardian(&self, target: &ActorRef) -> bool {
    target == &self.root_guardian || self.builtin_user_guardian() == Some(target) || target == &self.system_guardian
  }

  /// Returns the guardian without a cell whose path is `path`, if any.
  fn guardian_at(&self, path: &ActorPath) -> Option<ActorRef> {
    [Some(&self.root_guardian), self.builtin_user_guardian(), Some(&self.system_guardian)]
      .into_iter()
      .flatten()
      .find(|guardian| &guardian.path() == path)
      .cloned()
  }

  /// Takes one subscription notice of an event stream.
  fn take_unsubscriber_notice(&self, recipient: ActorRef, message: Message, sender: ActorRef) -> bool {
    let notice = message
      .downcast_ref::<crate::kernel::event::UnsubscriberNotice>()
      .expect("take_unsubscriber_notice is called only for a subscription notice");
    self.record_unsubscriber(&notice.unsubscriber, &notice.bus);
    let bus = notice.bus.upgrade();
    let subscribed = bus.as_ref().is_some_and(|bus| bus.has_subscriptions(&notice.subscriber));
    let debug = bus.as_ref().is_some_and(|bus| bus.debug_enabled());
    if debug {
      let unsubscriber = notice.unsubscriber.clone();
      let queued_in_lane = self.inner.with(|s| {
        if let Some(lane) = s.debug_lanes.iter_mut().find(|lane| lane.follow_up.unsubscriber == unsubscriber) {
          lane.waiting.push(Envelope::new(recipient.clone(), message.clone(), sender.clone()));
          true
        } else {
          false
        }
      });
      if queued_in_lane {
        return false;
      }
    }
    // The notice is counted off only once its lane is open or its watch
    // change is made below, so the unsubscriber never looks idle between.
    let taken = bus.clone();
    let death_held = self.holds_death_of(&notice.unsubscriber, &notice.subscriber);
    if notice.register {
      if debug {
        if let Some(bus) = bus {
          let watching = alloc::format!(
            "watching {} in order to unsubscribe from EventStream when it terminates",
            notice.subscriber.path()
          );
          let follow_up = UnsubscriberFollowUp {
            bus: bus.clone(),
            unsubscriber: notice.unsubscriber.clone(),
            subscriber: notice.subscriber.clone(),
            register: true,
          };
          self.hold_unsubscriber_debug(bus, watching, follow_up);
        }
      } else if subscribed && !death_held {
        self.watch(&notice.unsubscriber, &notice.subscriber);
      }
    } else if !subscribed {
      if debug {
        if let Some(bus) = bus {
          let unwatching = alloc::format!("unwatching {}, since has no subscriptions", notice.subscriber.path());
          let follow_up = UnsubscriberFollowUp {
            bus: bus.clone(),
            unsubscriber: notice.unsubscriber.clone(),
            subscriber: notice.subscriber.clone(),
            register: false,
          };
          self.hold_unsubscriber_debug(bus, unwatching, follow_up);
        }
      } else {
        self.unwatch(&notice.unsubscriber, &notice.subscriber);
      }
    }
    if let Some(bus) = taken {
      bus.notice_taken();
    }
    self.release_deaths_when_idle(&notice.unsubscriber);
    true
  }

  /// Holds one unsubscriber debug event for publication once the borrow ends.
  fn hold_unsubscriber_debug(&self, bus: EventStreamBus, text: String, follow_up: UnsubscriberFollowUp) {
    let recipients: DebugRecipients = Arc::new(LockCell::new(
      SpinLockFactory.new_lock(),
      "PendingUnsubscriberDebug::recipients",
      bus.debug_recipients().into_iter(),
    ));
    let unsubscriber = follow_up.unsubscriber.clone();
    let pending = PendingUnsubscriberDebug {
      manual: Arc::downgrade(&self.manual),
      unsubscriber,
      recipients: recipients.clone(),
      event: Message::new(Debug::new(String::from("eventStreamUnsubscriber"), 0, &text)),
    };
    let old = self.inner.with(|s| {
      s.debug_lanes.push(DebugLane { follow_up, waiting: Vec::new(), recipients });
      s.pending_unsubscriber_debug.replace(pending)
    });
    drop(old);
  }

  fn deliver(&self, envelope: Envelope, budget: Option<Throughput>) -> bool {
    let (recipient, message, sender) = envelope.into_parts();
    let recipient = recipient.expect("an envelope outside a mailbox names its recipient");
    if message.downcast_ref::<crate::kernel::event::UnsubscriberNotice>().is_some() {
      return self.take_unsubscriber_notice(recipient, message, sender);
    }
    if let Some(selection) = message.downcast_ref::<ActorSelectionMessage>() {
      self.deliver_selection(selection.clone());
      return true;
    }
    // A recipient whose cell is out, because it is running a message on
    // this call stack, still takes the envelope into its open mailbox, as
    // Pekko's `Dispatcher.dispatch` enqueues without asking whether the
    // actor runs (`Dispatcher.scala:80-84`). A closed mailbox refuses it
    // under the same gate that closes it.
    if let Some(mailbox) = self.mailbox_of(&recipient) {
      match mailbox.enqueue(Envelope::without_recipient(message, sender)) {
        | Ok(()) => {
          if let Some(run) = Mailbox::try_schedule(&mailbox) {
            if mailbox.pool_slot().is_some() {
              // Its dispatcher runs it on a thread of its own (#256).
              mailbox.hand_over(ManualTask::Run(run));
            } else {
              self.run_mailbox(run, budget);
            }
          }
        },
        | Err(refused) => {
          mailbox.route_refused(refused.with_recipient(recipient));
        },
      }
      return true;
    }
    if recipient == self.root_guardian || recipient == *self.user_guardian() || recipient == self.system_guardian {
      let started_with = self.is_user_guardian(&recipient).then(|| self.user_guardian_sender_generation());
      let receipt = self.handle_guardian_message(&recipient, message.clone(), sender.clone(), started_with);
      if receipt == GuardianReceipt::Unhandled {
        self.publish_unhandled(message, sender, recipient);
      }
      if let Some(started_with) = started_with.filter(|_| receipt != GuardianReceipt::Discarded) {
        self.complete_user_guardian_receive(started_with);
      }
      return true;
    }
    self.route_undeliverable(message, sender, recipient);
    true
  }

  /// Handles a failure of `cell` inside its own run (Pekko's `handleInvokeFailure`).
  fn handle_invoke_failure(
    &self,
    cell: &mut ActorCell,
    mailbox: &Mailbox<ActorCell>,
    mut failure: Failure,
    suspend_exclusions: &[ActorRef],
  ) {
    let self_ref = cell.self_ref();
    mailbox.suspend();
    let skip_child = if cell.perpetrator().is_none() {
      let failed_child = cell.failed_envelope_child();
      if !cell.is_failed_fatally() {
        cell.set_perpetrator(Some(failed_child.clone().unwrap_or_else(|| self_ref.clone())));
      }
      failed_child
    } else {
      None
    };
    failure.escalation = cell.is_escalation();
    let mut spared = suspend_exclusions.to_vec();
    spared.extend(skip_child);
    self.send_all(SupervisionSends::suspend(self.children_of(&self_ref), &spared));
    match cell.parent() {
      | None => self.enqueue_user_failure(failure, None),
      | Some(parent) if self.is_user_guardian(&parent) => self.enqueue_user_failure(failure, Some(parent)),
      | Some(parent) => {
        if self.has_entry(&parent) {
          self.send_system(&parent, SystemMessage::Failed(Box::new(failure)));
        } else {
          self.inline_decide(cell, failure, parent);
        }
      },
    }
  }

  fn enqueue_user_failure(&self, failure: Failure, table_parent: Option<ActorRef>) {
    if self.user_guardian_cannot_decide() {
      return;
    }
    let after_run =
      self.inner.with(|s| Arc::clone(s.run_returned.get_or_insert_with(|| Arc::new(AtomicBool::new(false)))));
    drop(self.manual.enqueue_user_failure(ManualTask::UserGuardianFailure {
      failure: Box::new(failure),
      table_parent,
      after_run,
    }));
  }

  fn user_guardian_cannot_decide(&self) -> bool {
    self.is_terminated() || self.fatal.load(Ordering::Acquire) || self.guardian_is_down(self.user_guardian())
  }

  fn can_decide_user_failure(&self, child: &ActorRef, table_parent: Option<&ActorRef>) -> bool {
    if self.user_guardian_cannot_decide() || !self.has_entry(child) {
      return false;
    }
    match table_parent {
      | Some(parent) => self.is_child_in_table(parent, child),
      | None => self.tree.child_of(&self.user_guardian().path(), child.path().name()).as_ref() == Some(child),
    }
  }

  /// Handles a child's Failed on /user's turn, after the child returns its cell.
  fn decide_user_failure(&self, failure: Failure, table_parent: Option<&ActorRef>) {
    let child = &failure.child;
    if !self.can_decide_user_failure(child, table_parent) {
      return;
    }
    let previous = self.inner.with(|s| s.replace_user_guardian_failure_sender(child));
    drop(previous);
    let inputs = self.decision_inputs(self.user_guardian(), &failure, false);
    let decision = self.choose_decision(&failure, &inputs);
    if !self.can_decide_user_failure(child, table_parent) {
      return;
    }
    match decision {
      | Decision::Apply(directive, strategy, all_for_one) => {
        let local = match directive {
          | Directive::Escalate => {
            self.guardian_failed_with_failure(self.user_guardian(), &failure);
            return;
          },
          | Directive::Resume => LocalDirective::Resume,
          | Directive::Restart => LocalDirective::Restart,
          | Directive::Stop => LocalDirective::Stop,
        };
        if strategy.is_logging_enabled() {
          self.log_supervision_failure(&failure, local);
        }
        if self.can_decide_user_failure(child, table_parent) {
          self.apply_directive(table_parent, &failure, local, &strategy, all_for_one, RestartCause::of(&failure));
        }
      },
      | Decision::DeciderPanicked { message, cause_type, payload } => {
        self.guardian_failed(
          self.user_guardian(),
          cause_type,
          message.as_deref(),
          payload.map(ErrorCause::from_payload),
        );
      },
    }
  }

  /// Handles the `Failed` of a child in the run of `cell`, its parent
  /// (Pekko's `handleFailure`).
  ///
  /// A failure of a child that is no longer in the table, under the same
  /// identifier and generation, is dropped. The decider runs under the
  /// catcher. The chosen strategy controls whether the failure is logged.
  /// The directive is applied: a restart sends the child a
  /// `Recreate`, a stop sends it a `Terminate`, a resume sends it a `Resume`
  /// with the failure's cause, and a decider panic fails the parent in this
  /// run using the retained failure envelope.
  fn handle_failed(&self, cell: &mut ActorCell, mailbox: &Mailbox<ActorCell>, failure: Failure) {
    let self_ref = cell.self_ref();
    cell.set_failed_message(Some(FailedMessage {
      sender: failure.child.clone(),
      message: Message::new(failure.clone()),
      is_child_failure: true,
    }));
    if !self.is_child_in_table(&self_ref, &failure.child) {
      return;
    }
    let inputs = self.decision_inputs(&self_ref, &failure, cell.parent().is_some());
    match self.choose_decision(&failure, &inputs) {
      | Decision::Apply(directive, strategy, all_for_one) => {
        let local = match directive {
          | Directive::Escalate => {
            // The deciding parent takes no local action and logs nothing,
            // as Pekko's `handleFailure` returns `false` for `Escalate`
            // before `logFailure` is reached. It fails in this run so the
            // child's original cause reaches its own parent unchanged.
            let original_actor = Some(failure.original_actor.unwrap_or_else(|| failure.child.path()));
            let escalated = Failure { child: self_ref, original_actor, ..failure };
            self.handle_invoke_failure(cell, mailbox, escalated, &[]);
            return;
          },
          | Directive::Resume => LocalDirective::Resume,
          | Directive::Restart => LocalDirective::Restart,
          | Directive::Stop => LocalDirective::Stop,
        };
        if strategy.is_logging_enabled() {
          self.log_supervision_failure(&failure, local);
        }
        let cause = RestartCause::of(&failure);
        self.apply_directive(Some(&self_ref), &failure, local, &strategy, all_for_one, cause);
      },
      | Decision::DeciderPanicked { message, cause_type, payload } => {
        let own_failure = Failure {
          child: self_ref,
          kind: FailureKind::MessageHandling,
          cause_name: cause_type,
          message,
          cause_type,
          cause_payload: payload.map(ErrorCause::from_payload),
          original_actor: None,
          initialization_path: None,
          restart_cause: None,
          escalation: false,
        };
        self.handle_invoke_failure(cell, mailbox, own_failure, &[]);
      },
    }
  }

  /// Decides for `failure` on the spot, for a parent that has no mailbox
  /// of its own to run the decision in (a guardian, a function
  /// reference).
  ///
  /// Applies the directive as a parent's run does. When logging is enabled,
  /// a local `Resume`, `Restart`, or `Stop` also publishes the failure.
  /// A guardian that selects `Escalate` takes no local action and passes
  /// the original failure to its supervisor. Under a function reference
  /// the created child is resumed with the cause of its
  /// failure while a child whose start failed is left as it is. A decider
  /// panic here has no parent run to fail in: the panic is published, and
  /// a child with an instance is resumed with the cause of its failure,
  /// while a child whose start failed is left as it is.
  fn inline_decide(&self, cell: &mut ActorCell, failure: Failure, parent: ActorRef) {
    let parent_is_fn = self.inner.with(|s| s.function_refs.contains(&parent));
    let inputs = self.decision_inputs(&parent, &failure, parent_is_fn);
    match self.choose_decision(&failure, &inputs) {
      | Decision::Apply(directive, strategy, all_for_one) => {
        let local = match directive {
          | Directive::Escalate => {
            if Self::same_watch_target(&parent, &self.system_guardian)
              || Self::same_watch_target(&parent, &self.root_guardian)
            {
              self.guardian_failed_with_failure(&parent, &failure);
            } else if cell.is_created() {
              self.send_all(SupervisionSends::resume_failed(&failure.child, RestartCause::of(&failure)));
            }
            return;
          },
          | Directive::Resume => LocalDirective::Resume,
          | Directive::Restart => LocalDirective::Restart,
          | Directive::Stop => LocalDirective::Stop,
        };
        if strategy.is_logging_enabled() {
          self.log_supervision_failure(&failure, local);
        }
        let cause = RestartCause::of(&failure);
        self.apply_directive(Some(&parent), &failure, local, &strategy, all_for_one, cause);
      },
      | Decision::DeciderPanicked { message, cause_type, payload } => {
        self.publish_child_failure(
          &failure.child,
          cause_type,
          message.as_deref(),
          payload.map(ErrorCause::from_payload),
        );
        if cell.is_created() {
          self.send_all(SupervisionSends::resume_failed(&failure.child, RestartCause::of(&failure)));
        }
      },
    }
  }

  /// Reads what the decision for `failure` of a child in the table of
  /// `table_parent` is made from.
  fn decision_inputs(&self, table_parent: &ActorRef, failure: &Failure, parent_not_top: bool) -> DecisionInputs {
    self.inner.with(|s| {
      let governing = if self.builtin_user_guardian() == Some(table_parent) {
        Some(s.guardian_strategy.clone())
      } else {
        s.parent_entry(table_parent).map(|entry| entry.strategy.clone())
      };
      let spawn_strategy = s
        .parent_entry(table_parent)
        .and_then(|entry| entry.child_record(&failure.child))
        .and_then(|record| record.spawn_strategy.clone());
      DecisionInputs { governing, spawn_strategy, escalation: failure.escalation, parent_not_top }
    })
  }

  /// Chooses the directive for a failure from `inputs`, running a
  /// decider under the catcher when one is chosen.
  fn choose_decision(&self, failure: &Failure, inputs: &DecisionInputs) -> Decision {
    let (child, kind) = (&failure.child, failure.kind);
    let cause = Self::failure_cause(failure);
    let post_restart = kind == FailureKind::PostRestart;
    let spawn_strategy = if post_restart { None } else { inputs.spawn_strategy.clone() };
    if inputs.parent_not_top {
      if let Some(spawn) = spawn_strategy.clone() {
        return match self.decide_catching(spawn.clone(), child, &cause) {
          | Ok(directive) => {
            let all_for_one = if spawn.is_all_for_one() { AllForOne::Spawned } else { AllForOne::None };
            Decision::Apply(directive, spawn, all_for_one)
          },
          | Err((message, cause_type, payload)) => Decision::DeciderPanicked { message, cause_type, payload },
        };
      }
    }
    let governing_afo = inputs.governing.clone().filter(|strategy| strategy.is_all_for_one());
    let all_for_one_origin = if governing_afo.is_some() { AllForOne::Governing } else { AllForOne::Spawned };
    let all_for_one = governing_afo.or_else(|| spawn_strategy.clone().filter(|strategy| strategy.is_all_for_one()));
    if let Some(strategy) = all_for_one {
      return match self.decide_catching(strategy.clone(), child, &cause) {
        | Ok(directive) => Decision::Apply(directive, strategy, all_for_one_origin),
        | Err((message, cause_type, payload)) => Decision::DeciderPanicked { message, cause_type, payload },
      };
    }
    let mut decider: Option<SupervisorStrategy> = None;
    if let Some(governing) = &inputs.governing {
      if governing.has_custom_decider() {
        decider = Some(governing.clone());
      }
    }
    if decider.is_none() {
      if let Some(spawn) = &spawn_strategy {
        let speaks = inputs.escalation || kind == FailureKind::Initialization;
        if spawn.has_custom_decider() && speaks {
          decider = Some(spawn.clone());
        }
      }
    }
    if let Some(strategy) = decider {
      return match self.decide_catching(strategy.clone(), child, &cause) {
        | Ok(directive) => Decision::Apply(directive, strategy, AllForOne::None),
        | Err((message, cause_type, payload)) => Decision::DeciderPanicked { message, cause_type, payload },
      };
    }
    let strategy =
      spawn_strategy.or_else(|| inputs.governing.clone()).unwrap_or_else(SupervisorStrategy::default_strategy);
    Decision::Apply(strategy.decide(kind), strategy, AllForOne::None)
  }

  /// Applies a chosen directive for `failure`.
  ///
  /// A resume sends the failed child alone a `Resume` with the failure's
  /// cause, leaving the siblings and the restart records untouched. A restart
  /// the strategy still has to permit is asked against the child's restart
  /// record: a granted restart sends the child a `Recreate` with the failure's
  /// cause, a refused one stops it. A stop sends a `Terminate`. Under an
  /// all-for-one strategy a restart is granted only when every child in the
  /// table may still restart, asked in the order the children stand in the
  /// table and stopping at the first refusal, whose own request is still
  /// counted: the granted restart suspends every sibling but the failed child
  /// and recreates them all, and a refused one, like a stop, stops them all.
  ///
  /// A restart uses the record in `table_parent` or the child's own entry.
  fn apply_directive(
    &self,
    table_parent: Option<&ActorRef>,
    failure: &Failure,
    directive: LocalDirective,
    strategy: &SupervisorStrategy,
    all_for_one: AllForOne,
    cause: RestartCause,
  ) {
    let child = &failure.child;
    let restart = match directive {
      | LocalDirective::Resume => {
        self.send_all(SupervisionSends::resume_failed(child, cause));
        return;
      },
      | LocalDirective::Restart => true,
      | LocalDirective::Stop => false,
    };
    let user_decision = table_parent.is_none() || table_parent == self.builtin_user_guardian();
    if all_for_one == AllForOne::Governing && user_decision {
      let siblings = self.top_level_actors();
      let granted = if restart {
        match strategy.restart_permission() {
          | Some((limit, window)) => {
            let mut granted = true;
            for sibling in &siblings {
              let now = self.restart_permission_time(limit, window);
              if !self.can_decide_user_failure(child, table_parent) {
                return;
              }
              if !self.has_entry(sibling) {
                continue;
              }
              let parent = self.is_child_in_table(self.user_guardian(), sibling).then_some(self.user_guardian());
              if !self.request_permission_for(parent, sibling, limit, window, now) {
                granted = false;
                break;
              }
            }
            granted
          },
          | None => true,
        }
      } else {
        false
      };
      let children = AllForOneChildren::by_name(
        siblings
          .into_iter()
          .filter(|sibling| self.has_entry(sibling))
          .map(|sibling| (sibling.path().name().to_string(), sibling))
          .collect(),
      );
      if granted {
        self.send_all(children.restart_sends(child, &cause));
      } else {
        for sibling in children.iter() {
          self.stop(sibling);
        }
      }
      return;
    }
    if all_for_one != AllForOne::None {
      let parent = table_parent.expect("an all-for-one decision is made from a parent's table");
      let children = AllForOneChildren::by_name(self.inner.with(|s| {
        s.parent_entry(parent)
          .map(|entry| entry.children.iter().map(|record| (record.name.clone(), record.child.clone())).collect())
          .unwrap_or_default()
      }));
      let granted = if restart {
        match strategy.restart_permission() {
          | Some((limit, window)) => {
            let now = self.restart_permission_time(limit, window);
            if user_decision && !self.can_decide_user_failure(child, table_parent) {
              return;
            }
            self.inner.with(|s| {
              let mut granted = true;
              for sibling in children.iter() {
                let mut history = s
                  .parent_entry(parent)
                  .and_then(|entry| entry.child_record(sibling))
                  .map(|record| record.history)
                  .unwrap_or_default();
                let allowed = history.request_permission(limit, window, now);
                if let Some(entry) = s.parent_entry_mut(parent) {
                  if let Some(record) = entry.child_record_mut(sibling) {
                    record.history = history;
                  }
                }
                if !allowed {
                  granted = false;
                  break;
                }
              }
              granted
            })
          },
          | None => true,
        }
      } else {
        false
      };
      if granted {
        self.send_all(children.restart_sends(child, &cause));
      } else {
        for sibling in children.iter() {
          self.stop_from_context(parent, sibling);
        }
      }
      return;
    }
    if restart {
      let permitted = match strategy.restart_permission() {
        | Some((limit, window)) => {
          let now = self.restart_permission_time(limit, window);
          if user_decision && !self.can_decide_user_failure(child, table_parent) {
            return;
          }
          self.request_permission_for(table_parent, child, limit, window, now)
        },
        | None => {
          if strategy.records_plain_restart() {
            self.record_plain_for(table_parent, child);
          }
          true
        },
      };
      if permitted {
        self.send_system(child, SystemMessage::Recreate { cause });
        if let Some(mailbox) = self.mailbox_of(child).filter(|_| user_decision && !self.children_of(child).is_empty()) {
          self.manual.prioritize_run(&mailbox);
        }
      } else {
        match table_parent {
          | Some(parent) => self.stop_from_context(parent, child),
          | None => self.stop(child),
        }
      }
    } else {
      match table_parent {
        | Some(parent) => self.stop_from_context(parent, child),
        | None => self.stop(child),
      }
    }
  }

  fn restart_permission_time(&self, limit: RetryLimit, window: Option<Duration>) -> Duration {
    if window.is_some() && !limit.forbids_restart() {
      self.now()
    } else {
      Duration::ZERO
    }
  }

  /// Asks the restart record of `child` for one restart under `limit` and `window`.
  fn request_permission_for(
    &self,
    table_parent: Option<&ActorRef>,
    child: &ActorRef,
    limit: RetryLimit,
    window: Option<Duration>,
    now: Duration,
  ) -> bool {
    self.inner.with(|s| match s.restart_history_mut(table_parent, child) {
      | Some(history) => history.request_permission(limit, window, now),
      | None if table_parent.is_some_and(|parent| !self.is_user_guardian(parent)) => {
        RestartHistory::new().request_permission(limit, window, now)
      },
      | None => false,
    })
  }

  /// Records one plain restart request of `child` against its record.
  fn record_plain_for(&self, table_parent: Option<&ActorRef>, child: &ActorRef) {
    self.inner.with(|s| {
      if let Some(history) = s.restart_history_mut(table_parent, child) {
        history.record_plain();
      }
    });
  }

  /// Asks `strategy` for the directive for `child`, catching a decider panic.
  fn decide_catching(
    &self,
    strategy: SupervisorStrategy,
    child: &ActorRef,
    cause: &FailureCause,
  ) -> Result<Directive, DeciderFailure> {
    let catcher = self.inner.with(|s| s.catcher.clone());
    let Some(catcher) = catcher else {
      return Ok(strategy.decide_for_child(child, cause));
    };
    let mut directive = None;
    let outcome = catcher.run(&mut || {
      directive = Some(strategy.decide_for_child(child, cause));
    });
    match outcome {
      | RunOutcome::Completed => Ok(directive.expect("a completed decider answered for its child")),
      | RunOutcome::Failed { message, cause_type, payload } => Err((message, cause_type, payload)),
    }
  }

  /// Handles `Suspend` in the run of `cell` (Pekko's `faultSuspend`).
  fn fault_suspend(&self, cell: &mut ActorCell, mailbox: &Mailbox<ActorCell>) {
    mailbox.suspend();
    let self_ref = cell.self_ref();
    self.send_all(SupervisionSends::suspend(self.children_of(&self_ref), &[]));
  }

  /// Handles `Resume` in the run of `cell` (Pekko's `faultResume`).
  fn fault_resume(&self, cell: &mut ActorCell, mailbox: &Mailbox<ActorCell>, cause: Option<RestartCause>) {
    if !cell.is_created() {
      self.publish_create_conversion(cell, "Resume", cause.as_ref());
      self.fault_create(cell, mailbox);
      return;
    }
    if cell.is_failed_fatally() {
      if let Some(cause) = cause {
        self.fault_recreate(cell, mailbox, cause);
        return;
      }
    }
    let self_ref = cell.self_ref();
    mailbox.resume();
    let perpetrator = if cause.is_some() { cell.take_perpetrator() } else { None };
    self.send_all(SupervisionSends::resume(self.children_of(&self_ref), perpetrator.as_ref(), cause.as_ref()));
  }

  /// Retries the start of `cell`, which has no instance (Pekko's `faultCreate`).
  fn fault_create(&self, cell: &mut ActorCell, mailbox: &Mailbox<ActorCell>) {
    cell.local.reset_incarnation();
    let self_ref = cell.self_ref();
    if self.stop_children_and_wait(&self_ref, WaitReason::Creation) {
      return;
    }
    self.finish_create(cell, mailbox);
  }

  /// Runs the start of `cell` whose children of the failed attempt have gone.
  fn finish_create(&self, cell: &mut ActorCell, mailbox: &Mailbox<ActorCell>) {
    let self_ref = cell.self_ref();
    let retry = self.inner.with(|s| match s.actors.get_mut(&self_ref.key()) {
      | Some(entry) if matches!(entry.deferred_pool, Some(DeferredPool::Retry(_))) => entry.deferred_pool.take(),
      | _ => None,
    });
    if let Some(DeferredPool::Retry(plan)) = retry {
      if let Some(resizable) = plan.endpoint.resizable() {
        resizable.reset_initial_resize();
      }
      let retry_plan = plan.clone();
      if let Err(error) = self.start_planned_pool(&self_ref, *plan) {
        cell.fail_creation(Box::new(error));
        self_ref.clear_routed_routees();
        let displaced = self.inner.with(|s| match s.actors.get_mut(&self_ref.key()) {
          | Some(entry) => entry.deferred_pool.replace(DeferredPool::Retry(retry_plan)),
          | None => Some(DeferredPool::Retry(retry_plan)),
        });
        drop(displaced);
      } else {
        self_ref.open_routing_if_empty();
      }
    }
    cell.take_start_failure();
    mailbox.resume();
    cell.set_perpetrator(None);
    self.create_now(cell, mailbox);
  }

  /// Runs the first half of a restart of `cell` in its own run (Pekko's `faultRecreate`).
  ///
  /// `pre_restart` sees the sender in the cell's [`FailedMessage`], or dead
  /// letters if the cell has no record. The first half clears the record
  /// before waiting for children to stop, as Pekko's `clearActorFields` does.
  ///
  /// A restart that reaches an actor whose mailbox is not suspended fails the
  /// actor after `pre_restart`, as Pekko's `assert(mailbox.isSuspended)`
  /// (`dungeon/FaultHandling.scala:113`) does in `systemInvoke`: the failure
  /// goes to the parent and the second half does not run. The instance stays,
  /// so the next `Recreate` runs `pre_restart` again.
  fn fault_recreate(&self, cell: &mut ActorCell, mailbox: &Mailbox<ActorCell>, cause: RestartCause) {
    if !cell.is_created() {
      self.publish_create_conversion(cell, "Recreate", Some(&cause));
      self.fault_create(cell, mailbox);
      return;
    }
    let target = cell.self_ref();
    if self.is_waiting(&target) {
      self.fault_resume(cell, mailbox, None);
      return;
    }
    if self.is_debug_lifecycle() {
      self.publish_debug(&target, "restarting");
    }
    self.unstash_cell(cell);
    let reason = Self::failure_reason(
      &target,
      cause.cause_name,
      cause.message.text(),
      cause.cause_payload.clone(),
      (cause.origin_path(), cause.initialization_wrapper()),
    );
    let reason_box: Box<dyn core::any::Any + Send> = Box::new(reason);
    let catcher = self.inner.with(|s| s.catcher.clone());
    let mut old_stack = cell.take_stack();
    let mut local = cell.take_local_state();
    local.cancel_all_timers();
    let frame = self.enter_frame(&target);
    let hook_sender = cell.failed_sender().unwrap_or_else(|| self.dead_letters());
    let failed_message = cell.failed_message();
    let pre_restart_failed = if cell.is_failed_fatally() {
      RunOutcome::Completed
    } else {
      let mut context = ActorContext::new(&target, hook_sender, self, &mut old_stack, &mut local);
      match catcher {
        | Some(catcher) => {
          catcher.run(&mut || cell.pre_restart(&mut context, reason_box.as_ref(), failed_message.as_ref()))
        },
        | None => {
          cell.pre_restart(&mut context, reason_box.as_ref(), failed_message.as_ref());
          RunOutcome::Completed
        },
      }
    };
    cell.restore_local_state(local);
    drop(frame);
    if let RunOutcome::Failed { message, payload, .. } = pre_restart_failed {
      let message_type = match cell.failed_message_type() {
        | Some(message_type) => alloc::format!("class {message_type}"),
        | None => String::from("None"),
      };
      let cause_message =
        alloc::format!("{}: exception in preRestart(class {}, {})", target.path(), cause.cause_type, message_type);
      let mut event = Error::with_cause_and_message(
        PRE_RESTART_CAUSE.to_string(),
        cause_message,
        target.path().to_string(),
        ACTOR_LOG_CLASS,
        Self::log_text(message.as_deref()),
      );
      if let Some(payload) = payload {
        event = event.with_captured_cause(ErrorCause::from_payload(payload));
      }
      // `faultRecreate` logs it through `ActorCell.publish`
      // (dungeon/FaultHandling.scala:105-108).
      self.publish_as_cell(event);
    }
    cell.set_failed_message(None);
    if !mailbox.is_suspended() {
      // `clearActorFields` empties the behaviour stack (`ActorCell.scala:737-740`).
      drop(old_stack);
      self.fail_unsuspended_restart(cell, mailbox);
      return;
    }
    cell.restore_stack(old_stack);
    let (waits, displaced) = self.inner.with(|s| {
      let waits = s.parent_entry(&target).is_some_and(|entry| !entry.dying.is_empty());
      let displaced = if waits {
        s.parent_entry_mut(&target).and_then(|entry| entry.waiting.replace(WaitReason::Recreation(cause.clone())))
      } else {
        None
      };
      (waits, displaced)
    });
    drop(displaced);
    if waits {
      #[cfg(feature = "test-support")]
      self.run_calling_thread_child_stops(cell);
    } else {
      self.finish_recreate(cell, mailbox, cause);
    }
  }

  /// Fails `cell`, whose restart reached it while its mailbox was not
  /// suspended, as the `AssertionError` of Pekko's `faultRecreate`
  /// (`dungeon/FaultHandling.scala:113`) does through `handleInvokeFailure`
  /// (`ActorCell.scala:542-543`).
  ///
  /// A system without a catcher lets the failure go to the caller, as a
  /// failed restart does there.
  fn fail_unsuspended_restart(&self, cell: &mut ActorCell, mailbox: &Mailbox<ActorCell>) {
    let message =
      alloc::format!("assertion failed: mailbox must be suspended during restart, status={}", mailbox.current_status());
    assert!(!self.inner.with(|s| s.catcher.is_none()), "{message}");
    let failure = Failure {
      child: cell.self_ref(),
      kind: FailureKind::NonException,
      cause_name: ASSERTION_ERROR_CAUSE,
      message: Some(message),
      cause_type: core::any::type_name::<String>(),
      cause_payload: None,
      original_actor: None,
      initialization_path: None,
      restart_cause: None,
      escalation: false,
    };
    self.handle_invoke_failure(cell, mailbox, failure, &[]);
  }

  /// Runs the second half of a restart of `cell` (Pekko's `finishRecreate`).
  ///
  /// Releases one mailbox suspension and clears the perpetrator before
  /// creating the new instance. The first half clears the [`FailedMessage`],
  /// so `post_restart` sees dead letters as its `sender()`.
  fn finish_recreate(&self, cell: &mut ActorCell, mailbox: &Mailbox<ActorCell>, cause: RestartCause) {
    let target = cell.self_ref();
    let survivors: Vec<ActorRef> = self.children_of(&target);
    self.resume_mailbox(&target);
    cell.set_perpetrator(None);
    let old_stack = cell.take_stack();
    let mut local = cell.take_local_state();
    local.reset_incarnation();
    let catcher = self.inner.with(|s| s.catcher.clone());
    let mut stack = BehaviorStack::new();
    let frame = self.enter_frame(&target);
    let dead_letters = self.dead_letters();
    let reason = Self::restart_reason(&target, &cause);
    let restarted = {
      let mut context = ActorContext::new(&target, dead_letters, self, &mut stack, &mut local);
      match catcher {
        | Some(catcher) => catcher.run(&mut || cell.restart(&mut context, &reason)),
        | None => {
          cell.restart(&mut context, &reason);
          RunOutcome::Completed
        },
      }
    };
    cell.restore_local_state(local);
    drop(frame);
    cell.restore_stack(stack);
    match restarted {
      | RunOutcome::Completed => match self.check_receive_timeout(target.key(), true) {
        | Ok(()) => {
          if self.is_debug_lifecycle() {
            self.publish_debug(&target, "restarted");
          }
          for child in survivors {
            self.send_system(&child, SystemMessage::Recreate { cause: cause.clone() });
          }
        },
        | Err(message) => {
          let has_catcher = self.inner.with(|s| s.catcher.is_some());
          if has_catcher {
            cell.mark_failed_fatally();
            cell.set_failed_message(None);
            drop(cell.take_stack());
            let failure = Failure {
              child: target.clone(),
              kind: FailureKind::PostRestart,
              cause_name: POST_RESTART_CAUSE,
              message: Some(message),
              cause_type: core::any::type_name::<String>(),
              cause_payload: None,
              original_actor: None,
              initialization_path: None,
              restart_cause: Some(Box::new((target.path(), cause.clone()))),
              escalation: false,
            };
            self.handle_invoke_failure(cell, mailbox, failure, &survivors);
          } else {
            panic!("{message}");
          }
        },
      },
      | RunOutcome::Failed { message, cause_type, payload } => {
        cell.mark_failed_fatally();
        cell.set_failed_message(None);
        drop(cell.take_stack());
        let failure = Failure {
          child: target.clone(),
          kind: FailureKind::PostRestart,
          cause_name: POST_RESTART_CAUSE,
          message,
          cause_type,
          cause_payload: payload.map(ErrorCause::from_payload),
          original_actor: None,
          initialization_path: None,
          restart_cause: Some(Box::new((target.path(), cause.clone()))),
          escalation: false,
        };
        self.handle_invoke_failure(cell, mailbox, failure, &survivors);
      },
    }
    // A failure handled inline can release its cause before the old behaviour is dropped.
    drop(old_stack);
    drop(cause);
  }

  /// Builds an `Error` event with `cause_name` and `message`, raised by
  /// `target`, keeping `cause_payload` as the concrete value when the failure
  /// has one.
  fn failure_reason(
    target: &ActorRef,
    cause_name: &str,
    message: Option<&str>,
    cause_payload: Option<ErrorCause>,
    (initialization_path, wrapper): (Option<&ActorPath>, InitializationWrapper),
  ) -> Error {
    let mut event = if cause_name == ACTOR_INITIALIZATION_CAUSE {
      let target_path = target.path();
      let origin = initialization_path.unwrap_or(&target_path);
      let cause_message = wrapper.cause_message(origin, message);
      Error::with_cause_and_message(
        cause_name.to_string(),
        cause_message,
        target.path().to_string(),
        ACTOR_LOG_CLASS,
        Self::log_text(message),
      )
    } else {
      Error::with_cause_name(cause_name, target.path().to_string(), ACTOR_LOG_CLASS, Self::log_text(message))
    };
    if let Some(cause) = cause_payload {
      event = event.with_captured_cause(cause);
    }
    event
  }

  /// Publishes the failure of `target` as an error event.
  ///
  /// Mirrors `FaultHandling.logFailure`: the parent logs an `Error` for a child
  /// it restarts or stops, carrying the path of the child as its source. The
  /// event is built once and published to the system's event stream, which is
  /// the destination Pekko names; an installed sink is a test-side tap that
  /// receives the same single event.
  fn publish_child_failure(
    &self,
    target: &ActorRef,
    cause_name: &str,
    message: Option<&str>,
    cause_payload: Option<ErrorCause>,
  ) {
    let event =
      Self::failure_reason(target, cause_name, message, cause_payload, (None, InitializationWrapper::Creation));
    self.publish_failure_event(event);
  }

  /// Publishes the failure of `target` the way its cell or its supervisor
  /// logs it: a failing `postStop` (dungeon/FaultHandling.scala:254-257) or
  /// `handleChildTerminated` (dungeon/FaultHandling.scala:335-339) through
  /// `ActorCell.publish`, or a guardian's failure through the `logFailure`
  /// of the strategy above it (FaultHandling.scala:404-427).
  fn publish_cell_failure(
    &self,
    target: &ActorRef,
    cause_name: &str,
    message: Option<&str>,
    cause_payload: Option<ErrorCause>,
  ) {
    let event =
      Self::failure_reason(target, cause_name, message, cause_payload, (None, InitializationWrapper::Creation));
    self.publish_as_cell(event);
  }

  /// Publishes the failure a chosen `directive` answers for.
  ///
  /// A resume carries Pekko's warning level, so it is published as a warning;
  /// a restart and a stop carry the error level. Both go through
  /// `SupervisorStrategy.publish` (FaultHandling.scala:404-427).
  fn log_supervision_failure(&self, failure: &Failure, directive: LocalDirective) {
    match directive {
      | LocalDirective::Resume => {
        let text = Self::log_text(failure.message.as_deref());
        self.publish_as_cell(Warning::new(failure.child.path().to_string(), ACTOR_LOG_CLASS, text));
      },
      | LocalDirective::Restart | LocalDirective::Stop => self.publish_supervision_failure(&failure.child, failure),
    }
  }

  /// Publishes the failure a parent decides for, as `handle_failed` does.
  fn publish_supervision_failure(&self, target: &ActorRef, failure: &Failure) {
    if failure.kind == FailureKind::PostRestart {
      self.publish_post_restart_failure(target, failure);
      return;
    }
    let event = Self::failure_reason(
      target,
      failure.cause_name,
      failure.message.as_deref(),
      failure.cause_payload.clone(),
      (failure.initialization_origin(), failure.initialization_wrapper()),
    );
    self.publish_as_cell(event);
  }

  /// Publishes the failure of `target` as the wrapper Pekko builds for a
  /// failure of a restart itself, with `target` as the event's source.
  ///
  /// The cause is named `PostRestartException`, its cause message is the
  /// wrapper's text naming the original cause, and the event message is the
  /// failing recipe's or hook's own message.
  fn publish_post_restart_failure(&self, target: &ActorRef, failure: &Failure) {
    let mut event = Error::with_cause_and_message(
      POST_RESTART_CAUSE.to_string(),
      Self::post_restart_cause_message(failure),
      target.path().to_string(),
      ACTOR_LOG_CLASS,
      Self::log_text(failure.message.as_deref()),
    );
    if let Some(cause) = failure.cause_payload.clone() {
      event = event.with_captured_cause(cause);
    }
    self.publish_as_cell(event);
  }

  /// Returns the cause a parent's decider receives for `failure`.
  ///
  /// The value is the one the failure carries, shared with the `Error` event
  /// the parent publishes. An initialization failure and a failed restart are
  /// the wrappers Pekko raises (`ActorInitializationException`,
  /// `PostRestartException`) around the actor's own cause; a `Kill` is an
  /// [`ActorKilledException`].
  fn failure_cause(failure: &Failure) -> FailureCause {
    let thrown = |kind| FailureCause::thrown(kind, failure.message.clone(), failure.cause_payload.clone());
    match failure.kind {
      | FailureKind::Initialization => {
        let child = failure.child.path();
        let origin = failure.initialization_origin().or(failure.original_actor.as_ref()).unwrap_or(&child);
        FailureCause::from_chain(alloc::vec![CauseLink::wrapping(
          FailureKind::Initialization,
          failure.initialization_wrapper().cause_message(origin, failure.message.as_deref()),
          origin.clone(),
          thrown(FailureKind::MessageHandling),
        )])
      },
      | FailureKind::PostRestart => {
        let actor_path =
          failure.restart_cause.as_deref().map_or_else(|| failure.child.path(), |(path, _)| path.clone());
        let mut chain = alloc::vec![CauseLink::wrapping(
          FailureKind::PostRestart,
          Self::post_restart_cause_message(failure),
          actor_path,
          thrown(FailureKind::MessageHandling),
        )];
        if let Some((path, original)) = failure.restart_cause.as_deref() {
          Self::push_restart_causes(&mut chain, path, original);
        }
        FailureCause::from_chain(chain)
      },
      | FailureKind::Killed => Self::killed_cause(failure.message.as_deref(), failure.cause_payload.clone()),
      | kind => thrown(kind),
    }
  }

  /// Appends to `chain` the cause a restart answered and, while that cause
  /// is a failed restart, the causes it wraps in turn, as
  /// `PostRestartException.originalCause` nests them.
  ///
  /// `fallback_path` names the actor of a failed restart whose own path was
  /// not recorded. The loop keeps the stack flat however long the chain is.
  fn push_restart_causes(chain: &mut Vec<CauseLink>, fallback_path: &ActorPath, cause: &RestartCause) {
    let mut current = cause;
    let mut rest = cause.message.caused_by();
    loop {
      let thrown =
        |kind| FailureCause::thrown(kind, current.message.text().map(String::from), current.cause_payload.clone());
      let link = match current.cause_name {
        | ACTOR_INITIALIZATION_CAUSE => {
          let origin = current.origin_path().unwrap_or(fallback_path);
          CauseLink::wrapping(
            FailureKind::Initialization,
            current.initialization_wrapper().cause_message(origin, current.message.text()),
            origin.clone(),
            thrown(FailureKind::MessageHandling),
          )
        },
        | POST_RESTART_CAUSE => {
          let actor_path = current.origin_path().unwrap_or(fallback_path);
          let original_type = rest.first().map_or(current.cause_type, |head| {
            if head.cause_name == POST_RESTART_CAUSE {
              head.cause_name
            } else {
              head.cause_type
            }
          });
          CauseLink::wrapping(
            FailureKind::PostRestart,
            alloc::format!("{actor_path}: exception in postRestart(class {original_type})"),
            actor_path.clone(),
            thrown(FailureKind::MessageHandling),
          )
        },
        | ACTOR_KILLED_CAUSE => CauseLink::thrown(
          FailureKind::Killed,
          current.message.text().map(String::from),
          Some(Self::killed_value(current.message.text(), current.cause_payload.clone())),
        ),
        | DEATH_PACT_CAUSE => CauseLink::thrown(
          FailureKind::DeathPact,
          current.message.text().map(String::from),
          current.cause_payload.clone(),
        ),
        | ASSERTION_ERROR_CAUSE => CauseLink::thrown(
          FailureKind::NonException,
          current.message.text().map(String::from),
          current.cause_payload.clone(),
        ),
        | _ => CauseLink::thrown(
          FailureKind::MessageHandling,
          current.message.text().map(String::from),
          current.cause_payload.clone(),
        ),
      };
      chain.push(link);
      match (current.cause_name, rest.split_first()) {
        | (POST_RESTART_CAUSE, Some((head, tail))) => {
          current = head;
          rest = tail;
        },
        | _ => return,
      }
    }
  }

  /// Returns the cause a restart of `target` answered, as the value Pekko's
  /// `finishRecreate` hands to `postRestart(cause)`: the same value the
  /// parent's decider saw, with the causes a failed restart wraps after it.
  fn restart_reason(target: &ActorRef, cause: &RestartCause) -> FailureCause {
    let mut chain = Vec::new();
    Self::push_restart_causes(&mut chain, &target.path(), cause);
    FailureCause::from_chain(chain)
  }

  /// Returns the cause of a `Kill`, whose value is the
  /// [`ActorKilledException`] Pekko throws for it.
  fn killed_cause(message: Option<&str>, value: Option<ErrorCause>) -> FailureCause {
    FailureCause::thrown(FailureKind::Killed, message.map(String::from), Some(Self::killed_value(message, value)))
  }

  fn killed_value(message: Option<&str>, value: Option<ErrorCause>) -> ErrorCause {
    value.unwrap_or_else(|| {
      ErrorCause::from_payload(Box::new(ActorKilledException::new(message.unwrap_or(ACTOR_KILLED_MESSAGE))))
    })
  }

  fn root_guardian_cause_message(failure: &Failure) -> String {
    match failure.kind {
      | FailureKind::PostRestart => Self::post_restart_cause_message(failure),
      | kind => {
        let child = failure.child.path();
        let origin = failure.initialization_origin().or(failure.original_actor.as_ref()).unwrap_or(&child);
        if kind == FailureKind::Initialization {
          failure.initialization_wrapper().cause_message(origin, failure.message.as_deref())
        } else {
          alloc::format!("{origin}: {}", Self::log_text(failure.message.as_deref()))
        }
      },
    }
  }

  fn post_restart_cause_message(failure: &Failure) -> String {
    let restart = failure.restart_cause.as_deref();
    let original_type = restart.map_or(failure.cause_type, |(_, cause)| {
      if cause.cause_name == POST_RESTART_CAUSE {
        cause.cause_name
      } else {
        cause.cause_type
      }
    });
    let actor_path = restart.map_or_else(|| failure.child.path(), |(path, _)| path.clone());
    alloc::format!("{actor_path}: exception in postRestart(class {original_type})")
  }

  /// Publishes the `Error` event Pekko emits before `faultCreate` when
  /// `Recreate` or `Resume` reaches a cell without an instance
  /// (`dungeon/FaultHandling.scala:94-95`, `:138-139`).
  ///
  /// The text after `after` is the cause as `Throwable.toString` prints it:
  /// an initialization failure carries the message its
  /// `ActorInitializationException` was built with.
  fn publish_create_conversion(&self, cell: &ActorCell, action: &str, cause: Option<&RestartCause>) {
    let message = match cause {
      | None => alloc::format!("changing {action} into Create after null"),
      | Some(cause) if cause.cause_name == ACTOR_INITIALIZATION_CAUSE => {
        let cell_path = cell.self_ref().path();
        let origin = cause.origin_path().unwrap_or(&cell_path);
        let cause_message = cause.initialization_wrapper().cause_message(origin, cause.message.text());
        alloc::format!("changing {action} into Create after {}: {cause_message}", cause.cause_name)
      },
      | Some(cause) => alloc::format!("changing {action} into Create after {cause}"),
    };
    let event = Error::new(cell.self_ref().path().to_string(), ACTOR_LOG_CLASS, &message);
    self.publish_failure_event(event);
  }

  /// Publishes one failure `event` to the system's event stream and to an
  /// installed sink, as Pekko's straight `system.eventStream.publish` does:
  /// a subscriber's failure unwinds to the caller.
  fn publish_failure_event(&self, event: Error) {
    let stream = self.inner.with(|s| s.event_stream.clone());
    if let Some(stream) = stream {
      stream.publish(event.clone());
    }
    let sink = self.event_sink.with(|sink| sink.clone());
    if let Some(sink) = sink {
      sink.publish(&event);
    }
  }

  /// Publishes the report of a message an actor did not handle.
  pub(crate) fn publish_unhandled(&self, message: Message, sender: ActorRef, recipient: ActorRef) {
    let unhandled = UnhandledMessage::new(message.clone(), sender.clone(), recipient.clone());
    let stream = self.inner.with(|s| s.event_stream.clone());
    if let Some(stream) = stream {
      stream.publish(unhandled);
    }
    let sink = self.event_sink.with(|sink| sink.clone());
    if let Some(sink) = sink {
      let source = recipient.path().to_string();
      let message_text = match message.downcast_ref::<&'static str>() {
        | Some(text) => (*text).to_string(),
        | None => match message.downcast_ref::<alloc::string::String>() {
          | Some(text) => text.clone(),
          | None => alloc::format!("{message:?}"),
        },
      };
      let text = alloc::format!("unhandled message from {sender}: {message_text}");
      sink.publish(&Warning::new(source, ACTOR_LOG_CLASS, &text));
    }
  }

  /// Tells the function references registered through the dedicated table
  /// that `target` has ended.
  fn notify_function_watchers(
    &self,
    target: &ActorRef,
    existence_confirmed: bool,
    address_terminated: bool,
  ) -> Vec<ActorRef> {
    let watchers: Vec<ActorRef> = self.inner.with(|s| {
      s.function_watching
        .iter()
        .filter(|(_, watched)| Self::same_watch_target(watched, target))
        .map(|(watcher, _)| watcher.clone())
        .collect()
    });
    for watcher in &watchers {
      let notice = Terminated::new(target.clone(), existence_confirmed, address_terminated);
      self.send_terminated_to_non_cell(watcher, Message::new(notice), target.clone());
    }
    watchers
  }

  /// Tells the watchers of a target without a cell.
  fn notify_non_cell_watchers(&self, target: &ActorRef, existence_confirmed: bool, address_terminated: bool) {
    let told = self.notify_function_watchers(target, existence_confirmed, address_terminated);
    let (watchers, dropped) = self.inner.with(|s| {
      let mut kept = Vec::with_capacity(s.non_cell_watched_by.len());
      let mut watchers = Vec::new();
      let mut dropped = Vec::new();
      for pair in core::mem::take(&mut s.non_cell_watched_by) {
        if Self::same_watch_target(&pair.0, target) {
          watchers.push(pair.1.clone());
          dropped.push(pair);
        } else {
          kept.push(pair);
        }
      }
      s.non_cell_watched_by = kept;
      (watchers, dropped)
    });
    drop(dropped);
    for watcher in watchers {
      if told.contains(&watcher) {
        self.remove_non_cell_watch_of(&watcher, target);
        continue;
      }
      self.send_system_message(
        &watcher,
        SystemMessage::DeathWatchNotification { actor: target.clone(), existence_confirmed, address_terminated },
      );
    }
  }

  /// Tells the watchers of the stopping `cell` that it died.
  fn tell_watchers_we_died(&self, cell: &mut ActorCell, parent_notified_via_dwn: bool, user_parent_notified: bool) {
    let target = cell.self_ref();
    let told = self.notify_function_watchers(&target, true, false);
    let parent = if parent_notified_via_dwn { cell.parent() } else { None };
    for watcher in cell.death_watch_mut().take_watchers() {
      if parent.as_ref() == Some(&watcher) || (user_parent_notified && self.is_user_guardian(&watcher)) {
        continue;
      }
      if told.contains(&watcher) {
        self.remove_non_cell_watch_of(&watcher, &target);
        continue;
      }
      self.send_system_message(
        &watcher,
        SystemMessage::DeathWatchNotification {
          actor: target.clone(),
          existence_confirmed: true,
          address_terminated: false,
        },
      );
    }
  }

  /// Drops the `watching` registration of `watcher` for `target` without
  /// delivering a notice.
  fn remove_non_cell_watch_of(&self, watcher: &ActorRef, target: &ActorRef) {
    let dropped: Vec<NonCellWatch> = self.inner.with(|s| {
      let mut kept = Vec::with_capacity(s.non_cell_watching.len());
      let mut dropped = Vec::new();
      for entry in core::mem::take(&mut s.non_cell_watching) {
        if &entry.watcher == watcher && Self::same_watch_target(&entry.watchee, target) {
          dropped.push(entry);
        } else {
          kept.push(entry);
        }
      }
      s.non_cell_watching = kept;
      dropped
    });
    drop(dropped);
  }

  /// Returns the execution context the system's boundary names for the
  /// caller (`ShardBoundary::reentry_context_id`).
  pub(crate) fn boundary_reentry_context_id(&self) -> Option<usize> {
    self.boundary.reentry_context_id()
  }

  /// Releases the delivery count for an accepted notice that was removed.
  pub(crate) fn account_for_removed_notice(&self, notice: Option<&TerminatedNotice>) {
    self.subtract_queued_notices(usize::from(notice.is_some_and(TerminatedNotice::is_queued)));
  }

  fn subtract_queued_notices(&self, count: usize) {
    if count != 0 {
      self.queued_notices.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |n| Some(n.saturating_sub(count))).ok();
    }
  }

  /// The original and a detached reference can compare equal while addressing
  /// different delivery boundaries.
  fn same_watch_target(watched: &ActorRef, target: &ActorRef) -> bool {
    watched == target && watched.shares_endpoint_with(target)
  }
}

impl Executor {
  /// Lends the executor behind `gate` to `work`.
  ///
  /// A call takes the permit of the system for its duration. A call made by
  /// a thread that already holds the permit further out on its call stack,
  /// as an actor's `receive` does when it calls back into its system, reuses
  /// it and runs `work` on the same shared executor, as Pekko lets `receive` reach the
  /// system (`ActorCell.scala:568-585`). Another thread is refused at once
  /// with "already borrowed: re-entrant or concurrent use", unless the
  /// system's setup holds `DispatcherPrerequisites`: then it waits for the
  /// permit (#256, `GatedExecutor::take_permit`). A call reuses the permit
  /// when the gate records the caller's
  /// execution context as its holder. The execution host names the context:
  /// a `std` build names each thread, whatever the boundary names (#688). A
  /// host that cannot tell contexts apart, as in a `no_std` build, leaves it
  /// to the context the boundary names (`ShardBoundary::reentry_context_id`),
  /// and a call is refused when neither names one (#689).
  pub(crate) fn lend<R>(gate: &GatedExecutor, work: impl FnOnce(&Executor) -> R) -> R {
    let declared = gate.declared_context();
    if gate.is_held_by(declared) {
      return Self::with_reused_permit(gate, work);
    }
    Self::with_permit(gate, gate.take_permit(), declared, work)
  }

  /// Registers `callback` to run once when the system behind `gate`
  /// terminates.
  ///
  /// The registration is refused once the callbacks have started, as Pekko's
  /// `TerminationCallbacks.add` refuses (`ActorSystem.scala:1335-1363`). A
  /// refused callback never runs, and it is dropped after the lend returns:
  /// no lock of the executor is held then, and the permit is given back
  /// unless a caller further out holds it, so a capture whose `Drop` calls
  /// the system back returns (#1414).
  pub(crate) fn register_on_termination<F>(gate: &GatedExecutor, callback: F) -> Result<(), RejectedExecutionException>
  where
    F: FnOnce() + Send + 'static,
  {
    Self::lend(gate, |executor| executor.register_system_termination(callback)).map_err(|(error, refused)| {
      drop(refused);
      error
    })
  }

  /// Runs `work`, a run of a calling-thread mailbox, as [`try_lend`](Self::try_lend)
  /// does, and marks the permit it takes as one a calling-thread run holds,
  /// so that a caller from another context waits for it instead of being
  /// refused (#259).
  pub(crate) fn try_lend_calling_thread<R>(gate: &GatedExecutor, work: impl FnOnce(&Executor) -> R) -> Option<R> {
    let declared = gate.declared_context();
    if gate.is_held_by(declared) {
      return Some(Self::with_reused_permit(gate, work));
    }
    // The mark outlives the permit: a waiter that sees it gone finds the
    // permit given back, not still held.
    let _run = gate.enter_calling_thread_run();
    let permit = gate.try_take_permit()?;
    Some(Self::with_permit(gate, permit, declared, work))
  }

  /// Hands any parked dispatcher tickets over to their executors once the
  /// permit has been released (#1630).
  pub(super) fn hand_parked_tickets_over(&self) {
    self.manual.hand_parked_tickets_over();
  }

  /// Runs one pooled ticket for `slot`. When the caller holds another
  /// system's waiting permit and cannot wait for this system's permit (W1),
  /// parks the ticket on the pool instead of panicking; once this system's
  /// permit is released, the holder hands the parked ticket over (#1630).
  fn run_pooled_ticket(gate: &GatedExecutor, slot: usize) {
    let declared = gate.declared_context();
    let run = |executor: &Executor| {
      executor.run_ticket(slot);
      executor.take_unsubscriber_debug()
    };
    let pending = if gate.is_held_by(declared) {
      Self::with_reused_permit(gate, run)
    } else if let Some(permit) = gate.acquire_permit(true) {
      Self::with_permit(gate, permit, declared, run)
    } else {
      let Some(pool) = gate.executor().manual.pool() else {
        return;
      };
      pool.park(slot);
      portable_atomic::fence(Ordering::SeqCst);
      let Some(permit) = gate.try_take_permit() else {
        return;
      };
      if !pool.unpark(slot) {
        drop(permit);
        portable_atomic::fence(Ordering::SeqCst);
        gate.executor().manual.hand_parked_tickets_over();
        return;
      }
      Self::with_permit(gate, permit, declared, run)
    };
    if let Some(publication) = pending {
      publication.publish(Some(gate));
    }
  }
  /// Runs `work` on the executor behind `gate` when no other thread holds
  /// its permit.
  pub(crate) fn try_lend<R>(gate: &GatedExecutor, work: impl FnOnce(&Executor) -> R) -> Option<R> {
    let declared = gate.declared_context();
    if gate.is_held_by(declared) {
      return Some(Self::with_reused_permit(gate, work));
    }
    let permit = gate.try_take_permit()?;
    Some(Self::with_permit(gate, permit, declared, work))
  }

  /// Escalates the delivery before it reaches the outer actor's catcher.
  fn with_reused_permit<R>(gate: &GatedExecutor, work: impl FnOnce(&Executor) -> R) -> R {
    let executor = gate.executor();
    let _reuse = gate.enter_reuse();
    crate::kernel::execution_host::settle_unwind(
      || work(executor),
      || {
        executor.request_fatal_termination();
      },
    )
  }

  /// Runs `work` as the outermost call that holds the permit.
  ///
  /// `declared` is the execution context that took the permit, when the
  /// host or the boundary names one; the gate records it as the holder
  /// until the call returns, unwinds or ends the system.
  /// The permit is recorded before anything runs, so the user code that the
  /// start of the call reaches - the `post_stop` of an end reserved earlier -
  /// can call back into the system. A reserved end waits for the work that
  /// was queued before it, as the end of a run does. The termination
  /// callbacks run after the permit is given back.
  fn with_permit<R>(
    gate: &GatedExecutor,
    permit: Permit<'_>,
    declared: Option<usize>,
    work: impl FnOnce(&Executor) -> R,
  ) -> R {
    let executor = gate.executor();
    let failure_on_unwind = TerminationCallbackFailureOnUnwind { shared: executor };
    let holder = gate.record_holder(declared);
    let result = match crate::kernel::execution_host::catch_unwind(|| {
      if executor.fatal.load(Ordering::Acquire) {
        executor.finish_termination();
      }
      executor.settle_after_run();
      work(executor)
    }) {
      | Err(payload) if !executor.request_fatal_termination() => crate::kernel::execution_host::resume_panic(payload),
      | result => result,
    };
    executor.finish_fatal_termination();
    executor.finish_if_ready(&holder.settle_point());
    drop(holder);
    let (callbacks, catcher, pending_completion, callback_failure) = executor.inner.with(|s| {
      let callback_failure = s.termination_callback_failure.take();
      let callbacks = core::mem::take(&mut s.drained_system_callbacks);
      let catcher = s.catcher.clone();
      let pending_completion = s.lifecycle.take_deferred_completion();
      (callbacks, catcher, pending_completion, callback_failure)
    });
    drop(failure_on_unwind);
    let pending_completion = if pending_completion {
      Some((Arc::clone(&executor.reservations), executor.termination.clone(), executor.termination_outcome()))
    } else {
      None
    };
    drop(permit);
    portable_atomic::fence(Ordering::SeqCst);
    let finish_on_drop = FinishOnDrop { pending: pending_completion };
    let run_callbacks = || Self::run_system_termination_callbacks(callbacks, catcher);
    let result = match result {
      | Ok(value) => {
        run_callbacks();
        value
      },
      | Err(payload) => {
        crate::kernel::execution_host::ignore_unwind(run_callbacks);
        crate::kernel::execution_host::ignore_unwind(|| drop(finish_on_drop));
        crate::kernel::execution_host::ignore_unwind(|| drop(callback_failure));
        crate::kernel::execution_host::ignore_unwind(|| executor.manual.hand_parked_tickets_over());
        crate::kernel::execution_host::resume_panic(payload);
      },
    };
    drop(finish_on_drop);
    executor.manual.hand_parked_tickets_over();
    if let Some(payload) = callback_failure {
      crate::kernel::execution_host::resume_panic(payload);
    }
    result
  }

  fn run_system_termination_callbacks(
    callbacks: Vec<SystemTerminationCallback>,
    catcher: Option<Arc<dyn FailureCatcher>>,
  ) {
    for callback in callbacks.into_iter().rev() {
      match &catcher {
        | Some(catcher) => {
          let mut slot = Some(callback);
          let mut body = move || {
            if let Some(callback) = slot.take() {
              callback();
            }
          };
          let _outcome = catcher.run(&mut body);
        },
        | None => callback(),
      }
    }
  }
}

/// Gives the termination callback queue back when its driver unwinds, so a
/// later notice drives it again.
struct TerminationCallbackDriver<'a> {
  shared: &'a SharedTables,
  armed: bool,
}

impl Drop for TerminationCallbackDriver<'_> {
  fn drop(&mut self) {
    if self.armed {
      self.shared.inner.with(|s| s.driving_termination_callbacks = false);
    }
  }
}

/// Lets go of a kept termination callback failure when the outermost call
/// unwinds for another reason, without running its `Drop` during the
/// unwind, so a later call never raises it.
struct TerminationCallbackFailureOnUnwind<'a> {
  shared: &'a SharedTables,
}

impl Drop for TerminationCallbackFailureOnUnwind<'_> {
  fn drop(&mut self) {
    if let Some(payload) = self.shared.inner.with(|s| s.termination_callback_failure.take()) {
      core::mem::forget(payload);
    }
  }
}

/// Puts a lent termination callback back in its slot when the call returns
/// or unwinds. The slot's lock is taken only to swap the function back, and
/// the value swapped out is empty.
struct TerminationCallbackLoan<'a> {
  slot: &'a TerminationCallback,
  function: Option<TerminationFunction>,
}

impl Drop for TerminationCallbackLoan<'_> {
  fn drop(&mut self) {
    let function = &mut self.function;
    self.slot.with(|slot| core::mem::swap(slot, function));
  }
}

/// Gives up the release of held unsubscriber deaths when a handler unwinds
/// out of it and puts a new release at the head of the dispatcher, so the
/// deaths still held are handed over by the next driver, in order. A
/// release that returns clears it.
struct DeathReleaseGuard<'a> {
  shared: &'a SharedTables,
  unsubscriber: Option<ActorRef>,
}

impl Drop for DeathReleaseGuard<'_> {
  fn drop(&mut self) {
    let Some(unsubscriber) = self.unsubscriber.take() else {
      return;
    };
    self.shared.inner.with(|s| {
      if let Some(deaths) = s.unsubscriber_deaths.iter_mut().find(|deaths| deaths.unsubscriber == unsubscriber) {
        deaths.releasing = false;
      }
    });
    self.shared.manual.prepend(ManualTask::ReleaseDeaths(unsubscriber));
  }
}

struct InRunGuard<'a> {
  shared: &'a SharedTables,
  outer_returned: Option<Arc<AtomicBool>>,
  finished: bool,
}

impl<'a> InRunGuard<'a> {
  fn enter(shared: &'a SharedTables) -> Self {
    let outer_returned = shared.inner.with(|s| {
      s.in_run_depth += 1;
      s.run_returned.take()
    });
    Self { shared, outer_returned, finished: false }
  }

  fn finish(mut self) -> bool {
    self.finished = true;
    self.leave()
  }

  fn leave(&mut self) -> bool {
    let returned = self.shared.inner.with(|s| {
      s.in_run_depth = s.in_run_depth.saturating_sub(1);
      core::mem::replace(&mut s.run_returned, self.outer_returned.take())
    });
    returned.is_some_and(|returned| self.shared.manual.return_run(&returned))
  }
}

impl Drop for InRunGuard<'_> {
  fn drop(&mut self) {
    if !self.finished {
      self.leave();
    }
  }
}

struct FrameGuard<'a> {
  shared: &'a SharedTables,
  key: ActorKey,
}

impl Drop for FrameGuard<'_> {
  fn drop(&mut self) {
    self.shared.exit_frame(self.key);
  }
}

#[cfg(feature = "test-support")]
struct SyncFrameGuard<'a> {
  shared: &'a SharedTables,
  id: u64,
  finished: bool,
}

#[cfg(feature = "test-support")]
impl SyncFrameGuard<'_> {
  fn finish(mut self) -> bool {
    self.finished = true;
    self.shared.inner.with(|s| {
      if let Some(position) = s.sync_frames.iter().rposition(|frame| frame.id == self.id) {
        s.sync_frames.remove(position).stopped
      } else {
        false
      }
    })
  }
}

#[cfg(feature = "test-support")]
impl Drop for SyncFrameGuard<'_> {
  fn drop(&mut self) {
    if !self.finished {
      self.shared.inner.with(|s| {
        if let Some(position) = s.sync_frames.iter().rposition(|frame| frame.id == self.id) {
          s.sync_frames.remove(position);
        }
      });
    }
  }
}

// Completes the system's termination future when the boundary's own code
// (`close`, `poll`, or the `Drop` of an envelope it returns) unwinds out of
// the end of `stop_all`, without polling the boundary during the unwind.
struct CompleteOnUnwind<'a> {
  shared: &'a SharedTables,
  armed: bool,
}

impl CompleteOnUnwind<'_> {
  fn disarm(mut self) {
    self.armed = false;
  }
}

impl Drop for CompleteOnUnwind<'_> {
  fn drop(&mut self) {
    if self.armed {
      self.shared.complete_termination();
    }
  }
}

struct FatalOnUnwind<'a> {
  shared: &'a SharedTables,
  armed: bool,
  delivery: bool,
}

impl<'a> FatalOnUnwind<'a> {
  fn new(shared: &'a SharedTables) -> Self {
    Self { shared, armed: true, delivery: false }
  }

  /// Guards a delivery whose panic is escalated before its drive returns.
  fn delivery(shared: &'a SharedTables) -> Self {
    Self { shared, armed: true, delivery: true }
  }

  fn disarm(mut self) {
    self.armed = false;
  }
}

impl Drop for FatalOnUnwind<'_> {
  fn drop(&mut self) {
    if self.armed {
      self.shared.mark_fatal();
      if self.delivery {
        self.shared.mark_fatal_delivery();
      }
    }
  }
}

// Completes the system's termination future on both normal return and unwind
// from `register_on_termination` callbacks.
struct FinishOnDrop {
  pending: Option<(Arc<ReservationTracker>, TerminationFuture, TerminationOutcome)>,
}

impl Drop for FinishOnDrop {
  fn drop(&mut self) {
    if let Some((reservations, termination, outcome)) = self.pending.take() {
      reservations.arm_completion(termination, outcome);
    }
  }
}

impl MailboxCell for ActorCell {
  type Env = Arc<SharedTables>;

  fn invoke(&mut self, shared: &mut Arc<SharedTables>, mailbox: &Mailbox<Self>, envelope: Envelope) -> Next {
    shared.invoke(self, mailbox, envelope)
  }

  fn system_invoke(&mut self, shared: &mut Arc<SharedTables>, mailbox: &Mailbox<Self>, message: SystemMessage) {
    shared.system_invoke(self, mailbox, message);
  }

  fn route_closed_system_message(
    &mut self,
    shared: &mut Arc<SharedTables>,
    _mailbox: &Mailbox<Self>,
    message: SystemMessage,
  ) {
    let recipient = self.self_ref();
    shared.route_drained_system_message(message, recipient);
  }
}
