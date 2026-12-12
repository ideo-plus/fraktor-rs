// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2023 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

use std::panic;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc::{channel, Receiver, Sender, TryRecvError};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use fraktor_actor_kernel::kernel::actor::actor_system::{ActorSystem, WeakActorSystem};
use fraktor_actor_kernel::kernel::actor::extension::{
  Extension, ExtensionCreationTimeout, ExtensionError, ExtensionId,
};
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use serde::Deserialize;

use super::extension_registration::reentry_error;
use super::extension_registry_host::{
  dilated, observe_next_wait, receive, spawn, Boundary, HostMode, WaitEvent, FACTORY_PANIC,
};

#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "camelCase")]
pub(crate) enum Creator {
  #[default]
  Named,
  NamedWithReentry,
  Anonymous,
  Classic,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag", content = "value")]
pub(crate) enum Entry {
  #[default]
  Empty,
  Creating(Creator),
  Ready(usize),
  Failed(usize),
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag", content = "value")]
pub(crate) enum Reply {
  #[default]
  #[serde(rename = "NoReply")]
  None,
  Instance(usize),
  InitError(usize),
  Unwound,
  InProgress,
  TimedOut,
  Unregistered,
  Present,
  Absent,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "camelCase")]
pub(crate) enum Joiner {
  #[default]
  None,
  Classic,
  Other,
  Anonymous,
  NoSignal,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "lowercase")]
pub(crate) enum Wait {
  #[default]
  None,
  Waiting,
  Notified,
}

#[derive(Clone, Copy, Deserialize)]
#[serde(rename_all = "lowercase")]
pub(crate) enum Request {
  Register,
  Lookup,
  Has,
}

#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq)]
pub(crate) struct Registry {
  pub(crate) entry: Entry,
  pub(crate) factories: usize,
  pub(crate) owner: Reply,
  pub(crate) reentry: Reply,
  pub(crate) joiner: Joiner,
  pub(crate) queued: Wait,
  pub(crate) contender: Reply,
  pub(crate) observed: Reply,
}

#[derive(Debug)]
struct Instance(usize);

impl Extension for Instance {}

type Registration = Result<Arc<Instance>, ExtensionError>;
type Call<T> = Receiver<Result<T, String>>;
type Owner = (Option<ActorSystem>, Registration);

enum FactoryAction {
  Return(bool),
  Unwind,
  Reenter(Sender<Registration>),
}

struct Factory {
  fail_reentry: bool,
  calls: AtomicUsize,
  entered: Sender<()>,
  actions: Mutex<Receiver<FactoryAction>>,
}

impl Factory {
  fn create(&self, system: &WeakActorSystem) -> Result<Instance, ExtensionError> {
    let attempt = self.calls.fetch_add(1, Ordering::SeqCst) + 1;
    if attempt > 1 {
      return Ok(Instance(attempt));
    }
    self.entered.send(()).expect("factory entered");
    loop {
      let action = receive(&self.actions.lock().expect("factory actions"), "factory action");
      match action {
        | FactoryAction::Return(true) => return Ok(Instance(attempt)),
        | FactoryAction::Return(false) => return Err(ExtensionError::new("FactoryFailed", attempt.to_string())),
        | FactoryAction::Unwind => panic::resume_unwind(Box::new(FACTORY_PANIC)),
        | FactoryAction::Reenter(reply) => {
          reply.send(system.register_extension_with(self, |system| self.create(system))).expect("nested reply");
        },
      }
    }
  }
}

impl ExtensionId for Factory {
  type Ext = Instance;

  fn fail_on_creation_access(&self) -> Option<ExtensionError> {
    self.fail_reentry.then(reentry_error)
  }

  fn create_extension(&self, system: &mut ActorSystem) -> Result<Instance, ExtensionError> {
    self.create(&system.downgrade())
  }
}

struct WaitingCaller {
  result: Call<Registration>,
  events: Receiver<WaitEvent>,
}

pub(crate) struct LiveReplay {
  system: Option<ActorSystem>,
  weak: WeakActorSystem,
  factory: Arc<Factory>,
  entered: Receiver<()>,
  actions: Sender<FactoryAction>,
  creator: Creator,
  owner: Option<Call<Owner>>,
  pending: Option<WaitingCaller>,
  first: Option<Arc<Instance>>,
  registry: Registry,
}

impl LiveReplay {
  pub(crate) fn new(exercise_timeout: bool) -> Self {
    let mut setup = ActorSystemSetup::empty();
    if exercise_timeout {
      setup = setup.with_setup(ExtensionCreationTimeout::new(dilated(Duration::from_millis(250))));
    }
    let system = ActorSystem::with_setup("extension-mbt", Arc::new(Boundary::default()), setup);
    let weak = system.downgrade();
    let (entered, observe_entry) = channel();
    let (actions, observe_action) = channel();
    let factory = Arc::new(Factory {
      fail_reentry: false,
      calls: AtomicUsize::new(0),
      entered,
      actions: Mutex::new(observe_action),
    });
    Self {
      system: Some(system),
      weak,
      factory,
      entered: observe_entry,
      actions,
      creator: Creator::default(),
      owner: None,
      pending: None,
      first: None,
      registry: Registry::default(),
    }
  }

  pub(crate) fn begin(&mut self, creator: Creator) {
    Arc::get_mut(&mut self.factory).expect("factory still unshared").fail_reentry =
      creator == Creator::NamedWithReentry;
    let factory = self.factory.clone();
    self.creator = creator;
    self.owner = Some(match creator {
      | Creator::Classic => {
        let mut system = self.system.take().expect("actor system");
        spawn(HostMode::NamedCatchable, move || {
          let result = system.register_extension(&*factory);
          (Some(system), result)
        })
      },
      | Creator::Named | Creator::NamedWithReentry | Creator::Anonymous => {
        let weak = self.weak.clone();
        let mode =
          if creator == Creator::Anonymous { HostMode::AnonymousPassThrough } else { HostMode::NamedCatchable };
        spawn(mode, move || (None, weak.register_extension_with(&*factory, |system| factory.create(system))))
      },
    });
    receive(&self.entered, "owner reached the extension factory");
    self.registry.observed = Reply::None;
  }

  pub(crate) fn queue(&mut self, joiner: Joiner) {
    self.registry.joiner = joiner;
    let result = match joiner {
      | Joiner::Classic => self.system.as_mut().expect("actor system").register_extension(&*self.factory),
      | Joiner::Other | Joiner::Anonymous | Joiner::NoSignal => {
        let mode = match joiner {
          | Joiner::Anonymous => HostMode::AnonymousPassThrough,
          | Joiner::NoSignal => HostMode::NoWaitSignal,
          | _ => HostMode::NamedCatchable,
        };
        let (weak, factory) = (self.weak.clone(), self.factory.clone());
        let (report, events) = channel();
        let result = spawn(mode, move || {
          observe_next_wait(report.clone());
          let result = weak.register_extension_with(&*factory, |system| factory.create(system));
          let _ = report.send(WaitEvent::Returned);
          result
        });
        match receive(&events, "waiting or returning from registration") {
          | WaitEvent::Waiting => {
            self.pending = Some(WaitingCaller { result, events });
            self.registry.queued = Wait::Waiting;
            return;
          },
          | WaitEvent::Returned => receive(&result, "contender result").unwrap(),
          | WaitEvent::Notified => panic!("factory was still blocked"),
        }
      },
      | Joiner::None => panic!("missing contender"),
    };
    self.registry.contender = self.reply(result);
  }

  pub(crate) fn reenter(&mut self) {
    let (reply, result) = channel();
    self.actions.send(FactoryAction::Reenter(reply)).expect("request re-entry");
    self.registry.reentry = self.reply(receive(&result, "same-context registration"));
    self.registry.observed = Reply::None;
    self.observe_notification();
  }

  pub(crate) fn complete(&mut self, succeeds: bool) {
    self.finish(FactoryAction::Return(succeeds));
  }

  pub(crate) fn unwind(&mut self) {
    self.finish(FactoryAction::Unwind);
  }

  fn finish(&mut self, action: FactoryAction) {
    self.actions.send(action).expect("release the factory");
    let owner = self.owner.take().expect("initializing caller");
    self.registry.owner = match receive(&owner, "factory exited") {
      | Ok((system, result)) => {
        if system.is_some() {
          self.system = system;
        }
        self.reply(result)
      },
      | Err(payload) => {
        assert_eq!(payload, FACTORY_PANIC);
        Reply::Unwound
      },
    };
    self.registry.observed = Reply::None;
    self.observe_notification();
  }

  fn observe_notification(&mut self) {
    if self.registry.queued == Wait::Waiting {
      let pending = self.pending.as_ref().expect("waiting contender");
      match pending.events.try_recv() {
        | Ok(WaitEvent::Notified) => self.registry.queued = Wait::Notified,
        | Err(TryRecvError::Empty) => {},
        | event => panic!("expected a wake event, got {event:?}"),
      }
    }
  }

  pub(crate) fn resolve(&mut self) {
    let caller = self.pending.take().expect("queued contender");
    self.registry.contender = self.reply(receive(&caller.result, "contender reply").unwrap());
    self.registry.queued = Wait::None;
  }

  pub(crate) fn expire(&mut self) {
    self.resolve();
    assert_eq!(self.registry.contender, Reply::TimedOut, "deadline must return a timeout");
  }

  pub(crate) fn call(&mut self, request: Request) {
    let system = self.system.as_ref().expect("actor system");
    let result = match request {
      | Request::Register => self.weak.register_extension_with(&*self.factory, |system| self.factory.create(system)),
      | Request::Lookup => system.extension(&*self.factory),
      | Request::Has if system.has_extension(&*self.factory) => {
        self.registry.observed = Reply::Present;
        return;
      },
      | Request::Has => {
        let result = system.extension(&*self.factory);
        if result
          .as_ref()
          .is_err_and(|error| matches!(error.cause_name(), "ExtensionNotRegistered" | "ExtensionInProgress"))
        {
          self.registry.observed = Reply::Absent;
          return;
        }
        result
      },
    };
    self.registry.observed = self.reply(result);
  }

  pub(crate) fn observe(&mut self) -> Registry {
    self.registry.entry = match &self.system {
      | Some(system) => {
        let result = system.extension(&*self.factory);
        let present = system.has_extension(&*self.factory);
        let entry = match self.reply(result) {
          | Reply::Instance(token) => Entry::Ready(token),
          | Reply::InitError(token) => Entry::Failed(token),
          | Reply::Unregistered => Entry::Empty,
          | Reply::InProgress => Entry::Creating(self.creator),
          | other => panic!("unexpected lookup reply {other:?}"),
        };
        assert_eq!(present, matches!(entry, Entry::Ready(_)), "extension membership");
        entry
      },
      | None => Entry::Creating(self.creator),
    };
    self.registry.factories = self.factory.calls.load(Ordering::SeqCst);
    self.registry.clone()
  }

  fn reply(&mut self, result: Registration) -> Reply {
    match result {
      | Ok(instance) => {
        let first = self.first.get_or_insert_with(|| instance.clone());
        assert!(Arc::ptr_eq(first, &instance), "extension identity changed");
        Reply::Instance(instance.0)
      },
      | Err(error) => match error.cause_name() {
        | "FactoryFailed" => Reply::InitError(error.message().parse().expect("factory attempt number")),
        | "RecursiveRegistration" => {
          assert_eq!(error, reentry_error());
          Reply::InitError(2)
        },
        | "ExtensionCreationPanicked" => Reply::InitError(0),
        | "ExtensionCreationTimedOut" => Reply::TimedOut,
        | "ExtensionInProgress" => Reply::InProgress,
        | "ExtensionNotRegistered" => Reply::Unregistered,
        | cause => panic!("unexpected extension error {cause}: {error}"),
      },
    }
  }
}
