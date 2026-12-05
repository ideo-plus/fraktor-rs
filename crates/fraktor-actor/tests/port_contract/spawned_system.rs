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

use std::time::Duration;

use fraktor_actor::adaptor::spawn_system;
use fraktor_actor::kernel::actor::{
  Actor, ActorContext, Props, RegisterTerminationHook, TerminationHook, TerminationHookDone,
};
use fraktor_actor::kernel::actor_ref::ActorRef;
use fraktor_actor::kernel::message::Message;
use fraktor_actor::kernel::setup::ActorSystemSetup;
use fraktor_actor::kernel::supervision::SupervisorStrategy;
use tokio::runtime::Builder;
use tokio::sync::mpsc;

struct Echo(mpsc::UnboundedSender<u32>);

impl Actor for Echo {
  fn receive(&mut self, _: &mut ActorContext<'_>, message: Message) {
    if let Some(value) = message.downcast_ref::<u32>() {
      self.0.send(*value).expect("the receiver is listening");
    }
  }
}

#[test]
fn an_idle_system_wakes_for_mail_and_for_a_new_timer() {
  let runtime = Builder::new_current_thread().enable_time().start_paused(true).build().unwrap();
  let (output, mut delivered) = mpsc::unbounded_channel();
  let (running, (actor, sender, scheduler, executor)) =
    spawn_system(runtime.handle(), "TokioWork", ActorSystemSetup::empty(), |system| {
      let actor = system.actor_of(Props::new(move || Echo(output.clone())));
      (actor, system.dead_letters(), system.scheduler(), system.default_task_executor())
    });

  runtime.block_on(async {
    tokio::task::yield_now().await;
    actor.tell(1_u32, sender.clone());
    assert_eq!(tokio::time::timeout(Duration::from_secs(1), delivered.recv()).await.unwrap(), Some(1));
    tokio::task::yield_now().await;

    let delay = Duration::from_millis(40);
    let since = tokio::time::Instant::now();
    scheduler
      .schedule_once_message(delay, actor, Message::new(2_u32), sender, executor)
      .expect("the wheel accepts the timer");
    assert_eq!(tokio::time::timeout(Duration::from_secs(1), delivered.recv()).await.unwrap(), Some(2));
    assert!(since.elapsed() >= delay);
    running.shutdown().await.expect("the driver joins").expect("the system terminates");
  });
}

struct Hook {
  system_guardian: ActorRef,
  notified: mpsc::UnboundedSender<()>,
}

impl Actor for Hook {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) {
    context.tell(&self.system_guardian, RegisterTerminationHook);
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) {
    if message.is::<TerminationHook>() {
      self.notified.send(()).expect("a task is waiting to answer");
    } else if message == "release" {
      context.tell(&self.system_guardian, TerminationHookDone);
    }
  }
}

#[test]
fn shutdown_waits_for_a_hook_that_answers_from_another_task() {
  let runtime = Builder::new_current_thread().enable_time().build().unwrap();
  let (notified, mut notice) = mpsc::unbounded_channel();
  let (running, (hook, sender)) =
    spawn_system(runtime.handle(), "TokioShutdown", ActorSystemSetup::empty(), |system| {
      let sender = system.dead_letters();
      let system_guardian = system.resolve_actor_ref(&sender.path().parent().with_child("system"));
      let holder = system.function_ref("holder", |_: &ActorRef, _: Message| {});
      let hook = system
        .downgrade()
        .try_spawn_child(
          &holder,
          Props::new(move || Hook { system_guardian: system_guardian.clone(), notified: notified.clone() }),
          Some("hook"),
          SupervisorStrategy::default_strategy(),
        )
        .expect("the live holder takes the hook");
      system.run_until_idle();
      (hook, sender)
    });
  let terminated = running.when_terminated();

  runtime.block_on(async {
    let answer = tokio::spawn(async move {
      notice.recv().await.expect("the hook receives its notice");
      hook.tell("release", sender);
    });
    tokio::time::timeout(Duration::from_secs(5), running.shutdown())
      .await
      .expect("the driver delivers the answer")
      .expect("the driver joins")
      .expect("the system terminates");
    answer.await.expect("the hook answered");
    assert!(terminated.is_completed());
  });
}
