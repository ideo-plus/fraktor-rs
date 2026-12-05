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

use std::future::{poll_fn, Future};
use std::pin::pin;
use std::sync::{mpsc, Arc};
use std::time::Duration;

use fraktor_actor_adaptor_tokio::{TokioChannel, TokioSpawner};
use fraktor_actor_kernel::kernel::actor_system::{ActorSystem, DriveControl};
use fraktor_actor_kernel::kernel::executor::ShardBoundary;
use fraktor_actor_kernel::kernel::message::Envelope;
use fraktor_actor_port::{AsyncWakeSignal, Transport, WakeSignal};
use tokio::runtime::Builder;
use tokio::sync::{oneshot, Notify};

struct ObservedBoundary {
  transport: TokioChannel<Envelope>,
  idle: Notify,
}

impl ShardBoundary for ObservedBoundary {
  fn post(&self, envelope: Envelope) {
    self.transport.post(envelope);
  }

  fn poll(&self) -> Option<Envelope> {
    self.transport.poll()
  }

  fn poll_within(&self, max: Duration) -> Option<Envelope> {
    self.transport.poll_within(max)
  }

  fn has_pending(&self) -> bool {
    self.transport.has_pending()
  }

  fn wake_signal(&self) -> Option<Arc<dyn WakeSignal>> {
    Some(self.transport.wake_signal())
  }

  fn close(&self) {
    self.transport.close();
  }
}

impl WakeSignal for ObservedBoundary {
  fn notify(&self) {
    self.transport.signal().notify();
  }

  fn wait(&self, max: Duration) -> bool {
    self.transport.signal().wait(max)
  }
}

impl AsyncWakeSignal for ObservedBoundary {
  async fn wait_async(&self, limit: Option<Duration>) {
    let signal = self.transport.signal();
    let mut wait = pin!(signal.wait_async(limit));
    poll_fn(|context| {
      let result = wait.as_mut().poll(context);
      if result.is_pending() {
        self.idle.notify_one();
      }
      result
    })
    .await;
  }
}

#[test]
fn aborting_an_idle_driver_leaves_the_runtime_free_for_termination_callbacks() {
  let runtime = Builder::new_current_thread().enable_time().build().unwrap();
  let boundary = Arc::new(ObservedBoundary { transport: TokioChannel::new(), idle: Notify::new() });
  let system = ActorSystem::new("DriveCancellation", boundary.clone());
  let (request, requested) = oneshot::channel();
  let (reply, receive_reply) = mpsc::channel();
  let (observed, received) = oneshot::channel();
  system
    .register_on_termination(move || {
      let _requested = request.send(());
      let _observed = observed.send(receive_reply.recv_timeout(Duration::from_secs(2)));
    })
    .expect("the system registers the callback");
  let tasks = TokioSpawner::new(runtime.handle());
  let driver = runtime.spawn(system.drive_async(Arc::new(DriveControl::new(boundary.clone())), tasks));

  runtime.block_on(async {
    tokio::time::timeout(Duration::from_secs(10), async {
      let answer = tokio::spawn(async move {
        requested.await.expect("the callback asks for a reply");
        let _answered = reply.send(());
      });
      boundary.idle.notified().await;
      driver.abort();
      assert!(matches!(driver.await, Err(error) if error.is_cancelled()));
      assert_eq!(received.await.unwrap(), Ok(()), "the callback must get a reply from the same runtime");
      answer.await.unwrap();
    })
    .await
    .expect("the idle wait and cancellation finish");
  });
}
