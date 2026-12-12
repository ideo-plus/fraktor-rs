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

use core::num::NonZeroUsize;
use std::sync::mpsc;
use std::thread;
use std::time::Duration;

use fraktor_actor_port::DispatcherExecutorFactory;

use super::ForkJoinExecutorFactory;
use crate::tests::dilated;
use crate::thread_pool_config::scaled_pool_size;

#[test]
fn each_worker_is_named_after_the_executor_and_its_place() {
  let factory = ForkJoinExecutorFactory::new(NonZeroUsize::new(1).unwrap());
  let executor = factory.create("Factory-fork-join");
  let (names, named) = mpsc::channel();
  executor
    .execute(Box::new(move || names.send(thread::current().name().map(str::to_owned)).unwrap()))
    .unwrap_or_else(|_| panic!("a new pool takes tasks"));
  assert_eq!(named.recv_timeout(dilated(Duration::from_secs(5))).unwrap().as_deref(), Some("Factory-fork-join-1"));
}

#[test]
fn a_pinned_executor_has_one_thread_whatever_the_factory_has() {
  let factory = ForkJoinExecutorFactory::new(NonZeroUsize::new(4).unwrap());
  let executor = factory.create_pinned("Factory-fork-join-pinned");
  let (names, named) = mpsc::channel();
  for _ in 0..8 {
    let names = names.clone();
    executor
      .execute(Box::new(move || names.send(thread::current().name().map(str::to_owned)).unwrap()))
      .unwrap_or_else(|_| panic!("a new pool takes tasks"));
  }
  for _ in 0..8 {
    let name = named.recv_timeout(dilated(Duration::from_secs(5))).unwrap();
    assert_eq!(name.as_deref(), Some("Factory-fork-join-pinned-1"));
  }
}

#[test]
fn default_dispatcher_uses_pekko_reference_conf_bounds() {
  let factory = ForkJoinExecutorFactory::default_dispatcher();
  let threads = factory.threads().get();
  assert_eq!(threads, scaled_pool_size(8, 1.0, 64));
  assert!((8..=64).contains(&threads));
}

#[test]
fn internal_dispatcher_uses_pekko_reference_conf_bounds() {
  let factory = ForkJoinExecutorFactory::internal_dispatcher();
  let threads = factory.threads().get();
  assert_eq!(threads, scaled_pool_size(4, 1.0, 64));
  assert!((4..=64).contains(&threads));
}
