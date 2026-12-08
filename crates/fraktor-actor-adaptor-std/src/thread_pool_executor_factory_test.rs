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
use std::time::Duration;

use fraktor_actor_port::{
  DispatcherExecutorConfig, DispatcherExecutorFactory, ForkJoinExecutorConfig, ParallelismFactor,
  ThreadPoolExecutorConfig,
};

use super::ThreadPoolExecutorFactory;

#[test]
fn each_executor_names_its_threads_after_the_name_it_was_made_with() {
  let factory = ThreadPoolExecutorFactory::new(NonZeroUsize::new(1).unwrap());
  let executor = factory.create("Factory-my.dispatcher");
  let (names, named) = mpsc::channel();
  executor
    .execute(Box::new(move || names.send(std::thread::current().name().map(str::to_owned)).unwrap()))
    .unwrap_or_else(|_| panic!("a new pool takes tasks"));
  assert_eq!(named.recv_timeout(Duration::from_secs(5)).unwrap().as_deref(), Some("Factory-my.dispatcher-1"));
}

#[test]
fn a_pinned_executor_has_one_thread_whatever_the_factory_has() {
  let factory = ThreadPoolExecutorFactory::new(NonZeroUsize::new(4).unwrap());
  let executor = factory.create_pinned("Factory-pinned");
  let (names, named) = mpsc::channel();
  for _ in 0..8 {
    let names = names.clone();
    executor
      .execute(Box::new(move || names.send(std::thread::current().name().map(str::to_owned)).unwrap()))
      .unwrap_or_else(|_| panic!("a new pool takes tasks"));
  }
  for _ in 0..8 {
    assert_eq!(named.recv_timeout(Duration::from_secs(5)).unwrap().as_deref(), Some("Factory-pinned-1"));
  }
}

#[test]
fn threads_for_config_respects_fork_join_and_thread_pool_bounds() {
  let three = NonZeroUsize::new(3).unwrap();
  let four = NonZeroUsize::new(4).unwrap();
  let fj = DispatcherExecutorConfig::fork_join(
    ForkJoinExecutorConfig::new()
      .with_parallelism_min(three)
      .with_parallelism_factor(ParallelismFactor::new(2.0))
      .with_parallelism_max(three),
  );
  assert_eq!(ThreadPoolExecutorFactory::threads_for_config(&fj), three);

  let fixed = DispatcherExecutorConfig::thread_pool(
    ThreadPoolExecutorConfig::new()
      .with_fixed_pool_size(four)
      .with_core_pool_size_min(NonZeroUsize::new(1).unwrap())
      .with_core_pool_size_max(NonZeroUsize::new(1).unwrap()),
  );
  assert_eq!(ThreadPoolExecutorFactory::threads_for_config(&fixed), four);

  let scaled = DispatcherExecutorConfig::thread_pool(
    ThreadPoolExecutorConfig::new()
      .with_core_pool_size_min(three)
      .with_core_pool_size_factor(ParallelismFactor::new(1.0))
      .with_core_pool_size_max(three),
  );
  assert_eq!(ThreadPoolExecutorFactory::threads_for_config(&scaled), three);
}
