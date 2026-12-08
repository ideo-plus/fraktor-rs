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

use alloc::string::String;
use core::sync::atomic::{AtomicUsize, Ordering};

use super::DispatchFailureReporting;
use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::actor_system::ActorSystem;
use crate::kernel::actor::logging::Error;
use crate::kernel::event::{EventClass, EventStream};
use crate::kernel::message::Message;
use crate::kernel::sync::Arc;
use crate::kernel::tests::ChannelBoundary;

/// Reports twice on `context`, the second report from inside the delivery
/// of the first, and returns how many of the two reached the stream.
fn deliveries_of_a_nested_report_on(context: Option<usize>) -> usize {
  let mut system = ActorSystem::new("DispatchFailureReportingTest", Arc::new(ChannelBoundary::new()));
  let stream = EventStream::new(system.downgrade(), false);
  let deliveries = Arc::new(AtomicUsize::new(0));
  let subscriber = {
    let (deliveries, stream) = (Arc::clone(&deliveries), stream.clone());
    system.function_ref("reentrant", move |_: Option<&ActorRef>, _: Message| {
      if deliveries.fetch_add(1, Ordering::SeqCst) == 0 {
        DispatchFailureReporting::report_from(context, &stream, Error::new(String::from("test"), 0, "nested"));
      }
    })
  };
  assert!(stream.subscribe(Some(subscriber.clone()), EventClass::of::<Error>()), "the subscription is new");
  DispatchFailureReporting::report_from(context, &stream, Error::new(String::from("test"), 0, "outer"));
  assert!(stream.unsubscribe(Some(subscriber), EventClass::of::<Error>()), "the subscription is removed");
  deliveries.load(Ordering::SeqCst)
}

#[test]
fn a_context_named_usize_max_is_no_context_and_publishes_every_report() {
  assert_eq!(deliveries_of_a_nested_report_on(Some(usize::MAX)), 2);
}

#[test]
fn a_named_context_sends_its_nested_report_to_the_standard_output() {
  assert_eq!(deliveries_of_a_nested_report_on(Some(7)), 1);
}
