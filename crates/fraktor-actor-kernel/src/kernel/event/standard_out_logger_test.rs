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

use alloc::string::{String, ToString};

use super::StandardOutLogger;
use crate::kernel::actor::logging::{Debug, Error, Info, Warning};
use crate::kernel::message::Message;

#[test]
fn a_line_names_the_level_and_the_source() {
  let warning = Warning::new(String::from("pekko://sys/"), 0, "tick adjusted");
  assert_eq!(StandardOutLogger::line(&warning), "[WARN] [pekko://sys/] tick adjusted");
  let error = Error::with_cause_name("IllegalStateException", String::from("src"), 0, "boom");
  assert_eq!(StandardOutLogger::line(&error), "[ERROR] [src] boom (IllegalStateException)");
}

#[test]
fn every_log_level_is_printed_and_other_messages_are_not() {
  let events = [
    Message::new(Error::new(String::from("s"), 0, "e")),
    Message::new(Warning::new(String::from("s"), 0, "w")),
    Message::new(Info::new(String::from("s"), 0, "i")),
    Message::new(Debug::new(String::from("s"), 0, "d")),
  ];
  let messages: alloc::vec::Vec<&str> =
    events.iter().map(|event| StandardOutLogger::log_event(event).expect("a log event").message()).collect();
  assert_eq!(messages, ["e", "w", "i", "d"]);
  assert!(StandardOutLogger::log_event(&Message::new("not a log event")).is_none());
}

#[test]
fn the_logger_is_one_reference_outside_every_system() {
  let logger = StandardOutLogger::actor_ref();
  assert_eq!(logger, StandardOutLogger::actor_ref());
  assert_eq!(logger.path().to_string(), "pekko://all-systems/StandardOutLogger");
}
