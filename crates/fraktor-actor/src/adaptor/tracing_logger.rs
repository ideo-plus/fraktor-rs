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

//! The logger that hands the event stream's log events to `tracing`.

mod runtime_callsites;

use std::any::type_name;
use std::collections::BTreeMap;
use std::fmt::Write;

use fraktor_actor_kernel::kernel::actor::dispatch_settings::{MailboxRequirement, MailboxSemantics};
use fraktor_actor_kernel::kernel::actor::logging::{
  Debug, Error, Info, InitializeLogger, LogEvent, LoggerInitialized, Mdc, Warning,
};
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext};
use fraktor_actor_kernel::kernel::message::Message;
use tracing_core::metadata::Level;

/// The field that carries the source of the event.
const SOURCE_FIELD: &str = "pekkoSource";
/// The field that carries the name of the actor system.
const ACTOR_SYSTEM_FIELD: &str = "sourceActorSystem";
/// The field that carries the address of the actor system.
const ADDRESS_FIELD: &str = "pekkoAddress";

/// Hands each log event it receives to the current `tracing` subscriber.
///
/// Mirrors `org.apache.pekko.event.slf4j.Slf4jLogger`. Start it as one of
/// the system's loggers; it answers `InitializeLogger` with
/// `LoggerInitialized`, as Pekko's does. Each `Error`, `Warning`, `Info` and
/// `Debug` becomes one `tracing` event of the level of the same name.
///
/// - The target is the logger name: the type name of the actor that logged,
///   or the log source when the event names no actor type. Pekko names the
///   SLF4J logger after the log class, or after the log source for a string
///   source.
/// - The field `message` carries the message. An event with a marker has the
///   field `marker` with its name, and an event with a cause the field `cause`
///   with the cause's name and message, the parts SLF4J takes as the marker
///   and the `Throwable`.
/// - The fields `pekkoSource`, `sourceActorSystem` and `pekkoAddress`, and one
///   field for each entry of the event's diagnostic context, carry what
///   Pekko puts in SLF4J's MDC under the same names. A context entry named
///   like one of these three replaces it, as Pekko puts the context last. A
///   context entry named `message`, `marker` or `cause` is a second field of
///   that name, since SLF4J keeps the MDC apart from the message. Pekko
///   writes each MDC value with `String.valueOf`; a string value is its text
///   here and any other value its `Debug` text.
/// - `pekkoUid` is left out: the system has no uid yet (#1238).
///
/// `tracing` takes the target and the field names only as `&'static str`, so
/// the logger leaks the metadata of each new combination of level, logger
/// name and field names once and reuses it after that. It leaks at most 1024
/// combinations, about a megabyte, however many logger names and context keys
/// the application makes. An event of a new combination after that goes out with
/// the fixed target `fraktor_actor::adaptor::tracing_logger` and the fields
/// `message`, `logger`, the logger name, and `attributes`, the other fields
/// as `name=value` text.
#[derive(Debug, Default)]
pub struct TracingLogger {
  system: Option<SystemOrigin>,
}

#[derive(Debug)]
struct SystemOrigin {
  name: String,
  address: String,
}

impl TracingLogger {
  /// Creates a logger. It reads the system's name and address when it starts.
  #[must_use]
  pub fn new() -> Self {
    Self::default()
  }

  fn log(&self, level: Level, event: &dyn LogEvent) {
    let mut attributes = BTreeMap::new();
    attributes.insert(String::from(SOURCE_FIELD), String::from(event.log_source()));
    if let Some(system) = &self.system {
      attributes.insert(String::from(ACTOR_SYSTEM_FIELD), system.name.clone());
      attributes.insert(String::from(ADDRESS_FIELD), system.address.clone());
    }
    insert_mdc(&mut attributes, event.mdc());
    let mut fields = vec![("message", String::from(event.message()))];
    if let Some(marker) = event.marker_name() {
      fields.push(("marker", String::from(marker)));
    }
    if let Some(cause) = cause(event) {
      fields.push(("cause", cause));
    }
    let target = event.actor_log_class().map_or(event.log_source(), |class| class.type_name());
    emit(level, target, fields, &attributes);
  }
}

impl Actor for TracingLogger {
  /// Asks for the logger mailbox, as Pekko's logger mixes in
  /// `RequiresMessageQueue[LoggerMessageQueueSemantics]`.
  fn mailbox_requirement() -> Option<MailboxRequirement> {
    Some(MailboxRequirement::Semantics(MailboxSemantics::Logger))
  }

  fn pre_start(&mut self, context: &mut ActorContext<'_>) {
    let path = context.self_ref().path();
    let address = path.root().address();
    self.system = Some(SystemOrigin { name: String::from(address.system()), address: address.to_string() });
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) {
    if let Some(event) = message.downcast_ref::<Error>() {
      self.log(Level::ERROR, event);
    } else if let Some(event) = message.downcast_ref::<Warning>() {
      self.log(Level::WARN, event);
    } else if let Some(event) = message.downcast_ref::<Info>() {
      self.log(Level::INFO, event);
    } else if let Some(event) = message.downcast_ref::<Debug>() {
      self.log(Level::DEBUG, event);
    } else if message.is::<InitializeLogger>() {
      emit(
        Level::INFO,
        type_name::<Self>(),
        vec![("message", String::from("TracingLogger started"))],
        &BTreeMap::new(),
      );
      context.tell(&context.sender(), LoggerInitialized);
    }
  }
}

/// Returns the cause of `event` as Pekko's SLF4J backends print a
/// `Throwable` without its stack: `<name>: <message>`, or the name alone
/// when the event does not carry the cause's message.
fn cause(event: &dyn LogEvent) -> Option<String> {
  let name = event.cause_name().filter(|name| *name != Error::NO_CAUSE_NAME)?;
  Some(match event.cause_message() {
    | Some(message) => format!("{name}: {message}"),
    | None => String::from(name),
  })
}

fn insert_mdc(attributes: &mut BTreeMap<String, String>, mdc: &Mdc) {
  for (key, value) in mdc {
    let text = match value.downcast_ref::<String>() {
      | Some(text) => text.clone(),
      | None => format!("{value:?}"),
    };
    attributes.insert(key.clone(), text);
  }
}

/// Sends one `tracing` event of `level` for `target` with the event's own
/// `fields` first and the `attributes` after them in name order.
fn emit<'a>(level: Level, target: &str, mut fields: Vec<(&'a str, String)>, attributes: &'a BTreeMap<String, String>) {
  fields.extend(attributes.iter().map(|(name, value)| (name.as_str(), value.clone())));
  let names: Vec<&str> = fields.iter().map(|(name, _)| *name).collect();
  if let Some(callsite) = runtime_callsites::callsite(level, target, &names) {
    let values: Vec<&str> = fields.iter().map(|(_, value)| value.as_str()).collect();
    callsite.dispatch(&values);
    return;
  }
  let mut rest = String::new();
  for (name, value) in &fields[1..] {
    if !rest.is_empty() {
      rest.push(' ');
    }
    write!(rest, "{name}={value}").expect("writing to a String cannot fail");
  }
  let values: [&str; runtime_callsites::FALLBACK_FIELDS.len()] = [&fields[0].1, target, &rest];
  runtime_callsites::fallback(level).dispatch(&values);
}
