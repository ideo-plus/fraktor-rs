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

//! Immutable value describing where an actor system listens.

use alloc::string::String;
use alloc::string::ToString;
use core::{cmp::Ordering, fmt};

use crate::kernel::address::uri_parts::UriParts;

#[cfg(test)]
#[path = "address_value_test.rs"]
mod tests;

/// The protocol, system name, and optional host and port of an actor system.
///
/// Ordering compares those fields in that order. Strings use Pekko's UTF-16
/// ordering, and absent hosts and ports sort before present values.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Address {
  protocol: String,
  system: String,
  host: Option<String>,
  port: Option<u16>,
}

impl Address {
  /// Creates a local address without host or port.
  #[must_use]
  pub fn new(protocol: &str, system: &str) -> Self {
    Self::from_parts(protocol, system, None, None)
  }

  /// Creates an address with a host and port.
  #[must_use]
  pub fn with_host_port(protocol: &str, system: &str, host: &str, port: u16) -> Self {
    Self::from_parts(protocol, system, Some(host.to_string()), Some(port))
  }

  /// Creates an address from optional host and port parts (`None` for Pekko `null`).
  pub fn with_optional_host_port(protocol: &str, system: &str, host: Option<&str>, port: Option<u16>) -> Self {
    Self::from_parts(protocol, system, host.map(ToString::to_string), port)
  }

  pub(crate) fn from_parts(protocol: &str, system: &str, host: Option<String>, port: Option<u16>) -> Self {
    Self { protocol: protocol.to_string(), system: system.to_string(), host, port }
  }

  /// Returns the protocol, for example `pekko`.
  #[must_use]
  pub fn protocol(&self) -> &str {
    &self.protocol
  }

  /// Returns the actor system name.
  #[must_use]
  pub fn system(&self) -> &str {
    &self.system
  }

  /// Returns the host when the address is reachable from other nodes.
  #[must_use]
  pub fn host(&self) -> Option<&str> {
    self.host.as_deref()
  }

  /// Returns the port, which is present only together with a host.
  #[must_use]
  pub fn port(&self) -> Option<u16> {
    self.port
  }

  /// Returns `true` when this address is locally scoped (no host).
  #[must_use]
  pub fn has_local_scope(&self) -> bool {
    self.host.is_none()
  }

  /// Returns `true` when this address has global scope (host is present).
  #[must_use]
  pub fn has_global_scope(&self) -> bool {
    self.host.is_some()
  }

  /// Returns `system` or `system@host:port` without the `protocol://` prefix.
  #[must_use]
  pub fn host_port(&self) -> String {
    let mut rendered = self.system.clone();
    if let Some(host) = &self.host {
      rendered.push('@');
      rendered.push_str(host);
    }
    if let Some(port) = self.port {
      rendered.push(':');
      rendered.push_str(&port.to_string());
    }
    rendered
  }

  /// Reports whether the host contains characters that a URI would reject.
  #[must_use]
  pub fn has_invalid_host_characters(&self) -> bool {
    self.host.as_deref().is_some_and(|host| host.rsplit('.').next().is_some_and(|last| last.contains('_')))
  }

  /// Checks that the host contains no characters a URI would reject.
  ///
  /// # Panics
  ///
  /// Panics when [`Self::has_invalid_host_characters`] holds. The message
  /// prints the host as Scala prints the `Option` the original formats.
  pub fn check_host_characters(&self) {
    if let Some(host) = self.host.as_deref().filter(|_| self.has_invalid_host_characters()) {
      panic!("requirement failed: Using invalid host characters 'Some({host})' in the Address is not allowed.");
    }
  }

  pub(crate) fn from_uri_parts(parts: &UriParts<'_>) -> Option<Self> {
    match (parts.user_info(), parts.port()) {
      | (None, None) => Some(Self::from_parts(parts.scheme(), parts.host(), None, None)),
      | (None, Some(_)) => None,
      | (Some(system), Some(port)) => {
        Some(Self::from_parts(parts.scheme(), system, Some(parts.host().to_string()), Some(port)))
      },
      | (Some(_), None) => None,
    }
  }
}

impl PartialOrd for Address {
  fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
    Some(self.cmp(other))
  }
}

impl Ord for Address {
  fn cmp(&self, other: &Self) -> Ordering {
    self
      .protocol
      .encode_utf16()
      .cmp(other.protocol.encode_utf16())
      .then_with(|| self.system.encode_utf16().cmp(other.system.encode_utf16()))
      .then_with(|| match (&self.host, &other.host) {
        | (Some(host), Some(other_host)) => host.encode_utf16().cmp(other_host.encode_utf16()),
        | _ => self.host.is_some().cmp(&other.host.is_some()),
      })
      .then_with(|| self.port.cmp(&other.port))
  }
}

impl fmt::Display for Address {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(formatter, "{}://{}", self.protocol, self.system)?;
    if let Some(host) = &self.host {
      write!(formatter, "@{}", host)?;
    }
    if let Some(port) = self.port {
      write!(formatter, ":{}", port)?;
    }
    Ok(())
  }
}
