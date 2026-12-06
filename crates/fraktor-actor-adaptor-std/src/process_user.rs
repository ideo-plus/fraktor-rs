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

use std::env;

/// The environment variables that name the user running the process, in the
/// order they are read.
#[cfg(windows)]
const USER_NAME_VARIABLES: [&str; 1] = ["USERNAME"];
#[cfg(not(windows))]
const USER_NAME_VARIABLES: [&str; 2] = ["USER", "LOGNAME"];

/// Returns the name of the user running the process, when the environment
/// names one.
///
/// Stands for the JVM's `user.name` system property, which Pekko reads to
/// redact its rendered settings (`ConfigOps.renderWithRedactions` in
/// `pekko.util.Helpers`). The name comes from `USER`, then `LOGNAME`, or from
/// `USERNAME` on Windows. An unset or empty variable names no user.
pub fn user_name() -> Option<String> {
  USER_NAME_VARIABLES.iter().find_map(|variable| env::var(variable).ok().filter(|name| !name.is_empty()))
}
