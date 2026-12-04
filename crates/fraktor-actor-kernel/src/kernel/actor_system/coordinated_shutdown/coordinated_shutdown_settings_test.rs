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

//! Unit tests for the coordinated shutdown settings.

use core::time::Duration;

use super::CoordinatedShutdownSettings;
use crate::kernel::setup::ActorSystemSetup;

#[test]
fn close_actor_system_timeout_defaults_to_reference_conf() {
  assert_eq!(CoordinatedShutdownSettings::defaults().close_actor_system_timeout(), Duration::from_secs(60));
  assert_eq!(CoordinatedShutdownSettings::default(), CoordinatedShutdownSettings::defaults());
}

#[test]
fn close_actor_system_timeout_is_read_back_from_a_setup() {
  let settings = CoordinatedShutdownSettings::defaults().with_close_actor_system_timeout(Duration::from_millis(250));
  let setup = ActorSystemSetup::empty().with_setup(settings);

  assert_eq!(
    setup.get::<CoordinatedShutdownSettings>().map(CoordinatedShutdownSettings::close_actor_system_timeout),
    Some(Duration::from_millis(250))
  );
}
