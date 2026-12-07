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
// Scala (https://www.scala-lang.org)
//
// Copyright EPFL and Lightbend, Inc.
//
// Licensed under Apache License 2.0
// (http://www.apache.org/licenses/LICENSE-2.0).
//
// See the NOTICE file distributed with this work for
// additional information regarding copyright ownership.
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The UTC time of day, as in `Helpers.currentTimeMillisToUTCString`.

use alloc::string::String;
use core::fmt::Write;

/// Formats `timestamp`, milliseconds since the Unix epoch, as the UTC time
/// of day `HH:mm:ss.SSSUTC`.
///
/// Mirrors `Helpers.currentTimeMillisToUTCString`: each part is the signed
/// remainder of the timestamp, so a time before the epoch keeps its minus
/// signs, and a part below ten (below a hundred for the milliseconds) gets the
/// same leading zeros.
#[must_use]
pub fn current_time_millis_to_utc_string(timestamp: i64) -> String {
  let time_of_day = timestamp % 86_400_000;
  let hours = time_of_day / 3_600_000;
  let minutes = time_of_day / 60_000 % 60;
  let seconds = time_of_day / 1_000 % 60;
  let ms = time_of_day % 1_000;

  let mut text = String::with_capacity(15);
  for (part, separator) in [(hours, ':'), (minutes, ':'), (seconds, '.')] {
    if part < 10 {
      text.push('0');
    }
    write!(text, "{part}{separator}").expect("writing to a String cannot fail");
  }
  if ms < 100 {
    text.push('0');
  }
  if ms < 10 {
    text.push('0');
  }
  write!(text, "{ms}UTC").expect("writing to a String cannot fail");
  text
}
