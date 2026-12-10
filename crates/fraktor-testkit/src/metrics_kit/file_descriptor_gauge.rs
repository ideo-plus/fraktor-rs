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

//! A gauge that reads one file descriptor value of this process.

use std::io;

use crate::metrics_kit::{console_reporter::FileDescriptorReading, FileDescriptorValue};

#[cfg(all(test, unix))]
#[path = "file_descriptor_gauge_test.rs"]
mod tests;

#[cfg(unix)]
use std::fs;
use std::io::Result;

/// Which file descriptor value a gauge reads.
#[derive(Clone, Copy)]
enum FileDescriptorKind {
  Open,
  Max,
  Ratio,
}

/// The two platform readings used by a set of descriptor gauges.
#[derive(Clone, Copy)]
pub(super) struct FileDescriptorReads {
  open: fn() -> io::Result<u64>,
  max: fn() -> io::Result<u64>,
}

impl FileDescriptorReads {
  pub(super) const OS: Self = Self::new(open_file_descriptors, max_file_descriptors);

  pub(super) const fn new(open: fn() -> io::Result<u64>, max: fn() -> io::Result<u64>) -> Self {
    Self { open, max }
  }

  #[cfg(unix)]
  fn ratio(self) -> io::Result<f64> {
    let open = (self.open)()?;
    let limit = (self.max)()?;
    if limit == 0 {
      Ok(f64::NAN)
    } else {
      Ok(open as f64 / limit as f64)
    }
  }
}

/// A gauge whose value is read from the operating system when asked.
///
/// Mirrors the gauges of `org.apache.pekko.testkit.metrics.FileDescriptorMetricSet`.
#[derive(Clone)]
pub struct FileDescriptorGauge {
  kind: FileDescriptorKind,
  reads: FileDescriptorReads,
}

impl FileDescriptorGauge {
  /// The gauge of the number of open file descriptors.
  pub(super) fn open(reads: FileDescriptorReads) -> Self {
    Self { kind: FileDescriptorKind::Open, reads }
  }

  /// The gauge of the file descriptor limit.
  pub(super) fn max(reads: FileDescriptorReads) -> Self {
    Self { kind: FileDescriptorKind::Max, reads }
  }

  /// The gauge of the ratio of open descriptors to the limit.
  pub(super) fn ratio(reads: FileDescriptorReads) -> Self {
    Self { kind: FileDescriptorKind::Ratio, reads }
  }

  /// Returns the reading a console report prints, holding a failed
  /// reading as its original error.
  pub(crate) fn reading(&self) -> FileDescriptorReading {
    match self.value() {
      | Ok(FileDescriptorValue::Open(count)) => FileDescriptorReading::Open(Some(count)),
      | Ok(FileDescriptorValue::Max(limit)) => FileDescriptorReading::Max(Some(limit)),
      | Ok(FileDescriptorValue::Ratio(ratio)) => FileDescriptorReading::Ratio(ratio),
      | Err(error) => match self.kind {
        | FileDescriptorKind::Open => FileDescriptorReading::failed_open(error),
        | FileDescriptorKind::Max => FileDescriptorReading::failed_max(error),
        | FileDescriptorKind::Ratio => FileDescriptorReading::failed_ratio(error),
      },
    }
  }

  /// Returns the current value.
  ///
  /// # Errors
  ///
  /// Returns the error of the reading the value needs. The open and
  /// limit gauges fail where the platform has no reading, with
  /// [`std::io::ErrorKind::Unsupported`]; the ratio gauge returns a
  /// `NaN` ratio there instead, and also where the limit is zero. On a
  /// supported platform the ratio gauge reads the open count first and
  /// the limit second, and returns the first reading that fails.
  pub fn value(&self) -> Result<FileDescriptorValue> {
    match self.kind {
      | FileDescriptorKind::Open => (self.reads.open)().map(FileDescriptorValue::Open),
      | FileDescriptorKind::Max => (self.reads.max)().map(FileDescriptorValue::Max),
      #[cfg(unix)]
      | FileDescriptorKind::Ratio => self.reads.ratio().map(FileDescriptorValue::Ratio),
      #[cfg(not(unix))]
      | FileDescriptorKind::Ratio => Ok(FileDescriptorValue::Ratio(f64::NAN)),
    }
  }
}

/// Counts the entries of an open descriptor directory, without the one
/// descriptor the reading itself holds.
#[cfg(unix)]
fn count_entries(entries: fs::ReadDir) -> io::Result<u64> {
  let mut count = 0_u64;
  for entry in entries {
    entry?;
    count += 1;
  }
  Ok(count.saturating_sub(1))
}

/// The number of file descriptors this process has open.
#[cfg(unix)]
fn open_file_descriptors() -> io::Result<u64> {
  match fs::read_dir("/proc/self/fd") {
    | Ok(entries) => count_entries(entries),
    | Err(_) => match fs::read_dir("/dev/fd") {
      | Ok(entries) => count_entries(entries),
      | Err(error) => Err(error),
    },
  }
}

/// The number of file descriptors this process has open.
#[cfg(not(unix))]
fn open_file_descriptors() -> io::Result<u64> {
  Err(io::Error::new(io::ErrorKind::Unsupported, "no file descriptor reading on this platform"))
}

/// The limit of file descriptors of this process.
///
/// The conversion to `u64` is the identity on 64-bit targets and a
/// widening on 32-bit ones, where `rlim_t` is 32 bits wide.
#[cfg(unix)]
#[allow(clippy::useless_conversion)]
fn max_file_descriptors() -> io::Result<u64> {
  let mut limit = libc::rlimit { rlim_cur: 0, rlim_max: 0 };
  // SAFETY: `limit` is a writable `rlimit` owned by this call, and
  // `getrlimit` only writes to it.
  let result = unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut limit) };
  if result == 0 {
    // `rlim_t` is 32 bits wide on some unix targets and 64 on others;
    // convert at this boundary so the value is always a `u64`.
    Ok(u64::from(limit.rlim_cur))
  } else {
    Err(io::Error::last_os_error())
  }
}

/// The limit of file descriptors of this process.
#[cfg(not(unix))]
fn max_file_descriptors() -> io::Result<u64> {
  Err(io::Error::new(io::ErrorKind::Unsupported, "no file descriptor reading on this platform"))
}
