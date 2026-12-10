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

//! `scaladsl.FileIO` (`FileIO.scala`): file sources and sinks over the std file port.

use std::{path::Path, sync::Arc};

use fraktor_stream_adaptor_std::StdFileChannelOpener;
use fraktor_stream_kernel::kernel::io::{FileSinkStage, FileSourceStage};
use fraktor_stream_port::{FileChannelOpenerPort, FileWriteOptions};

const DEFAULT_CHUNK_SIZE: usize = 8192;

/// Factories of file sources and sinks; each stage's `io_result()` is its materialized value.
pub struct FileIO;

fn opener() -> Arc<dyn FileChannelOpenerPort> {
  Arc::new(StdFileChannelOpener)
}

impl FileIO {
  /// Reads `path` in chunks of 8192 bytes (`FileIO.fromPath(f)`).
  #[must_use]
  pub fn from_path(path: &Path) -> FileSourceStage {
    Self::from_path_with(path, DEFAULT_CHUNK_SIZE, 0)
  }

  /// Reads `path` in chunks of `chunk_size` bytes from `start_position`
  /// (`FileIO.fromPath(f, chunkSize, startPosition)`).
  #[must_use]
  pub fn from_path_with(path: &Path, chunk_size: usize, start_position: u64) -> FileSourceStage {
    FileSourceStage::new(opener(), path.to_string_lossy(), chunk_size, start_position)
  }

  /// Writes to `path`, replacing its contents (`FileIO.toPath(f)`).
  #[must_use]
  pub fn to_path(path: &Path) -> FileSinkStage {
    Self::to_path_with(path, FileWriteOptions::overwrite(), 0)
  }

  /// Writes to `path` with `options` from `start_position` (`FileIO.toPath(f, options, startPosition)`).
  #[must_use]
  pub fn to_path_with(path: &Path, options: FileWriteOptions, start_position: u64) -> FileSinkStage {
    FileSinkStage::new(opener(), path.to_string_lossy(), options, start_position)
  }
}
