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

//! A compression codec as the compression stages drive it (`CompressionUtils.scala`,
//! `DeflateCompressor.scala`, `ZstdCompressor.scala`, `io_compression.qnt`).

use alloc::vec::Vec;

use crate::PortIoError;

/// Compressor and decompressor state of one stage; the native context is released by `close`
/// exactly once (`nativeContextClosedAtMostOnce`).
pub trait CompressionCodecPort: Send {
  /// Compresses `input`, appending output to `output` (`compress`).
  ///
  /// # Errors
  /// Returns the codec failure.
  fn compress(&mut self, input: &[u8], output: &mut Vec<u8>) -> Result<(), PortIoError>;

  /// Emits buffered compressed output (`flush`).
  ///
  /// # Errors
  /// Returns the codec failure.
  fn flush(&mut self, output: &mut Vec<u8>) -> Result<(), PortIoError>;

  /// Emits the final block (`finish`); no compression follows (`noCompressAfterFinish`).
  ///
  /// # Errors
  /// Returns the codec failure.
  fn finish(&mut self, output: &mut Vec<u8>) -> Result<(), PortIoError>;

  /// Decompresses `input`, appending output to `output`; returns the bytes of `input` consumed
  /// (`Inflater.inflate`).
  ///
  /// # Errors
  /// Returns the data-format failure.
  fn inflate(&mut self, input: &[u8], output: &mut Vec<u8>) -> Result<usize, PortIoError>;

  /// Releases the codec's native context (`close`).
  fn close(&mut self);
}
