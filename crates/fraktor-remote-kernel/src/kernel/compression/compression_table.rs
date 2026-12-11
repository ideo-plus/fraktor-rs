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

//! The outbound dictionary of a table version (`CompressionTable.scala`).

use alloc::vec::Vec;

use fraktor_remote_kernel_domain::compression_table::{CompressionIndex, TableVersion};

use super::{CompressionTableError, DecompressionTable};

/// Maps entries to their compressed ids for one table version.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompressionTable<T> {
  origin_uid: u64,
  version: TableVersion,
  dictionary: Vec<(T, u32)>,
}

impl<T: PartialEq> CompressionTable<T> {
  /// The table `version` of `origin_uid`.
  #[must_use]
  pub const fn new(origin_uid: u64, version: TableVersion, dictionary: Vec<(T, u32)>) -> Self {
    Self { origin_uid, version, dictionary }
  }

  /// The empty table `0`.
  #[must_use]
  pub const fn empty(origin_uid: u64) -> Self {
    Self::new(origin_uid, TableVersion::FIRST, Vec::new())
  }

  /// The UID of the system the table was built for.
  #[must_use]
  pub const fn origin_uid(&self) -> u64 {
    self.origin_uid
  }

  /// The table version.
  #[must_use]
  pub const fn version(&self) -> TableVersion {
    self.version
  }

  /// The entries with their compressed ids.
  #[must_use]
  pub fn dictionary(&self) -> &[(T, u32)] {
    &self.dictionary
  }

  /// The compressed id of `entry`, if the table holds it.
  #[must_use]
  pub fn compress(&self, entry: &T) -> Option<u32> {
    self.dictionary.iter().find(|(known, _)| known == entry).map(|(_, id)| *id)
  }

  /// The decompression table (`invert`): ids must run from `0` without gaps.
  ///
  /// # Errors
  ///
  /// [`CompressionTableError::NotStartingAtZero`] when the lowest id is not `0` and
  /// [`CompressionTableError::NotGapless`] for ids with a gap.
  pub fn invert(self) -> Result<DecompressionTable<T>, CompressionTableError> {
    let mut dictionary = self.dictionary;
    dictionary.sort_by_key(|(_, id)| *id);
    let ids: Vec<u32> = dictionary.iter().map(|(_, id)| *id).collect();
    if let Some(lowest) = ids.first().copied().filter(|lowest| *lowest != 0) {
      return Err(CompressionTableError::NotStartingAtZero(lowest));
    }
    if !CompressionIndex::is_gapless(&ids) {
      return Err(CompressionTableError::NotGapless);
    }
    let entries = dictionary.into_iter().map(|(entry, _)| entry).collect();
    Ok(DecompressionTable::new(self.origin_uid, self.version, entries))
  }
}
