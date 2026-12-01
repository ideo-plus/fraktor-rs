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

//! Platform-independent utility values and collections that the kernel shares.

// syn-check: allow(ambiguous-suffix) -- util.rs のファイル名診断がこの先頭宣言の位置に付くため、この宣言だけに限る（項目919）
pub mod byte_iterator;
pub mod byte_string;
pub mod double_linked_list;
pub mod frequency_list;
pub mod frequency_sketch;
pub mod immutable_int_map;
pub mod message_buffer;
pub mod pretty_duration;
pub mod recency_list;
pub mod segmented_recency_list;
