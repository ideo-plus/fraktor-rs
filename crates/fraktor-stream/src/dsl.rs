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

//! User entry points for framing and IO (`scaladsl/Framing.scala`, `scaladsl/JsonFraming.scala`,
//! `scaladsl/FileIO.scala`, `scaladsl/StreamConverters.scala`).

mod file_io;
mod framing;
mod json_framing;
mod stream_converters;

pub use file_io::FileIO;
pub use framing::Framing;
pub use json_framing::JsonFraming;
pub use stream_converters::StreamConverters;
