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

//! The minimal Artery TCP connection: the outbound bytes an association writes and the inbound
//! bytes that reach it (`ArteryTcpTransport.scala:184-192,329-360`).

mod connection_error;
mod inbound_connection;
mod outbound_connection;

pub use connection_error::ConnectionError;
pub use inbound_connection::InboundConnection;
pub use outbound_connection::OutboundConnection;
