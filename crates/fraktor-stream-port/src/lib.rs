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

//! Sans-IO ports between the stream kernel's IO stages and the adaptors that perform the IO
//! (#1900, `docs/design/stream-stage10-verification-design.md` §3).
//!
//! The kernel holds the stage state machines and calls these traits; `fraktor-stream-adaptor-std`
//! implements them with the operating system.

#![no_std]

extern crate alloc;

mod blocking_byte_sink_port;
mod blocking_byte_source_port;
mod compression_codec_port;
mod file_channel_opener_port;
mod file_channel_port;
mod file_write_options;
mod io_error_kind;
mod port_io_error;
mod tcp_close_command;
mod tcp_connection_event;
mod tcp_connection_port;
mod tls_engine_port;
mod tls_engine_result;
mod tls_engine_status;
mod tls_handshake_status;

pub use blocking_byte_sink_port::BlockingByteSinkPort;
pub use blocking_byte_source_port::BlockingByteSourcePort;
pub use compression_codec_port::CompressionCodecPort;
pub use file_channel_opener_port::FileChannelOpenerPort;
pub use file_channel_port::FileChannelPort;
pub use file_write_options::FileWriteOptions;
pub use io_error_kind::IoErrorKind;
pub use port_io_error::PortIoError;
pub use tcp_close_command::TcpCloseCommand;
pub use tcp_connection_event::TcpConnectionEvent;
pub use tcp_connection_port::TcpConnectionPort;
pub use tls_engine_port::TlsEnginePort;
pub use tls_engine_result::TlsEngineResult;
pub use tls_engine_status::TlsEngineStatus;
pub use tls_handshake_status::TlsHandshakeStatus;
