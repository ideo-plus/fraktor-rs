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

//! 1:1 MBT replay of `crates/fraktor-stream-kernel/specs/io_file.qnt` on `FileSourceStage` and
//! `FileSinkStage` over in-memory file ports (#1900).
//!
//! | Quint | Rust |
//! |---|---|
//! | `sinkOpen` / `sinkOpenFails` | `FileChannelOpenerPort::open_write` succeeds / fails in `preStart` |
//! | `sinkPush` + `sinkWrite` / `sinkWriteFails` | an element pushed and written / the write fails |
//! | `sinkUpstreamFinish` / `sinkUpstreamFails` / `sinkAbruptStop` | upstream completes / fails / the island stops |
//! | `srcOpen` / `srcOpenFails` | `open_read` succeeds / fails |
//! | `srcReadAhead` / `srcReadEof` / `srcReadFails` | `read_at` returns a full chunk / a short or empty read / fails |
//! | `srcBeginEmit` / `srcFinishEmit` / `srcReentrantPull` | chunks queued / the last pushed / a pull served from the queue |
//! | `srcPullAtEof` / `srcCancel` / `srcCancelWithFailure` | the pull at end of file / normal / failing cancel |
//! | `sinkMat`, `srcMat` | the `IoResultFuture` |
//! | `sinkCloses`, `srcCloses` | `FileChannelPort::close` calls |

extern crate fraktor_actor;

use std::sync::{Arc, Mutex};

use fraktor_actor_kernel::kernel::bytes::byte_string::ByteString;
use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  error::{AbruptTerminationError, StreamError},
  interpreter::{Connection, GraphInterpreter},
  io::{FileSinkStage, FileSourceStage, IoOperationIncompleteError, IoResultFuture},
  operators::{SinkStage, SourceStage},
  shape::{InletId, OutletId},
  stage::{InHandler, OutHandler, StageContext, StageLogic},
};
use fraktor_stream_kernel_domain::file_io::{ChunkRead, DispatcherSelection};
use fraktor_stream_port::{FileChannelOpenerPort, FileChannelPort, FileWriteOptions, IoErrorKind, PortIoError};

const LIMIT: usize = 10_000;
const CHUNK: usize = 4;
const MAX_READ_AHEAD: u32 = 2;
const FILE_CHUNKS: usize = 3;

#[derive(Default)]
struct FakeFile {
  data: Vec<u8>,
  reads: usize,
  written: Vec<u8>,
  closes: usize,
  fail_open: bool,
  fail_read_at: Option<usize>,
  fail_write_at: Option<usize>,
  writes: usize,
}

type Shared = Arc<Mutex<FakeFile>>;

struct FakeChannel(Shared);

impl FileChannelPort for FakeChannel {
  fn read_at(&mut self, buffer: &mut [u8], position: u64) -> Result<usize, PortIoError> {
    let mut file = self.0.lock().unwrap();
    file.reads += 1;
    if file.fail_read_at == Some(file.reads) {
      return Err(PortIoError::new(IoErrorKind::Other, "read failed"));
    }
    let start = (position as usize).min(file.data.len());
    let n = buffer.len().min(file.data.len() - start);
    buffer[..n].copy_from_slice(&file.data[start..start + n]);
    Ok(n)
  }

  fn write_all(&mut self, bytes: &[u8]) -> Result<(), PortIoError> {
    let mut file = self.0.lock().unwrap();
    file.writes += 1;
    if file.fail_write_at == Some(file.writes) {
      return Err(PortIoError::new(IoErrorKind::Other, "write failed"));
    }
    file.written.extend_from_slice(bytes);
    Ok(())
  }

  fn force(&mut self) -> Result<(), PortIoError> {
    Ok(())
  }

  fn close(&mut self) -> Result<(), PortIoError> {
    self.0.lock().unwrap().closes += 1;
    Ok(())
  }
}

struct FakeOpener(Shared);

impl FileChannelOpenerPort for FakeOpener {
  fn open_read(&self, _path: &str) -> Result<Box<dyn FileChannelPort>, PortIoError> {
    if self.0.lock().unwrap().fail_open {
      return Err(PortIoError::new(IoErrorKind::NotFound, "no such file"));
    }
    Ok(Box::new(FakeChannel(self.0.clone())))
  }

  fn open_write(
    &self,
    path: &str,
    _options: FileWriteOptions,
    _start_position: u64,
  ) -> Result<Box<dyn FileChannelPort>, PortIoError> {
    self.open_read(path)
  }
}

fn fake(file: FakeFile) -> (Shared, Arc<dyn FileChannelOpenerPort>) {
  let shared = Arc::new(Mutex::new(file));
  let opener: Arc<dyn FileChannelOpenerPort> = Arc::new(FakeOpener(shared.clone()));
  (shared, opener)
}

struct Silent;

impl OutHandler for Silent {
  fn on_pull(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }
}

#[derive(Default)]
struct Received {
  chunks: Vec<ByteString>,
  completed: bool,
}

struct Collector(Arc<Mutex<Received>>);

impl InHandler for Collector {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let chunk = cx.grab::<ByteString>(InletId::new(0))?;
    self.0.lock().unwrap().chunks.push(chunk);
    Ok(())
  }

  fn on_upstream_finish(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.0.lock().unwrap().completed = true;
    Ok(())
  }
}

struct SourceRun {
  interpreter: GraphInterpreter,
  received: Arc<Mutex<Received>>,
  result: IoResultFuture,
}

impl SourceRun {
  fn new(stage: FileSourceStage, read_ahead: u32) -> Self {
    let result = stage.io_result();
    let received = Arc::new(Mutex::new(Received::default()));
    let attributes = Attributes::input_buffer(read_ahead, read_ahead).unwrap();
    let source = Box::new(stage).create_logic(0, &attributes);
    let mut collector = StageLogic::new(vec![0], vec![]);
    collector.set_in_handler(0, Box::new(Collector(received.clone())));
    let mut interpreter =
      GraphInterpreter::new(vec![source, collector], vec![Connection::new(Some((0, 0)), Some((1, 0)))]);
    interpreter.init();
    interpreter.execute(LIMIT);
    Self { interpreter, received, result }
  }

  fn pull(&mut self) -> &mut Self {
    self.interpreter.with_stage_context(1, |cx| {
      if !cx.has_been_pulled(InletId::new(0)) && !cx.is_closed_in(InletId::new(0)) {
        cx.pull(InletId::new(0)).expect("pull");
      }
    });
    self.interpreter.execute(LIMIT);
    self
  }

  fn cancel(&mut self, cause: Option<StreamError>) -> &mut Self {
    self.interpreter.with_stage_context(1, |cx| cx.cancel(InletId::new(0), cause));
    self.interpreter.execute(LIMIT);
    self
  }

  fn delivered(&self) -> usize {
    self.received.lock().unwrap().chunks.len()
  }

  fn completed(&self) -> bool {
    self.received.lock().unwrap().completed
  }
}

struct SinkRun {
  interpreter: GraphInterpreter,
  result: IoResultFuture,
}

impl SinkRun {
  fn new(stage: FileSinkStage) -> Self {
    let result = stage.io_result();
    let mut upstream = StageLogic::new(vec![], vec![0]);
    upstream.set_out_handler(0, Box::new(Silent));
    let sink = Box::new(stage).create_logic(0, &Attributes::none());
    let mut interpreter =
      GraphInterpreter::new(vec![upstream, sink], vec![Connection::new(Some((0, 0)), Some((1, 0)))]);
    interpreter.init();
    interpreter.execute(LIMIT);
    Self { interpreter, result }
  }

  fn push(&mut self, byte: u8) -> &mut Self {
    self
      .interpreter
      .with_stage_context(0, |cx| cx.push(OutletId::new(0), ByteString::from_array(&[byte], 0, 1)).expect("demand"));
    self.interpreter.execute(LIMIT);
    self
  }

  fn finish(&mut self) -> &mut Self {
    self.interpreter.with_stage_context(0, |cx| cx.complete(OutletId::new(0)));
    self.interpreter.execute(LIMIT);
    self
  }

  fn fail(&mut self) -> &mut Self {
    self.interpreter.with_stage_context(0, |cx| cx.fail(OutletId::new(0), StreamError::from_message("upstream")));
    self.interpreter.execute(LIMIT);
    self
  }
}

fn sink(opener: Arc<dyn FileChannelOpenerPort>) -> FileSinkStage {
  FileSinkStage::new(opener, "f", FileWriteOptions::overwrite(), 0)
}

fn source(opener: Arc<dyn FileChannelOpenerPort>) -> FileSourceStage {
  FileSourceStage::new(opener, "f", CHUNK, 0)
}

fn incomplete_count(result: &IoResultFuture) -> Option<u64> {
  let error = result.value()?.err()?;
  error.downcast_ref::<IoOperationIncompleteError>().map(IoOperationIncompleteError::count)
}

fn file_of(len: usize) -> FakeFile {
  FakeFile { data: (0..len as u8).collect(), ..FakeFile::default() }
}

#[test]
fn io_file_runs_replay_on_interpreter() {
  // sinkWritesAndSucceedsTest: two elements written, success with 2 bytes; the dispatcher choice.
  let (file, opener) = fake(FakeFile::default());
  let mut run = SinkRun::new(sink(opener));
  run.push(1).push(2).finish();
  assert_eq!(run.result.value().unwrap().unwrap().count(), 2);
  assert_eq!(file.lock().unwrap().closes, 1);
  assert_eq!(DispatcherSelection::select(false), DispatcherSelection::BlockingIo);
  assert_eq!(DispatcherSelection::select(true), DispatcherSelection::Attribute);

  // sinkUpstreamFailureReportsBytesTest: failure after one write reports 1 byte, channel closed.
  let (file, opener) = fake(FakeFile::default());
  let mut run = SinkRun::new(sink(opener));
  run.push(1).fail();
  assert_eq!(incomplete_count(&run.result), Some(1));
  assert_eq!(file.lock().unwrap().closes, 1);

  // sinkOpenFailureTest: the open fails, nothing to close.
  let (file, opener) = fake(FakeFile { fail_open: true, ..FakeFile::default() });
  let run = SinkRun::new(sink(opener));
  assert!(run.result.value().unwrap().is_err());
  assert_eq!(file.lock().unwrap().closes, 0);

  // sinkAbruptStopWithPendingWriteTest: the island stops with the sink running: failed, closed once.
  let (file, opener) = fake(FakeFile::default());
  let mut run = SinkRun::new(sink(opener));
  run.push(1);
  run.interpreter.finish();
  let error = run.result.value().unwrap().unwrap_err();
  assert!(error.downcast_ref::<AbruptTerminationError>().is_some());
  assert_eq!(file.lock().unwrap().closes, 1);

  // sourceReadsWholeFileTest: FILE_CHUNKS full chunks with a read-ahead of 2, the emitted chunks are
  // served without another read, then end of file; completed once with every chunk delivered.
  let (file, opener) = fake(file_of(FILE_CHUNKS * CHUNK));
  let mut run = SourceRun::new(source(opener), MAX_READ_AHEAD);
  run.pull();
  assert_eq!(file.lock().unwrap().reads, 2);
  run.pull();
  assert_eq!(file.lock().unwrap().reads, 2, "srcReentrantPull reads nothing");
  run.pull().pull();
  assert!(run.completed());
  assert_eq!(run.delivered(), FILE_CHUNKS);
  assert_eq!(run.result.value().unwrap().unwrap().count(), (FILE_CHUNKS * CHUNK) as u64);
  assert_eq!(file.lock().unwrap().closes, 1);
  assert!(ChunkRead::new(2, 4).is_end_of_file());
  assert!(ChunkRead::new(-1, 4).is_end_of_file());
  assert!(!ChunkRead::new(4, 4).is_end_of_file());

  // sourceCancelSucceedsAtPositionTest: cancel after one chunk: success, closed, not completed.
  let (file, opener) = fake(file_of(FILE_CHUNKS * CHUNK));
  let mut run = SourceRun::new(source(opener), 1);
  run.pull().cancel(None);
  assert!(run.result.value().unwrap().unwrap().was_successful());
  assert_eq!(file.lock().unwrap().closes, 1);
  assert!(!run.completed());

  // sourceFailuresTest: the open fails: a failed IOResult, nothing to close.
  let (file, opener) = fake(FakeFile { fail_open: true, ..FakeFile::default() });
  let run = SourceRun::new(source(opener), 1);
  assert!(!run.result.value().unwrap().unwrap().was_successful());
  assert_eq!(file.lock().unwrap().closes, 0);

  // sourceReadAndCancelFailuresTest: a read fails after a successful one: failed, closed.
  let (file, opener) = fake(FakeFile { fail_read_at: Some(2), ..file_of(FILE_CHUNKS * CHUNK) });
  let mut run = SourceRun::new(source(opener), MAX_READ_AHEAD);
  run.pull();
  assert!(!run.result.value().unwrap().unwrap().was_successful());
  assert_eq!(file.lock().unwrap().closes, 1);

  // sourceCancelWithFailureTest: a failing downstream fails the IOResult.
  let (_file, opener) = fake(file_of(FILE_CHUNKS * CHUNK));
  let mut run = SourceRun::new(source(opener), 1);
  run.cancel(Some(StreamError::from_message("downstream failed")));
  assert_eq!(incomplete_count(&run.result), Some(0));

  // sourcePullAtEofTest: one chunk, then the empty read and the pull at end of file complete.
  let (_file, opener) = fake(file_of(CHUNK));
  let mut run = SourceRun::new(source(opener), 1);
  run.pull();
  assert!(!run.completed());
  run.pull();
  assert!(run.completed());
  assert_eq!(run.delivered(), 1);
}

#[test]
fn io_file_rejects_negative_controls() {
  // bugCompleteIoResultTwiceTest: the failure of a failing cancel stays the only completion, the
  // `postStop` success does not overwrite it.
  let (_file, opener) = fake(file_of(FILE_CHUNKS * CHUNK));
  let mut run = SourceRun::new(source(opener), 1);
  run.cancel(Some(StreamError::from_message("downstream failed")));
  run.interpreter.finish();
  assert!(run.result.value().unwrap().is_err());

  // bugReportStaleBytesTest: a failed second write reports exactly the bytes written.
  let (file, opener) = fake(FakeFile { fail_write_at: Some(2), ..FakeFile::default() });
  let mut run = SinkRun::new(sink(opener));
  run.push(1).push(2);
  assert_eq!(incomplete_count(&run.result), Some(1));
  assert_eq!(file.lock().unwrap().written, vec![1]);

  // bugSucceedWithUnwrittenElementTest: a failed write never yields a success.
  let (_file, opener) = fake(FakeFile { fail_write_at: Some(1), ..FakeFile::default() });
  let mut run = SinkRun::new(sink(opener));
  run.push(1);
  assert!(run.result.value().unwrap().is_err());

  // bugAbruptStopLeaksChannelTest: the abrupt stop closes the channel.
  let (file, opener) = fake(FakeFile::default());
  let mut run = SinkRun::new(sink(opener));
  run.push(1);
  run.interpreter.finish();
  assert_eq!(file.lock().unwrap().closes, 1);

  // bugSourceCancelLeaksChannelTest: the cancel closes the channel.
  let (file, opener) = fake(file_of(FILE_CHUNKS * CHUNK));
  let mut run = SourceRun::new(source(opener), 1);
  run.cancel(None);
  assert_eq!(file.lock().unwrap().closes, 1);

  // bugCompleteBeforeChunksDeliveredTest: end of file found during the read-ahead does not complete
  // before the last queued chunk is out.
  let (_file, opener) = fake(file_of(CHUNK + 1));
  let mut run = SourceRun::new(source(opener), MAX_READ_AHEAD);
  run.pull();
  assert_eq!(run.delivered(), 1);
  assert!(!run.completed());
  run.pull();
  assert_eq!(run.delivered(), 2);
  assert!(run.completed());

  // bugReadAheadOnReentrantPullTest: pulls served from the queue never read ahead.
  let (file, opener) = fake(file_of(FILE_CHUNKS * CHUNK));
  let mut run = SourceRun::new(source(opener), MAX_READ_AHEAD);
  run.pull();
  let reads = file.lock().unwrap().reads;
  run.pull();
  assert_eq!(file.lock().unwrap().reads, reads);
}

#[test]
fn io_file_stages_release_their_ports() {
  // The opener and the channels are moved into `preStart`, `postStop` and the handlers; dropping a
  // stopped island releases every clone, after a normal stop and after an abrupt one.
  let (file, opener) = fake(FakeFile::default());
  let mut run = SinkRun::new(sink(opener));
  run.push(1).finish();
  drop(run);
  assert_eq!(Arc::strong_count(&file), 1, "sink after completion");

  let (file, opener) = fake(FakeFile::default());
  let mut run = SinkRun::new(sink(opener));
  run.push(1);
  run.interpreter.finish();
  drop(run);
  assert_eq!(Arc::strong_count(&file), 1, "sink after abrupt stop");

  let (file, opener) = fake(file_of(FILE_CHUNKS * CHUNK));
  let mut run = SourceRun::new(source(opener), MAX_READ_AHEAD);
  run.pull().cancel(None);
  drop(run);
  assert_eq!(Arc::strong_count(&file), 1, "source after cancel");

  let (file, opener) = fake(file_of(FILE_CHUNKS * CHUNK));
  let mut run = SourceRun::new(source(opener), MAX_READ_AHEAD);
  run.pull();
  run.interpreter.finish();
  drop(run);
  assert_eq!(Arc::strong_count(&file), 1, "source after abrupt stop");
}
