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

//! 1:1 MBT replay of `crates/fraktor-stream-kernel/specs/io_framing.qnt` on the real framing stages
//! and `ByteStringParserStage` under one `GraphInterpreter` (#1900).
//!
//! | Quint | Rust |
//! |---|---|
//! | `pushByte` / `pushDelimiter` | a byte without / with the delimiter pushed into `DelimiterFramingStage` |
//! | `beginEmit` / `finishEmit` | frames queued for `emitMultiple` / the last one pushed |
//! | `onUpstreamFinish` / `onPullAfterFinish` | upstream completion / the pull that meets the truncated buffer |
//! | `jsonOpen` / `jsonClose` | `{` / `}` pushed into `JsonObjectScannerStage` |
//! | `beginParse` / `parseNoProgress` / `endParse` | one `do_parse` call of `ByteStringParserStage` |
//! | `reentrantPull` / `resumeDeferredPull` | a pull raised by a push inside the parse, run after it |
//! | `downstreamCancel` | the collector cancels |
//! | `lengthFieldDecision` / `delimiterOverflow` / `outerByteClass` | `LengthFieldDecision` / `FrameLengthLimit` / `OuterByteClass` |

extern crate fraktor_actor;

use std::sync::{Arc, Mutex};

use fraktor_actor_kernel::kernel::bytes::{byte_iterator::ByteOrder, byte_string::ByteString};
use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  error::StreamError,
  framing::{
    DelimiterFramingStage, FramingError, JsonObjectParser, JsonObjectScannerStage, LengthFieldFramingStage,
    PartialObjectError,
  },
  interpreter::{Connection, GraphInterpreter},
  io::{ByteReader, ByteStringParserStage, IllegalStateError, NextParseStep, ParseError, ParseResult, ParseStep},
  operators::FlowStage,
  shape::{InletId, OutletId},
  stage::{InHandler, OutHandler, StageContext, StageLogic},
};
use fraktor_stream_kernel_domain::framing::{FrameLengthLimit, LengthFieldDecision, OuterByteClass};

const LIMIT: usize = 10_000;
const MAX_FRAME: i32 = 2;

#[derive(Debug, Clone, PartialEq)]
enum Signal<T> {
  Next(T),
  Complete,
  Error(String),
}

type Log<T> = Arc<Mutex<Vec<T>>>;

struct ManualUpstream {
  cancelled: Arc<Mutex<bool>>,
}

impl OutHandler for ManualUpstream {
  fn on_pull(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }

  fn on_downstream_finish(
    &mut self,
    _cx: &mut StageContext<'_>,
    _cause: Option<StreamError>,
  ) -> Result<(), StreamError> {
    *self.cancelled.lock().unwrap() = true;
    Ok(())
  }
}

struct Collector<T> {
  signals: Log<Signal<T>>,
  errors: Log<StreamError>,
}

impl<T: Send + 'static> InHandler for Collector<T> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let element = cx.grab::<T>(InletId::new(0))?;
    self.signals.lock().unwrap().push(Signal::Next(element));
    Ok(())
  }

  fn on_upstream_finish(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.signals.lock().unwrap().push(Signal::Complete);
    Ok(())
  }

  fn on_upstream_failure(&mut self, _cx: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    self.signals.lock().unwrap().push(Signal::Error(error.to_string()));
    self.errors.lock().unwrap().push(error);
    Ok(())
  }
}

/// `manual upstream -> stage -> collector with explicit demand` on one interpreter.
struct Pipeline<T> {
  interpreter: GraphInterpreter,
  signals: Log<Signal<T>>,
  errors: Log<StreamError>,
  cancelled: Arc<Mutex<bool>>,
}

impl<T: Clone + PartialEq + Send + 'static> Pipeline<T> {
  fn new(stage: Box<dyn FlowStage>) -> Self {
    let signals: Log<Signal<T>> = Arc::new(Mutex::new(Vec::new()));
    let errors: Log<StreamError> = Arc::new(Mutex::new(Vec::new()));
    let cancelled = Arc::new(Mutex::new(false));
    let mut upstream = StageLogic::new(vec![], vec![0]);
    upstream.set_out_handler(0, Box::new(ManualUpstream { cancelled: cancelled.clone() }));
    let operator = stage.create_logic(0, 1, &Attributes::none());
    let mut collector = StageLogic::new(vec![1], vec![]);
    collector.set_in_handler(0, Box::new(Collector { signals: signals.clone(), errors: errors.clone() }));
    let mut interpreter = GraphInterpreter::new(
      vec![upstream, operator, collector],
      vec![Connection::new(Some((0, 0)), Some((1, 0))), Connection::new(Some((1, 0)), Some((2, 0)))],
    );
    interpreter.init();
    interpreter.execute(LIMIT);
    Self { interpreter, signals, errors, cancelled }
  }

  fn request(&mut self) -> &mut Self {
    self.interpreter.with_stage_context(2, |cx| {
      if !cx.has_been_pulled(InletId::new(0)) && !cx.is_closed_in(InletId::new(0)) {
        cx.pull(InletId::new(0)).expect("collector pull");
      }
    });
    self.interpreter.execute(LIMIT);
    self
  }

  fn upstream_pulled(&mut self) -> bool {
    self.interpreter.with_stage_context(0, |cx| cx.is_available_out(OutletId::new(0))).unwrap_or(false)
  }

  fn send(&mut self, element: ByteString) -> &mut Self {
    assert!(self.upstream_pulled(), "the stage pulls before it gets bytes");
    self.interpreter.with_stage_context(0, |cx| cx.push(OutletId::new(0), element).expect("demand"));
    self.interpreter.execute(LIMIT);
    self
  }

  fn complete(&mut self) -> &mut Self {
    self.interpreter.with_stage_context(0, |cx| cx.complete(OutletId::new(0)));
    self.interpreter.execute(LIMIT);
    self
  }

  fn cancel(&mut self) -> &mut Self {
    self.interpreter.with_stage_context(2, |cx| cx.cancel(InletId::new(0), None));
    self.interpreter.execute(LIMIT);
    self
  }

  fn elements(&self) -> Vec<T> {
    self
      .signals
      .lock()
      .unwrap()
      .iter()
      .filter_map(|s| if let Signal::Next(e) = s { Some(e.clone()) } else { None })
      .collect()
  }

  fn completed(&self) -> bool {
    self.signals.lock().unwrap().contains(&Signal::Complete)
  }

  fn failure(&self) -> Option<StreamError> {
    self.errors.lock().unwrap().first().cloned()
  }

  fn cancelled_upstream(&self) -> bool {
    *self.cancelled.lock().unwrap()
  }
}

fn bytes(text: &str) -> ByteString {
  ByteString::from_string(text)
}

fn delimiter_stage(allow_truncation: bool) -> Box<dyn FlowStage> {
  Box::new(DelimiterFramingStage::new(bytes("\n"), MAX_FRAME, allow_truncation))
}

fn is_framing_error(error: &StreamError) -> bool {
  error.downcast_ref::<FramingError>().is_some()
}

struct NoProgress;

impl ParseStep<i32> for NoProgress {
  fn parse(&mut self, _reader: &mut ByteReader) -> Result<ParseResult<i32>, ParseError> {
    Ok(ParseResult::new(None, NextParseStep::Same))
  }
}

struct OneByte;

impl ParseStep<i32> for OneByte {
  fn parse(&mut self, reader: &mut ByteReader) -> Result<ParseResult<i32>, ParseError> {
    Ok(ParseResult::new(Some(i32::from(reader.read_byte()?)), NextParseStep::Same))
  }
}

#[test]
fn io_framing_runs_replay_on_interpreter() {
  // delimiterTruncationTest: pushByte, pushDelimiter, beginEmit, finishEmit, pushByte,
  // onUpstreamFinish, onPullAfterFinish -> failed, not completed.
  let mut run = Pipeline::<ByteString>::new(delimiter_stage(false));
  run.request().send(bytes("a\n"));
  assert_eq!(run.elements(), vec![bytes("a")]);
  run.request().send(bytes("b")).complete();
  assert!(run.failure().as_ref().is_some_and(is_framing_error));
  assert!(!run.completed());
  assert!(FrameLengthLimit::new(MAX_FRAME).is_exceeded_by(3));
  assert!(!FrameLengthLimit::new(MAX_FRAME).is_exceeded_by(2));

  // allowTruncationEmitsFinalFrameTest: the final unterminated frame is emitted, emitted == 2.
  let mut run = Pipeline::<ByteString>::new(delimiter_stage(true));
  run.request().send(bytes("a\nb")).complete();
  assert_eq!(run.elements(), vec![bytes("a")]);
  assert!(!run.completed(), "the truncated frame waits for a pull");
  run.request();
  assert_eq!(run.elements(), vec![bytes("a"), bytes("b")]);
  assert!(run.completed());

  // lengthFieldDecisionTest: three bytes without a delimiter exceed MAX_FRAME; the decision table.
  let mut run = Pipeline::<ByteString>::new(delimiter_stage(false));
  run.request().send(bytes("abc"));
  assert!(run.failure().as_ref().is_some_and(is_framing_error));
  assert_eq!(LengthFieldDecision::decide(4, 8, 4, 8, false), LengthFieldDecision::Accept);
  assert_eq!(LengthFieldDecision::decide(5, 9, 4, 8, false), LengthFieldDecision::FrameTooLarge);
  assert_eq!(LengthFieldDecision::decide(-1, 3, 4, 8, false), LengthFieldDecision::NegativeLength);
  assert_eq!(LengthFieldDecision::decide(0, 3, 4, 8, true), LengthFieldDecision::BelowMinimumChunk);
  assert_eq!(LengthFieldDecision::decide(0, 4, 4, 8, false), LengthFieldDecision::Accept);

  // jsonPartialObjectFailsTest: {{} then finish -> PartialObjectException; the outer byte classes.
  let mut run = Pipeline::<ByteString>::new(Box::new(JsonObjectScannerStage::new(64)));
  run.request().send(bytes("{{}")).complete();
  assert!(run.failure().is_some_and(|e| e.downcast_ref::<PartialObjectError>().is_some()));
  assert_eq!(OuterByteClass::of(true, false), OuterByteClass::ObjectStart);
  assert_eq!(OuterByteClass::of(false, true), OuterByteClass::Skip);
  assert_eq!(OuterByteClass::of(false, false), OuterByteClass::Invalid);

  // jsonObjectEmittedTest: {} -> one object, completed.
  let mut run = Pipeline::<ByteString>::new(Box::new(JsonObjectScannerStage::new(64)));
  run.request().send(bytes("{}")).complete();
  assert_eq!(run.elements(), vec![bytes("{}")]);
  run.request();
  assert!(run.completed());

  // parserRecursionLimitTest: steps without output reach RECURSION_LIMIT (2) -> failed.
  let mut run = Pipeline::<i32>::new(Box::new(ByteStringParserStage::new(NoProgress).with_recursion_limit(2)));
  run.request().send(bytes("x"));
  assert!(run.failure().is_some_and(|e| e.downcast_ref::<IllegalStateError>().is_some()));

  // parserReentrantPullDeferredTest: the pull raised while the parse pushes runs as the next,
  // separate parse; one element out, no failure, no nested parse.
  let mut run = Pipeline::<i32>::new(Box::new(ByteStringParserStage::new(OneByte)));
  run.request().send(bytes("ab"));
  assert_eq!(run.elements(), vec![i32::from(b'a')]);
  run.request();
  assert_eq!(run.elements(), vec![i32::from(b'a'), i32::from(b'b')]);
  assert!(run.failure().is_none(), "no handler ran inside another");

  // cancelDropsQueuedFramesTest: two frames queued for emitMultiple, then cancel: the queued frame
  // is never emitted and the stage does not complete.
  let mut run = Pipeline::<ByteString>::new(delimiter_stage(false));
  run.request().send(bytes("a\nb\n"));
  assert_eq!(run.elements(), vec![bytes("a")]);
  run.cancel();
  assert_eq!(run.elements(), vec![bytes("a")]);
  assert!(run.cancelled_upstream());
  assert!(!run.completed());
}

#[test]
fn io_framing_rejects_negative_controls() {
  // bugAcceptOversizedFrameTest: a run of MAX_FRAME + 1 bytes is never accepted.
  let mut run = Pipeline::<ByteString>::new(delimiter_stage(true));
  run.request().send(bytes("aa")).send(bytes("a"));
  assert!(run.failure().as_ref().is_some_and(is_framing_error));
  assert!(run.elements().is_empty());

  // bugCompleteWithTruncatedFrameTest: without allowTruncation a truncated frame fails, never completes.
  let mut run = Pipeline::<ByteString>::new(delimiter_stage(false));
  run.request().send(bytes("a")).complete();
  assert!(!run.completed());
  assert!(run.failure().is_some());

  // bugCompleteBeforeEmitCallbackTest: upstream finishing while frames are queued does not complete
  // before the last frame is out.
  let mut run = Pipeline::<ByteString>::new(delimiter_stage(false));
  run.request().send(bytes("a\nb\nc\n")).complete();
  assert!(!run.completed(), "the queued frames are still in flight");
  run.request();
  assert!(!run.completed(), "one frame is still in flight");
  run.request();
  assert_eq!(run.elements(), vec![bytes("a"), bytes("b"), bytes("c")]);
  assert!(run.completed());

  // bugEmitQueuedAfterCancelTest: nothing is emitted after the cancel.
  let mut run = Pipeline::<ByteString>::new(delimiter_stage(false));
  run.request().send(bytes("a\nb\nc\n")).cancel();
  assert_eq!(run.elements(), vec![bytes("a")]);

  // bugUnboundedParseLoopTest: the loop stops at the limit instead of taking another step.
  let mut run = Pipeline::<i32>::new(Box::new(ByteStringParserStage::new(NoProgress).with_recursion_limit(3)));
  run.request().send(bytes("x"));
  assert_eq!(
    run.failure().map(|e| e.to_string()).unwrap_or_default(),
    "Parsing logic didn't produce result after 3 steps. Aborting processing to avoid infinite cycles. In the \
     unlikely case that the parsing logic needs more recursion, override ParsingLogic.recursionLimit."
  );

  // bugNestedParseOnPullTest: a nested handler call would find the stage state taken and fail with
  // "stage state is re-entered"; driving pulls and pushes never produces it.
  let mut run = Pipeline::<i32>::new(Box::new(ByteStringParserStage::new(OneByte)));
  for _ in 0..4 {
    run.request();
  }
  run.send(bytes("abcd"));
  assert!(run.failure().is_none());

  // bugCompleteInsideJsonObjectTest: finishing inside an object fails instead of completing.
  let mut run = Pipeline::<ByteString>::new(Box::new(JsonObjectScannerStage::new(64)));
  run.request().send(bytes("{")).complete();
  assert!(!run.completed());
  assert!(run.failure().is_some_and(|e| e.downcast_ref::<PartialObjectError>().is_some()));

  // bugCloseWithoutOpenTest: a `}` outside any object is an invalid outer byte, the depth never
  // goes below zero.
  let mut parser = JsonObjectParser::default();
  parser.offer(&bytes("}"));
  assert!(parser.poll().is_err());
  assert!(parser.can_complete());
  assert_eq!(OuterByteClass::classify(b'}'), OuterByteClass::Invalid);
}

struct Holding(Arc<()>);

impl ParseStep<i32> for Holding {
  fn parse(&mut self, reader: &mut ByteReader) -> Result<ParseResult<i32>, ParseError> {
    assert!(Arc::strong_count(&self.0) >= 1);
    Ok(ParseResult::new(Some(i32::from(reader.read_byte()?)), NextParseStep::Same))
  }
}

#[test]
fn io_framing_stages_release_their_closures() {
  // The user closures and parse steps live in state shared by both handlers; dropping the island
  // releases them, after completion and after an abrupt stop.
  let token = Arc::new(());
  let held = token.clone();
  let stage = LengthFieldFramingStage::with_compute_frame_size(1, 0, 100, ByteOrder::BigEndian, move |_, len| {
    assert!(Arc::strong_count(&held) >= 1);
    len + 1
  });
  let mut run = Pipeline::<ByteString>::new(Box::new(stage));
  run.request().send(bytes("\u{1}a")).complete();
  drop(run);
  assert_eq!(Arc::strong_count(&token), 1, "length field after completion");

  let mut run = Pipeline::<i32>::new(Box::new(ByteStringParserStage::new(Holding(token.clone()))));
  run.request().send(bytes("ab"));
  run.interpreter.finish();
  drop(run);
  assert_eq!(Arc::strong_count(&token), 1, "parser after abrupt stop");
}
