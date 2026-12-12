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

//! 1:1 MBT replay of `crates/fraktor-remote-kernel/specs/remote_framing.qnt` against
//! `TcpFramingDecoder` (#2404).

mod support {
  mod quint_list;
  mod remote_mbt;

  pub(super) use quint_list::int_list;
  pub(super) use remote_mbt::{call, load, mismatch};
}

use fraktor_remote_kernel::kernel::framing::{
  ChunkOutcome, FrameProgress, FramingError, FramingPhase, TcpFramingDecoder,
};
use fraktor_remote_kernel_domain::framing::{FrameLimits, StreamId, TcpMagic};
use serde::Deserialize;
use support::{call, int_list, load, mismatch};

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
struct Tag {
  tag: String,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
struct Frame {
  lane: u8,
  declared: u32,
  received: u32,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Connection {
  phase: Tag,
  accepted: Vec<String>,
  magic_bytes: usize,
  magic: String,
  lane: u8,
  prefix: Vec<u8>,
  frame: Frame,
  owns_input: bool,
  emitting: bool,
  count: u64,
  last_frame: Frame,
  behind: Tag,
  input_ended: bool,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
struct State {
  connection: Connection,
}

const DEFAULT_MAGIC: [TcpMagic; 2] = [TcpMagic::DEFAULT, TcpMagic::LEGACY];

fn custom_magic() -> [TcpMagic; 2] {
  [TcpMagic::new(*b"TEST"), TcpMagic::LEGACY]
}

struct Harness {
  decoder: TcpFramingDecoder,
  behind: &'static str,
  input_ended: bool,
}

impl Harness {
  fn new() -> Self {
    Self {
      decoder: TcpFramingDecoder::new(&DEFAULT_MAGIC, FrameLimits::DEFAULT),
      behind: "NothingBehind",
      input_ended: false,
    }
  }

  fn offer(&mut self, bytes: &[u8]) {
    let _failure_is_observed_in_the_phase = self.decoder.offer(bytes);
  }

  fn apply(&mut self, action: &str) -> State {
    let (name, args) = call(action);
    match name {
      | "init" => *self = Self::new(),
      | "initCustom" => {
        *self = Self::new();
        self.decoder = TcpFramingDecoder::new(&custom_magic(), FrameLimits::DEFAULT);
      },
      | "readMagic" => {
        let n: usize = args[0].parse().expect("magic byte count");
        let at = self.decoder.magic_progress().len();
        let magic = args[1].trim_matches('"').as_bytes();
        self.offer(&magic[at..at + n]);
      },
      | "readStreamId" => self.offer(&[args[0].parse().expect("stream byte")]),
      | "readLength" => {
        let bytes: Vec<u8> = int_list(args[0]).into_iter().map(|byte| u8::try_from(byte).expect("byte")).collect();
        self.offer(&bytes);
      },
      | "readBody" => self.offer(&vec![0; body_length(args[0])]),
      | "readBodyThen" => {
        let mut bytes = vec![0; body_length(args[0])];
        self.behind = match args[1] {
          | "NothingBehind" => "NothingBehind",
          | "PrefixBehind" => {
            bytes.push(2);
            "PrefixBehind"
          },
          | "BodyBehind" => {
            bytes.extend([2, 0, 0, 0, 9]);
            "BodyBehind"
          },
          | other => panic!("unexpected bytes behind a frame: {other}"),
        };
        self.offer(&bytes);
      },
      | "endInputLater" => {
        assert_eq!(self.decoder.end_of_input(), Ok(()), "{action}: the end waits for the frame");
        self.input_ended = true;
      },
      | "beginEmit" => assert!(self.decoder.poll_frame().is_some(), "{action}: a complete frame is emitted"),
      | "beginEmitWith" => {
        let _refusal_is_observed_in_the_phase = self.decoder.poll_frame();
      },
      | "finishEmit" => {
        let consumed = self.decoder.consume_frame();
        let truncated = self.decoder.phase() == FramingPhase::Failed;
        assert_eq!(consumed, if truncated { Err(FramingError::Truncated) } else { Ok(()) }, "{action}");
        self.behind = "NothingBehind";
      },
      | "readDuringEmit" | "readDuringEmitWith" => {
        assert_eq!(self.decoder.offer(&[1]), Ok(ChunkOutcome::Deferred), "{action}: input waits for the consumer");
      },
      | "endInput" => {
        let _truncation_is_observed_in_the_phase = self.decoder.end_of_input();
      },
      | "cancelConnection" => self.decoder.cancel(),
      | other => panic!("unexpected Quint action: {other}"),
    }
    if matches!(self.decoder.phase(), FramingPhase::Closed | FramingPhase::Failed) {
      self.behind = "NothingBehind";
    }
    self.observe()
  }

  fn observe(&self) -> State {
    let decoder = &self.decoder;
    let phase = match decoder.phase() {
      | FramingPhase::Magic => "Magic",
      | FramingPhase::StreamId => "StreamId",
      | FramingPhase::Length => "Length",
      | FramingPhase::Body => "Body",
      | FramingPhase::Ready => "Ready",
      | FramingPhase::Emitting => "Emitting",
      | FramingPhase::Closed => "Closed",
      | FramingPhase::Failed => "Failed",
    };
    State {
      connection: Connection {
        phase: Tag { tag: phase.into() },
        accepted: decoder.accepted().iter().map(|magic| magic_text(*magic)).collect(),
        magic_bytes: decoder.magic_progress().len(),
        magic: decoder.matched_magic().map(magic_text).unwrap_or_default(),
        lane: decoder.stream().map_or(0, StreamId::to_byte),
        prefix: decoder.length_prefix().to_vec(),
        frame: frame(decoder.frame()),
        owns_input: decoder.owns_frame_buffer(),
        emitting: decoder.phase() == FramingPhase::Emitting,
        count: decoder.emitted_frames(),
        last_frame: frame(decoder.last_frame()),
        behind: Tag { tag: self.behind.into() },
        input_ended: self.input_ended,
      },
    }
  }
}

/// `n`, `ordinaryMax`, or `ordinaryMax + 1` of `readBody`.
fn body_length(arg: &str) -> usize {
  let ordinary_max = FrameLimits::DEFAULT.limit_for(StreamId::Ordinary) as usize;
  arg
    .split('+')
    .map(|term| if term.trim() == "ordinaryMax" { ordinary_max } else { term.trim().parse().expect("body bytes") })
    .sum()
}

fn magic_text(magic: TcpMagic) -> String {
  String::from_utf8(magic.bytes().to_vec()).expect("ASCII magic")
}

fn frame(progress: Option<FrameProgress>) -> Frame {
  progress.map_or(Frame { lane: 0, declared: 0, received: 0 }, |progress| Frame {
    lane: progress.stream.to_byte(),
    declared: progress.declared,
    received: progress.received,
  })
}

#[test]
fn remote_framing_runs_replay() {
  for (run, rows) in load::<State>(include_str!("remote_framing_traces.json")) {
    let mut harness = Harness::new();
    assert_eq!(mismatch(&rows, |action| harness.apply(action)), None, "{run}");
  }
}

fn divergence(fixture: &str, run: &str) -> (usize, String, Connection, Connection) {
  let traces = load::<State>(fixture);
  let mut harness = Harness::new();
  let diff = mismatch(&traces[run], |action| harness.apply(action)).expect("the mutant diverges");
  (diff.step, diff.action, diff.actual.connection, diff.expected.connection)
}

#[test]
fn remote_framing_rejects_each_mutant() {
  for (fixture, run, at, broken, observed, modelled) in [
    (
      include_str!("remote_framing_settle_at_length_only_traces.json"),
      "endAfterDeliveredFrameTest",
      23,
      "finishEmit",
      "Failed",
      "Body",
    ),
    (
      include_str!("remote_framing_bug_emit_partial_frame_traces.json"),
      "bugEmitPartialFrameTest",
      5,
      "beginEmitWith(false)",
      "Body",
      "Emitting",
    ),
    (
      include_str!("remote_framing_bug_read_during_emission_traces.json"),
      "bugReadDuringEmissionTest",
      5,
      "readDuringEmitWith(false)",
      "Emitting",
      "Length",
    ),
  ] {
    let (step, action, actual, expected) = divergence(fixture, run);
    assert_eq!(
      (step, action.as_str(), actual.phase.tag.as_str(), expected.phase.tag.as_str()),
      (at, broken, observed, modelled)
    );
  }

  let (step, action, actual, expected) =
    divergence(include_str!("remote_framing_unconfigured_magic_traces.json"), "rejectsWrongHeaderTest");
  assert_eq!((step, action.as_str(), actual.phase.tag.as_str()), (1, "readMagic(4, \"WRON\")", "Failed"));
  assert_eq!(expected, Connection { phase: Tag { tag: "StreamId".into() }, magic: "WRON".into(), ..actual });

  let (step, action, actual, expected) =
    divergence(include_str!("remote_framing_unknown_stream_traces.json"), "rejectsWrongHeaderTest");
  assert_eq!((step, action.as_str(), actual.phase.tag.as_str()), (4, "readStreamId(4)", "Failed"));
  assert_eq!(expected, Connection { phase: Tag { tag: "Length".into() }, lane: 4, ..actual });

  let (step, action, actual, expected) =
    divergence(include_str!("remote_framing_large_limit_traces.json"), "frameLimitsTest");
  assert_eq!((step, action.as_str(), actual.phase.tag.as_str()), (7, "readLength(List(1, 0, 4, 0))", "Failed"));
  let oversized = Frame { lane: 2, declared: 262_145, received: 0 };
  assert_eq!(expected, Connection { phase: Tag { tag: "Body".into() }, frame: oversized, owns_input: true, ..actual });

  let (step, action, actual, expected) =
    divergence(include_str!("remote_framing_keep_input_traces.json"), "endOfInputTest");
  assert_eq!((step, action.as_str(), actual.owns_input), (19, "endInput", false));
  assert_eq!(expected, Connection { owns_input: true, ..actual });
}
