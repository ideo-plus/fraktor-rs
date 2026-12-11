// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Decoding of UTF-8 with the replacement rules of Java's `String`.

use alloc::string::String;

/// Decodes bytes as Java's `new String(bytes, UTF_8)` does.
///
/// Java replaces each malformed sequence with one U+FFFD, but chooses the
/// length of a malformed sequence differently from Rust's
/// `String::from_utf8_lossy`: an encoded surrogate such as `ED A0 80` is one
/// malformed sequence of three bytes, and a sequence cut off by the end of the
/// input ends the decoding. This mirrors `decodeUTF8_UTF16` and its helpers in
/// `java/lang/String.java` of the JDK, which Pekko's `StringSerializer` calls.
pub(super) struct JavaUtf8Decoder;

impl JavaUtf8Decoder {
  const REPLACEMENT: char = '\u{FFFD}';

  pub(super) fn decode(src: &[u8]) -> String {
    let mut out = String::with_capacity(src.len());
    let end = src.len();
    let mut sp = 0;
    while sp < end {
      let b1 = src[sp];
      sp += 1;
      match b1 {
        | 0x00..=0x7F => out.push(char::from(b1)),
        | 0xC2..=0xDF => {
          if sp == end {
            out.push(Self::REPLACEMENT);
            break;
          }
          let b2 = src[sp];
          if Self::is_continuation(b2) {
            sp += 1;
            out.push(Self::scalar((u32::from(b1 & 0x1F) << 6) | u32::from(b2 & 0x3F)));
          } else {
            out.push(Self::REPLACEMENT);
          }
        },
        | 0xE0..=0xEF => {
          if sp + 1 < end {
            let (b2, b3) = (src[sp], src[sp + 1]);
            if Self::is_malformed3(b1, b2) || !Self::is_continuation(b3) {
              out.push(Self::REPLACEMENT);
              sp += Self::malformed3_length(b1, b2) - 1;
            } else {
              sp += 2;
              let unit = (u32::from(b1 & 0x0F) << 12) | (u32::from(b2 & 0x3F) << 6) | u32::from(b3 & 0x3F);
              // An encoded surrogate is malformed as a whole.
              out.push(char::from_u32(unit).unwrap_or(Self::REPLACEMENT));
            }
            continue;
          }
          out.push(Self::REPLACEMENT);
          if sp < end && Self::is_malformed3(b1, src[sp]) {
            continue;
          }
          break;
        },
        | 0xF0..=0xF7 => {
          if sp + 2 < end {
            let (b2, b3, b4) = (src[sp], src[sp + 1], src[sp + 2]);
            let code = (u32::from(b1 & 0x07) << 18)
              | (u32::from(b2 & 0x3F) << 12)
              | (u32::from(b3 & 0x3F) << 6)
              | u32::from(b4 & 0x3F);
            let continued = Self::is_continuation(b2) && Self::is_continuation(b3) && Self::is_continuation(b4);
            if continued && (0x1_0000..0x11_0000).contains(&code) {
              sp += 3;
              out.push(Self::scalar(code));
            } else {
              out.push(Self::REPLACEMENT);
              sp += Self::malformed4_length(b1, b2, b3) - 1;
            }
            continue;
          }
          out.push(Self::REPLACEMENT);
          if b1 > 0xF4 || (sp < end && Self::is_malformed4_2(b1, src[sp])) {
            continue;
          }
          sp += 1;
          if sp < end && !Self::is_continuation(src[sp]) {
            continue;
          }
          break;
        },
        | _ => out.push(Self::REPLACEMENT),
      }
    }
    out
  }

  const fn is_continuation(byte: u8) -> bool {
    byte & 0xC0 == 0x80
  }

  // `isMalformed3_2`: an overlong form after `E0`, or no continuation byte.
  const fn is_malformed3(b1: u8, b2: u8) -> bool {
    (b1 == 0xE0 && b2 & 0xE0 == 0x80) || !Self::is_continuation(b2)
  }

  // `malformed3`: how many bytes the malformed sequence covers.
  const fn malformed3_length(b1: u8, b2: u8) -> usize {
    if Self::is_malformed3(b1, b2) {
      1
    } else {
      2
    }
  }

  // `isMalformed4_2`: a second byte that cannot follow `b1`.
  const fn is_malformed4_2(b1: u8, b2: u8) -> bool {
    (b1 == 0xF0 && (b2 < 0x90 || b2 > 0xBF)) || (b1 == 0xF4 && b2 & 0xF0 != 0x80) || !Self::is_continuation(b2)
  }

  // `malformed4`: how many bytes the malformed sequence covers.
  const fn malformed4_length(b1: u8, b2: u8, b3: u8) -> usize {
    if b1 > 0xF4 || Self::is_malformed4_2(b1, b2) {
      1
    } else if !Self::is_continuation(b3) {
      2
    } else {
      3
    }
  }

  fn scalar(code: u32) -> char {
    char::from_u32(code).unwrap_or(Self::REPLACEMENT)
  }
}
