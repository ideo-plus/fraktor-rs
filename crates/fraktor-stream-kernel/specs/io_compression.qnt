// SPDX-License-Identifier: Apache-2.0
// Clean-room Quint specification of the compression flows: the compressor stage
// (compress / flush / finish / close), the gzip and deflate decoders driven by the
// ByteStringParser steps, and the zstd context and dictionary lifecycle
// (Pekko v2.0.0, commit 9fbd2283b1cf701c90a1223bf621942c191db61f).
//
// Written from the Pekko main code and tests only:
//   - stream/src/main/scala/org/apache/pekko/stream/impl/io/compression/CompressionUtils.scala:31-63
//   - stream/src/main/scala/org/apache/pekko/stream/impl/io/compression/DeflateDecompressorBase.scala:42-62
//   - stream/src/main/scala/org/apache/pekko/stream/impl/io/compression/GzipDecompressor.scala:29-73
//   - stream/src/main/scala/org/apache/pekko/stream/impl/io/compression/ZstdCompressor.scala:42-114
//   - stream/src/main/scala/org/apache/pekko/stream/ZstdCompressionSettings.scala:37-44
//   - stream/src/main/scala/org/apache/pekko/stream/impl/io/compression/ZstdDictionaryImpl.scala:32-36
//
// Rust-specific abnormal transitions (owner 2026-12-10):
//   (1) the final block returned by finish() is emitted before the stage completes (pendingFinal),
//   (2) a stop with unflushed compressor state closes the native context exactly once,
//   (3) a pull delivered while the final block is being emitted never calls the compressor again.
module io_compression {
  pure val MAX_CHUNKS = 2

  // ZstdCompressionSettings.scala:37-44 — level and windowLog validation
  pure def zstdSettingsValid(level: int, windowLog: int, minLevel: int, maxLevel: int, minWindow: int, maxWindow: int): bool =
    level >= minLevel and level <= maxLevel and (windowLog == 0 or (windowLog >= minWindow and windowLog <= maxWindow))

  // ZstdDictionaryImpl.scala:32-36 — a dictionary slice must lie inside the dictionary
  pure def dictionarySliceValid(offset: int, sliceLength: int, dictSize: int): bool =
    offset >= 0 and sliceLength >= 0 and offset <= dictSize - sliceLength

  // GzipDecompressor.scala:47-54 — the header check rejects a bad magic or method
  pure def gzipHeaderAccepted(id1: int, id2: int, method: int): bool =
    id1 == 31 and id2 == 139 and method == 8

  // decoder phase: 0 = ReadHeaders, 1 = inflating, 2 = ReadTrailer
  type CompressionState = {
    encChunks: int,
    finishing: bool,
    pendingFinal: bool,
    finalEmitted: bool,
    encCompleted: bool,
    encStopped: bool,
    ctxCloses: int,
    dictCloses: int,
    compressAfterFinish: bool,
    decPhase: int,
    deflateMode: bool,
    decStarted: bool,
    decAcceptFinish: bool,
    decOutput: int,
    memberOutput: int,
    decUpstreamClosed: bool,
    decCompleted: bool,
    decFailed: bool,
    headerRejected: bool,
  }

  var st: CompressionState

  val encTerminal: bool = st.encCompleted or st.encStopped
  val decTerminal: bool = st.decCompleted or st.decFailed

  action init: bool = st' = {
    encChunks: 0, finishing: false, pendingFinal: false, finalEmitted: false, encCompleted: false,
    encStopped: false, ctxCloses: 0, dictCloses: 0, compressAfterFinish: false,
    decPhase: 0, deflateMode: false, decStarted: false, decAcceptFinish: true, decOutput: 0, memberOutput: 0, decUpstreamClosed: false,
    decCompleted: false, decFailed: false, headerRejected: false,
  }

  // CompressionUtils.scala:39-48 — compress (or compressAndFlush) one element
  action encPush: bool = all {
    not(encTerminal), not(st.finishing), st.encChunks < MAX_CHUNKS,
    st' = { ...st, encChunks: st.encChunks + 1 },
  }

  // CompressionUtils.scala:52-56 — finish() runs once; its output is emitted before completion
  action encUpstreamFinish: bool = all {
    not(encTerminal), not(st.finishing),
    st' = { ...st, finishing: true, pendingFinal: true },
  }

  // CompressionUtils.scala:54-55 — the emit of the final block completes the stage afterwards
  action encEmitFinal: bool = all {
    not(encTerminal), st.pendingFinal,
    st' = { ...st, pendingFinal: false, finalEmitted: true, encCompleted: true },
  }

  // Rust (3): a pull while the final block is pending does not call the compressor
  action encReentrantPull: bool = all {
    not(encTerminal), st.pendingFinal,
    st' = st,
  }

  // CompressionUtils.scala:58, ZstdCompressor.scala:112-114 — postStop closes the context
  // and the dictionary; Rust (2): also on cancel with pending output
  action encStop: bool = all {
    not(st.encStopped),
    st' = { ...st, encStopped: true, pendingFinal: false,
            ctxCloses: if (st.ctxCloses == 0) 1 else st.ctxCloses,
            dictCloses: if (st.dictCloses == 0) 1 else st.dictCloses },
  }

  // ZstdCompressor.scala:53-62, 92-100 — a failed setup closes what it opened, once
  action encSetupFails: bool = all {
    st.encChunks == 0, not(st.finishing), not(st.encStopped), st.ctxCloses == 0,
    st' = { ...st, encStopped: true, ctxCloses: 1, dictCloses: 1 },
  }

  // DeflateDecompressor.scala:28-38 — the deflate decoder has no header or trailer and starts inflating
  action selectDeflate: bool = all {
    not(decTerminal), not(st.decStarted), not(st.decUpstreamClosed),
    st' = { ...st, deflateMode: true, decStarted: true, decPhase: 1 },
  }

  // GzipDecompressor.scala:44-58 — a valid header starts inflating and refuses upstream finish
  action decHeaderOk: bool = all {
    not(decTerminal), not(st.deflateMode), st.decPhase == 0,
    st' = { ...st, decPhase: 1, decAcceptFinish: false, memberOutput: 0, decStarted: true },
  }

  // GzipDecompressor.scala:47-54, DeflateSpec "throw early if header is corrupt"
  action decHeaderCorrupt: bool = all {
    not(decTerminal), not(st.deflateMode), st.decPhase == 0, st.decAcceptFinish,
    st' = { ...st, decFailed: true, headerRejected: true, decStarted: true },
  }

  // DeflateDecompressorBase.scala:51-54 — inflated bytes are emitted and the step repeats
  action decInflateChunk: bool = all {
    not(decTerminal), st.decPhase == 1, st.decOutput < MAX_CHUNKS,
    st' = { ...st, decOutput: st.decOutput + 1, memberOutput: st.memberOutput + 1 },
  }

  // DeflateDecompressorBase.scala:53-56 — the inflater finished: read the trailer next
  action decInflateEnd: bool = all {
    not(decTerminal), not(st.deflateMode), st.decPhase == 1,
    st' = { ...st, decPhase: 2 },
  }

  // GzipDecompressor.scala:65-72 — a valid trailer returns to ReadHeaders (concatenated members)
  action decTrailerOk: bool = all {
    not(decTerminal), st.decPhase == 2,
    st' = { ...st, decPhase: 0, decAcceptFinish: true, memberOutput: 0 },
  }

  action decTrailerCorrupt: bool = all {
    not(decTerminal), st.decPhase == 2,
    st' = { ...st, decFailed: true },
  }

  // ByteStringParser.scala:97-103, GzipDecompressor.scala:37-38 — gzip completes only on a
  // member boundary, otherwise "Truncated GZIP stream"; DeflateDecompressor.scala:31-33 — deflate
  // completes on truncation
  action decUpstreamFinish: bool = all {
    not(decTerminal), not(st.decUpstreamClosed),
    if (st.deflateMode or (st.decAcceptFinish and st.decPhase == 0))
      st' = { ...st, decUpstreamClosed: true, decCompleted: true }
    else
      st' = { ...st, decUpstreamClosed: true, decFailed: true },
  }

  action idle: bool = st' = st

  action step: bool = any {
    encPush,
    encUpstreamFinish,
    encEmitFinal,
    encReentrantPull,
    encStop,
    encSetupFails,
    selectDeflate,
    decHeaderOk,
    decHeaderCorrupt,
    decInflateChunk,
    decInflateEnd,
    decTrailerOk,
    decTrailerCorrupt,
    decUpstreamFinish,
    idle,
  }

  // --- Invariants ---
  val nativeContextClosedAtMostOnce = st.ctxCloses <= 1 and st.dictCloses <= 1
  val stopReleasesNativeContext = st.encStopped implies (st.ctxCloses == 1 and st.dictCloses == 1)
  val finalBlockBeforeCompletion = st.encCompleted implies (st.finalEmitted and not(st.pendingFinal))
  val noCompressAfterFinish = not(st.compressAfterFinish)
  val decoderCompletesOnMemberBoundary = (st.decCompleted and not(st.deflateMode)) implies (st.decPhase == 0 and st.decAcceptFinish)
  val deflateTruncationCompletes = (st.deflateMode and st.decUpstreamClosed) implies st.decCompleted
  val corruptHeaderFailsEarly = st.headerRejected implies (st.decFailed and st.memberOutput == 0)

  val invariant = and {
    nativeContextClosedAtMostOnce,
    stopReleasesNativeContext,
    finalBlockBeforeCompletion,
    noCompressAfterFinish,
    decoderCompletesOnMemberBoundary,
    deflateTruncationCompletes,
    corruptHeaderFailsEarly,
  }

  // --- Negative-control bug actions ---
  action bugDoubleCloseContext: bool = all {
    st.encStopped,
    st' = { ...st, ctxCloses: st.ctxCloses + 1 },
  }

  action bugStopLeaksContext: bool = all {
    not(st.encStopped),
    st' = { ...st, encStopped: true, pendingFinal: false },
  }

  action bugCompleteBeforeFinalBlock: bool = all {
    not(encTerminal), st.pendingFinal,
    st' = { ...st, encCompleted: true },
  }

  action bugCompressOnReentrantPull: bool = all {
    not(encTerminal), st.pendingFinal,
    st' = { ...st, encChunks: st.encChunks + 1, compressAfterFinish: true },
  }

  action bugCompleteTruncatedMember: bool = all {
    not(decTerminal), st.decPhase != 0,
    st' = { ...st, decUpstreamClosed: true, decCompleted: true },
  }

  action bugInflateBeforeHeaderCheck: bool = all {
    not(decTerminal), st.decPhase == 0,
    st' = { ...st, decOutput: st.decOutput + 1, memberOutput: st.memberOutput + 1, decFailed: true, headerRejected: true },
  }

  action bugDeflateFailsOnTruncation: bool = all {
    not(decTerminal), st.deflateMode, not(st.decUpstreamClosed),
    st' = { ...st, decUpstreamClosed: true, decFailed: true },
  }

  action mutantStep: bool = any { step, bugCompleteTruncatedMember }

  // --- Positive witness runs ---
  run compressFinishEmitsFinalBlockTest =
    init
      .then(encPush)
      .then(encPush)
      .then(encUpstreamFinish)
      .then(encReentrantPull)
      .then(encEmitFinal)
      .then(encStop)
      .expect(and {
        invariant,
        st.encCompleted,
        st.ctxCloses == 1,
        zstdSettingsValid(3, 0, -131072, 22, 10, 31),
        not(zstdSettingsValid(23, 0, -131072, 22, 10, 31)),
        not(zstdSettingsValid(3, 9, -131072, 22, 10, 31)),
      })

  run cancelWithPendingFinalClosesOnceTest =
    init
      .then(encPush)
      .then(encUpstreamFinish)
      .then(encStop)
      .expect(and { invariant, st.encStopped, not(st.encCompleted), st.ctxCloses == 1 })

  run zstdSetupFailureClosesContextTest =
    init
      .then(encSetupFails)
      .expect(and {
        invariant,
        st.ctxCloses == 1,
        st.dictCloses == 1,
        dictionarySliceValid(0, 4, 4),
        not(dictionarySliceValid(1, 4, 4)),
        not(dictionarySliceValid(-1, 1, 4)),
      })

  run gzipConcatenatedMembersTest =
    init
      .then(decHeaderOk)
      .then(decInflateChunk)
      .then(decInflateEnd)
      .then(decTrailerOk)
      .then(decHeaderOk)
      .then(decInflateChunk)
      .then(decInflateEnd)
      .then(decTrailerOk)
      .then(decUpstreamFinish)
      .expect(and {
        invariant,
        st.decCompleted,
        st.decOutput == 2,
        gzipHeaderAccepted(31, 139, 8),
        not(gzipHeaderAccepted(31, 139, 7)),
      })

  run gzipTruncatedInputFailsTest =
    init
      .then(decHeaderOk)
      .then(decInflateChunk)
      .then(decInflateEnd)
      .then(decUpstreamFinish)
      .expect(and { invariant, st.decFailed, not(st.decCompleted) })

  run deflateTruncationCompletesTest =
    init
      .then(selectDeflate)
      .then(decInflateChunk)
      .then(decUpstreamFinish)
      .expect(and { invariant, st.decCompleted, not(st.decFailed) })

  run corruptHeaderFailsEarlyTest =
    init
      .then(decHeaderCorrupt)
      .expect(and { invariant, st.decFailed, st.decOutput == 0 })

  run corruptTrailerFailsTest =
    init
      .then(decHeaderOk)
      .then(decInflateEnd)
      .then(decTrailerCorrupt)
      .expect(and { invariant, st.decFailed })

  // --- Negative-control runs ---
  run bugDoubleCloseContextTest =
    init
      .then(encStop)
      .then(bugDoubleCloseContext)
      .expect(not(nativeContextClosedAtMostOnce) and not(invariant))

  run bugStopLeaksContextTest =
    init
      .then(encPush)
      .then(bugStopLeaksContext)
      .expect(not(stopReleasesNativeContext) and not(invariant))

  run bugCompleteBeforeFinalBlockTest =
    init
      .then(encUpstreamFinish)
      .then(bugCompleteBeforeFinalBlock)
      .expect(not(finalBlockBeforeCompletion) and not(invariant))

  run bugCompressOnReentrantPullTest =
    init
      .then(encUpstreamFinish)
      .then(bugCompressOnReentrantPull)
      .expect(not(noCompressAfterFinish) and not(invariant))

  run bugCompleteTruncatedMemberTest =
    init
      .then(decHeaderOk)
      .then(decInflateChunk)
      .then(bugCompleteTruncatedMember)
      .expect(not(decoderCompletesOnMemberBoundary) and not(invariant))

  run bugInflateBeforeHeaderCheckTest =
    init
      .then(bugInflateBeforeHeaderCheck)
      .expect(not(corruptHeaderFailsEarly) and not(invariant))

  run bugDeflateFailsOnTruncationTest =
    init
      .then(selectDeflate)
      .then(decInflateChunk)
      .then(bugDeflateFailsOnTruncation)
      .expect(not(deflateTruncationCompletes) and not(invariant))
}
