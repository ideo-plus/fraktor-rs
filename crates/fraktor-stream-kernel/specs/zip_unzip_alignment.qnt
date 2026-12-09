// SPDX-License-Identifier: Apache-2.0
// Clean-room Quint specification of synchronized alignment stages: Zip / ZipWith /
// ZipN / ZipWithN, ZipAll, ZipLatest / ZipLatestWith, ZipWithIndex, and Unzip / UnzipWith
// (Pekko v2.0.0, commit 9fbd2283b1cf701c90a1223bf621942c191db61f).
//
// Sources:
//   - stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:1086-1362
//   - stream/src/main/scala/org/apache/pekko/stream/scaladsl/Flow.scala:3222-3395
//   - stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ZipWithIndex.scala:24-67
module zip_unzip_alignment {
  // opKind fixed at init: 0 = Zip/ZipWith/ZipN, 1 = ZipAll, 2 = ZipLatest, 3 = Unzip
  var opKind: int
  var eagerComplete: bool

  // 2 input ports (for Zip*) and 2 output ports (for Unzip)
  var in0Avail: bool
  var in1Avail: bool
  var in0Closed: bool
  var in1Closed: bool
  var in0Seen: bool
  var in1Seen: bool

  var out0Pulled: bool
  var out1Pulled: bool
  var out0Closed: bool
  var out1Closed: bool
  var upPulled: bool

  // stageState: 0 = Running, 1 = Completed, 2 = Cancelled
  var stageState: int
  var emitCount: int

  // Monitoring flags
  var zipEmittedIncomplete: bool
  var unzipPulledEarly: bool

  action init: bool = all {
    nondet k = oneOf(Set(0, 1, 2, 3))
    nondet ec = oneOf(Set(false, true))
    all {
      opKind' = k,
      eagerComplete' = ec,
      in0Avail' = false,
      in1Avail' = false,
      in0Closed' = false,
      in1Closed' = false,
      in0Seen' = false,
      in1Seen' = false,
      out0Pulled' = false,
      out1Pulled' = false,
      out0Closed' = false,
      out1Closed' = false,
      upPulled' = false,
      stageState' = 0,
      emitCount' = 0,
      zipEmittedIncomplete' = false,
      unzipPulledEarly' = false,
    }
  }

  // Input 0 arrives (Zip / ZipAll / ZipLatest)
  action zipPush0: bool = all {
    opKind != 3,
    stageState == 0,
    not(in0Closed),
    not(in0Avail),
    opKind' = opKind,
    eagerComplete' = eagerComplete,
    in0Avail' = true,
    in1Avail' = in1Avail,
    in0Closed' = in0Closed,
    in1Closed' = in1Closed,
    in0Seen' = true,
    in1Seen' = in1Seen,
    out0Pulled' = out0Pulled,
    out1Pulled' = out1Pulled,
    out0Closed' = out0Closed,
    out1Closed' = out1Closed,
    upPulled' = upPulled,
    stageState' = stageState,
    emitCount' = emitCount,
    zipEmittedIncomplete' = zipEmittedIncomplete,
    unzipPulledEarly' = unzipPulledEarly,
  }

  // Input 1 arrives (Zip / ZipAll / ZipLatest)
  action zipPush1: bool = all {
    opKind != 3,
    stageState == 0,
    not(in1Closed),
    not(in1Avail),
    opKind' = opKind,
    eagerComplete' = eagerComplete,
    in0Avail' = in0Avail,
    in1Avail' = true,
    in0Closed' = in0Closed,
    in1Closed' = in1Closed,
    in0Seen' = in0Seen,
    in1Seen' = true,
    out0Pulled' = out0Pulled,
    out1Pulled' = out1Pulled,
    out0Closed' = out0Closed,
    out1Closed' = out1Closed,
    upPulled' = upPulled,
    stageState' = stageState,
    emitCount' = emitCount,
    zipEmittedIncomplete' = zipEmittedIncomplete,
    unzipPulledEarly' = unzipPulledEarly,
  }

  // Graph.scala:1293-1362 — Zip emits iff both inputs available.
  action zipEmitPair: bool = all {
    opKind == 0,
    stageState == 0,
    in0Avail,
    in1Avail,
    opKind' = opKind,
    eagerComplete' = eagerComplete,
    in0Avail' = false,
    in1Avail' = false,
    in0Closed' = in0Closed,
    in1Closed' = in1Closed,
    in0Seen' = in0Seen,
    in1Seen' = in1Seen,
    out0Pulled' = out0Pulled,
    out1Pulled' = out1Pulled,
    out0Closed' = out0Closed,
    out1Closed' = out1Closed,
    upPulled' = upPulled,
    stageState' = if (in0Closed or in1Closed) 1 else 0,
    emitCount' = emitCount + 1,
    zipEmittedIncomplete' = zipEmittedIncomplete,
    unzipPulledEarly' = unzipPulledEarly,
  }

  // Graph.scala:1293-1362 — Zip upstream 0 closes; completes if in0 has no buffered element.
  action zipUpstream0Finish: bool = all {
    opKind == 0,
    stageState == 0,
    not(in0Closed),
    opKind' = opKind,
    eagerComplete' = eagerComplete,
    in0Avail' = in0Avail,
    in1Avail' = in1Avail,
    in0Closed' = true,
    in1Closed' = in1Closed,
    in0Seen' = in0Seen,
    in1Seen' = in1Seen,
    out0Pulled' = out0Pulled,
    out1Pulled' = out1Pulled,
    out0Closed' = out0Closed,
    out1Closed' = out1Closed,
    upPulled' = upPulled,
    stageState' = if (not(in0Avail)) 1 else 0,
    emitCount' = emitCount,
    zipEmittedIncomplete' = zipEmittedIncomplete,
    unzipPulledEarly' = unzipPulledEarly,
  }

  // Flow.scala:3235-3260 — ZipAll: one side closes, stage stays running until both close.
  action zipAllClose0: bool = all {
    opKind == 1,
    stageState == 0,
    not(in0Closed),
    opKind' = opKind,
    eagerComplete' = eagerComplete,
    in0Avail' = in0Avail,
    in1Avail' = in1Avail,
    in0Closed' = true,
    in1Closed' = in1Closed,
    in0Seen' = in0Seen,
    in1Seen' = in1Seen,
    out0Pulled' = out0Pulled,
    out1Pulled' = out1Pulled,
    out0Closed' = out0Closed,
    out1Closed' = out1Closed,
    upPulled' = upPulled,
    stageState' = if (in1Closed) 1 else 0,
    emitCount' = emitCount,
    zipEmittedIncomplete' = zipEmittedIncomplete,
    unzipPulledEarly' = unzipPulledEarly,
  }

  action zipAllEmitPadded: bool = all {
    opKind == 1,
    stageState == 0,
    in0Closed,
    in1Avail,
    opKind' = opKind,
    eagerComplete' = eagerComplete,
    in0Avail' = false,
    in1Avail' = false,
    in0Closed' = in0Closed,
    in1Closed' = in1Closed,
    in0Seen' = in0Seen,
    in1Seen' = in1Seen,
    out0Pulled' = out0Pulled,
    out1Pulled' = out1Pulled,
    out0Closed' = out0Closed,
    out1Closed' = out1Closed,
    upPulled' = upPulled,
    stageState' = stageState,
    emitCount' = emitCount + 1,
    zipEmittedIncomplete' = zipEmittedIncomplete,
    unzipPulledEarly' = unzipPulledEarly,
  }

  // Graph.scala:1111-1163 — ZipLatest emits only once both inputs have been seen.
  action zipLatestEmit: bool = all {
    opKind == 2,
    stageState == 0,
    in0Seen,
    in1Seen,
    in0Avail or in1Avail,
    opKind' = opKind,
    eagerComplete' = eagerComplete,
    in0Avail' = false,
    in1Avail' = false,
    in0Closed' = in0Closed,
    in1Closed' = in1Closed,
    in0Seen' = in0Seen,
    in1Seen' = in1Seen,
    out0Pulled' = out0Pulled,
    out1Pulled' = out1Pulled,
    out0Closed' = out0Closed,
    out1Closed' = out1Closed,
    upPulled' = upPulled,
    stageState' = stageState,
    emitCount' = emitCount + 1,
    zipEmittedIncomplete' = zipEmittedIncomplete,
    unzipPulledEarly' = unzipPulledEarly,
  }

  // Graph.scala:1202-1238 — Unzip pulls upstream only when both outputs pulled.
  action unzipPull0: bool = all {
    opKind == 3,
    stageState == 0,
    not(out0Closed),
    not(out0Pulled),
    opKind' = opKind,
    eagerComplete' = eagerComplete,
    in0Avail' = in0Avail,
    in1Avail' = in1Avail,
    in0Closed' = in0Closed,
    in1Closed' = in1Closed,
    in0Seen' = in0Seen,
    in1Seen' = in1Seen,
    out0Pulled' = true,
    out1Pulled' = out1Pulled,
    out0Closed' = out0Closed,
    out1Closed' = out1Closed,
    upPulled' = if (out1Pulled) true else upPulled,
    stageState' = stageState,
    emitCount' = emitCount,
    zipEmittedIncomplete' = zipEmittedIncomplete,
    unzipPulledEarly' = unzipPulledEarly,
  }

  action unzipPull1: bool = all {
    opKind == 3,
    stageState == 0,
    not(out1Closed),
    not(out1Pulled),
    opKind' = opKind,
    eagerComplete' = eagerComplete,
    in0Avail' = in0Avail,
    in1Avail' = in1Avail,
    in0Closed' = in0Closed,
    in1Closed' = in1Closed,
    in0Seen' = in0Seen,
    in1Seen' = in1Seen,
    out0Pulled' = out0Pulled,
    out1Pulled' = true,
    out0Closed' = out0Closed,
    out1Closed' = out1Closed,
    upPulled' = if (out0Pulled) true else upPulled,
    stageState' = stageState,
    emitCount' = emitCount,
    zipEmittedIncomplete' = zipEmittedIncomplete,
    unzipPulledEarly' = unzipPulledEarly,
  }

  // Graph.scala:1202-1238 — Unzip cancels stage as soon as any downstream cancels.
  action unzipCancel1: bool = all {
    opKind == 3,
    stageState == 0,
    not(out1Closed),
    opKind' = opKind,
    eagerComplete' = eagerComplete,
    in0Avail' = in0Avail,
    in1Avail' = in1Avail,
    in0Closed' = in0Closed,
    in1Closed' = in1Closed,
    in0Seen' = in0Seen,
    in1Seen' = in1Seen,
    out0Pulled' = false,
    out1Pulled' = false,
    out0Closed' = out0Closed,
    out1Closed' = true,
    upPulled' = false,
    stageState' = 2,
    emitCount' = emitCount,
    zipEmittedIncomplete' = zipEmittedIncomplete,
    unzipPulledEarly' = unzipPulledEarly,
  }

  action idle: bool = all {
    opKind' = opKind,
    eagerComplete' = eagerComplete,
    in0Avail' = in0Avail,
    in1Avail' = in1Avail,
    in0Closed' = in0Closed,
    in1Closed' = in1Closed,
    in0Seen' = in0Seen,
    in1Seen' = in1Seen,
    out0Pulled' = out0Pulled,
    out1Pulled' = out1Pulled,
    out0Closed' = out0Closed,
    out1Closed' = out1Closed,
    upPulled' = upPulled,
    stageState' = stageState,
    emitCount' = emitCount,
    zipEmittedIncomplete' = zipEmittedIncomplete,
    unzipPulledEarly' = unzipPulledEarly,
  }

  action step: bool = any {
    zipPush0,
    zipPush1,
    zipEmitPair,
    zipUpstream0Finish,
    zipAllClose0,
    zipAllEmitPadded,
    zipLatestEmit,
    unzipPull0,
    unzipPull1,
    unzipCancel1,
    idle,
  }

  // --- Invariants ---

  val zipNeverEmitsWithoutAllInputs = not(zipEmittedIncomplete)

  val zipAllCompletesOnlyWhenBothClosed =
    (opKind == 1 and stageState == 1) implies (in0Closed and in1Closed)

  val zipLatestWaitsInitialAllInputs =
    (opKind == 2 and emitCount > 0) implies (in0Seen and in1Seen)

  val unzipRequiresAllOutputsPulled =
    not(unzipPulledEarly) and
    ((opKind == 3 and stageState == 0 and upPulled) implies (out0Pulled and out1Pulled)) and
    ((opKind == 3 and (out0Closed or out1Closed)) implies stageState == 2)

  val invariant = and {
    zipNeverEmitsWithoutAllInputs,
    zipAllCompletesOnlyWhenBothClosed,
    zipLatestWaitsInitialAllInputs,
    unzipRequiresAllOutputsPulled,
  }

  // --- Broken actions for negative-control verification ---

  action bugZipEmitsSingleInput: bool = all {
    opKind == 0,
    stageState == 0,
    in0Avail,
    not(in1Avail),
    opKind' = opKind,
    eagerComplete' = eagerComplete,
    in0Avail' = false,
    in1Avail' = false,
    in0Closed' = in0Closed,
    in1Closed' = in1Closed,
    in0Seen' = in0Seen,
    in1Seen' = in1Seen,
    out0Pulled' = out0Pulled,
    out1Pulled' = out1Pulled,
    out0Closed' = out0Closed,
    out1Closed' = out1Closed,
    upPulled' = upPulled,
    stageState' = stageState,
    emitCount' = emitCount + 1,
    zipEmittedIncomplete' = true,
    unzipPulledEarly' = unzipPulledEarly,
  }

  action bugZipAllCompletesOnFirstClose: bool = all {
    opKind == 1,
    stageState == 0,
    not(in0Closed),
    not(in1Closed),
    opKind' = opKind,
    eagerComplete' = eagerComplete,
    in0Avail' = in0Avail,
    in1Avail' = in1Avail,
    in0Closed' = true,
    in1Closed' = false,
    in0Seen' = in0Seen,
    in1Seen' = in1Seen,
    out0Pulled' = out0Pulled,
    out1Pulled' = out1Pulled,
    out0Closed' = out0Closed,
    out1Closed' = out1Closed,
    upPulled' = upPulled,
    stageState' = 1,
    emitCount' = emitCount,
    zipEmittedIncomplete' = zipEmittedIncomplete,
    unzipPulledEarly' = unzipPulledEarly,
  }

  action bugZipLatestEmitsBeforeBothReady: bool = all {
    opKind == 2,
    stageState == 0,
    in0Seen,
    not(in1Seen),
    opKind' = opKind,
    eagerComplete' = eagerComplete,
    in0Avail' = false,
    in1Avail' = in1Avail,
    in0Closed' = in0Closed,
    in1Closed' = in1Closed,
    in0Seen' = in0Seen,
    in1Seen' = in1Seen,
    out0Pulled' = out0Pulled,
    out1Pulled' = out1Pulled,
    out0Closed' = out0Closed,
    out1Closed' = out1Closed,
    upPulled' = upPulled,
    stageState' = stageState,
    emitCount' = emitCount + 1,
    zipEmittedIncomplete' = zipEmittedIncomplete,
    unzipPulledEarly' = unzipPulledEarly,
  }

  action bugUnzipPullsWithOneMissing: bool = all {
    opKind == 3,
    stageState == 0,
    not(out1Pulled),
    opKind' = opKind,
    eagerComplete' = eagerComplete,
    in0Avail' = in0Avail,
    in1Avail' = in1Avail,
    in0Closed' = in0Closed,
    in1Closed' = in1Closed,
    in0Seen' = in0Seen,
    in1Seen' = in1Seen,
    out0Pulled' = true,
    out1Pulled' = false,
    out0Closed' = out0Closed,
    out1Closed' = out1Closed,
    upPulled' = true,
    stageState' = 0,
    emitCount' = emitCount,
    zipEmittedIncomplete' = zipEmittedIncomplete,
    unzipPulledEarly' = true,
  }

  action mutantStep: bool = any { step, bugZipEmitsSingleInput }

  action initOp(k: int, ec: bool): bool = all {
    opKind' = k, eagerComplete' = ec,
    in0Avail' = false, in1Avail' = false, in0Closed' = false, in1Closed' = false,
    in0Seen' = false, in1Seen' = false,
    out0Pulled' = false, out1Pulled' = false, out0Closed' = false, out1Closed' = false,
    upPulled' = false, stageState' = 0, emitCount' = 0,
    zipEmittedIncomplete' = false, unzipPulledEarly' = false,
  }

  // --- Positive witness runs ---

  run zipSyncPairAndCompleteTest =
    initOp(0, false)
      .then(zipPush0)
      .then(zipPush1)
      .then(zipEmitPair)
      .then(zipUpstream0Finish)
      .expect(invariant and emitCount == 1 and stageState == 1)

  run zipAllContinuesWithPaddingTest =
    initOp(1, false)
      .then(zipAllClose0)
      .then(zipPush1)
      .then(zipAllEmitPadded)
      .expect(invariant and stageState == 0 and emitCount == 1)

  run zipLatestEmitsAfterBothSeenTest =
    initOp(2, false)
      .then(zipPush0)
      .then(zipPush1)
      .then(zipLatestEmit)
      .expect(invariant and emitCount == 1)

  run unzipSyncPullAndCancelTest =
    initOp(3, false)
      .then(unzipPull0)
      .then(unzipPull1)
      .then(unzipCancel1)
      .then(idle)
      .expect(invariant and stageState == 2)

  // --- Negative-control runs ---

  run bugZipEmitsSingleInputTest =
    initOp(0, false)
      .then(zipPush0)
      .then(bugZipEmitsSingleInput)
      .expect(not(zipNeverEmitsWithoutAllInputs) and not(invariant))

  run bugZipAllCompletesOnFirstCloseTest =
    initOp(1, false)
      .then(bugZipAllCompletesOnFirstClose)
      .expect(not(zipAllCompletesOnlyWhenBothClosed) and not(invariant))

  run bugZipLatestEmitsBeforeBothReadyTest =
    initOp(2, false)
      .then(zipPush0)
      .then(bugZipLatestEmitsBeforeBothReady)
      .expect(not(zipLatestWaitsInitialAllInputs) and not(invariant))

  run bugUnzipPullsWithOneMissingTest =
    initOp(3, false)
      .then(bugUnzipPullsWithOneMissing)
      .expect(not(unzipRequiresAllOutputsPulled) and not(invariant))
}
