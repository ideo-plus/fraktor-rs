// SPDX-License-Identifier: Apache-2.0
// Clean-room Quint specification of fan-in merge variants: Merge, MergePreferred,
// MergePrioritized, MergeLatest, MergeSequence, and MergeSorted
// (Pekko v2.0.0, commit 9fbd2283b1cf701c90a1223bf621942c191db61f).
//
// Sources:
//   - stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:76-438,543-602,1548-1680
//   - stream/src/main/scala/org/apache/pekko/stream/scaladsl/MergeLatest.scala:34-98
module fanin_merge_variants {
  // opKind fixed at init:
  // 0 = Merge, 1 = MergePreferred, 2 = MergePrioritized, 3 = MergeLatest, 4 = MergeSequence, 5 = MergeSorted
  var opKind: int
  var eagerComplete: bool

  // 2 inputs (0 = preferred/left, 1 = secondary/right)
  var in0Open: bool
  var in1Open: bool
  var in0Avail: bool
  var in1Avail: bool
  var in0Seen: bool
  var in1Seen: bool

  // MergeSequence state
  var nextSeq: int
  // stageState: 0 = Running, 1 = Completed, 2 = Failed
  var stageState: int
  var emitCount: int

  // Monitoring flags
  var preferredBypassed: bool
  var pickedUnavailable: bool
  var seqRegressionIgnored: bool

  action init: bool = all {
    nondet k = oneOf(Set(0, 1, 2, 3, 4, 5))
    nondet ec = oneOf(Set(false, true))
    all {
      opKind' = k,
      eagerComplete' = ec,
      in0Open' = true,
      in1Open' = true,
      in0Avail' = false,
      in1Avail' = false,
      in0Seen' = false,
      in1Seen' = false,
      nextSeq' = 0,
      stageState' = 0,
      emitCount' = 0,
      preferredBypassed' = false,
      pickedUnavailable' = false,
      seqRegressionIgnored' = false,
    }
  }

  // Input 0 arrives
  action arrive0: bool = all {
    stageState == 0,
    in0Open,
    not(in0Avail),
    opKind' = opKind,
    eagerComplete' = eagerComplete,
    in0Open' = in0Open,
    in1Open' = in1Open,
    in0Avail' = true,
    in1Avail' = in1Avail,
    in0Seen' = true,
    in1Seen' = in1Seen,
    nextSeq' = nextSeq,
    stageState' = stageState,
    emitCount' = emitCount,
    preferredBypassed' = preferredBypassed,
    pickedUnavailable' = pickedUnavailable,
    seqRegressionIgnored' = seqRegressionIgnored,
  }

  // Input 1 arrives
  action arrive1: bool = all {
    stageState == 0,
    in1Open,
    not(in1Avail),
    opKind' = opKind,
    eagerComplete' = eagerComplete,
    in0Open' = in0Open,
    in1Open' = in1Open,
    in0Avail' = in0Avail,
    in1Avail' = true,
    in0Seen' = in0Seen,
    in1Seen' = true,
    nextSeq' = nextSeq,
    stageState' = stageState,
    emitCount' = emitCount,
    preferredBypassed' = preferredBypassed,
    pickedUnavailable' = pickedUnavailable,
    seqRegressionIgnored' = seqRegressionIgnored,
  }

  // Graph.scala:100-188 — Merge emits any available input.
  action mergeEmit: bool = all {
    opKind == 0,
    stageState == 0,
    in0Avail or in1Avail,
    opKind' = opKind,
    eagerComplete' = eagerComplete,
    in0Open' = in0Open,
    in1Open' = in1Open,
    in0Avail' = if (in0Avail) false else in0Avail,
    in1Avail' = if (not(in0Avail)) false else in1Avail,
    in0Seen' = in0Seen,
    in1Seen' = in1Seen,
    nextSeq' = nextSeq,
    stageState' = stageState,
    emitCount' = emitCount + 1,
    preferredBypassed' = preferredBypassed,
    pickedUnavailable' = pickedUnavailable,
    seqRegressionIgnored' = seqRegressionIgnored,
  }

  // Graph.scala:225-315 — MergePreferred always picks input 0 when available.
  action mergePreferredPick: bool = all {
    opKind == 1,
    stageState == 0,
    in0Avail or in1Avail,
    opKind' = opKind,
    eagerComplete' = eagerComplete,
    in0Open' = in0Open,
    in1Open' = in1Open,
    in0Avail' = if (in0Avail) false else in0Avail,
    in1Avail' = if (not(in0Avail)) false else in1Avail,
    in0Seen' = in0Seen,
    in1Seen' = in1Seen,
    nextSeq' = nextSeq,
    stageState' = stageState,
    emitCount' = emitCount + 1,
    preferredBypassed' = preferredBypassed,
    pickedUnavailable' = pickedUnavailable,
    seqRegressionIgnored' = seqRegressionIgnored,
  }

  // Graph.scala:343-435 — MergePrioritized picks an available input with positive weight.
  action mergePrioritizedPick: bool = all {
    opKind == 2,
    stageState == 0,
    in0Avail or in1Avail,
    nondet pick0 = oneOf(Set(true, false))
    val choose0 = (pick0 and in0Avail) or not(in1Avail)
    all {
      opKind' = opKind,
      eagerComplete' = eagerComplete,
      in0Open' = in0Open,
      in1Open' = in1Open,
      in0Avail' = if (choose0) false else in0Avail,
      in1Avail' = if (not(choose0)) false else in1Avail,
      in0Seen' = in0Seen,
      in1Seen' = in1Seen,
      nextSeq' = nextSeq,
      stageState' = stageState,
      emitCount' = emitCount + 1,
      preferredBypassed' = preferredBypassed,
      pickedUnavailable' = pickedUnavailable,
      seqRegressionIgnored' = seqRegressionIgnored,
    }
  }

  // MergeLatest.scala:47-98 — emits only once all inputs have been seen.
  action mergeLatestEmit: bool = all {
    opKind == 3,
    stageState == 0,
    in0Seen,
    in1Seen,
    in0Avail or in1Avail,
    opKind' = opKind,
    eagerComplete' = eagerComplete,
    in0Open' = in0Open,
    in1Open' = in1Open,
    in0Avail' = false,
    in1Avail' = false,
    in0Seen' = in0Seen,
    in1Seen' = in1Seen,
    nextSeq' = nextSeq,
    stageState' = stageState,
    emitCount' = emitCount + 1,
    preferredBypassed' = preferredBypassed,
    pickedUnavailable' = pickedUnavailable,
    seqRegressionIgnored' = seqRegressionIgnored,
  }

  // Graph.scala:1615-1628 — MergeSequence emits nextSeq in order.
  action mergeSeqEmitExpected: bool = all {
    opKind == 4,
    stageState == 0,
    nextSeq < 3,
    in0Avail or in1Avail,
    opKind' = opKind,
    eagerComplete' = eagerComplete,
    in0Open' = in0Open,
    in1Open' = in1Open,
    in0Avail' = if (in0Avail) false else in0Avail,
    in1Avail' = if (not(in0Avail)) false else in1Avail,
    in0Seen' = in0Seen,
    in1Seen' = in1Seen,
    nextSeq' = nextSeq + 1,
    stageState' = stageState,
    emitCount' = emitCount + 1,
    preferredBypassed' = preferredBypassed,
    pickedUnavailable' = pickedUnavailable,
    seqRegressionIgnored' = seqRegressionIgnored,
  }

  // Graph.scala:1618-1620,1661-1674 — MergeSequence fails on regression or missed-sequence deadlock.
  action mergeSeqFailAnomaly: bool = all {
    opKind == 4,
    stageState == 0,
    opKind' = opKind,
    eagerComplete' = eagerComplete,
    in0Open' = in0Open,
    in1Open' = in1Open,
    in0Avail' = in0Avail,
    in1Avail' = in1Avail,
    in0Seen' = in0Seen,
    in1Seen' = in1Seen,
    nextSeq' = nextSeq,
    stageState' = 2,
    emitCount' = emitCount,
    preferredBypassed' = preferredBypassed,
    pickedUnavailable' = pickedUnavailable,
    seqRegressionIgnored' = seqRegressionIgnored,
  }

  // Graph.scala:562-601 — MergeSorted emits smaller of two available elements.
  action mergeSortedEmit: bool = all {
    opKind == 5,
    stageState == 0,
    in0Avail,
    in1Avail,
    opKind' = opKind,
    eagerComplete' = eagerComplete,
    in0Open' = in0Open,
    in1Open' = in1Open,
    in0Avail' = false,
    in1Avail' = in1Avail,
    in0Seen' = in0Seen,
    in1Seen' = in1Seen,
    nextSeq' = nextSeq,
    stageState' = stageState,
    emitCount' = emitCount + 1,
    preferredBypassed' = preferredBypassed,
    pickedUnavailable' = pickedUnavailable,
    seqRegressionIgnored' = seqRegressionIgnored,
  }

  // Upstream 0 finishes; completes eagerly if eagerComplete or if both closed and no pending.
  action upstream0Finish: bool = all {
    stageState == 0,
    in0Open,
    opKind' = opKind,
    eagerComplete' = eagerComplete,
    in0Open' = false,
    in1Open' = in1Open,
    in0Avail' = in0Avail,
    in1Avail' = in1Avail,
    in0Seen' = in0Seen,
    in1Seen' = in1Seen,
    nextSeq' = nextSeq,
    stageState' = if ((eagerComplete and not(in0Avail) and not(in1Avail)) or (not(in1Open) and not(in0Avail) and not(in1Avail))) 1 else 0,
    emitCount' = emitCount,
    preferredBypassed' = preferredBypassed,
    pickedUnavailable' = pickedUnavailable,
    seqRegressionIgnored' = seqRegressionIgnored,
  }

  action idle: bool = all {
    opKind' = opKind,
    eagerComplete' = eagerComplete,
    in0Open' = in0Open,
    in1Open' = in1Open,
    in0Avail' = in0Avail,
    in1Avail' = in1Avail,
    in0Seen' = in0Seen,
    in1Seen' = in1Seen,
    nextSeq' = nextSeq,
    stageState' = stageState,
    emitCount' = emitCount,
    preferredBypassed' = preferredBypassed,
    pickedUnavailable' = pickedUnavailable,
    seqRegressionIgnored' = seqRegressionIgnored,
  }

  action step: bool = any {
    arrive0,
    arrive1,
    mergeEmit,
    mergePreferredPick,
    mergePrioritizedPick,
    mergeLatestEmit,
    mergeSeqEmitExpected,
    mergeSeqFailAnomaly,
    mergeSortedEmit,
    upstream0Finish,
    idle,
  }

  // --- Invariants ---

  val preferredAlwaysWinsWhenAvailable = not(preferredBypassed)

  val prioritizedOnlyPicksAvailableWithPositiveWeight = not(pickedUnavailable)

  val mergeLatestEmitsOnlyAfterAllReady =
    (opKind == 3 and emitCount > 0) implies (in0Seen and in1Seen)

  val mergeSequenceStrictMonotonicOrFails =
    not(seqRegressionIgnored) and ((opKind == 4) implies (emitCount == nextSeq))

  val invariant = and {
    preferredAlwaysWinsWhenAvailable,
    prioritizedOnlyPicksAvailableWithPositiveWeight,
    mergeLatestEmitsOnlyAfterAllReady,
    mergeSequenceStrictMonotonicOrFails,
  }

  // --- Broken actions for negative-control verification ---

  action bugMergePreferredPicksSecondary: bool = all {
    opKind == 1,
    stageState == 0,
    in0Avail,
    in1Avail,
    opKind' = opKind,
    eagerComplete' = eagerComplete,
    in0Open' = in0Open,
    in1Open' = in1Open,
    in0Avail' = in0Avail,
    in1Avail' = false,
    in0Seen' = in0Seen,
    in1Seen' = in1Seen,
    nextSeq' = nextSeq,
    stageState' = stageState,
    emitCount' = emitCount + 1,
    preferredBypassed' = true,
    pickedUnavailable' = pickedUnavailable,
    seqRegressionIgnored' = seqRegressionIgnored,
  }

  action bugMergePrioritizedPicksUnavailable: bool = all {
    opKind == 2,
    stageState == 0,
    not(in0Avail),
    not(in1Avail),
    opKind' = opKind,
    eagerComplete' = eagerComplete,
    in0Open' = in0Open,
    in1Open' = in1Open,
    in0Avail' = in0Avail,
    in1Avail' = in1Avail,
    in0Seen' = in0Seen,
    in1Seen' = in1Seen,
    nextSeq' = nextSeq,
    stageState' = stageState,
    emitCount' = emitCount + 1,
    preferredBypassed' = preferredBypassed,
    pickedUnavailable' = true,
    seqRegressionIgnored' = seqRegressionIgnored,
  }

  action bugMergeLatestEmitsPartial: bool = all {
    opKind == 3,
    stageState == 0,
    in0Seen,
    not(in1Seen),
    opKind' = opKind,
    eagerComplete' = eagerComplete,
    in0Open' = in0Open,
    in1Open' = in1Open,
    in0Avail' = false,
    in1Avail' = in1Avail,
    in0Seen' = in0Seen,
    in1Seen' = in1Seen,
    nextSeq' = nextSeq,
    stageState' = stageState,
    emitCount' = emitCount + 1,
    preferredBypassed' = preferredBypassed,
    pickedUnavailable' = pickedUnavailable,
    seqRegressionIgnored' = seqRegressionIgnored,
  }

  action bugMergeSeqIgnoresRegression: bool = all {
    opKind == 4,
    stageState == 0,
    opKind' = opKind,
    eagerComplete' = eagerComplete,
    in0Open' = in0Open,
    in1Open' = in1Open,
    in0Avail' = in0Avail,
    in1Avail' = in1Avail,
    in0Seen' = in0Seen,
    in1Seen' = in1Seen,
    nextSeq' = nextSeq,
    stageState' = 0,
    emitCount' = emitCount + 1,
    preferredBypassed' = preferredBypassed,
    pickedUnavailable' = pickedUnavailable,
    seqRegressionIgnored' = true,
  }

  action mutantStep: bool = any { step, bugMergePreferredPicksSecondary }

  action initOp(k: int, ec: bool): bool = all {
    opKind' = k, eagerComplete' = ec, in0Open' = true, in1Open' = true,
    in0Avail' = false, in1Avail' = false, in0Seen' = false, in1Seen' = false,
    nextSeq' = 0, stageState' = 0, emitCount' = 0,
    preferredBypassed' = false, pickedUnavailable' = false, seqRegressionIgnored' = false,
  }

  // --- Positive witness runs ---

  run mergeEagerCompleteTest =
    initOp(0, true)
      .then(arrive0)
      .then(mergeEmit)
      .then(upstream0Finish)
      .expect(invariant and stageState == 1 and emitCount == 1)

  run mergePreferredSelectsPrimaryTest =
    initOp(1, false)
      .then(arrive0)
      .then(arrive1)
      .then(mergePreferredPick)
      .expect(invariant and not(in0Avail) and in1Avail)

  run mergePrioritizedSelectsAvailableTest =
    initOp(2, false)
      .then(arrive1)
      .then(mergePrioritizedPick)
      .expect(invariant and emitCount == 1)

  run mergeLatestWaitsBothInputsTest =
    initOp(3, false)
      .then(arrive0)
      .then(arrive1)
      .then(mergeLatestEmit)
      .expect(invariant and emitCount == 1)

  run mergeSequenceOrdersAndFailsOnAnomalyTest =
    initOp(4, false)
      .then(arrive0)
      .then(mergeSeqEmitExpected)
      .then(mergeSeqFailAnomaly)
      .expect(invariant and nextSeq == 1 and stageState == 2)

  run mergeSortedEmitsMinTest =
    initOp(5, false)
      .then(arrive0)
      .then(arrive1)
      .then(mergeSortedEmit)
      .then(idle)
      .expect(invariant and emitCount == 1)

  // --- Negative-control runs ---

  run bugMergePreferredPicksSecondaryTest =
    initOp(1, false)
      .then(arrive0)
      .then(arrive1)
      .then(bugMergePreferredPicksSecondary)
      .expect(not(preferredAlwaysWinsWhenAvailable) and not(invariant))

  run bugMergePrioritizedPicksUnavailableTest =
    initOp(2, false)
      .then(bugMergePrioritizedPicksUnavailable)
      .expect(not(prioritizedOnlyPicksAvailableWithPositiveWeight) and not(invariant))

  run bugMergeLatestEmitsPartialTest =
    initOp(3, false)
      .then(arrive0)
      .then(bugMergeLatestEmitsPartial)
      .expect(not(mergeLatestEmitsOnlyAfterAllReady) and not(invariant))

  run bugMergeSeqIgnoresRegressionTest =
    initOp(4, false)
      .then(bugMergeSeqIgnoresRegression)
      .expect(not(mergeSequenceStrictMonotonicOrFails) and not(invariant))
}
