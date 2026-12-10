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

// Quint specification of heterogeneous `BehaviorInterceptor[O, I]` and
// `Behavior.transformMessages` (`InterceptorImpl.scala:90-130, 210-246`).
//
// Models:
//   - Outer-to-inner message transformation and partial-function filtering (`unhandled`).
//   - Deduplication when the same `transformMessages` matcher is stacked initially or recursively.
//   - IllegalStateException panic when two different `transformMessages` matchers are stacked.
//   - Type-based bypass (`InterceptorImpl.receive:90-99`) when a message does not match `Outer`.
//   - Signal passthrough without message transformation.
module typed_behavior_interceptor {
  var alive: bool
  var conflictPanicked: bool
  var activeMatcherId: int
  var transformDepth: int
  var acceptsAny: bool
  var transformedCount: int
  var bypassedCount: int
  var unhandledCount: int
  var deliveredCount: int
  var signalCount: int
  var lastAction: str
  var lastOutcome: str
  var lastMessageMatchedOuter: bool
  var lastTransformIncremented: bool

  pure def decideMessageRouting(anyFlag: bool, typeMatches: bool): str =
    if (anyFlag or typeMatches) "Intercept" else "Bypass"

  pure def decideTransformIsSame(selfId: int, otherIsTransform: bool, otherId: int): str =
    if (not(otherIsTransform)) "NotTransform"
    else if (selfId == otherId) "SameTransform"
    else "TransformConflict"

  pure def decideTransformMatch(matched: bool): str =
    if (matched) "ForwardTransformed" else "Unhandled"

  action init = all {
    alive' = true,
    conflictPanicked' = false,
    activeMatcherId' = 1,
    transformDepth' = 1,
    acceptsAny' = false,
    transformedCount' = 0,
    bypassedCount' = 0,
    unhandledCount' = 0,
    deliveredCount' = 0,
    signalCount' = 0,
    lastAction' = "init",
    lastOutcome' = "Started",
    lastMessageMatchedOuter' = false,
    lastTransformIncremented' = false,
  }

  action wrapWithTransform(newMatcherId: int): bool = all {
    alive,
    not(conflictPanicked),
    val decision = decideTransformIsSame(newMatcherId, transformDepth > 0, activeMatcherId)
    if (decision == "SameTransform") all {
      alive' = alive,
      conflictPanicked' = false,
      activeMatcherId' = activeMatcherId,
      transformDepth' = transformDepth,
      acceptsAny' = acceptsAny,
      transformedCount' = transformedCount,
      bypassedCount' = bypassedCount,
      unhandledCount' = unhandledCount,
      deliveredCount' = deliveredCount,
      signalCount' = signalCount,
      lastAction' = "wrapSameTransform",
      lastOutcome' = "Deduplicated",
      lastMessageMatchedOuter' = false,
      lastTransformIncremented' = false,
    } else if (decision == "TransformConflict") all {
      alive' = false,
      conflictPanicked' = true,
      activeMatcherId' = activeMatcherId,
      transformDepth' = transformDepth,
      acceptsAny' = acceptsAny,
      transformedCount' = transformedCount,
      bypassedCount' = bypassedCount,
      unhandledCount' = unhandledCount,
      deliveredCount' = deliveredCount,
      signalCount' = signalCount,
      lastAction' = "wrapDifferentTransform",
      lastOutcome' = "ConflictPanic",
      lastMessageMatchedOuter' = false,
      lastTransformIncremented' = false,
    } else all {
      alive' = alive,
      conflictPanicked' = false,
      activeMatcherId' = newMatcherId,
      transformDepth' = transformDepth + 1,
      acceptsAny' = acceptsAny,
      transformedCount' = transformedCount,
      bypassedCount' = bypassedCount,
      unhandledCount' = unhandledCount,
      deliveredCount' = deliveredCount,
      signalCount' = signalCount,
      lastAction' = "wrapNewTransform",
      lastOutcome' = "Wrapped",
      lastMessageMatchedOuter' = false,
      lastTransformIncremented' = false,
    }
  }

  action receiveMessage(typeMatches: bool, pfMatches: bool): bool = all {
    alive,
    not(conflictPanicked),
    val route = decideMessageRouting(acceptsAny, typeMatches)
    if (route == "Bypass") all {
      alive' = alive,
      conflictPanicked' = false,
      activeMatcherId' = activeMatcherId,
      transformDepth' = transformDepth,
      acceptsAny' = acceptsAny,
      transformedCount' = transformedCount,
      bypassedCount' = bypassedCount + 1,
      unhandledCount' = unhandledCount,
      deliveredCount' = deliveredCount + 1,
      signalCount' = signalCount,
      lastAction' = "receiveBypass",
      lastOutcome' = "Bypassed",
      lastMessageMatchedOuter' = false,
      lastTransformIncremented' = false,
    } else if (decideTransformMatch(pfMatches) == "ForwardTransformed") all {
      alive' = alive,
      conflictPanicked' = false,
      activeMatcherId' = activeMatcherId,
      transformDepth' = transformDepth,
      acceptsAny' = acceptsAny,
      transformedCount' = transformedCount + transformDepth,
      bypassedCount' = bypassedCount,
      unhandledCount' = unhandledCount,
      deliveredCount' = deliveredCount + 1,
      signalCount' = signalCount,
      lastAction' = "receiveMatched",
      lastOutcome' = "Transformed",
      lastMessageMatchedOuter' = true,
      lastTransformIncremented' = true,
    } else all {
      alive' = alive,
      conflictPanicked' = false,
      activeMatcherId' = activeMatcherId,
      transformDepth' = transformDepth,
      acceptsAny' = acceptsAny,
      transformedCount' = transformedCount,
      bypassedCount' = bypassedCount,
      unhandledCount' = unhandledCount + 1,
      deliveredCount' = deliveredCount,
      signalCount' = signalCount,
      lastAction' = "receiveFiltered",
      lastOutcome' = "Unhandled",
      lastMessageMatchedOuter' = true,
      lastTransformIncremented' = false,
    }
  }

  action receiveSignal: bool = all {
    alive,
    not(conflictPanicked),
    alive' = alive,
    conflictPanicked' = false,
    activeMatcherId' = activeMatcherId,
    transformDepth' = transformDepth,
    acceptsAny' = acceptsAny,
    transformedCount' = transformedCount,
    bypassedCount' = bypassedCount,
    unhandledCount' = unhandledCount,
    deliveredCount' = deliveredCount,
    signalCount' = signalCount + 1,
    lastAction' = "receiveSignal",
    lastOutcome' = "Signal",
    lastMessageMatchedOuter' = false,
    lastTransformIncremented' = false,
  }

  action stopActor: bool = all {
    alive,
    alive' = false,
    conflictPanicked' = conflictPanicked,
    activeMatcherId' = activeMatcherId,
    transformDepth' = transformDepth,
    acceptsAny' = acceptsAny,
    transformedCount' = transformedCount,
    bypassedCount' = bypassedCount,
    unhandledCount' = unhandledCount,
    deliveredCount' = deliveredCount,
    signalCount' = signalCount,
    lastAction' = "stopActor",
    lastOutcome' = "Stopped",
    lastMessageMatchedOuter' = false,
    lastTransformIncremented' = false,
  }

  action step = any {
    wrapWithTransform(1),
    wrapWithTransform(2),
    receiveMessage(true, true),
    receiveMessage(true, false),
    receiveMessage(false, true),
    receiveSignal,
    stopActor,
  }

  val transformStackAtMostOne = not(conflictPanicked) implies transformDepth <= 1
  val unmatchedNeverDelivered = deliveredCount <= transformedCount + bypassedCount
  val bypassNeverIntercepted = (lastOutcome == "Bypassed") implies not(lastMessageMatchedOuter)
  val conflictTerminates = conflictPanicked implies not(alive)
  val signalsNotTransformed = (lastOutcome == "Signal") implies not(lastTransformIncremented)

  val invariant = all {
    transformStackAtMostOne,
    unmatchedNeverDelivered,
    bypassNeverIntercepted,
    conflictTerminates,
    signalsNotTransformed,
  }

  run transformAndFilterTest =
    init
      .then(receiveMessage(true, true))
      .then(receiveMessage(true, false))
      .then(receiveMessage(true, true))
      .then(all {
        assert(deliveredCount == 2),
        assert(transformedCount == 2),
        assert(unhandledCount == 1),
        assert(invariant),
        alive' = alive,
        conflictPanicked' = conflictPanicked,
        activeMatcherId' = activeMatcherId,
        transformDepth' = transformDepth,
        acceptsAny' = acceptsAny,
        transformedCount' = transformedCount,
        bypassedCount' = bypassedCount,
        unhandledCount' = unhandledCount,
        deliveredCount' = deliveredCount,
        signalCount' = signalCount,
        lastAction' = lastAction,
        lastOutcome' = lastOutcome,
        lastMessageMatchedOuter' = lastMessageMatchedOuter,
        lastTransformIncremented' = lastTransformIncremented,
      })

  run deduplicateSameTransformTest =
    init
      .then(wrapWithTransform(1))
      .then(receiveMessage(true, true))
      .then(wrapWithTransform(1))
      .then(receiveMessage(true, true))
      .then(all {
        assert(transformDepth == 1),
        assert(transformedCount == 2),
        assert(deliveredCount == 2),
        assert(not(conflictPanicked)),
        assert(invariant),
        alive' = alive,
        conflictPanicked' = conflictPanicked,
        activeMatcherId' = activeMatcherId,
        transformDepth' = transformDepth,
        acceptsAny' = acceptsAny,
        transformedCount' = transformedCount,
        bypassedCount' = bypassedCount,
        unhandledCount' = unhandledCount,
        deliveredCount' = deliveredCount,
        signalCount' = signalCount,
        lastAction' = lastAction,
        lastOutcome' = lastOutcome,
        lastMessageMatchedOuter' = lastMessageMatchedOuter,
        lastTransformIncremented' = lastTransformIncremented,
      })

  run rejectDifferentTransformStackTest =
    init
      .then(wrapWithTransform(2))
      .then(all {
        assert(conflictPanicked),
        assert(not(alive)),
        assert(invariant),
        alive' = alive,
        conflictPanicked' = conflictPanicked,
        activeMatcherId' = activeMatcherId,
        transformDepth' = transformDepth,
        acceptsAny' = acceptsAny,
        transformedCount' = transformedCount,
        bypassedCount' = bypassedCount,
        unhandledCount' = unhandledCount,
        deliveredCount' = deliveredCount,
        signalCount' = signalCount,
        lastAction' = lastAction,
        lastOutcome' = lastOutcome,
        lastMessageMatchedOuter' = lastMessageMatchedOuter,
        lastTransformIncremented' = lastTransformIncremented,
      })

  run bypassAndSignalPassthroughTest =
    init
      .then(receiveMessage(true, true))
      .then(receiveMessage(false, true))
      .then(receiveSignal)
      .then(all {
        assert(transformedCount == 1),
        assert(bypassedCount == 1),
        assert(deliveredCount == 2),
        assert(signalCount == 1),
        assert(invariant),
        alive' = alive,
        conflictPanicked' = conflictPanicked,
        activeMatcherId' = activeMatcherId,
        transformDepth' = transformDepth,
        acceptsAny' = acceptsAny,
        transformedCount' = transformedCount,
        bypassedCount' = bypassedCount,
        unhandledCount' = unhandledCount,
        deliveredCount' = deliveredCount,
        signalCount' = signalCount,
        lastAction' = lastAction,
        lastOutcome' = lastOutcome,
        lastMessageMatchedOuter' = lastMessageMatchedOuter,
        lastTransformIncremented' = lastTransformIncremented,
      })
}
