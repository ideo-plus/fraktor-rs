// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

// Clean-room Quint model of classic actor `Timers` (#1540), written solely from
// Apache Pekko v2.0.0:
// - `actor/src/main/scala/org/apache/pekko/actor/Timers.scala`
// - `actor/src/main/scala/org/apache/pekko/actor/dungeon/TimerSchedulerImpl.scala`
// - `actor/src/main/scala/org/apache/pekko/actor/Stash.scala`
// - `actor-tests/src/test/scala/org/apache/pekko/actor/TimerSpec.scala`
//
// Design memo: `docs/design/issue-1540-actor-timers-qnt.md`.
module actor_timers {
  type TimerKey = str

  type Payload =
    | Tick(int)
    | Scheduled
    | PoisonPill

  type TimerEnvelope = {
    key: TimerKey,
    gen: int,
    owner: int,
  }

  type Envelope =
    | TimerEnv(TimerEnvelope)
    | PlainEnv(Payload)

  type TimerEntry = {
    payload: Payload,
    repeat: bool,
    gen: int,
  }

  type PreRestartRecord = {
    timerActive: bool,
    unwrapped: bool,
  }

  type PostStopRecord = {
    timerActive: bool,
  }

  type Mode =
    | Fixed
    | BugIgnoreOwner
    | BugIgnoreGen
    | BugKeepSingleActive
    | BugSkipCancelOnRestart
    | BugSkipCancelOnStop
    | BugPassWrappedOnFail
    | BugStashWrappedTimer

  type World = {
    mode: Mode,
    alive: bool,
    owner: int,
    timerGen: int,
    timers: TimerKey -> TimerEntry,
    mailbox: List[Envelope],
    stash: List[Envelope],
    stashing: bool,
    delivered: List[Payload],
    discarded: int,
    preRestartLog: List[PreRestartRecord],
    postStopLog: List[PostStopRecord],
    autoStopped: bool,
    staleAccepted: bool,
    singleKeptActive: bool,
    lastAction: str,
  }

  pure val KEYS: Set[TimerKey] = Set("T", "A")
  pure val MAX_MAILBOX: int = 4

  var w: World

  pure def emptyWorld(m: Mode): World = {
    mode: m,
    alive: true,
    owner: 1,
    timerGen: 0,
    timers: Map(),
    mailbox: List(),
    stash: List(),
    stashing: false,
    delivered: List(),
    discarded: 0,
    preRestartLog: List(),
    postStopLog: List(),
    autoStopped: false,
    staleAccepted: false,
    singleKeptActive: false,
    lastAction: "init",
  }

  pure def removeKey(m: TimerKey -> TimerEntry, key: TimerKey): TimerKey -> TimerEntry =
    m.keys().exclude(Set(key)).mapBy(k => m.get(k))

  pure def tailOf(xs: List[Envelope]): List[Envelope] =
    if (xs.length() <= 1) List() else xs.slice(1, xs.length())

  action initWith(m: Mode): bool = {
    w' = emptyWorld(m)
  }

  action init: bool = initWith(Fixed)

  // TimerSchedulerImpl.scala:82-109 (`startSingleTimer` / `startTimerWithFixedDelay` / `startTimerAtFixedRate`)
  action startTimer(key: TimerKey, payload: Payload, repeat: bool): bool = all {
    w.alive,
    val nextGen = w.timerGen + 1
    val entry = { payload: payload, repeat: repeat, gen: nextGen }
    w' = {
      ...w,
      timerGen: nextGen,
      timers: w.timers.put(key, entry),
      lastAction: if (repeat) "startRepeating" else "startSingle",
    }
  }

  action startSingle(key: TimerKey, payload: Payload): bool =
    startTimer(key, payload, false)

  action startRepeating(key: TimerKey, payload: Payload): bool =
    startTimer(key, payload, true)

  // TimerSchedulerImpl.scala:98-105: a scheduled task fires and enqueues TimerMsg into the mailbox.
  action fireTimer(key: TimerKey): bool = all {
    w.alive,
    w.timers.keys().contains(key),
    w.mailbox.length() < MAX_MAILBOX,
    val entry = w.timers.get(key)
    val env = TimerEnv({ key: key, gen: entry.gen, owner: w.owner })
    w' = {
      ...w,
      mailbox: w.mailbox.append(env),
      lastAction: "fireTimer",
    }
  }

  // TimerSchedulerImpl.scala:114-124 (`cancel`)
  action cancelTimer(key: TimerKey): bool = all {
    w.alive,
    w' = {
      ...w,
      timers: removeKey(w.timers, key),
      lastAction: "cancelTimer",
    }
  }

  // Timers.scala:51-67 + TimerSchedulerImpl.scala:133-159 (`aroundReceive` + `interceptTimerMsg`)
  action deliverNext: bool = all {
    w.alive,
    w.mailbox.length() > 0,
    val front = w.mailbox[0]
    val rest = tailOf(w.mailbox)
    match front {
      | PlainEnv(p) =>
          if (w.stashing) {
            w' = {
              ...w,
              mailbox: rest,
              stash: w.stash.append(PlainEnv(p)),
              lastAction: "deliverPlainStashed",
            }
          } else {
            w' = {
              ...w,
              mailbox: rest,
              delivered: w.delivered.append(p),
              lastAction: "deliverPlain",
            }
          }
      | TimerEnv(tm) =>
          if (not(w.timers.keys().contains(tm.key))) {
            // TimerSchedulerImpl.scala:135-138: removed/canceled timer
            w' = {
              ...w,
              mailbox: rest,
              discarded: w.discarded + 1,
              lastAction: "discardCancelled",
            }
          } else {
            val t = w.timers.get(tm.key)
            val ownerMismatch = tm.owner != w.owner
            val genMismatch = tm.gen != t.gen
            val rejectOwner = ownerMismatch and w.mode != BugIgnoreOwner
            val rejectGen = genMismatch and w.mode != BugIgnoreGen
            if (rejectOwner or rejectGen) {
              // TimerSchedulerImpl.scala:140-143, 149-156
              w' = {
                ...w,
                mailbox: rest,
                discarded: w.discarded + 1,
                lastAction: if (rejectOwner) "discardOldOwner" else "discardOldGen",
              }
            } else {
              // Accepted (possibly erroneously under BugIgnoreOwner / BugIgnoreGen)
              val isStale = ownerMismatch or genMismatch
              val removeAfter = not(t.repeat) and w.mode != BugKeepSingleActive
              val singleKept = not(t.repeat) and not(removeAfter)
              val nextTimers = if (removeAfter) removeKey(w.timers, tm.key) else w.timers
              match t.payload {
                | PoisonPill =>
                    // Timers.scala:55-56 (`AutoReceivedMessage` -> `autoReceiveMessage` -> `aroundPostStop`)
                    val timersAtPostStop = if (w.mode == BugSkipCancelOnStop) nextTimers else Map()
                    w' = {
                      ...w,
                      alive: false,
                      timers: timersAtPostStop,
                      mailbox: rest,
                      postStopLog: w.postStopLog.append({ timerActive: timersAtPostStop.keys().size() > 0 }),
                      autoStopped: true,
                      staleAccepted: w.staleAccepted or isStale,
                      singleKeptActive: w.singleKeptActive or singleKept,
                      lastAction: "deliverAutoReceivePoisonPill",
                    }
                | _ =>
                    if (w.stashing) {
                      // Timers.scala:60: currentMessage updated to unwrapped payload before stash()
                      val stashedEnv = if (w.mode == BugStashWrappedTimer) TimerEnv(tm) else PlainEnv(t.payload)
                      w' = {
                        ...w,
                        timers: nextTimers,
                        mailbox: rest,
                        stash: w.stash.append(stashedEnv),
                        staleAccepted: w.staleAccepted or isStale,
                        singleKeptActive: w.singleKeptActive or singleKept,
                        lastAction: "deliverTimerStashed",
                      }
                    } else {
                      w' = {
                        ...w,
                        timers: nextTimers,
                        mailbox: rest,
                        delivered: w.delivered.append(t.payload),
                        staleAccepted: w.staleAccepted or isStale,
                        singleKeptActive: w.singleKeptActive or singleKept,
                        lastAction: "deliverTimer",
                      }
                    }
              }
            }
          }
    }
  }

  // Timers.scala:41-44, 57-61 + TimerSpec.scala:326-360:
  // Accepting an ordinary timer message whose receive throws triggers aroundPreRestart
  // with `currentMessage` already unwrapped to the payload and all timers cancelled.
  // Stash.scala:88-90: a stashing actor's preRestart calls unstashAll(), which puts the
  // stashed envelopes back at the front of the mailbox.
  action deliverTimerAndFail: bool = all {
    w.alive,
    w.mailbox.length() > 0,
    match w.mailbox[0] {
      | TimerEnv(tm) =>
          all {
            w.timers.keys().contains(tm.key),
            val t = w.timers.get(tm.key)
            val rest = tailOf(w.mailbox)
            all {
              tm.owner == w.owner,
              tm.gen == t.gen,
              t.payload != PoisonPill,
              // TimerSchedulerImpl.scala:146-147: a single timer is removed when its message
              // is accepted, before receive throws.
              val afterAccept = if (not(t.repeat) and w.mode != BugKeepSingleActive) removeKey(w.timers, tm.key) else w.timers
              val timersAfterCancel = if (w.mode == BugSkipCancelOnRestart) afterAccept else Map()
              val unwrappedOk = w.mode != BugPassWrappedOnFail
              w' = {
                ...w,
                owner: w.owner + 1,
                timerGen: 0,
                timers: Map(),
                mailbox: w.stash.concat(rest),
                stash: List(),
                stashing: false,
                preRestartLog: w.preRestartLog.append({
                  timerActive: timersAfterCancel.keys().size() > 0,
                  unwrapped: unwrappedOk,
                }),
                lastAction: "deliverTimerAndFail",
              }
            }
          }
      | PlainEnv(_) => all {
          false,
          w' = w,
        }
    }
  }

  // Timers.scala:41-44 + TimerSpec.scala:251-300:
  // Restart triggered by an ordinary exception cancels all timers before preRestart and
  // creates a fresh incarnation (`owner + 1`, `timerGen = 0`, empty timers), while any
  // already-enqueued TimerEnvs remain in the mailbox to be filtered by `owner`.
  // Stash.scala:88-90: preRestart unstashes first, so stashed envelopes go back to the
  // front of the mailbox.
  action triggerRestart: bool = all {
    w.alive,
    val timersAfterCancel = if (w.mode == BugSkipCancelOnRestart) w.timers else Map()
    w' = {
      ...w,
      owner: w.owner + 1,
      timerGen: 0,
      timers: Map(),
      mailbox: w.stash.concat(w.mailbox),
      stash: List(),
      stashing: false,
      preRestartLog: w.preRestartLog.append({
        timerActive: timersAfterCancel.keys().size() > 0,
        unwrapped: true,
      }),
      lastAction: "triggerRestart",
    }
  }

  // Timers.scala:46-49 + TimerSpec.scala:302-307 (`aroundPostStop` cancels all timers)
  action stopActor: bool = all {
    w.alive,
    val timersAtPostStop = if (w.mode == BugSkipCancelOnStop) w.timers else Map()
    w' = {
      ...w,
      alive: false,
      timers: timersAtPostStop,
      postStopLog: w.postStopLog.append({ timerActive: timersAtPostStop.keys().size() > 0 }),
      lastAction: "stopActor",
    }
  }

  // TimerSpec.scala:368-450 (`TimersAndStashSpec`)
  action enterStashing: bool = all {
    w.alive,
    not(w.stashing),
    w' = {
      ...w,
      stashing: true,
      lastAction: "enterStashing",
    }
  }

  // Stash.scala:88-102 + TimerSpec.scala:376-378:
  // `unstashAll()` prepends stashed envelopes in FIFO order ahead of the current mailbox.
  action stopStashingAndUnstashAll: bool = all {
    w.alive,
    w.stashing,
    w' = {
      ...w,
      stashing: false,
      mailbox: w.stash.concat(w.mailbox),
      stash: List(),
      lastAction: "stopStashingAndUnstashAll",
    }
  }

  action step: bool = any {
    nondet k = oneOf(KEYS)
    nondet p = oneOf(Set(Tick(1), Tick(2), Scheduled, PoisonPill))
    startSingle(k, p),
    nondet k = oneOf(KEYS)
    nondet p = oneOf(Set(Tick(1), Tick(2)))
    startRepeating(k, p),
    nondet k = oneOf(KEYS)
    fireTimer(k),
    nondet k = oneOf(KEYS)
    cancelTimer(k),
    deliverNext,
    deliverTimerAndFail,
    triggerRestart,
    stopActor,
    enterStashing,
    stopStashingAndUnstashAll,
  }

  // --- Invariants ---

  // Timers.scala:42: preRestart never observes active timers.
  val noActiveTimersInPreRestart: bool =
    w.preRestartLog.indices().forall(i => not(w.preRestartLog[i].timerActive))

  // Timers.scala:60: preRestart receives unwrapped timer message, never wrapped TimerMsg.
  val preRestartReceivesUnwrappedMessage: bool =
    w.preRestartLog.indices().forall(i => w.preRestartLog[i].unwrapped)

  // Timers.scala:47: postStop never observes active timers.
  val noActiveTimersInPostStop: bool =
    w.postStopLog.indices().forall(i => not(w.postStopLog[i].timerActive))

  // Timers.scala:47: a stopped actor retains no active timers.
  val stoppedActorHasNoTimers: bool =
    not(w.alive) implies w.timers.keys().size() == 0

  // TimerSchedulerImpl.scala:134-158: stale owner/generation timers are never accepted.
  val noStaleDelivery: bool =
    not(w.staleAccepted)

  // TimerSchedulerImpl.scala:146-147: non-repeating timers are removed upon delivery.
  val singleTimerRemovedOnDelivery: bool =
    not(w.singleKeptActive)

  // Timers.scala:60: stashed timer messages are unwrapped PlainEnv, never raw TimerEnv.
  val stashedTimerNotWrapped: bool =
    w.stash.indices().forall(i => match w.stash[i] {
      | PlainEnv(_) => true
      | TimerEnv(_) => false
    })

  // Timers.scala:55-56: AutoReceivedMessage (PoisonPill) is handled by autoReceiveMessage,
  // never delivered to user receive.
  val poisonPillNeverDeliveredToUserReceive: bool =
    w.delivered.indices().forall(i => w.delivered[i] != PoisonPill)

  val invariant: bool = all {
    noActiveTimersInPreRestart,
    preRestartReceivesUnwrappedMessage,
    noActiveTimersInPostStop,
    stoppedActorHasNoTimers,
    noStaleDelivery,
    singleTimerRemovedOnDelivery,
    stashedTimerNotWrapped,
    poisonPillNeverDeliveredToUserReceive,
  }

  // --- Positive witness runs (covering all 13 TimerSpec cases & every action) ---

  // TimerSpec.scala:201 ("schedule non-repeated ticks")
  run singleTimerFiresOnceAndStopsTest =
    init
      .then(startSingle("T", Tick(1)))
      .then(fireTimer("T"))
      .then(deliverNext)
      .then(stopActor)
      .expect(invariant and w.delivered == List(Tick(1)) and not(w.alive) and w.postStopLog == List({ timerActive: false }))

  // TimerSpec.scala:212 ("schedule repeated ticks")
  run repeatingTimerFiresMultipleTimesTest =
    init
      .then(startRepeating("T", Tick(1)))
      .then(fireTimer("T"))
      .then(deliverNext)
      .then(fireTimer("T"))
      .then(deliverNext)
      .then(stopActor)
      .expect(invariant and w.delivered == List(Tick(1), Tick(1)) and w.postStopLog == List({ timerActive: false }))

  // TimerSpec.scala:225 ("replace timer")
  run replaceTimerDiscardsEnqueuedOldGenTest =
    init
      .then(startRepeating("T", Tick(1)))
      .then(fireTimer("T"))
      .then(startRepeating("T", Tick(2)))
      .then(fireTimer("T"))
      .then(deliverNext)
      .then(deliverNext)
      .then(stopActor)
      .expect(invariant and w.discarded == 1 and w.delivered == List(Tick(2)))

  // TimerSpec.scala:240 ("cancel timer")
  run cancelTimerDiscardsEnqueuedTimerTest =
    init
      .then(startRepeating("T", Tick(1)))
      .then(fireTimer("T"))
      .then(cancelTimer("T"))
      .then(deliverNext)
      .then(stopActor)
      .expect(invariant and w.discarded == 1 and w.delivered == List())

  // TimerSpec.scala:251 ("cancel timers when restarted")
  run restartCancelsActiveTimersTest =
    init
      .then(startRepeating("T", Tick(1)))
      .then(triggerRestart)
      .then(stopActor)
      .expect(invariant and w.preRestartLog == List({ timerActive: false, unwrapped: true }) and w.postStopLog == List({ timerActive: false }))

  // TimerSpec.scala:261 ("discard timers from old incarnation after restart, alt 1")
  // Old incarnation enqueues ("T", gen=1, owner=1); after restart, new incarnation starts
  // ("T", gen=1, owner=2). Same key & same gen, distinguished only by owner!
  run restartDiscardsOldIncarnationSameKeySameGenAlt1Test =
    init
      .then(startRepeating("T", Tick(1)))
      .then(fireTimer("T"))
      .then(triggerRestart)
      .then(startRepeating("T", Tick(2)))
      .then(fireTimer("T"))
      .then(deliverNext)
      .then(deliverNext)
      .then(stopActor)
      .expect(invariant and w.discarded == 1 and w.delivered == List(Tick(2)))

  // TimerSpec.scala:281 ("discard timers from old incarnation after restart, alt 2")
  run restartDiscardsOldIncarnationAfterBumpAlt2Test =
    init
      .then(startRepeating("T", Tick(1)))
      .then(startRepeating("T", Tick(2)))
      .then(fireTimer("T"))
      .then(triggerRestart)
      .then(startRepeating("T", Tick(1)))
      .then(fireTimer("T"))
      .then(deliverNext)
      .then(deliverNext)
      .then(stopActor)
      .expect(invariant and w.discarded == 1 and w.delivered == List(Tick(1)))

  // TimerSpec.scala:302 ("cancel timers when stopped")
  run stopCancelsActiveTimersTest =
    init
      .then(startRepeating("T", Tick(1)))
      .then(stopActor)
      .expect(invariant and not(w.alive) and w.postStopLog == List({ timerActive: false }))

  // TimerSpec.scala:309 ("handle AutoReceivedMessages automatically")
  run autoReceivedPoisonPillStopsActorTest =
    init
      .then(startSingle("A", PoisonPill))
      .then(fireTimer("A"))
      .then(deliverNext)
      .expect(invariant and not(w.alive) and w.autoStopped and w.delivered == List())

  // TimerSpec.scala:350 ("pass the unwrapped timer message to preRestart for non-stash actors")
  run supervisionPassesUnwrappedTimerMsgToPreRestartTest =
    init
      .then(startSingle("T", Scheduled))
      .then(fireTimer("T"))
      .then(deliverTimerAndFail)
      .then(stopActor)
      .expect(invariant and w.preRestartLog == List({ timerActive: false, unwrapped: true }))

  // TimerSpec.scala:425, 433, 441 ("Timers combined with stashing")
  run stashUnstashesUnwrappedTimerMessageTest =
    init
      .then(enterStashing)
      .then(startSingle("T", Scheduled))
      .then(fireTimer("T"))
      .then(deliverNext)
      .then(stopStashingAndUnstashAll)
      .then(deliverNext)
      .then(stopActor)
      .expect(invariant and w.delivered == List(Scheduled) and w.discarded == 0)

  // Stash.scala:88-90: a restart of a stashing actor puts the stashed (unwrapped) timer
  // message back at the front of the mailbox, so the new incarnation receives it.
  run restartUnstashesStashedTimerMessageTest =
    init
      .then(enterStashing)
      .then(startSingle("T", Scheduled))
      .then(fireTimer("T"))
      .then(deliverNext)
      .then(triggerRestart)
      .then(deliverNext)
      .then(stopActor)
      .expect(invariant and w.delivered == List(Scheduled) and w.preRestartLog == List({ timerActive: false, unwrapped: true }))

  // --- Negative controls (broken modes must violate `invariant`) ---

  run bugIgnoreOwnerViolatesInvariantTest =
    initWith(BugIgnoreOwner)
      .then(startRepeating("T", Tick(1)))
      .then(fireTimer("T"))
      .then(triggerRestart)
      .then(startRepeating("T", Tick(2)))
      .then(deliverNext)
      .expect(not(invariant) and not(noStaleDelivery))

  run bugIgnoreGenViolatesInvariantTest =
    initWith(BugIgnoreGen)
      .then(startRepeating("T", Tick(1)))
      .then(fireTimer("T"))
      .then(startRepeating("T", Tick(2)))
      .then(deliverNext)
      .expect(not(invariant) and not(noStaleDelivery))

  run bugKeepSingleActiveViolatesInvariantTest =
    initWith(BugKeepSingleActive)
      .then(startSingle("T", Tick(1)))
      .then(fireTimer("T"))
      .then(deliverNext)
      .expect(not(invariant) and not(singleTimerRemovedOnDelivery))

  run bugSkipCancelOnRestartViolatesInvariantTest =
    initWith(BugSkipCancelOnRestart)
      .then(startRepeating("T", Tick(1)))
      .then(triggerRestart)
      .expect(not(invariant) and not(noActiveTimersInPreRestart))

  run bugSkipCancelOnStopViolatesInvariantTest =
    initWith(BugSkipCancelOnStop)
      .then(startRepeating("T", Tick(1)))
      .then(stopActor)
      .expect(not(invariant) and not(noActiveTimersInPostStop) and not(stoppedActorHasNoTimers))

  run bugPassWrappedOnFailViolatesInvariantTest =
    initWith(BugPassWrappedOnFail)
      .then(startSingle("T", Scheduled))
      .then(fireTimer("T"))
      .then(deliverTimerAndFail)
      .expect(not(invariant) and not(preRestartReceivesUnwrappedMessage))

  run bugStashWrappedTimerViolatesInvariantTest =
    initWith(BugStashWrappedTimer)
      .then(enterStashing)
      .then(startSingle("T", Scheduled))
      .then(fireTimer("T"))
      .then(deliverNext)
      .expect(not(invariant) and not(stashedTimerNotWrapped))
}
