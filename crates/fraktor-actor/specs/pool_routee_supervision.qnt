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

// Who decides the failure of a routee of a pool whose strategy was not
// given (#1355).
//
// Pekko v2.0.0:
// - RouterPoolActor takes Pool.defaultSupervisorStrategy as its
//   supervisorStrategy (routing/RoutedActorCell.scala:195), and that
//   strategy is OneForOneStrategy() { case _ => Escalate }
//   (routing/RouterConfig.scala:180-182). A routee the pool adds later with
//   AdjustPoolSize is a child of the same head and is decided the same way.
// - The head escalates, so it fails with the routee's cause and its parent
//   decides (dungeon/FaultHandling.scala:305-317). A parent that restarts
//   the head restarts every child it keeps (finishRecreate), since the head
//   does not stop its children in preRestart (RoutedActorCell.scala:187-189).
//
// The pool starts with three routees, and grow adds one through
// AdjustPoolSize. The parent's strategy restarts whatever reaches it. A
// failure is decided before the next input.
//
// The modes other than Fixed are the implementation before #1355:
//   RestartInPool    : the head keeps the default strategy and restarts the
//                      failed routee alone; the parent hears nothing.
//   GrownRestartsAlone : the head escalates for the first routees, but a
//                      routee grow adds carries the default strategy of its
//                      own and restarts alone.
module pool_routee_supervision {
  type Mode = Fixed | RestartInPool | GrownRestartsAlone

  pure val initialRoutees = 3

  type Pool = {
    // The routees the head keeps.
    routees: int,
    // The failures of a routee so far, and those the parent's strategy decided.
    failed: int,
    escalated: int,
    // How many routees ran postRestart during the last input.
    restarted: int,
    mode: Mode,
  }

  var pool: Pool

  pure def started(mode: Mode): Pool =
    { routees: initialRoutees, failed: 0, escalated: 0, restarted: 0, mode: mode }

  action initWith(mode: Mode): bool = pool' = started(mode)
  action init = initWith(Fixed)
  action initRestartInPool = initWith(RestartInPool)
  action initGrownRestartsAlone = initWith(GrownRestartsAlone)

  action grow = all {
    pool.routees < initialRoutees + 2,
    pool' = { ...pool, routees: pool.routees + 1, restarted: 0 },
  }

  // The routee at `index` fails in its receive.
  pure def routeeFails(state: Pool, index: int): Pool = {
    val escalates = state.mode == Fixed or (state.mode == GrownRestartsAlone and index < initialRoutees)
    {
      ...state,
      failed: state.failed + 1,
      escalated: if (escalates) state.escalated + 1 else state.escalated,
      restarted: if (escalates) state.routees else 1,
    }
  }

  action failFirst = pool' = routeeFails(pool, 0)
  action failLast = pool' = routeeFails(pool, pool.routees - 1)

  action step = any { grow, failFirst, failLast }

  val invariant = all {
    pool.escalated == pool.failed,
    pool.restarted == 0 or pool.restarted == pool.routees,
  }

  run poolEscalatesTest =
    init
      .then(failFirst).expect(invariant and pool.escalated == 1 and pool.restarted == 3)
      .then(grow).expect(invariant and pool.restarted == 0)
      .then(failLast).expect(invariant and pool.escalated == 2 and pool.restarted == 4)
      .then(failFirst).expect(invariant and pool.escalated == 3 and pool.restarted == 4)

  run restartInPoolTest =
    initRestartInPool
      .then(failFirst).expect(not(invariant) and pool.escalated == 0 and pool.restarted == 1)

  run grownRestartsAloneTest =
    initGrownRestartsAlone
      .then(failFirst).expect(invariant and pool.restarted == 3)
      .then(grow)
      .then(failLast).expect(not(invariant) and pool.escalated == 1 and pool.restarted == 1)
}
