// SPDX-License-Identifier: Apache-2.0
//
// Models the observable debug.lifecycle logging of one live watcher/watchee
// pair and of one parent that starts children.
// Watch and unwatch drive a system to idle. Their log delta belongs to
// the watchee, as in Pekko dungeon/DeathWatch.scala:184–209 and
// SharedTables::{add_watcher,rem_watcher,register_target_side_now,remove_target_side_now}.
// System-message dispatch, stopped cells, and cross-system routing are in
// death_watch.qnt.
// A child's init puts Create on its own queue and Supervise on its parent's
// (Pekko dungeon/Dispatch.scala init). The parent logs `started` at the end of
// its Create (ActorCell.scala:661-675) and `now supervising` when it handles
// the Supervise, unless it has begun to stop (ActorCell.scala:712-719).

module death_watch_debug {
  type DebugEvent = Quiet | Registered | Removed
  type Mode = Complete | MissingLogs

  type Registration = {
    debug: bool,
    wasWatching: bool,
    watching: bool,
    emitted: DebugEvent,
    mode: Mode,
  }

  var registration: Registration

  type ParentLine = Started | NowSupervising
  type SupervisionMode = Supervised | NoSupervise | LogWhileStopping

  type Supervision = {
    debug: bool,
    mode: SupervisionMode,
    parentStarted: bool,
    parentStopping: bool,
    // Supervise messages on the parent's system queue (each step queues at most one).
    queued: int,
    // The parent's lines of the step, in order.
    emitted: List[ParentLine],
  }

  var supervision: Supervision

  pure def initially(debug: bool, mode: Mode): Registration = {
    debug: debug,
    wasWatching: false,
    watching: false,
    emitted: Quiet,
    mode: mode,
  }

  pure def unsupervised(debug: bool, mode: SupervisionMode): Supervision = {
    debug: debug,
    mode: mode,
    parentStarted: false,
    parentStopping: false,
    queued: 0,
    emitted: [],
  }

  action initWith(debug: bool, mode: Mode): bool = all {
    registration' = initially(debug, mode),
    supervision' = unsupervised(debug, Supervised),
  }
  action initEnabled = initWith(true, Complete)
  action initDisabled = initWith(false, Complete)
  action initMissingLogs = initWith(true, MissingLogs)

  action initSupervisionWith(debug: bool, mode: SupervisionMode): bool = all {
    registration' = initially(debug, Complete),
    supervision' = unsupervised(debug, mode),
  }
  action initSupervision = initSupervisionWith(true, Supervised)
  action initSupervisionDisabled = initSupervisionWith(false, Supervised)
  action initNoSupervise = initSupervisionWith(true, NoSupervise)
  action initLogWhileStopping = initSupervisionWith(true, LogWhileStopping)

  action init = any { initEnabled, initDisabled }

  pure def change(state: Registration, watching: bool): Registration = {
    val emitted =
      if (not(state.debug) or state.mode == MissingLogs or state.watching == watching) Quiet
      else if (watching) Registered
      else Removed
    { ...state, wasWatching: state.watching, watching: watching, emitted: emitted }
  }

  action addWatch = all { registration' = change(registration, true), supervision' = { ...supervision, emitted: [] } }
  action removeWatch = all { registration' = change(registration, false), supervision' = { ...supervision, emitted: [] } }

  // The parent handles its queued Supervise messages, one line each.
  pure def supervise(state: Supervision): List[ParentLine] =
    if (not(state.debug) or state.mode == NoSupervise) []
    else if (state.parentStopping and state.mode != LogWhileStopping) []
    else if (state.queued > 0) [NowSupervising]
    else []

  // The parent's Create runs preStart, which starts one child, and the system
  // drives to idle: `started` comes first, then the parent's Supervise turn.
  action startParentWithChild = all {
    not(supervision.parentStarted),
    val created = { ...supervision, parentStarted: true, queued: 1 }
    val started = if (supervision.debug) [Started] else []
    supervision' = { ...created, queued: 0, emitted: started.concat(supervise(created)) },
    registration' = registration,
  }

  // The running parent starts a child from a message, and the system drives to idle.
  action spawnFromMessage = all {
    supervision.parentStarted,
    not(supervision.parentStopping),
    val spawned = { ...supervision, queued: 1 }
    supervision' = { ...spawned, queued: 0, emitted: supervise(spawned) },
    registration' = registration,
  }

  // The running parent stops itself and then starts a child in the same
  // message: Terminate is ahead of the Supervise on its system queue.
  action stopThenSpawn = all {
    supervision.parentStarted,
    not(supervision.parentStopping),
    val spawned = { ...supervision, parentStopping: true, queued: 1 }
    supervision' = { ...spawned, queued: 0, emitted: supervise(spawned) },
    registration' = registration,
  }

  action step = any { addWatch, removeWatch, startParentWithChild, spawnFromMessage, stopThenSpawn }

  // A parent logs taking a child only when lifecycle logging is on, only
  // after its own `started`, and never once it has begun to stop.
  val supervisionInvariant = all {
    supervision.emitted.indices().forall(i =>
      supervision.emitted[i] == NowSupervising implies all {
        supervision.debug,
        supervision.parentStarted,
        not(supervision.parentStopping),
        supervision.emitted.indices().forall(j => supervision.emitted[j] == Started implies j < i),
      }
    ),
  }

  val invariant = all {
    (registration.emitted == Registered) ==
      (registration.debug and not(registration.wasWatching) and registration.watching),
    (registration.emitted == Removed) ==
      (registration.debug and registration.wasWatching and not(registration.watching)),
    supervisionInvariant,
  }

  val addWatchWitness = registration.emitted == Registered
  val removeWatchWitness = registration.emitted == Removed
  val superviseWitness = supervision.emitted.indices().exists(i => supervision.emitted[i] == NowSupervising)

  run registrationChangesTest =
    initEnabled
      .then(addWatch).expect(registration.emitted == Registered)
      .then(addWatch).expect(registration.emitted == Quiet)
      .then(removeWatch).expect(registration.emitted == Removed)
      .then(removeWatch).expect(registration.emitted == Quiet)
      .then(addWatch).expect(registration.emitted == Registered)

  run lifecycleDisabledTest =
    initDisabled
      .then(addWatch).expect(registration.watching and registration.emitted == Quiet)
      .then(removeWatch).expect(not(registration.watching) and registration.emitted == Quiet)

  run missingLogsTest =
    initMissingLogs
      .then(addWatch).expect(not(invariant))
      .then(removeWatch).expect(not(invariant))

  run supervisionOrderTest =
    initSupervision
      .then(startParentWithChild).expect(supervision.emitted == [Started, NowSupervising])
      .then(spawnFromMessage).expect(supervision.emitted == [NowSupervising])
      .then(stopThenSpawn).expect(supervision.emitted == [])

  run supervisionDisabledTest =
    initSupervisionDisabled
      .then(startParentWithChild).expect(supervision.emitted == [])
      .then(spawnFromMessage).expect(supervision.emitted == [])

  run noSuperviseTest =
    initNoSupervise
      .then(startParentWithChild).expect(not(superviseWitness))
      .then(spawnFromMessage).expect(not(superviseWitness))

  run logWhileStoppingTest =
    initLogWhileStopping
      .then(startParentWithChild).expect(supervisionInvariant)
      .then(stopThenSpawn).expect(not(supervisionInvariant))
}
