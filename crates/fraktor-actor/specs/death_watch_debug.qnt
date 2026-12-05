// SPDX-License-Identifier: Apache-2.0
//
// Models the observable logging of one live watcher/watchee pair.
// Watch and unwatch drive a system to idle. Their log delta belongs to
// the watchee, as in Pekko dungeon/DeathWatch.scala:184–209 and
// SharedTables::{add_watcher,rem_watcher,register_target_side_now,remove_target_side_now}.
// System-message dispatch, stopped cells, and cross-system routing are in
// death_watch.qnt. This model varies the setting and the registration only.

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

  pure def initially(debug: bool, mode: Mode): Registration = {
    debug: debug,
    wasWatching: false,
    watching: false,
    emitted: Quiet,
    mode: mode,
  }

  action initWith(debug: bool, mode: Mode): bool = registration' = initially(debug, mode)
  action initEnabled = initWith(true, Complete)
  action initDisabled = initWith(false, Complete)
  action initMissingLogs = initWith(true, MissingLogs)

  action init = any { initEnabled, initDisabled }

  pure def change(state: Registration, watching: bool): Registration = {
    val emitted =
      if (not(state.debug) or state.mode == MissingLogs or state.watching == watching) Quiet
      else if (watching) Registered
      else Removed
    { ...state, wasWatching: state.watching, watching: watching, emitted: emitted }
  }

  action addWatch = registration' = change(registration, true)
  action removeWatch = registration' = change(registration, false)
  action step = any { addWatch, removeWatch }

  val invariant = all {
    (registration.emitted == Registered) ==
      (registration.debug and not(registration.wasWatching) and registration.watching),
    (registration.emitted == Removed) ==
      (registration.debug and registration.wasWatching and not(registration.watching)),
  }

  val addWatchWitness = registration.emitted == Registered
  val removeWatchWitness = registration.emitted == Removed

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
}
