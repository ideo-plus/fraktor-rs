// SPDX-License-Identifier: Apache-2.0
//
// Models the lifecycle Debug events of a parent and one child under
// `pekko.actor.debug.lifecycle`. Each step drives the system to idle; its log
// delta is the set of (source, line) pairs the step publishes, as in Pekko
// ActorCell.scala:661-675 (started), :712-719 (now supervising) and
// dungeon/FaultHandling.scala:98-99 (restarting), :200-206 (stopping),
// :268-271 (stopped), :288-290 (restarted). LoggingReceiveSpec matches these
// lines in any order, so a delta is a set.
// The StoppingOnly mode is the port before #1181: only the parent's
// `stopping` was published.

module lifecycle_debug {
  type Phase = Idle | ParentUp | ChildUp | Stopped
  type Step = Init | Spawn | SpawnChild | Kill | Stop
  type Mode = Complete | StoppingOnly
  type Line = { source: str, line: str }

  type Lifecycle = {
    debug: bool,
    mode: Mode,
    phase: Phase,
    last: Step,
    emitted: Set[Line],
  }

  var lifecycle: Lifecycle

  pure def complete(step: Step): Set[Line] = match step {
    | Init => Set()
    | Spawn => Set({ source: "guardian", line: "now supervising" }, { source: "parent", line: "started" })
    | SpawnChild => Set({ source: "parent", line: "now supervising" }, { source: "child", line: "started" })
    | Kill => Set({ source: "child", line: "restarting" }, { source: "child", line: "restarted" })
    | Stop => Set(
        { source: "child", line: "stopped" },
        { source: "parent", line: "stopping" },
        { source: "parent", line: "stopped" },
      )
  }

  pure def published(state: Lifecycle, step: Step): Set[Line] =
    if (not(state.debug)) Set()
    else match state.mode {
      | Complete => complete(step)
      | StoppingOnly => complete(step).filter(entry => entry.line == "stopping")
    }

  pure def initially(debug: bool, mode: Mode): Lifecycle =
    { debug: debug, mode: mode, phase: Idle, last: Init, emitted: Set() }

  action initWith(debug: bool, mode: Mode): bool = lifecycle' = initially(debug, mode)
  action initEnabled = initWith(true, Complete)
  action initDisabled = initWith(false, Complete)
  action initStoppingOnly = initWith(true, StoppingOnly)

  action init = any { initEnabled, initDisabled }

  action take(from: Phase, reached: Phase, taken: Step): bool = all {
    lifecycle.phase == from,
    lifecycle' = { ...lifecycle, phase: reached, last: taken, emitted: published(lifecycle, taken) },
  }

  action spawn = take(Idle, ParentUp, Spawn)
  action spawnChild = take(ParentUp, ChildUp, SpawnChild)
  action kill = take(ChildUp, ChildUp, Kill)
  action stop = take(ChildUp, Stopped, Stop)

  action step = any { spawn, spawnChild, kill, stop }

  val invariant =
    lifecycle.emitted == (if (lifecycle.debug) complete(lifecycle.last) else Set())

  val stopWitness = lifecycle.last == Stop and lifecycle.emitted.size() == 3

  run lifecycleTest =
    initEnabled
      .then(spawn).expect(lifecycle.emitted == complete(Spawn))
      .then(spawnChild).expect(lifecycle.emitted == complete(SpawnChild))
      .then(kill).expect(lifecycle.emitted == complete(Kill))
      .then(kill).expect(lifecycle.emitted == complete(Kill))
      .then(stop).expect(lifecycle.emitted == complete(Stop))

  run lifecycleDisabledTest =
    initDisabled
      .then(spawn).expect(lifecycle.emitted == Set())
      .then(spawnChild).expect(lifecycle.emitted == Set())
      .then(kill).expect(lifecycle.emitted == Set())
      .then(stop).expect(lifecycle.emitted == Set())

  run stoppingOnlyTest =
    initStoppingOnly
      .then(spawn).expect(not(invariant))
      .then(spawnChild).expect(not(invariant))
      .then(kill).expect(not(invariant))
      .then(stop).expect(not(invariant) and lifecycle.emitted == Set({ source: "parent", line: "stopping" }))
}
