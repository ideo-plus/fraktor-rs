// SPDX-License-Identifier: Apache-2.0
// Each input before drain is one guardian delivery turn. The child is already
// running (and has resumed from a failure in the direct /user case). Drain
// abstracts the remaining child shutdown. A down guardian can still receive
// an envelope while the system's delivery boundary is open.
module guardian_delivery {
  type State = {
    remaining: List[str],
    input: str,
    userStopping: bool,
    rootDown: bool,
    systemDown: bool,
    childStopped: bool,
    systemTerminated: bool,
    pendingHookSenders: List[str],
    hookSenders: List[str],
    errors: List[(str, str, str)],
    rootKillLetters: List[(str, str)],
  }

  pure val rootFailure = ("ActorKilledException", "LocalActorRefProvider", "guardian Actor[pekko://Stop/] failed, shutting down!")
  pure val systemFailure = [
    ("ActorKilledException", "LocalActorRefProvider", "guardian failed, shutting down system"),
    ("ActorKilledException", "pekko://Stop/system", "Kill"),
  ]

  var state: State

  action start(inputs: List[str]): bool = state' = {
    remaining: inputs, input: "ready",
    userStopping: false, rootDown: false, systemDown: false,
    childStopped: false, systemTerminated: false,
    pendingHookSenders: [], hookSenders: [], errors: [], rootKillLetters: [],
  }

  action initDirect = start(["kill_user_direct", "drain"])
  action initOverlap = start(["poison_user_selected", "kill_root_selected", "kill_system_selected", "drain"])
  action initRepeat = start(["kill_root_selected", "kill_root_direct", "drain"])
  action init = any { initDirect, initOverlap, initRepeat }

  pure def receiveRoot(s: State, sender: str): State =
    if (s.rootDown) { ...s, rootKillLetters: s.rootKillLetters.append((sender, "root")) }
    else { ...s, rootDown: true, systemDown: true, userStopping: true, errors: s.errors.append(rootFailure) }

  pure def receiveSystem(s: State): State =
    if (s.systemDown) s
    else { ...s, systemDown: true, userStopping: true, errors: s.errors.concat(systemFailure) }

  action take(input: str, update: (State) => State): bool = all {
    state.remaining.length() > 0,
    state.remaining[0] == input,
    state' = { ...update(state), input: input, remaining: state.remaining.tail() },
  }

  action killUserDirect = take("kill_user_direct", s => { ...s, userStopping: true, pendingHookSenders: ["deadLetters"] })
  action poisonUserSelected = take("poison_user_selected", s => { ...s, userStopping: true })
  action killRootSelected = take("kill_root_selected", s => receiveRoot(s, "deadLetters"))
  action killSystemSelected = take("kill_system_selected", receiveSystem)
  action killRootDirect = take("kill_root_direct", s => receiveRoot(s, "a"))
  action drain = take("drain", s => {
    ...s, childStopped: s.userStopping, systemTerminated: s.userStopping, hookSenders: s.pendingHookSenders,
  })

  action step = any { killUserDirect, poisonUserSelected, killRootSelected, killSystemSelected, killRootDirect, drain }

  val invariant = all {
    state.rootDown implies state.systemDown,
    state.rootKillLetters.length() > 0 implies state.rootDown,
    state.childStopped == state.systemTerminated,
    state.systemTerminated implies state.remaining.length() == 0,
  }

  run directUserTest = initDirect.then(killUserDirect).then(drain)
    .expect(state.childStopped and state.hookSenders == ["deadLetters"] and invariant)
  run overlappingStopTest = initOverlap.then(poisonUserSelected).then(killRootSelected)
    .then(killSystemSelected).then(drain)
    .expect(state.systemTerminated and state.errors == [rootFailure] and invariant)
  run downRootTest = initRepeat.then(killRootSelected).then(killRootDirect).then(drain)
    .expect(state.systemTerminated and state.errors == [rootFailure] and state.rootKillLetters == [("a", "root")] and invariant)
}
