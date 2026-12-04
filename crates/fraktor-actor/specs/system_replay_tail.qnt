// Pekko v2.0.0: ActorCell.systemInvoke puts the stash back in front of the
// rest when the cell walks down its state (ActorCell.scala:548). Once the
// cell has terminated, every message still to be replayed goes to
// deadLetters (ActorCell.scala:506-513, 550), with deadLetters as both
// sender and recipient. DeadLetterActorRef publishes a Terminate, a
// DeadLetterSuppression, as SuppressedDeadLetter and anything else as
// DeadLetter (ActorRef.scala:688-696, 705-713). The stash left when
// Terminate closes the cell is dropped with it (clearFieldsForTermination,
// ActorCell.scala:741-744).
// Terminate and DeathWatchNotification are never stashed
// (SystemMessage.scala:215-284), so no send reaches a replay that terminates
// with a tail; `setAside` fills the stash by hand, as the kernel's test does.
// One actor without children, suspended once, with up to three messages set
// aside. Each action is observed once the executor is idle.
module system_replay_tail {
  type Mode = Normal | DropTail
  type Kind = Terminate | Resume | Suspend
  type Phase = Running | Suspended | Terminated
  // Every letter of the tail has deadLetters as its sender and recipient.
  type Letter = { kind: Kind, suppressed: bool, viaDeadLetters: bool }
  type Observation = { letters: List[Letter], terminated: bool }
  type State = {
    mode: Mode,
    phase: Phase,
    stash: List[Kind],
    tail: List[Kind],
    observed: Observation,
  }
  var s: State

  pure val MaxSetAside = 3

  action initWith(mode: Mode): bool = s' = {
    mode: mode, phase: Running, stash: List(), tail: List(),
    observed: { letters: List(), terminated: false },
  }

  action init = initWith(Normal)
  action initDropTail = initWith(DropTail)

  action suspend = all {
    s.phase == Running,
    s' = { ...s, phase: Suspended },
  }

  action setAside(kind: Kind): bool = all {
    s.phase == Suspended, s.stash.length() < MaxSetAside,
    s' = { ...s, stash: s.stash.append(kind) },
  }

  pure def letterOf(kind: Kind): Letter = { kind: kind, suppressed: kind == Terminate, viaDeadLetters: true }

  pure def route(st: State, kind: Kind): State = {
    val routed = { ...st, tail: st.tail.append(kind) }
    if (st.mode == DropTail) routed
    else { ...routed, observed: { ...st.observed, letters: st.observed.letters.append(letterOf(kind)) } }
  }

  pure def terminate(st: State): State =
    { ...st, phase: Terminated, stash: List(), observed: { ...st.observed, terminated: true } }

  pure def invoke(st: State, kind: Kind): State =
    if (st.phase == Terminated) route(st, kind)
    else match kind {
      | Terminate => terminate(st)
      | Resume => { ...st, phase: Running }
      | Suspend => { ...st, phase: Suspended }
    }

  // The Resume walks the cell down to Running, so the stash replays after it.
  action resume = all {
    s.phase == Suspended,
    s' = s.stash.foldl({ ...s, phase: Running, stash: List() }, (st, kind) => invoke(st, kind)),
  }

  action stop = all {
    s.phase == Suspended,
    s' = terminate(s),
  }

  action step = any {
    suspend,
    nondet kind = Set(Terminate, Resume, Suspend).oneOf()
    setAside(kind),
    resume,
    stop,
  }

  val tailRouted = s.observed.letters == s.tail.foldl(List(), (letters, kind) => letters.append(letterOf(kind)))
  val invariant = tailRouted and s.observed.terminated == (s.phase == Terminated)

  val suspendTaken = s.phase != Running or s.observed.terminated
  val setAsideTaken = s.stash.length() > 0
  val tailTaken = s.tail.length() > 0
  val stopWithStashTaken = s.observed.terminated and s.tail.length() == 0

  run replayTailTest =
    init.then(suspend).then(setAside(Terminate)).then(setAside(Resume)).then(setAside(Suspend)).then(resume)
      .expect(invariant and s.observed.letters == List(letterOf(Resume), letterOf(Suspend)))

  run suppressedTailTest =
    init.then(suspend).then(setAside(Terminate)).then(setAside(Terminate)).then(resume)
      .expect(invariant and s.observed.letters == List(letterOf(Terminate)))

  run stashDroppedTest =
    init.then(suspend).then(setAside(Resume)).then(stop)
      .expect(invariant and s.observed.terminated and s.observed.letters == List())

  run droppedTailTest =
    initDropTail.then(suspend).then(setAside(Terminate)).then(setAside(Resume)).then(resume)
      .expect(not(tailRouted) and s.observed.terminated and s.observed.letters == List())
}
