// SPDX-License-Identifier: Apache-2.0
// One representative scheduler task and cell. Ordered obligations abstract a
// finite tree with one child, one parent and one real /system observer.
module shutdown_runs {
  type Mode = Open | Drain | Closing | Sealed
  type Cell = Slot | Lent | Held | Dropped
  type Task = Empty | Queue | Popped | Runner | Retired
  type Obligation = ChildHook | ParentHook | NotifyUser | ReceiveUser | AwaitObserverReturn | SystemHook | NotifySystem | NotifyRoot | Finished
  type State = {mode: Mode, cell: Cell, task: Task, due: Obligation, fatal: bool, admissions: int,
    fresh: int, clones: int, moves: int, releases: int, invokes: int, completions: int}
  var s: State
  action init = s' = {mode: Open, cell: Slot, task: Empty, due: ChildHook, fatal: false, admissions: 0,
    fresh: 0, clones: 0, moves: 0, releases: 0, invokes: 0, completions: 0}
  val runnable = s.mode == Open or s.mode == Drain
  action admit = all {s.mode == Open, s' = s.with("admissions", s.admissions+1)}
  action terminate = all {s.mode == Open, s' = s.with("mode", Drain)}
  action fatalClose = all {runnable, s' = s.with("mode", Closing).with("fatal", true)}
  action normalClose = all {s.mode == Drain, s.due == Finished, s' = s.with("mode", Closing)}
  // A scheduler ticket can still be issued during internal draining.
  action schedule = all {runnable, s.task == Empty, s' = s.with("task", Queue)
    .with("fresh", s.fresh+1).with("clones", s.clones+1)}
  action pop = all {runnable, s.task == Queue, s' = s.with("task", Popped)}
  action take = all {runnable, s.task == Popped, s.cell == Slot,
    s' = s.with("task", Runner).with("cell", Lent)}
  action invoke = all {runnable, s.task == Runner, s' = s.with("invokes", s.invokes+1)}
  // Each arrow includes scheduling and execution of the required internal work
  // on its actual recipient. ReceiveUser needs the observer cell on the runner.
  action deliver(from: Obligation, nextDue: Obligation): bool = all {
    s.mode == Drain, s.due == from, from != ReceiveUser or s.task == Runner, s' = s.with("due", nextDue)}
  action internal = any {deliver(ChildHook, ParentHook), deliver(ParentHook, NotifyUser),
    deliver(NotifyUser, ReceiveUser), deliver(ReceiveUser, AwaitObserverReturn), deliver(SystemHook, NotifySystem),
    deliver(NotifySystem, NotifyRoot), deliver(NotifyRoot, Finished)}
  // Only returning the guard that received the notice acknowledges delivery.
  val dueAfterReturn = if (s.due == AwaitObserverReturn) SystemHook else s.due
  action again = all {runnable, s.task == Runner, s' = s.with("due", dueAfterReturn).with("task", Queue)
    .with("cell", Slot).with("moves", s.moves+1)}
  action giveBack = all {s.task == Runner, s' = s.with("due", dueAfterReturn).with("task", Retired)
    .with("cell", if (runnable) Slot else Held)}
  action cancel = all {not(runnable), s.task == Queue or s.task == Popped, s' = s.with("task", Retired)}
  action collect = all {not(runnable), s.cell == Slot, s' = s.with("cell", Held)}
  action seal = all {s.mode == Closing, s' = s.with("mode", Sealed)}
  action dispose = all {s.mode == Sealed, s.cell == Held, s' = s.with("cell", Dropped)}
  action release = all {s.task == Retired, runnable or s.mode == Sealed,
    s' = s.with("task", Empty).with("releases", s.releases+1)}
  action finish = all {s.mode == Sealed, s.cell == Dropped, s.task == Empty,
    s.completions == 0, s' = s.with("completions", s.completions+1)}
  val invariant = and {s.clones == s.fresh, s.clones == s.releases + (if (s.task == Empty) 0 else 1),
    (s.task == Runner) == (s.cell == Lent), s.cell != Dropped or s.mode == Sealed,
    runnable or s.fatal or s.due == Finished, s.completions <= 1,
    s.completions == 0 or (s.mode == Sealed and s.cell == Dropped and s.task == Empty)}
  action step = any {admit, terminate, fatalClose, normalClose, schedule, pop, take, invoke, internal,
    again, giveBack, cancel, collect, seal, dispose, release, finish, all {s.completions == 1, s' = s}}
  run normalTest = init.then(admit).then(terminate).then(schedule).then(pop).then(take).then(invoke).then(invoke)
    .then(again).then(pop).then(take).expect(s.clones == 1 and s.moves == 1 and s.invokes == 2)
    .then(internal).then(internal).then(internal).expect(s.due == ReceiveUser)
    .then(internal).then(giveBack).then(release)
    .then(internal).then(internal).then(internal).then(normalClose).then(collect).then(seal)
    .then(dispose).then(finish).then(step).expect(s.completions == 1 and invariant)
  run receiveUserNotice = init.then(terminate).then(schedule).then(pop).then(take)
    .then(internal).then(internal).then(internal).then(internal).expect(s.cell == Lent)
  run noSystemHookWhileLentTest = receiveUserNotice.then(internal).fail()
  run giveBackBeforeSystemHookTest = receiveUserNotice.expect(s.due == AwaitObserverReturn)
    .then(giveBack).expect(s.cell == Slot and s.due == SystemHook).then(internal).expect(s.due == NotifySystem)
  run againBeforeSystemHookTest = receiveUserNotice.expect(s.due == AwaitObserverReturn)
    .then(again).expect(s.cell == Slot and s.due == SystemHook).then(internal).expect(s.due == NotifySystem)
  run closeFirstTest = init.then(schedule).then(pop).then(take).then(terminate).then(fatalClose)
    .then(giveBack).expect(s.cell == Held).then(seal).then(dispose).then(release).then(finish).expect(invariant)
  run returnFirstTest = init.then(schedule).then(pop).then(take).then(giveBack).then(fatalClose)
    .then(collect).then(seal).then(release).then(dispose).then(finish).expect(invariant)
  run queuedTest = init.then(schedule).then(fatalClose).then(cancel).then(collect).then(seal)
    .then(dispose).then(release).then(finish).expect(invariant)
  run poppedTest = init.then(schedule).then(pop).then(fatalClose).then(collect).then(seal)
    .then(dispose).then(cancel).then(release).then(finish).expect(invariant)
  run admissionClosedTest = init.then(terminate).then(admit).fail()
  run noEarlyDropTest = init.then(fatalClose).then(collect).then(dispose).fail()
  run noEarlyFinishTest = init.then(schedule).then(pop).then(fatalClose).then(collect)
    .then(seal).then(dispose).then(finish).fail()
}
