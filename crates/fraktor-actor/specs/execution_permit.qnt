// The execution permit of a system (#688;
// crates/fraktor-actor/src/kernel/executor/gated_executor.rs and
// crates/fraktor-actor/src/adaptor/held_permits.rs).
//
// Each system has one permit. A thread that calls into a system either
// takes the permit, reuses the permit it already holds further out on its
// own call stack, or is refused at once when another thread holds it
// (`already borrowed: re-entrant or concurrent use`, until stage 5, #256).
// A call that returns or unwinds gives back only what it took: a reuse
// gives back nothing, and the call that took the permit releases it.
//
// A thread's call stack is a list of frames. `Take(s)` is the frame that
// took the permit of `s`, `Reuse(s)` a frame that runs inside it. The
// record of the permits a thread holds is the thread local of
// `held_permits.rs`, which the implementation reads to choose between
// taking and reusing; here it is the set of `Take` frames on the stack.
module execution_permit {
  type Tid = TA | TB
  type Sys = S1 | S2
  type Frame = Take(Sys) | Reuse(Sys)
  type Outcome = Taken | Reused | Refused | Returned | NoOutcome

  pure val threads: Set[Tid] = Set(TA, TB)
  pure val systems: Set[Sys] = Set(S1, S2)
  pure val maxDepth = 4

  var stacks: Tid -> List[Frame]
  var holder: Sys -> Set[Tid]
  var last: Outcome

  pure def frameSystem(f: Frame): Sys = match f {
    | Take(s) => s
    | Reuse(s) => s
  }

  pure def takes(stack: List[Frame], s: Sys): bool =
    stack.indices().exists(i => stack[i] == Take(s))

  pure def dropLast(stack: List[Frame]): List[Frame] = stack.slice(0, stack.length() - 1)

  action init = all {
    stacks' = threads.mapBy(_ => List()),
    holder' = systems.mapBy(_ => Set()),
    last' = NoOutcome,
  }

  // A call into `s` from thread `t` (`GatedExecutor::lend`).
  action call(t: Tid, s: Sys): bool = all {
    stacks.get(t).length() < maxDepth,
    if (takes(stacks.get(t), s)) all {
      stacks' = stacks.set(t, stacks.get(t).append(Reuse(s))),
      holder' = holder,
      last' = Reused,
    } else if (holder.get(s) == Set()) all {
      stacks' = stacks.set(t, stacks.get(t).append(Take(s))),
      holder' = holder.set(s, Set(t)),
      last' = Taken,
    } else all {
      stacks' = stacks,
      holder' = holder,
      last' = Refused,
    },
  }

  // The innermost call of `t` returns or unwinds.
  action leave(t: Tid): bool = all {
    stacks.get(t).length() > 0,
    val top = stacks.get(t)[stacks.get(t).length() - 1]
    all {
      stacks' = stacks.set(t, dropLast(stacks.get(t))),
      holder' = match top {
        | Take(s) => holder.set(s, Set())
        | Reuse(_) => holder
      },
      last' = Returned,
    },
  }

  // A panic unwinds every call of `t`.
  action unwindAll(t: Tid): bool = all {
    stacks.get(t).length() > 0,
    stacks' = stacks.set(t, List()),
    holder' = holder.keys().mapBy(s => if (takes(stacks.get(t), s)) Set() else holder.get(s)),
    last' = Returned,
  }

  action step = {
    nondet t = threads.oneOf()
    nondet s = systems.oneOf()
    any { call(t, s), leave(t), unwindAll(t) }
  }

  // At most one thread drives a system.
  val oneDriver = systems.forall(s => holder.get(s).size() <= 1)

  // The holder is exactly the thread that has the `Take` frame of the
  // system on its stack, and no stack has two.
  val holderMatchesStacks = systems.forall(s => threads.forall(t =>
    holder.get(s).contains(t) == takes(stacks.get(t), s)
    and stacks.get(t).indices().filter(i => stacks.get(t)[i] == Take(s)).size() <= 1
  ))

  // A reuse runs only above the take of the same system on the same stack.
  val reuseAboveTake = threads.forall(t => stacks.get(t).indices().forall(i =>
    match stacks.get(t)[i] {
      | Reuse(s) => stacks.get(t).indices().exists(j => j < i and stacks.get(t)[j] == Take(s))
      | Take(_) => true
    }
  ))

  // A thread with an empty stack holds nothing, after a return or an unwind.
  val emptyStackHoldsNothing = threads.forall(t =>
    stacks.get(t).length() == 0 implies systems.forall(s => not(holder.get(s).contains(t)))
  )

  val invariant = oneDriver and holderMatchesStacks and reuseAboveTake and emptyStackHoldsNothing

  // Each run below has a Rust counterpart in
  // crates/fraktor-actor/tests/system_reentry_test.rs that drives the real
  // executor through the same steps.

  // Reentry from receive on the same thread is reused
  // (`run_one_from_receive_delivers_to_another_actor_before_the_receive_returns`).
  run sameThreadReentryIsReusedTest =
    init.then(call(TA, S1)).expect(last == Taken)
      .then(call(TA, S1)).expect(last == Reused)
      .then(leave(TA)).expect(holder.get(S1) == Set(TA))
      .then(leave(TA)).expect(holder.get(S1) == Set())

  // Another thread is refused while the first one drives the system
  // (`another_thread_is_refused_while_a_receive_drives_the_system`).
  run anotherThreadIsRefusedTest =
    init.then(call(TA, S1))
      .then(call(TB, S1)).expect(last == Refused and holder.get(S1) == Set(TA) and stacks.get(TB) == List())

  // A call through another system reaches the first system again
  // (`reentry_through_another_system_reaches_the_first_system_again`).
  run reentryThroughAnotherSystemTest =
    init.then(call(TA, S1)).then(call(TA, S2)).expect(last == Taken)
      .then(call(TA, S1)).expect(last == Reused and holder.get(S1) == Set(TA) and holder.get(S2) == Set(TA))

  // An unwind gives every permit back, so another thread can take it
  // (`the_system_is_free_again_after_a_nested_call_unwinds`).
  run unwindReturnsThePermitTest =
    init.then(call(TA, S1)).then(call(TA, S1)).then(call(TA, S2))
      .then(unwindAll(TA)).expect(holder.get(S1) == Set() and holder.get(S2) == Set())
      .then(call(TB, S1)).expect(last == Taken)
}
