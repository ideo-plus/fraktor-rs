// Negative controls for dead_letter_listener.qnt.
//
// Each `bug*` module exercises one defect. The same input paths drive
// crates/fraktor-actor/specs/dead_letter_listener.qnt for replay in Rust.
// `quint test --seed=0x12345 --out-itf='trace_{test}_{seq}.itf.json'`
// exports each transition's input as `replayInput`.
//
//   quint test --main=bugNoReset --match=noResetBreaksResumeTest docs/design/specs/dead_letter_listener_test.qnt
//   quint test --main=bugCountsSuppressed --match=countsSuppressedBreaksCountTest docs/design/specs/dead_letter_listener_test.qnt
//   quint test --main=bugLogsWhileSuspended --match=logsWhileSuspendedBreaksNoLogTest docs/design/specs/dead_letter_listener_test.qnt
//   quint test --main=bugResumeAtDeadline --match=resumeAtDeadlineBreaksStrictTest docs/design/specs/dead_letter_listener_test.qnt
//   quint test --main=bugOffByOneNotLogged --match=offByOneBreaksNotLoggedTest docs/design/specs/dead_letter_listener_test.qnt
//
// `quint verify` is not used: it needs Apalache, which the project keeps
// out of CI (docs/design/quint-in-ci.md).

module deadLetterListenerPaths {
  type Input = Start({ l: int, d: int }) | Counted | SuppressedEvent | AdvanceClock
  pure val logLimit = 2
  pure val shortSuspension = 1
  pure val longSuspension = 2
  var replayInput: Input

  action take(apply: (Input) => bool, input: Input): bool = all {
    replayInput' = input,
    apply(input),
  }

  action fillToLimit(apply: (Input) => bool, duration: int): bool =
    take(apply, Start({ l: logLimit, d: duration }))
      .then(take(apply, Counted))
      .then(take(apply, Counted))

  action noResetPath(apply: (Input) => bool): bool =
    fillToLimit(apply, shortSuspension)
      .then(take(apply, AdvanceClock))
      .then(take(apply, AdvanceClock))
      .then(take(apply, Counted))

  action suppressedPath(apply: (Input) => bool): bool =
    take(apply, Start({ l: logLimit, d: shortSuspension }))
      .then(take(apply, SuppressedEvent))

  action whileSuspendedPath(apply: (Input) => bool): bool =
    fillToLimit(apply, longSuspension).then(take(apply, Counted))

  action atDeadlinePath(apply: (Input) => bool): bool =
    fillToLimit(apply, longSuspension)
      .then(take(apply, AdvanceClock))
      .then(take(apply, AdvanceClock))
      .then(take(apply, Counted))

  action notLoggedPath(apply: (Input) => bool): bool =
    fillToLimit(apply, shortSuspension)
      .then(take(apply, Counted))
      .then(take(apply, AdvanceClock))
      .then(take(apply, AdvanceClock))
      .then(take(apply, Counted))
}

// Defect: a resume forgets to reset the counter.
module bugNoReset {
  import deadLetterListenerPaths.*

  type Mode = Logging | Suspended

  var mode: Mode
  var count: int
  var now: int
  var deadline: int
  var received: int
  var base: int
  var justResumed: bool

  action init = all {
    mode' = Logging, count' = 0, now' = 0, deadline' = 0,
    received' = 0, base' = 0, justResumed' = false,
  }

  action receive = all {
    now' = now,
    received' = received + 1,
    if (mode == Logging) all {
      justResumed' = false,
      base' = base,
      if (count + 1 == logLimit) all {
        mode' = Suspended, count' = count + 1, deadline' = now + shortSuspension,
      } else all {
        mode' = Logging, count' = count + 1, deadline' = deadline,
      },
    } else if (now > deadline) all {
      // BUG: count keeps its value instead of resetting to 0.
      mode' = Logging, count' = count + 1, deadline' = deadline,
      base' = received + 1, justResumed' = true,
    } else all {
      mode' = Suspended, count' = count + 1, deadline' = deadline,
      base' = base, justResumed' = false,
    },
  }

  action tick = all {
    now' = now + 1,
    mode' = mode, count' = count, deadline' = deadline,
    received' = received, base' = base, justResumed' = false,
  }

  val countIsUnsuppressedSeen = count == received - base
  val resumeResetsCount = justResumed implies (count == 0 and mode == Logging)
  val invariant = countIsUnsuppressedSeen and resumeResetsCount

  run noResetBreaksResumeTest =
    noResetPath(input => match input {
      | Start(_) => init
      | Counted => receive
      | AdvanceClock => tick
      | SuppressedEvent => all { false, init }
    }).expect(not(resumeResetsCount))
}

// Defect: suppressed events are counted like the others.
module bugCountsSuppressed {
  import deadLetterListenerPaths.*

  type Mode = Logging | Suspended

  var mode: Mode
  var count: int
  var received: int
  var base: int

  action init = all {
    mode' = Logging, count' = 0, received' = 0, base' = 0,
  }

  action receiveCounted = all {
    mode' = mode, count' = count + 1, received' = received + 1, base' = base,
  }

  // BUG: a suppressed arrival goes through the counting action.
  action receiveSuppressed = all {
    mode' = mode, count' = count + 1, received' = received, base' = base,
  }

  val countIsUnsuppressedSeen = count == received - base
  val invariant = countIsUnsuppressedSeen

  run countsSuppressedBreaksCountTest =
    suppressedPath(input => match input {
      | Start(_) => init
      | SuppressedEvent => receiveSuppressed
      | _ => all { false, init }
    }).expect(not(countIsUnsuppressedSeen))
}

// Defect: events are logged while suspended, before the deadline.
module bugLogsWhileSuspended {
  import deadLetterListenerPaths.*

  type Mode = Logging | Suspended

  var mode: Mode
  var count: int
  var now: int
  var deadline: int
  var logged: int
  var loggedAtSuspend: int

  action init = all {
    mode' = Logging, count' = 0, now' = 0, deadline' = 0, logged' = 0, loggedAtSuspend' = -1,
  }

  action receive = all {
    now' = now,
    if (mode == Logging) all {
      logged' = logged + 1,
      if (count + 1 == logLimit) all {
        mode' = Suspended, count' = count + 1, deadline' = now + longSuspension, loggedAtSuspend' = logged + 1,
      } else all {
        mode' = Logging, count' = count + 1, deadline' = deadline, loggedAtSuspend' = loggedAtSuspend,
      },
    } else all {
      // BUG: the suspended branch logs the event.
      mode' = Suspended, count' = count + 1, deadline' = deadline,
      logged' = logged + 1, loggedAtSuspend' = loggedAtSuspend,
    },
  }

  val noLogWhileSuspended = mode == Suspended implies logged == loggedAtSuspend
  val invariant = noLogWhileSuspended

  run logsWhileSuspendedBreaksNoLogTest =
    whileSuspendedPath(input => match input {
      | Start(_) => init
      | Counted => receive
      | _ => all { false, init }
    }).expect(not(noLogWhileSuspended))
}

// Defect: a resume happens at the deadline itself, not strictly after it.
module bugResumeAtDeadline {
  import deadLetterListenerPaths.*

  type Mode = Logging | Suspended

  var mode: Mode
  var count: int
  var now: int
  var deadline: int
  var resumeNow: int
  var resumeDeadline: int

  action init = all {
    mode' = Logging, count' = 0, now' = 0, deadline' = 0, resumeNow' = -2, resumeDeadline' = -2,
  }

  action receive = all {
    now' = now,
    if (mode == Logging) all {
      resumeNow' = resumeNow, resumeDeadline' = resumeDeadline,
      if (count + 1 == logLimit) all {
        mode' = Suspended, count' = count + 1, deadline' = now + longSuspension,
      } else all {
        mode' = Logging, count' = count + 1, deadline' = deadline,
      },
      // BUG: >= instead of >.
    } else if (now >= deadline) all {
      mode' = Logging, count' = 0, deadline' = deadline,
      resumeNow' = now, resumeDeadline' = deadline,
    } else all {
      mode' = Suspended, count' = count + 1, deadline' = deadline,
      resumeNow' = resumeNow, resumeDeadline' = resumeDeadline,
    },
  }

  action tick = all {
    now' = now + 1,
    mode' = mode, count' = count, deadline' = deadline,
    resumeNow' = resumeNow, resumeDeadline' = resumeDeadline,
  }

  val deadlineIsStrict = resumeNow == -2 or resumeNow > resumeDeadline
  val invariant = deadlineIsStrict

  run resumeAtDeadlineBreaksStrictTest =
    atDeadlinePath(input => match input {
      | Start(_) => init
      | Counted => receive
      | AdvanceClock => tick
      | SuppressedEvent => all { false, init }
    }).expect(resumeNow == longSuspension and not(deadlineIsStrict))
}

// Defect: the "not logged" figure of the resume line is one too large.
module bugOffByOneNotLogged {
  import deadLetterListenerPaths.*

  type Mode = Logging | Suspended

  var mode: Mode
  var count: int
  var now: int
  var deadline: int
  var lastNotLogged: int

  action init = all {
    mode' = Logging, count' = 0, now' = 0, deadline' = 0, lastNotLogged' = -1,
  }

  action receive = all {
    now' = now,
    if (mode == Logging) all {
      lastNotLogged' = lastNotLogged,
      if (count + 1 == logLimit) all {
        mode' = Suspended, count' = count + 1, deadline' = now + shortSuspension,
      } else all {
        mode' = Logging, count' = count + 1, deadline' = deadline,
      },
    } else if (now > deadline) all {
      // BUG: count - limit instead of count - limit - 1.
      mode' = Logging, lastNotLogged' = (count + 1) - logLimit, count' = 0, deadline' = deadline,
    } else all {
      mode' = Suspended, count' = count + 1, deadline' = deadline, lastNotLogged' = lastNotLogged,
    },
  }

  action tick = all {
    now' = now + 1,
    mode' = mode, count' = count, deadline' = deadline, lastNotLogged' = lastNotLogged,
  }

  // The resume line must report count - limit - 1 = 4 - 2 - 1 = 1 for the
  // trace of the run: two logged, one counted while suspended, and the
  // fourth event resumes logging.
  val notLoggedIsExact = lastNotLogged == -1 or lastNotLogged == 1
  val invariant = notLoggedIsExact

  run offByOneBreaksNotLoggedTest =
    notLoggedPath(input => match input {
      | Start(_) => init
      | Counted => receive
      | AdvanceClock => tick
      | SuppressedEvent => all { false, init }
    }).expect(not(notLoggedIsExact))
}

module dead_letter_listener_test {
  import deadLetterListenerPaths.*
  import dead_letter_listener.* from "../../../crates/fraktor-actor/specs/dead_letter_listener"

  action applyInput(input: Input): bool = match input {
    | Start(settings) => initWith(settings.l, settings.d)
    | Counted => receiveDeadLetter
    | SuppressedEvent => receiveSuppressed
    | AdvanceClock => tick
  }

  run resetAfterDeadlineTest =
    noResetPath(applyInput).expect(justResumed and now > deadline and count == 0)

  run suppressedEventTest =
    suppressedPath(applyInput).expect(count == 0 and logged == 0)

  run noLogWhileSuspendedTest =
    whileSuspendedPath(applyInput).expect(mode == Suspended and now < deadline and count == 3 and logged == 2)

  run staysSuspendedAtDeadlineTest =
    atDeadlinePath(applyInput).expect(mode == Suspended and now == deadline and count == 3 and logged == 2)

  run resumeNotLoggedCountTest =
    notLoggedPath(applyInput).expect(justResumed and lastLogCount == 4 and lastNotLogged == 1)
}
