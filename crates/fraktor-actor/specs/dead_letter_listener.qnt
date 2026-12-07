module listener_lifecycle {
  type Lifecycle = {
    unlimited: bool,
    starts: int,
    replacementRunning: bool,
    pendingStop: int,
    limitLogs: int,
    subscriberStopped: bool,
    infoSubscribed: bool,
    sawInfo: bool,
    cycleDetected: bool,
  }
  type LifecycleAction = Dormant | StartUnlimited | StartCounted | StopSubscriber | SubscribeInfo
    | SendToStoppedSubscriber | ReachLimit | ReplaceListener | DrainStop

  var lifecycle: Lifecycle
  var lifecycleAction: LifecycleAction

  action updateLifecycle(state: Lifecycle, label: LifecycleAction): bool = all {
    lifecycle' = state,
    lifecycleAction' = label,
  }

  pure val dormant = {
    unlimited: false, starts: 0, replacementRunning: false, pendingStop: 0, limitLogs: 0,
    subscriberStopped: false, infoSubscribed: false, sawInfo: false, cycleDetected: false,
  }

  action initDormant = updateLifecycle(dormant, Dormant)
  action keepLifecycle = updateLifecycle(lifecycle, lifecycleAction)

  action startLifecycle(unlimited: bool, label: LifecycleAction): bool =
    updateLifecycle({ ...dormant, unlimited: unlimited, starts: 1 }, label)

  action startUnlimited = startLifecycle(true, StartUnlimited)
  action startCounted = startLifecycle(false, StartCounted)

  action stopSubscriber = all {
    lifecycle.unlimited,
    not(lifecycle.subscriberStopped),
    updateLifecycle({ ...lifecycle, subscriberStopped: true }, StopSubscriber),
  }

  action subscribeInfo = all {
    lifecycle.unlimited,
    lifecycle.subscriberStopped,
    not(lifecycle.infoSubscribed),
    not(lifecycle.sawInfo),
    updateLifecycle({ ...lifecycle, infoSubscribed: true }, SubscribeInfo),
  }

  // A failed Info delivery can feed the listener again until the unsubscriber runs.
  pure def afterSend(s: Lifecycle, unsubscriberRuns: bool): Lifecycle = {
    ...s, sawInfo: true, infoSubscribed: not(unsubscriberRuns), cycleDetected: not(unsubscriberRuns),
  }

  action sendToStoppedSubscriber = all {
    lifecycle.unlimited and lifecycle.subscriberStopped and lifecycle.infoSubscribed,
    updateLifecycle(afterSend(lifecycle, true), SendToStoppedSubscriber),
  }

  // Negative control (#457): unsubscriber fails to remove the stopped Info subscriber.
  action sendToStoppedSubscriberBugCycle = all {
    lifecycle.unlimited and lifecycle.subscriberStopped and lifecycle.infoSubscribed,
    updateLifecycle(afterSend(lifecycle, false), SendToStoppedSubscriber),
  }

  action reachLimit = all {
    not(lifecycle.unlimited) and lifecycle.starts == 1 and lifecycle.pendingStop == 0 and lifecycle.limitLogs == 0,
    updateLifecycle({ ...lifecycle, pendingStop: 1, limitLogs: 1, sawInfo: true }, ReachLimit),
  }

  action replaceListener = all {
    lifecycle.starts == 1 and lifecycle.pendingStop == 1,
    updateLifecycle({ ...lifecycle, starts: 2, replacementRunning: true }, ReplaceListener),
  }

  action drainStop = all {
    lifecycle.pendingStop > 0,
    val stopsCurrent = lifecycle.pendingStop == lifecycle.starts
    updateLifecycle({ ...lifecycle, replacementRunning: lifecycle.replacementRunning and not(stopsCurrent), pendingStop: 0 }, DrainStop),
  }

  // Negative control (#240/#496): stale stop envelope stops the replacement listener.
  action drainStopBugKillsReplacement = all {
    lifecycle.pendingStop > 0,
    updateLifecycle({ ...lifecycle, replacementRunning: false, pendingStop: 0 }, DrainStop),
  }

  val unlimitedConverges = lifecycle.sawInfo and not(lifecycle.infoSubscribed) and not(lifecycle.cycleDetected)
  val replacementSurvives = lifecycle.starts == 2 and lifecycle.replacementRunning and lifecycle.limitLogs == 1
  val noLifecycleCycle = not(lifecycle.cycleDetected)
  val replacementNotKilledByStaleStop = lifecycle.starts == 2 implies lifecycle.replacementRunning
  val lifecycleInvariant = noLifecycleCycle and replacementNotKilledByStaleStop
}

// Shutdown dead-letter suppression (Pekko v2.0.0 DeadLetterListener.scala:43,53,169-193,
// DeadLetterListenerShutdownSpec.scala:106-183).
//
// When `pekko.log-dead-letters-during-shutdown = off`, dead letters are suppressed only
// while a terminating CoordinatedShutdown is in progress. A non-terminating run
// (`terminate-actor-system = off`, globally or via `reason-overrides`) leaves a shutdown
// reason set on a still-running system and must keep logging dead letters.
module shutdown_suppression {
  type ShutdownPhase =
    | Running
    | TerminatingShutdown
    | NonTerminatingShutdown
    | ReasonOverrideNonTerminatingShutdown

  type ShutdownOutcome =
    | Idle
    | Logged
    | SuppressedByShutdown

  type ShutdownState = {
    logDuringShutdown: bool,
    phase: ShutdownPhase,
    logged: int,
    suppressed: int,
    lastOutcome: ShutdownOutcome,
  }

  var shutdown: ShutdownState

  pure def terminatingShutdownInProgress(phase: ShutdownPhase): bool =
    phase == TerminatingShutdown

  pure def suppressedDuringShutdown(logSetting: bool, phase: ShutdownPhase): bool =
    not(logSetting) and terminatingShutdownInProgress(phase)

  action initShutdownWith(logSetting: bool): bool =
    shutdown' = {
      logDuringShutdown: logSetting,
      phase: Running,
      logged: 0,
      suppressed: 0,
      lastOutcome: Idle,
    }

  action keepShutdown =
    shutdown' = shutdown

  action beginTerminatingShutdown = all {
    shutdown.phase == Running,
    shutdown' = { ...shutdown, phase: TerminatingShutdown, lastOutcome: Idle },
  }

  action beginNonTerminatingShutdown = all {
    shutdown.phase == Running,
    shutdown' = { ...shutdown, phase: NonTerminatingShutdown, lastOutcome: Idle },
  }

  action beginReasonOverrideNonTerminatingShutdown = all {
    shutdown.phase == Running,
    shutdown' = { ...shutdown, phase: ReasonOverrideNonTerminatingShutdown, lastOutcome: Idle },
  }

  action receiveDuringShutdown =
    if (suppressedDuringShutdown(shutdown.logDuringShutdown, shutdown.phase)) {
      shutdown' = { ...shutdown, suppressed: shutdown.suppressed + 1, lastOutcome: SuppressedByShutdown }
    } else {
      shutdown' = { ...shutdown, logged: shutdown.logged + 1, lastOutcome: Logged }
    }

  // Negative control (#1801): ignores log-dead-letters-during-shutdown = off while terminating.
  action receiveDuringShutdownBugLogsWhileTerminating =
    shutdown' = { ...shutdown, logged: shutdown.logged + 1, lastOutcome: Logged }

  // Negative control (#1801 / Pekko #3256): suppresses whenever any shutdown reason is present,
  // ignoring non-terminating terminate-actor-system / reason-overrides.
  action receiveDuringShutdownBugSuppressesNonTerminating =
    if (not(shutdown.logDuringShutdown) and shutdown.phase != Running) {
      shutdown' = { ...shutdown, suppressed: shutdown.suppressed + 1, lastOutcome: SuppressedByShutdown }
    } else {
      shutdown' = { ...shutdown, logged: shutdown.logged + 1, lastOutcome: Logged }
    }

  val noLogWhenShutdownSuppressed =
    suppressedDuringShutdown(shutdown.logDuringShutdown, shutdown.phase) implies shutdown.lastOutcome != Logged
  val activeShutdownLogsDeadLetters =
    not(suppressedDuringShutdown(shutdown.logDuringShutdown, shutdown.phase)) implies shutdown.lastOutcome != SuppressedByShutdown
  val shutdownInvariant = noLogWhenShutdownSuppressed and activeShutdownLogsDeadLetters
}

// DeadLetterListener (crates/fraktor-actor-kernel/src/kernel/event/dead_letter_listener.rs).
//
// The counting state machine that logs dead letters up to a limit, then
// suspends logging for a duration, then resumes on the first event after
// the deadline and resets its counter. Time is a step counter; the limit
// and the suspend duration are state variables set by initWith, because a
// `const` left uninitialized makes the CI check fail with QNT500. The
// limit -1 stands for Unlimited. Suppressed events (a SuppressedDeadLetter,
// or a payload the system registered) never reach the counting actions:
// receiveSuppressed models their arrival and changes nothing but the
// ghost of what arrived last.
module dead_letter_listener {
  import listener_lifecycle.*
  import shutdown_suppression.*

  type Mode = Logging | Suspended
  type Kind = DeadLetterKind | DroppedKind | UnhandledKind | SuppressedKind

  var mode: Mode
  var count: int
  var now: int
  var deadline: int
  var limit: int
  var duration: int
  // Ghosts the invariants read: unsuppressed events received since the
  // last reset, log lines emitted, the count the last log line carried,
  // the log total at the moment of suspension, and the last resume.
  var received: int
  var base: int
  var logged: int
  var lastLogCount: int
  var loggedAtSuspend: int
  var lastKind: Kind
  var lastNotLogged: int
  var resumeNow: int
  var resumeDeadline: int
  var justResumed: bool

  action initWithShutdown(l: int, d: int, logOnShutdown: bool): bool = all {
    initDormant,
    initShutdownWith(logOnShutdown),
    limit' = l,
    duration' = d,
    mode' = Logging,
    count' = 0,
    now' = 0,
    deadline' = 0,
    received' = 0,
    base' = 0,
    logged' = 0,
    lastLogCount' = -1,
    loggedAtSuspend' = -1,
    lastKind' = SuppressedKind,
    lastNotLogged' = -1,
    resumeNow' = -2,
    resumeDeadline' = -2,
    justResumed' = false,
  }

  action initWith(l: int, d: int): bool = initWithShutdown(l, d, false)

  action init = {
    nondet l = Set(-1, 1, 2, 4).oneOf()
    nondet d = Set(0, 2, 5).oneOf()
    nondet logOnShutdown = Set(false, true).oneOf()
    initWithShutdown(l, d, logOnShutdown)
  }

  action keepCounting = all {
    mode' = mode, count' = count, now' = now, deadline' = deadline,
    limit' = limit, duration' = duration,
    received' = received, base' = base, logged' = logged,
    lastLogCount' = lastLogCount, loggedAtSuspend' = loggedAtSuspend,
    lastKind' = lastKind, lastNotLogged' = lastNotLogged,
    resumeNow' = resumeNow, resumeDeadline' = resumeDeadline,
    justResumed' = justResumed,
  }

  // One unsuppressed dead letter of the given kind arrives. The three
  // counted kinds share the counting, so one action serves them; the kind
  // is kept only as a ghost.
  action receiveCounted(kind: Kind): bool = all {
    keepLifecycle,
    keepShutdown,
    lastKind' = kind,
    limit' = limit,
    duration' = duration,
    now' = now,
    if (mode == Logging) all {
      received' = received + 1,
      logged' = logged + 1,
      lastLogCount' = count + 1,
      justResumed' = false,
      if (limit >= 1 and count + 1 == limit) all {
        mode' = Suspended,
        count' = count + 1,
        deadline' = now + duration,
        loggedAtSuspend' = logged + 1,
        base' = base,
        lastNotLogged' = lastNotLogged,
        resumeNow' = resumeNow,
        resumeDeadline' = resumeDeadline,
      } else all {
        mode' = Logging,
        count' = count + 1,
        deadline' = deadline,
        loggedAtSuspend' = loggedAtSuspend,
        base' = base,
        lastNotLogged' = lastNotLogged,
        resumeNow' = resumeNow,
        resumeDeadline' = resumeDeadline,
      },
    } else if (now > deadline) all {
      // Resume: this event is logged with the pre-reset count, then the
      // counter resets.
      received' = received + 1,
      logged' = logged + 1,
      lastLogCount' = count + 1,
      mode' = Logging,
      count' = 0,
      deadline' = deadline,
      loggedAtSuspend' = loggedAtSuspend,
      resumeNow' = now,
      resumeDeadline' = deadline,
      justResumed' = true,
      lastNotLogged' = count - limit,
      base' = received + 1,
    } else all {
      received' = received + 1,
      logged' = logged,
      lastLogCount' = lastLogCount,
      mode' = Suspended,
      count' = count + 1,
      deadline' = deadline,
      loggedAtSuspend' = loggedAtSuspend,
      lastNotLogged' = lastNotLogged,
      resumeNow' = resumeNow,
      resumeDeadline' = resumeDeadline,
      justResumed' = false,
      base' = base,
    },
  }

  action receiveDeadLetter = receiveCounted(DeadLetterKind)
  action receiveDropped = receiveCounted(DroppedKind)
  action receiveUnhandled = receiveCounted(UnhandledKind)

  // A suppressed event arrives: it is neither counted nor logged.
  action receiveSuppressed = all {
    keepLifecycle,
    keepShutdown,
    lastKind' = SuppressedKind,
    mode' = mode, count' = count, now' = now, deadline' = deadline,
    limit' = limit, duration' = duration,
    received' = received, logged' = logged, lastLogCount' = lastLogCount,
    loggedAtSuspend' = loggedAtSuspend,
    lastNotLogged' = lastNotLogged,
    resumeNow' = resumeNow, resumeDeadline' = resumeDeadline,
    justResumed' = false,
    base' = base,
  }

  action tick = all {
    keepLifecycle,
    keepShutdown,
    now < 12,
    now' = now + 1,
    mode' = mode, count' = count, deadline' = deadline,
    limit' = limit, duration' = duration,
    received' = received, logged' = logged, lastLogCount' = lastLogCount,
    loggedAtSuspend' = loggedAtSuspend, lastKind' = lastKind,
    lastNotLogged' = lastNotLogged,
    resumeNow' = resumeNow, resumeDeadline' = resumeDeadline,
    justResumed' = false,
    base' = base,
  }

  action lifecycleStartUnlimited = all { lifecycle.starts == 0, startUnlimited, keepCounting, keepShutdown }
  action lifecycleStartCounted = all { lifecycle.starts == 0, startCounted, keepCounting, keepShutdown }
  action lifecycleStopSubscriber = all { lifecycle.starts >= 1, stopSubscriber, keepCounting, keepShutdown }
  action lifecycleSubscribeInfo = all { lifecycle.starts >= 1, subscribeInfo, keepCounting, keepShutdown }
  action lifecycleSendToStoppedSubscriber = all { lifecycle.starts >= 1, sendToStoppedSubscriber, keepCounting, keepShutdown }
  action lifecycleSendToStoppedSubscriberBugCycle = all { lifecycle.starts >= 1, sendToStoppedSubscriberBugCycle, keepCounting, keepShutdown }
  action lifecycleReachLimit = all { lifecycle.starts >= 1, reachLimit, keepCounting, keepShutdown }
  action lifecycleReplaceListener = all { lifecycle.starts >= 1, replaceListener, keepCounting, keepShutdown }
  action lifecycleDrainStop = all { lifecycle.starts >= 1, drainStop, keepCounting, keepShutdown }
  action lifecycleDrainStopBugKillsReplacement = all { lifecycle.starts >= 1, drainStopBugKillsReplacement, keepCounting, keepShutdown }

  action shutdownBeginTerminating = all { beginTerminatingShutdown, keepCounting, keepLifecycle }
  action shutdownBeginNonTerminating = all { beginNonTerminatingShutdown, keepCounting, keepLifecycle }
  action shutdownBeginReasonOverrideNonTerminating = all { beginReasonOverrideNonTerminatingShutdown, keepCounting, keepLifecycle }
  action shutdownReceiveDeadLetter = all { receiveDuringShutdown, keepCounting, keepLifecycle }
  action shutdownReceiveDeadLetterBugLogsWhileTerminating = all { receiveDuringShutdownBugLogsWhileTerminating, keepCounting, keepLifecycle }
  action shutdownReceiveDeadLetterBugSuppressesNonTerminating = all { receiveDuringShutdownBugSuppressesNonTerminating, keepCounting, keepLifecycle }

  action step = any {
    receiveDeadLetter, receiveDropped, receiveUnhandled, receiveSuppressed, tick,
    lifecycleStartUnlimited, lifecycleStartCounted,
    lifecycleStopSubscriber, lifecycleSubscribeInfo, lifecycleSendToStoppedSubscriber,
    lifecycleReachLimit, lifecycleReplaceListener, lifecycleDrainStop,
    shutdownBeginTerminating, shutdownBeginNonTerminating,
    shutdownBeginReasonOverrideNonTerminating, shutdownReceiveDeadLetter,
  }

  // L1: the count is exactly the unsuppressed events received since the
  // last reset; `base` is the received total at the last reset, and a
  // suppressed event moves neither side.
  val countIsUnsuppressedSeen = count == received - base
  // L2: while suspended, no log line is emitted after the suspending one.
  val noLogWhileSuspended = mode == Suspended implies logged == loggedAtSuspend
  // L3: suspension is entered exactly at the limit, with that count logged.
  val suspendAtLimit = mode == Suspended implies (limit >= 1 and lastLogCount == limit)
  // L4: a resume leaves the counter at zero in Logging mode.
  val resumeResetsCount = justResumed implies (count == 0 and mode == Logging)
  // L5: a resume happens only strictly after the deadline.
  val deadlineIsStrict = resumeNow == -2 or resumeNow > resumeDeadline
  // L6: the resume line's not-logged count is the pre-reset count minus
  // the limit minus the resume event itself.
  val resumeNotLoggedIsExact = justResumed implies lastNotLogged == lastLogCount - limit - 1

  val invariant = countIsUnsuppressedSeen and noLogWhileSuspended and suspendAtLimit
    and resumeResetsCount and deadlineIsStrict and resumeNotLoggedIsExact
    and lifecycleInvariant and shutdownInvariant

  // The original settings: limit 4, suspend duration 2. The event at the
  // deadline itself does not resume; the first one after it does, with
  // 6 - 4 - 1 = 1 event not logged.
  run limit4Test =
    initWith(4, 2)
      .then(receiveDeadLetter)
      .then(receiveDropped)
      .then(receiveUnhandled)
      .then(all { assert(mode == Logging and count == 3 and logged == 3), receiveDeadLetter })
      .then(all {
        assert(mode == Suspended and count == 4 and logged == 4 and deadline == 2),
        tick,
      })
      .then(tick)
      .then(all { assert(now == 2 and mode == Suspended), receiveDeadLetter })
      .then(all { assert(mode == Suspended and count == 5 and logged == 4), tick })
      .then(receiveDeadLetter)
      .expect(mode == Logging and count == 0 and logged == 5 and lastLogCount == 6 and lastNotLogged == 1)

  // Limit 1: the first event already suspends.
  run limit1Test =
    initWith(1, 2)
      .then(receiveDeadLetter)
      .expect(mode == Suspended and count == 1 and logged == 1 and lastLogCount == 1)

  // Limit 2, duration 0: the deadline is the current step, so events at
  // the same step never resume; one tick later the first event resumes,
  // with 4 - 2 - 1 = 1 event not logged.
  run limit2shortTest =
    initWith(2, 0)
      .then(receiveDeadLetter)
      .then(receiveDeadLetter)
      .then(all { assert(mode == Suspended and deadline == 0), receiveDeadLetter })
      .then(all { assert(mode == Suspended and count == 3 and logged == 2), tick })
      .then(receiveDeadLetter)
      .expect(mode == Logging and count == 0 and logged == 3 and lastLogCount == 4 and lastNotLogged == 1)

  // Unlimited: logging never suspends.
  run unlimitedTest =
    initWith(-1, 2)
      .then(receiveDeadLetter)
      .then(receiveDropped)
      .then(receiveSuppressed)
      .then(receiveUnhandled)
      .then(receiveDeadLetter)
      .expect(mode == Logging and count == 4 and logged == 4)

  run unlimitedStoppedSubscriberTest =
    startUnlimited
      .then(stopSubscriber)
      .then(subscribeInfo)
      .then(sendToStoppedSubscriber)
      .expect(unlimitedConverges)

  run staleListenerStopTest =
    startCounted
      .then(reachLimit)
      .then(replaceListener)
      .then(drainStop)
      .expect(replacementSurvives)

  // Pekko DeadLetterListenerShutdownSpec.scala:106-122:
  // log-dead-letters-during-shutdown = off logs while running and suppresses while terminating.
  run shutdownOffSuppressesDuringTerminateTest =
    initWithShutdown(4, 2, false)
      .then(shutdownReceiveDeadLetter)
      .then(all { assert(shutdown.logged == 1 and shutdown.suppressed == 0 and invariant), shutdownBeginTerminating })
      .then(shutdownReceiveDeadLetter)
      .expect(shutdown.logged == 1 and shutdown.suppressed == 1 and shutdown.lastOutcome == SuppressedByShutdown and invariant)

  // Pekko DeadLetterListenerShutdownSpec.scala:124-135:
  // log-dead-letters-during-shutdown = on keeps logging while terminating.
  run shutdownOnLogsDuringTerminateTest =
    initWithShutdown(4, 2, true)
      .then(shutdownBeginTerminating)
      .then(shutdownReceiveDeadLetter)
      .expect(shutdown.logged == 1 and shutdown.suppressed == 0 and shutdown.lastOutcome == Logged and invariant)

  // Pekko DeadLetterListenerShutdownSpec.scala:137-157:
  // Non-terminating CoordinatedShutdown keeps logging even when log-dead-letters-during-shutdown = off.
  run shutdownOffLogsDuringNonTerminatingTest =
    initWithShutdown(4, 2, false)
      .then(shutdownBeginNonTerminating)
      .then(shutdownReceiveDeadLetter)
      .expect(shutdown.logged == 1 and shutdown.suppressed == 0 and shutdown.lastOutcome == Logged and invariant)

  // Pekko DeadLetterListenerShutdownSpec.scala:159-182:
  // Per-reason terminate-actor-system = off override keeps logging during and after the run.
  run shutdownOffLogsDuringReasonOverrideTest =
    initWithShutdown(4, 2, false)
      .then(shutdownBeginReasonOverrideNonTerminating)
      .then(shutdownReceiveDeadLetter)
      .then(shutdownReceiveDeadLetter)
      .expect(shutdown.logged == 2 and shutdown.suppressed == 0 and shutdown.lastOutcome == Logged and invariant)

  // Negative control (#1800 / #457): stopped Info subscriber cycle breaks invariant.
  run bugUnlimitedStoppedSubscriberCycleTest =
    initWith(-1, 2)
      .then(lifecycleStartUnlimited)
      .then(lifecycleStopSubscriber)
      .then(lifecycleSubscribeInfo)
      .then(lifecycleSendToStoppedSubscriberBugCycle)
      .expect(not(noLifecycleCycle) and not(invariant))

  // Negative control (#1800 / #240 / #496): stale stop killing replacement breaks invariant.
  run bugStaleStopKillsReplacementTest =
    initWith(1, 2)
      .then(lifecycleStartCounted)
      .then(lifecycleReachLimit)
      .then(lifecycleReplaceListener)
      .then(lifecycleDrainStopBugKillsReplacement)
      .expect(not(replacementNotKilledByStaleStop) and not(invariant))

  // Negative control (#1801): logging during terminating shutdown when off breaks invariant.
  run bugLogsDuringTerminatingShutdownTest =
    initWithShutdown(4, 2, false)
      .then(shutdownBeginTerminating)
      .then(shutdownReceiveDeadLetterBugLogsWhileTerminating)
      .expect(not(noLogWhenShutdownSuppressed) and not(invariant))

  // Negative control (#1801 / Pekko #3256): suppressing during non-terminating shutdown breaks invariant.
  run bugSuppressesNonTerminatingShutdownTest =
    initWithShutdown(4, 2, false)
      .then(shutdownBeginNonTerminating)
      .then(shutdownReceiveDeadLetterBugSuppressesNonTerminating)
      .expect(not(activeShutdownLogsDeadLetters) and not(invariant))

  // Negative control (#1801 / Pekko #3256): suppressing under reason-override non-terminating shutdown breaks invariant.
  run bugSuppressesReasonOverrideShutdownTest =
    initWithShutdown(4, 2, false)
      .then(shutdownBeginReasonOverrideNonTerminating)
      .then(shutdownReceiveDeadLetterBugSuppressesNonTerminating)
      .expect(not(activeShutdownLogsDeadLetters) and not(invariant))
}
