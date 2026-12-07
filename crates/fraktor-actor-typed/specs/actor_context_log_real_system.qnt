// SPDX-License-Identifier: Apache-2.0
// Real-system typed `ActorContext::log()` and `set_logger_name` (#2037),
// modeling Pekko v2.0.0:
// - `actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/ActorContextImpl.scala`
//   (`log`, `setLoggerName`)
// - `actor/src/main/scala/org/apache/pekko/event/Logging.scala`
//   (`DefaultLoggingFilter` over `EventStream.logLevel`)
//
// In fraktor's real system, `KernelActorLogger` consults the system's
// `EventStream::logging_filter()` (defaulting to `Info = 3`) before publishing
// `Error (1)`, `Warn (2)`, `Info (3)`, or `Debug (4)` events. `Trace (5)` is
// not enabled on the 4-level kernel stream (#1719). A custom logger name set
// via `set_logger_name` persists across subsequent messages and `PostStop`.
//
// Scope & check size: one actor, bounded by `max_steps` in
// `quint-verify/actor_context_log_real_system.json`.
module actor_context_log_real_system {
  pure val Off = 0
  pure val Error = 1
  pure val Warn = 2
  pure val Info = 3
  pure val Debug = 4
  pure val Trace = 5

  pure val DefaultLogger = "default"
  pure val CustomLoggers = Set("custom.a", "custom.b")
  pure val Markers = Set("", "M")

  type Entry = { level: int, logger: str, marker: str, hasCause: bool }

  var streamLevel: int
  var customLogger: str
  var published: List[Entry]
  var alive: bool

  pure def effectiveLogger(custom: str): str =
    if (custom == "") DefaultLogger else custom

  pure def levelEnabled(lvl: int, currentStreamLevel: int): bool =
    lvl >= Error and lvl <= Debug and lvl <= currentStreamLevel

  action init = all {
    streamLevel' = Info,
    customLogger' = "",
    published' = [],
    alive' = true,
  }

  action setStreamLevel(lvl: int): bool = all {
    lvl >= Off,
    lvl <= Debug,
    streamLevel' = lvl,
    customLogger' = customLogger,
    published' = published,
    alive' = alive,
  }

  action setLoggerName(name: str): bool = all {
    alive,
    customLogger' = name,
    streamLevel' = streamLevel,
    published' = published,
    alive' = alive,
  }

  action logEvent(lvl: int, marker: str, hasCause: bool): bool = all {
    alive,
    lvl >= Error,
    lvl <= Trace,
    val allowed = levelEnabled(lvl, streamLevel)
    val entry = {
      level: lvl,
      logger: effectiveLogger(customLogger),
      marker: marker,
      hasCause: hasCause,
    }
    all {
      published' = if (allowed) published.append(entry) else published,
      streamLevel' = streamLevel,
      customLogger' = customLogger,
      alive' = alive,
    },
  }

  // Actor stops and emits an Info log inside `PostStop`.
  action stopAndLog: bool = all {
    alive,
    val allowed = levelEnabled(Info, streamLevel)
    val entry = {
      level: Info,
      logger: effectiveLogger(customLogger),
      marker: "",
      hasCause: false,
    }
    all {
      alive' = false,
      published' = if (allowed) published.append(entry) else published,
      streamLevel' = streamLevel,
      customLogger' = customLogger,
    },
  }

  action step = any {
    nondet lvl = Set(Off, Error, Warn, Info, Debug).oneOf()
    setStreamLevel(lvl),
    nondet name = CustomLoggers.oneOf()
    setLoggerName(name),
    nondet lvl = Set(Error, Warn, Info, Debug, Trace).oneOf()
    nondet marker = Markers.oneOf()
    nondet hasCause = Set(false, true).oneOf()
    logEvent(lvl, marker, hasCause),
    stopAndLog,
  }

  // Every published event has a valid kernel level (Error..Debug, never Off or Trace)
  // and a non-empty logger name.
  val invariant = all {
    streamLevel >= Off and streamLevel <= Debug,
    published.indices().forall(i =>
      published[i].level >= Error
        and published[i].level <= Debug
        and published[i].logger != ""
    ),
  }

  run defaultInfoAndFilterTest =
    init
      .then(logEvent(Info, "", false))
      .then(setStreamLevel(Warn))
      .then(logEvent(Info, "", false))
      .then(logEvent(Warn, "", true))
      .then(setStreamLevel(Debug))
      .then(logEvent(Debug, "M", false))
      .expect(published.length() == 3)

  run setLoggerNamePersistsAcrossMessagesAndPostStopTest =
    init
      .then(logEvent(Info, "", false))
      .then(setLoggerName("custom.a"))
      .then(logEvent(Info, "", false))
      .then(stopAndLog)
      .expect(
        published.length() == 3
          and published[0].logger == DefaultLogger
          and published[1].logger == "custom.a"
          and published[2].logger == "custom.a"
      )

  run traceNotPublishedTest =
    init
      .then(setStreamLevel(Debug))
      .then(logEvent(Trace, "", false))
      .then(logEvent(Error, "", false))
      .expect(published.length() == 1 and published[0].level == Error)
}
