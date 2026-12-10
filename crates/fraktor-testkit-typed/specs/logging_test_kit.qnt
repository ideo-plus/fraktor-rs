// How LoggingTestKit counts the log events of a system (#1395).
//
// Pekko v2.0.0's `TestAppender` keeps a list of filters per Logback logger:
// `addTestFilter` prepends a filter (`filters ::= filter`), `removeTestFilter`
// removes the first equal one, and an event is counted by the first filter
// of the list that accepts it (`filters.exists(f => f.apply(event))`). An
// event reaches the appenders of its own logger and of the loggers above it,
// so each logger name counts an event at most once. `LoggingTestKitImpl`
// counts down `todo` from `occurrences` and, when `expect` ends, fails with
// a timeout while `todo > 0` and with excess messages while `todo < 0` and
// `checkExcess` is on.
//
// fraktor's port keeps the filters of one system in one list, newest first,
// and its listener is subscribed to the system's event stream while any
// filter is armed. `expect` nests as a block, so the filter that ends is
// always the newest one. The loggers are the root `""` and `"a"`; an event
// comes from `"a"` or `"b"`, and `hit` tells whether its message is the one
// every filter asks for.
module logging_test_kit {
  pure val MaxFilters = 3

  type Filter = { id: int, logger: str, occurrences: int, checkExcess: bool }

  // The armed filters, newest first.
  var filters: List[Filter]
  // The events each filter has counted, excess ones included.
  var counted: int -> int
  // How each finished `expect` ended: "ok", "timeout" or "excess".
  var verdicts: int -> str
  // Whether the listener is subscribed to the system's event stream.
  var listening: bool
  var nextId: int

  pure def firstFilterId(armed: List[Filter], logger: str): int =
    armed.foldl(-1, (id, armedFilter) =>
      if (id < 0 and armedFilter.logger == logger) armedFilter.id else id)

  pure def countOne(counts: int -> int, id: int): int -> int =
    if (id < 0) counts else counts.set(id, counts.get(id) + 1)

  // Find the newest accepting filter per logger before updating the counts.
  // The search carries just a filter id, so it does not fold over growing maps.
  pure def offer(armed: List[Filter], counts: int -> int, source: str, hit: bool): int -> int =
    if (not(hit)) counts
    else {
      val rootCounts = countOne(counts, firstFilterId(armed, ""))
      if (source == "") rootCounts else countOne(rootCounts, firstFilterId(armed, source))
    }

  pure def verdict(armedFilter: Filter, count: int): str =
    if (count == armedFilter.occurrences) "ok"
    else if (count < armedFilter.occurrences) "timeout"
    else if (armedFilter.checkExcess) "excess"
    else "ok"

  action init = all {
    filters' = [],
    counted' = Map(),
    verdicts' = Map(),
    listening' = false,
    nextId' = 0,
  }

  // `expect` arms its filter before it runs its block.
  action arm(logger: str, occurrences: int, checkExcess: bool): bool = all {
    filters.length() < MaxFilters,
    filters' = [{ id: nextId, logger: logger, occurrences: occurrences, checkExcess: checkExcess }].concat(filters),
    counted' = counted.put(nextId, 0),
    verdicts' = verdicts,
    listening' = true,
    nextId' = nextId + 1,
  }

  // The system publishes a log event from `source`.
  action publish(source: str, hit: bool): bool = all {
    counted' = offer(filters, counted, source, hit),
    filters' = filters,
    verdicts' = verdicts,
    listening' = listening,
    nextId' = nextId,
  }

  // The block of the newest `expect` ends: it judges its count and disarms
  // its filter, and the listener stops with the last filter.
  action finish = all {
    filters.length() > 0,
    val armedFilter = filters[0]
    all {
      verdicts' = verdicts.put(armedFilter.id, verdict(armedFilter, counted.get(armedFilter.id))),
      filters' = filters.slice(1, filters.length()),
    },
    listening' = filters.length() > 1,
    counted' = counted,
    nextId' = nextId,
  }

  action step = any {
    nondet logger = Set("", "a").oneOf()
    nondet occurrences = 0.to(2).oneOf()
    nondet checkExcess = Set(true, false).oneOf()
    arm(logger, occurrences, checkExcess),
    nondet source = Set("a", "b").oneOf()
    nondet hit = Set(true, false).oneOf()
    publish(source, hit),
    finish,
  }

  val listeningWhileArmed = listening == (filters.length() > 0)
  val armedHaveNoVerdict = {
    val finishedIds = verdicts.keys()
    filters.foldl(true, (ok, armedFilter) => ok and not(finishedIds.contains(armedFilter.id)))
  }
  val verdictsMatchCounts = verdicts.keys().subseteq(counted.keys())
  val invariant = listeningWhileArmed and armedHaveNoVerdict and verdictsMatchCounts

  run defaultOnceTest =
    init
      .then(arm("", 1, true))
      .then(publish("a", true))
      .then(finish)
      .expect(verdicts == Map(0 -> "ok") and not(listening))

  run missingTest =
    init
      .then(arm("", 1, true))
      .then(publish("a", false))
      .then(finish)
      .expect(verdicts == Map(0 -> "timeout"))

  run excessTest =
    init
      .then(arm("", 1, true))
      .then(publish("a", true))
      .then(publish("a", true))
      .then(finish)
      .expect(verdicts == Map(0 -> "excess") and counted == Map(0 -> 2))

  run noCheckExcessTest =
    init
      .then(arm("", 1, false))
      .then(publish("a", true))
      .then(publish("a", true))
      .then(finish)
      .expect(verdicts == Map(0 -> "ok"))

  run zeroOccurrencesTest =
    init
      .then(arm("", 0, true))
      .then(publish("a", true))
      .then(finish)
      .expect(verdicts == Map(0 -> "excess"))

  run nestedSameLoggerTest =
    init
      .then(arm("", 1, true))
      .then(arm("", 1, true))
      .then(publish("a", true))
      .then(finish)
      .then(finish)
      .expect(verdicts == Map(0 -> "timeout", 1 -> "ok") and counted == Map(0 -> 0, 1 -> 1))

  run nestedLoggersTest =
    init
      .then(arm("", 1, true))
      .then(arm("a", 1, true))
      .then(publish("a", true))
      .then(finish)
      .then(finish)
      .expect(verdicts == Map(0 -> "ok", 1 -> "ok"))

  run otherLoggerTest =
    init
      .then(arm("a", 1, true))
      .then(publish("b", true))
      .then(finish)
      .expect(verdicts == Map(0 -> "timeout"))

  run removedFilterTest =
    init
      .then(arm("", 1, true))
      .then(finish)
      .then(publish("a", true))
      .then(arm("", 1, true))
      .then(publish("a", true))
      .then(finish)
      .expect(verdicts == Map(0 -> "timeout", 1 -> "ok") and counted == Map(0 -> 0, 1 -> 1))
}
