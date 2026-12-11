// SPDX-License-Identifier: Apache-2.0
// Pekko v2.0.0 CircuitBreakersRegistry.scala:65-100, reference.conf:1454-1493,
// CircuitBreaker.scala:69-70,747-757,804-852 and CircuitBreakerSpec.scala:762-800.
// Slots 0 and 1 use one ActorSystem, slots 2 and 3 use another. Slot 2 has
// the same ID as slot 0. The second system's zero-timeout entry is slot 3.
// circuit_breaker.qnt covers timer races, listener re-entry and half-open
// admission. Here a body or timer settles a named call as a single step.

module circuit_breaker_registry {
  type Setting[a] = Inherited | Supplied(a)
  type FailureClass = Direct(str) | Completion(Setting[str])
  type Config = {
    maxFailures: int, callMillis: int, resetMillis: int, maxResetMillis: int,
    backoffTenths: int, randomTenths: int, exceptions: Set[str],
  }
  type Entry = { creations: int, phase: str, failures: int }
  type Report = {
    key: int, kind: str, custom: bool, returned: str,
    succeeded: bool, failed: bool, timedOut: bool, config: Config,
  }
  type Registry = { entries: int -> Entry, last: Report, pending: int, dropped: bool }

  var registry: Registry

  pure def resolveSetting(named: Setting[a], default: Setting[a], reference: a): a =
    match named {
      | Supplied(value) => value
      | Inherited => match default {
        | Supplied(value) => value
        | Inherited => reference
      }
    }

  pure def wholeMillis(nanos: int): int = nanos / 1000000

  pure def millisRepresentable(nanos: int): bool = wholeMillis(nanos) <= 9223372036854

  pure def allowlistClass(error: FailureClass): Setting[str] =
    match error {
      | Direct(name) => Supplied(name)
      | Completion(cause) => cause
    }

  pure def matchesAllowlist(error: FailureClass, names: Set[str]): bool =
    match allowlistClass(error) {
      | Supplied(name) => names.contains(name)
      | Inherited => false
    }

  pure val reference: Config = {
    maxFailures: 10, callMillis: 10000, resetMillis: 15000, maxResetMillis: 3153600000000,
    backoffTenths: 10, randomTenths: 0, exceptions: Set(),
  }
  pure val overriddenDefault: Config = {
    maxFailures: 2, callMillis: 90, resetMillis: 250, maxResetMillis: 500,
    backoffTenths: 20, randomTenths: 2, exceptions: Set("timer-timeout"),
  }

  pure def settings(key: int): Config =
    if (key == 0) {
      {
        maxFailures: resolveSetting(Supplied(1), Supplied(overriddenDefault.maxFailures), reference.maxFailures),
        callMillis: wholeMillis(100750000),
        resetMillis: 200,
        maxResetMillis: resolveSetting(Inherited, Supplied(overriddenDefault.maxResetMillis), reference.maxResetMillis),
        backoffTenths: 10, randomTenths: 0, exceptions: Set("allowed"),
      }
    } else if (key == 1) {
      overriddenDefault
    } else if (key == 3) {
      { ...reference, callMillis: 0, exceptions: Set("allowed") }
    } else {
      reference
    }

  pure def errorClass(kind: str): FailureClass =
    if (kind == "completion") Completion(Supplied("allowed"))
    else if (kind == "no-cause") Completion(Inherited)
    else if (kind == "nested") Completion(Supplied("CompletionException"))
    else if (kind == "timeout") Direct("timer-timeout")
    else Direct(kind)

  pure def countsAsFailure(kind: str, custom: bool, config: Config): bool =
    kind != "ok" and
      (config.callMillis == 0 or custom or not(matchesAllowlist(errorClass(kind), config.exceptions)))

  pure def afterCall(entry: Entry, failed: bool, maxFailures: int): Entry =
    if (not(failed)) { ...entry, phase: "closed", failures: 0 }
    else if (entry.phase == "half-open") { ...entry, phase: "open" }
    else {
      val failures = entry.failures + 1
      { ...entry, failures: failures, phase: if (failures == maxFailures) "open" else "closed" }
    }

  pure def blankReport(key: int): Report =
    { key: key, kind: "none", custom: false, returned: "none", succeeded: false, failed: false, timedOut: false, config: settings(key) }

  pure def settled(r: Registry, key: int, kind: str, custom: bool): Registry = {
    val entry = r.entries.get(key)
    val config = settings(key)
    val report = { ...blankReport(key), kind: kind, custom: custom }
    if (entry.phase == "open") { ...r, last: { ...report, returned: "refused" } }
    else {
      val failed = countsAsFailure(kind, custom, config)
      val timedOut = kind == "timeout"
      val failedBody = kind != "ok" and not(timedOut)
      {
        ...r,
        entries: r.entries.set(key, afterCall(entry, failed, config.maxFailures)),
        last: {
          ...report, returned: if (timedOut) "timeout" else if (failedBody) "failed" else "ok",
          succeeded: not(failed),
          failed: failedBody and (config.callMillis == 0 or not(matchesAllowlist(errorClass(kind), config.exceptions))),
          timedOut: timedOut,
        },
      }
    }
  }

  pure val breakerKeys = Set(0, 1, 2, 3)
  action init = registry' = {
    entries: breakerKeys.mapBy(_ => { creations: 0, phase: "closed", failures: 0 }),
    last: blankReport(0), pending: -1, dropped: false,
  }

  action lookup(key: int): bool = {
    val old = registry.entries.get(key)
    val entry = if (old.creations == 0) { creations: old.creations + 1, phase: "closed", failures: 0 } else old
    registry' = { ...registry, entries: registry.entries.set(key, entry), last: blankReport(key) }
  }

  action call(key: int, kind: str, custom: bool): bool = all {
    registry.entries.get(key).creations > 0,
    registry.pending == -1,
    registry' = settled(registry, key, kind, custom),
  }

  action resetTimerElapsed(key: int): bool = all {
    registry.entries.get(key).phase == "open",
    registry.pending == -1,
    registry' = {
      ...registry, entries: registry.entries.setBy(key, entry => { ...entry, phase: "half-open" }),
      last: blankReport(key),
    },
  }

  action startPending(key: int): bool = all {
    registry.entries.get(key).creations > 0,
    registry.entries.get(key).phase == "closed",
    settings(key).callMillis > 0,
    registry.pending == -1,
    registry' = { ...registry, pending: key, dropped: false, last: blankReport(key) },
  }

  action dropPending: bool = all {
    registry.pending != -1,
    not(registry.dropped),
    registry' = { ...registry, dropped: true, last: blankReport(registry.pending) },
  }

  action fireCallTimeout: bool = all {
    registry.pending != -1,
    val key = registry.pending
    val advanced = settled(registry, key, "timeout", false)
    val report = if (registry.dropped) { ...advanced.last, returned: "none" } else advanced.last
    registry' = { ...advanced, last: report, pending: -1, dropped: false },
  }

  action step = {
    nondet key = breakerKeys.oneOf()
    nondet kind = Set("ok", "allowed", "other", "completion", "no-cause", "nested").oneOf()
    nondet custom = Set(false, true).oneOf()
    any { lookup(key), call(key, kind, custom), resetTimerElapsed(key), startPending(key), dropPending, fireCallTimeout }
  }

  val oneInstancePerId = breakerKeys.forall(key => registry.entries.get(key).creations <= 1)

  val allowedDirectFailureCountsAsSuccess = {
    val report = registry.last
    val accepted = report.key == 0 and report.kind == "allowed" and not(report.custom) and report.returned != "refused"
    accepted implies (report.succeeded and not(report.failed) and registry.entries.get(report.key).phase == "closed")
  }

  val invariant = oneInstancePerId and allowedDirectFailureCountsAsSuccess
  val lookupReached = registry.entries.get(0).creations > 0
  val callReached = registry.last.returned == "failed"
  val resetReached = registry.entries.get(0).phase == "half-open"
  val pendingReached = registry.pending == 0
  val dropReached = registry.dropped
  val timeoutReached = registry.last.timedOut

  run durationConversionTest = init.expect(
    wholeMillis(100750000) == 100 and
      millisRepresentable(9223372036854999999) and not(millisRepresentable(9223372036855000000))
  )

  run sameIdSameSystemTest = init
    .then(lookup(0))
    .then(call(0, "other", false))
    .then(lookup(2))
    .then(lookup(0))
    .expect(registry.entries.get(0).phase == "open" and registry.entries.get(2).phase == "closed")
    .then(call(0, "ok", false))
    .then(resetTimerElapsed(0))
    .then(call(0, "allowed", false))
    .expect(registry.entries.get(0).phase == "closed" and registry.last.succeeded)

  run exceptionAllowlistTest = init
    .then(lookup(0))
    .then(call(0, "allowed", false))
    .expect(registry.last.succeeded and not(registry.last.failed))
    .then(call(0, "completion", false))
    .then(call(0, "no-cause", false))
    .then(resetTimerElapsed(0))
    .then(call(0, "nested", false))
    .then(resetTimerElapsed(0))
    .then(call(0, "ok", false))
    .then(call(0, "allowed", true))
    .expect(registry.entries.get(0).phase == "open" and not(registry.last.failed))
    .then(lookup(3))
    .then(call(3, "allowed", false))
    .expect(registry.entries.get(3).failures == 1 and registry.last.failed)

  run droppedCallStillTimesOutTest = init
    .then(lookup(1))
    .then(call(1, "body-timeout", false))
    .expect(registry.last.failed and registry.entries.get(1).failures == 1)
    .then(startPending(1))
    .then(dropPending)
    .then(fireCallTimeout)
    .expect(registry.last.timedOut and registry.last.succeeded and registry.entries.get(1).failures == 0)
    .then(lookup(0))
    .then(startPending(0))
    .then(fireCallTimeout)
    .expect(registry.last.timedOut and registry.entries.get(0).phase == "open")
}
