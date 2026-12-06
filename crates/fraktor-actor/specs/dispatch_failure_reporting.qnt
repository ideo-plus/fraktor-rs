// SPDX-License-Identifier: Apache-2.0
// The guard of a dispatch failure report (#1386;
// crates/fraktor-actor-kernel/src/kernel/dispatch/dispatch_failure_reporting.rs),
// read from Pekko v2.0.0 `DispatchFailureReporting`
// (`dispatch/AbstractDispatcher.scala`).
//
// A report publishes to the event stream, and a subscriber can report again
// on the same execution context before the publish returns. The guard holds
// the contexts that are publishing: a report from a context that is not in
// it publishes and enters it, and a report from one that is goes to the
// standard output instead. The publish leaves the guard when it returns and
// also when a subscriber panics. Contexts do not share the guard's mark.
//
// `log` is what an observer sees, in order: each publish, each report sent
// to the standard output, and each end of a publish (returned or unwound).
// `before` is the guard as the last step found it and `last` is the entry
// that step added, so the invariant judges each step on its own.
module dispatch_failure_reporting {
  pure val CONTEXTS = Set("A", "B")

  // Quint has no string concatenation, so each entry of `log` is spelled out.
  pure val PUBLISH = Map("A" -> "publish:A", "B" -> "publish:B")
  pure val STDOUT = Map("A" -> "stdout:A", "B" -> "stdout:B")
  pure val END = Map("A" -> "end:A", "B" -> "end:B")
  pure val UNWIND = Map("A" -> "unwind:A", "B" -> "unwind:B")

  var reporting: Set[str]
  var before: Set[str]
  var last: str
  var log: List[str]

  action init = all {
    reporting' = Set(),
    before' = Set(),
    last' = "",
    log' = [],
  }

  action record(entry: str): bool = all {
    before' = reporting,
    last' = entry,
    log' = log.append(entry),
  }

  action report(c: str): bool = all {
    CONTEXTS.contains(c),
    if (reporting.contains(c)) all {
      reporting' = reporting,
      record(STDOUT.get(c)),
    } else all {
      reporting' = reporting.union(Set(c)),
      record(PUBLISH.get(c)),
    },
  }

  action finish(c: str): bool = all {
    reporting.contains(c),
    reporting' = reporting.exclude(Set(c)),
    record(END.get(c)),
  }

  // A subscriber panics: the publish unwinds and leaves the guard.
  action unwind(c: str): bool = all {
    reporting.contains(c),
    reporting' = reporting.filter(o => o != c),
    record(UNWIND.get(c)),
  }

  action step = {
    nondet c = CONTEXTS.oneOf()
    any { report(c), finish(c), unwind(c) }
  }

  // A publish starts only on a context outside the guard and enters it, a
  // report goes to the standard output only from a context inside it, and
  // an end, returned or unwound, leaves the guard.
  val invariant = CONTEXTS.forall(c => all {
    last == PUBLISH.get(c) implies not(before.contains(c)) and reporting.contains(c),
    last == STDOUT.get(c) implies before.contains(c),
    (last == END.get(c) or last == UNWIND.get(c)) implies not(reporting.contains(c)),
  })

  run nestedReportGoesToStandardOutTest = init.then(report("A")).then(report("A")).then(finish("A"))
    .then(report("A")).then(finish("A"))
    .expect(log == ["publish:A", "stdout:A", "end:A", "publish:A", "end:A"] and invariant)

  run panicReleasesTheGuardTest = init.then(report("A")).then(unwind("A")).then(report("A")).then(finish("A"))
    .expect(log == ["publish:A", "unwind:A", "publish:A", "end:A"] and invariant)

  run concurrentReportsKeepTheirOwnGuardTest = init.then(report("A")).then(report("B")).then(report("A"))
    .then(report("B")).then(finish("A")).then(finish("B"))
    .expect(log == ["publish:A", "publish:B", "stdout:A", "stdout:B", "end:A", "end:B"] and invariant)
}
