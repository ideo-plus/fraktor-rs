"""Regenerates the fixtures of crates/fraktor-actor/tests/test_actor_ref_mbt_test.rs (#898).

Spec: crates/fraktor-actor/specs/test_actor_ref.qnt, the runs that read a
TestActorRef from its callers and follow its receive timeout, written the way
scripts/quint_run_fixtures.py writes its fixtures. The mutants are the check
of the end that borrows the system (#384) and the read of a started actor
that moves the receive timeout (#515).

    python3 scripts/test_actor_ref_traces.py          # rewrite the fixtures
    python3 scripts/test_actor_ref_traces.py --check  # fail if one differs
"""

from __future__ import annotations

import sys

from quint_fixtures import ROOT, Fixture, Mutant
from quint_run_fixtures import generate

FIXTURE = Fixture(
    spec="crates/fraktor-actor/specs/test_actor_ref.qnt",
    out="crates/fraktor-actor/tests/fixtures/test_actor_ref/callers_traces.json",
    runs=("endCheckFromEveryCallerTest", "startedReadKeepsTheDeadlineTest"),
    fields=("answer", "timeouts"),
    mutants=(
        Mutant("end_check_borrows",
               (("action checkFrom(c: str): bool = checkFromWith(c, false)",
                 "action checkFrom(c: str): bool = checkFromWith(c, true)"),
                ("action snapshotFrom(c: str): bool = snapshotFromWith(c, false)",
                 "action snapshotFrom(c: str): bool = snapshotFromWith(c, true)")),
               ("endCheckFromEveryCallerTest",)),
        Mutant("started_read_rearms",
               (("action deliverHead = deliverAt(0)", "action deliverHead = deliverAtWith(0, true)"),),
               ("startedReadKeepsTheDeadlineTest",)),
    ),
)


def main(argv: list[str]) -> int:
    if argv not in ([], ["--check"]):
        print("usage: python3 scripts/test_actor_ref_traces.py [--check]", file=sys.stderr)
        return 2
    failed = False
    for path, source, runs, mutant in FIXTURE.outputs():
        text = generate(FIXTURE, source, runs, mutant)
        if argv:
            if not path.exists() or path.read_text() != text:
                print(f"{path.relative_to(ROOT)} differs from {FIXTURE.spec}; rerun scripts/test_actor_ref_traces.py",
                      file=sys.stderr)
                failed = True
        else:
            path.write_text(text)
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
