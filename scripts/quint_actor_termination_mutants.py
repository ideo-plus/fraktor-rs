#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Checks that crates/fraktor-actor/specs/actor_termination.qnt rejects its broken copies.

The broken copies are the ones of scripts/quint_actor_termination_evidence.py
that must break an invariant. Each is applied to a copy in a temporary
directory, and `quint run` of that invariant with a fixed seed must report a
violation. A violation counts only when the step that reached it is the
action the copy changed, and the state of that step shows the change the copy
makes (EXPECTED below): a violation found elsewhere does not kill the copy.
Apalache does not check this spec (#1743,
docs/design/issue-1743-actor-termination-apalache.md), so these runs, the runs
of quint test and the Rust replays are its checks.

Run from the repository root after `npm ci`:

    python3 scripts/quint_actor_termination_mutants.py
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
import tempfile
from pathlib import Path
from typing import Callable

from quint_actor_termination_evidence import MODEL, MUTANTS, edited

QUINT = "./node_modules/.bin/quint"
SEED = "0x739"


Actors = dict[str, dict]
Check = Callable[[Actors, Actors, str], bool]


def plain(value):
    """An ITF value with its tags taken off: ints, sorted lists for sets, the tag of a variant."""
    if isinstance(value, dict):
        if "#bigint" in value:
            return int(value["#bigint"])
        if "#set" in value:
            return sorted(plain(item) for item in value["#set"])
        if "#map" in value:
            return {plain(key): plain(item) for key, item in value["#map"]}
        if "tag" in value and "value" in value:
            return value["tag"]
        return {key: plain(item) for key, item in value.items()}
    if isinstance(value, list):
        return [plain(item) for item in value]
    return value


def released_but_held(pre: Actors, post: Actors, n: str) -> bool:
    return any(post[c]["phase"] == "Free" and pre[c]["phase"] != "Free" and c in post[q]["children"]
               for q in post for c in post)


# (invariant, what the copy breaks) -> (the action of the violating step, what its state must show).
# `n` is the actor the step picked; the check reads that actor before and after the step.
EXPECTED: dict[tuple[str, str], tuple[str, str, Check]] = {
    ("heldNamesHaveActors", "releaseName frees the slot but keeps the name in the parent's table"):
        ("runSysMode", "a child becomes Free and stays in its parent's children", released_but_held),
    ("noReceiveWithoutInstance", "receive drops its guard a.suspend == 0"):
        ("receiveMode", "the receiving actor was suspended and had no instance",
         lambda pre, post, n: pre[n]["suspend"] > 0 and not pre[n]["inst"]),
    ("noReceiveWhileWaiting", "a Terminate that waits for children adds no suspend"):
        ("receiveMode", "the receiving actor waits for termination with suspend 0",
         lambda pre, post, n: pre[n]["wait"] == "WTermination" and pre[n]["suspend"] == 0),
    ("fatalExcludesFailed", "handleTerminate overwrites FailedFatally with FailedRef(self) (#490)"):
        ("runSysMode", "a fatally failed actor starts waiting for termination with failed set to itself",
         lambda pre, post, n: pre[n]["fatal"] and post[n]["wait"] == "WTermination" and post[n]["failed"] == n),
    ("terminatingMarksSelfFailed", "handleTerminate keeps a prior FailedRef instead of overwriting with self (#490)"):
        ("runSysMode", "the actor starts waiting for termination and keeps a child's FailedRef",
         lambda pre, post, n: post[n]["wait"] == "WTermination" and post[n]["failed"] == pre[n]["failed"] not in ("", n)),
    ("failedStartStaysSuspended", "failActorWith adds no suspend for a failed start"):
        ("runSysMode", "the start fails and suspend does not grow",
         lambda pre, post, n: post[n]["phase"] == "StartFailed" != pre[n]["phase"] and post[n]["suspend"] == pre[n]["suspend"]),
    ("stashOnlyWhileSuspended", "unstashIfDown never gives back what the run kept aside"):
        ("runSysMode", "suspend falls to 0 and the stash is kept",
         lambda pre, post, n: pre[n]["suspend"] > 0 == post[n]["suspend"] and post[n]["stash"] == pre[n]["stash"] != []),
    ("undoneStopStaysSuspended", "finishCreate undoes every suspend of an actor whose stop it undid (#348)"):
        ("runSysMode", "an actor whose stop was undone drops more than one suspend in one step",
         lambda pre, post, n: pre[n]["undone"] > 0 and pre[n]["suspend"] - post[n]["suspend"] > 1),
    ("postStopOnce", "both guards of a closed mailbox go (sendSys and runSys)"):
        ("runSysPostStopFailMode", "a closed actor runs postStop a second time",
         lambda pre, post, n: pre[n]["postStops"] == 1 and post[n]["postStops"] == 2),
}


def counterexample(spec: Path, invariant: str, steps: int, samples: int, itf: Path) -> list[dict] | None:
    """The states of the violating run, or None when quint run finds no violation."""
    env = {key: value for key, value in os.environ.items() if key != "FORCE_COLOR"}
    env["NO_COLOR"] = "1"
    result = subprocess.run(
        [QUINT, "run", str(spec), "--main=actor_termination_model", f"--invariant={invariant}",
         f"--max-steps={steps}", f"--max-samples={samples}", f"--seed={SEED}", "--mbt", f"--out-itf={itf}"],
        capture_output=True,
        text=True,
        env=env,
    )
    output = result.stdout + result.stderr
    if "[violation]" in output:
        return json.loads(itf.read_text(encoding="utf-8"))["states"]
    if result.returncode == 0 and "[ok]" in output:
        return None
    sys.exit(f"quint run on {spec} gave no result:\n{output}")


def matches(states: list[dict], action: str, check: Check) -> str | None:
    """None when the last step is `action` and shows the change; otherwise what the step was."""
    last = states[-1]
    taken = last["mbt::actionTaken"]
    n = last["mbt::nondetPicks"]["n"]["value"]
    pre, post = plain(states[-2]["w"]["actors"]), plain(last["w"]["actors"])
    if taken != action:
        return f"the violating step is {taken}({n}), not {action}"
    if not check(pre, post, n):
        return f"{taken}({n}) does not show the change"
    return None


def main() -> int:
    source = MODEL.read_text(encoding="utf-8")
    failed = []
    with tempfile.TemporaryDirectory() as work:
        copy = Path(work) / MODEL.name
        itf = Path(work) / "trace.itf.json"
        expected_keys = {(invariant, breaks) for invariant, breaks, *_, must_break in MUTANTS if must_break}
        if expected_keys != set(EXPECTED):
            sys.exit(f"EXPECTED and the copies that must break differ: {sorted(expected_keys ^ set(EXPECTED))}")
        for invariant, breaks, edits, steps, samples, must_break in MUTANTS:
            if not must_break:
                continue
            action, change, check = EXPECTED[(invariant, breaks)]
            copy.write_text(edited(source, edits), encoding="utf-8")
            states = counterexample(copy, invariant, steps, samples, itf)
            mismatch = "no violation" if states is None else matches(states, action, check)
            verdict = f"killed at {action}: {change}" if mismatch is None else f"NOT KILLED ({mismatch})"
            print(f"{invariant} ({breaks}): {verdict}", flush=True)
            if mismatch is not None:
                failed.append(f"the copy where {breaks} does not break {invariant} at {action}: {mismatch}")
    for failure in failed:
        print(f"::error::{failure}")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
