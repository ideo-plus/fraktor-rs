"""Regenerates crates/fraktor-actor/tests/executor_timer_deadline_traces.json (#739).

Spec: crates/fraktor-actor/specs/executor_timer_deadline.qnt, `quint run --mbt`
with the quint pinned in package-lock.json, seed SEED, SAMPLES traces of at
most STEPS steps, for the spec and for each mutant in MUTANTS (a copy of the
spec with one text changed, written to a temporary directory).

    python3 scripts/executor_timer_deadline_traces.py          # rewrite the fixture
    python3 scripts/executor_timer_deadline_traces.py --check  # fail if it differs

Besides writing the fixture, the script measures the negative controls on the
spec side: `quint run --invariant invariant` must find a violation in every
mutant and none in the spec. It also replays every trace through REPLAY below,
which applies the observation rule of the Rust replay to the unmutated spec's
transitions; the spec's traces must pass it and each mutant must fail it in
some trace. It prints both results.

The observation rule (the Rust replay, tests/executor_timer_deadline_mbt_test.rs):
the real system runs only at `poll` (drive the scheduler, then run until idle).
There, a member of the pair that has not fired yet fires exactly when its
deadline is at or before `now`, and the deliveries of the short timer since it
was armed equal `sent`. After the last step the clock moves 1 ms at a time, and
each member that has not fired, and the next delivery of a timer still armed,
must happen at max(deadline, now).

The fixture keeps, one set per line, every trace of the spec and, for each
mutant, the first MUTANT_TRACES traces that REPLAY rejects. Per step: `a` the
action, `p` its pick (delay, period, by, or at; 0 when it has none), `n` the
model's `now`, `s` and `r` the pair's scheduler and receive deadlines, `d` the
short timer's deadline, and `c` its `sent` (-1 for a pair or a timer that does
not exist).
"""

from __future__ import annotations

import json
from pathlib import Path
import subprocess
import sys
import tempfile

ROOT = Path(__file__).resolve().parent.parent
SPEC = "crates/fraktor-actor/specs/executor_timer_deadline.qnt"
FIXTURE = ROOT / "crates/fraktor-actor/tests/executor_timer_deadline_traces.json"
SEED = "0x777"
SAMPLES = 60
STEPS = 12
QUINT = str(ROOT / "node_modules/.bin/quint")
TICK = 10
PROBE_MS = 200
MUTANT_TRACES = 4

# Each mutant breaks one rule the spec states and the replay observes.
MUTANTS = {
    # The receive timeout takes its own phase instead of the wheel's.
    "receive_own_phase": (
        "val receiveAt = wheelDeadline(origin, s.now, delay)",
        "val receiveAt = wheelDeadline(s.now, s.now, delay)",
    ),
    # A short timer may deliver again at the reading it delivered at.
    "same_reading_again": (
        "val deadline = s.now + maxInt(expected - s.now, 1)",
        "val deadline = s.now + maxInt(expected - s.now, 0)",
    ),
    # The next occurrence drifts with the reading instead of the nominal grid.
    "drifting_occurrence": (
        "val expected = timer.nextExpected + timer.period",
        "val expected = s.now + timer.period",
    ),
}


def big(value):
    return int(value["#bigint"])


def quint_run(spec: str, out: str | None, *extra: str) -> subprocess.CompletedProcess:
    args = [QUINT, "run", spec, "--seed", SEED, "--max-samples", str(SAMPLES), "--max-steps", str(STEPS), *extra]
    if out is not None:
        args += ["--mbt", "--verbosity", "0", "--n-traces", str(SAMPLES), "--out-itf", f"{out}/run_{{seq}}.itf.json"]
    return subprocess.run(args, cwd=ROOT, capture_output=True, text=True)


def traces(spec: str) -> list[list[dict]]:
    with tempfile.TemporaryDirectory() as out:
        result = quint_run(spec, out)
        if result.returncode != 0:
            raise SystemExit(f"quint run failed for {spec}:\n{result.stdout}{result.stderr}")
        return [json.loads(Path(out, f"run_{i}.itf.json").read_text())["states"] for i in range(SAMPLES)]


def step(state: dict) -> dict:
    model = state["s"]
    picks = state["mbt::nondetPicks"]
    pick = next((big(value["value"]) for value in picks.values() if value["tag"] == "Some"), 0)
    pair = model["pair"]
    repeat = model["repeat"]
    reserved, armed = pair["tag"] == "Reserved", repeat["tag"] == "Armed"
    return {
        "a": state["mbt::actionTaken"],
        "p": pick,
        "n": big(model["now"]),
        "s": big(pair["value"]["schedulerAt"]) if reserved else -1,
        "r": big(pair["value"]["receiveAt"]) if reserved else -1,
        "d": big(repeat["value"]["deadline"]) if armed else -1,
        "c": big(repeat["value"]["sent"]) if armed else -1,
    }


# ---- The unmutated spec's transitions, standing in for the implementation. ----

def rounded(delay: int) -> int:
    return (delay + TICK - 1) // TICK * TICK


def wheel(origin: int, at: int, delay: int) -> int:
    return origin + rounded(at - origin) + rounded(delay)


class Real:
    def __init__(self):
        self.now, self.origin = 0, None
        self.pair = None          # [schedulerAt, receiveAt]
        self.fired = [False, False]
        self.timer = None         # {period, next, deadline}
        self.delivered = 0

    def apply(self, action: str, pick: int):
        origin = self.now if self.origin is None else self.origin
        if action == "startWheel":
            self.origin = origin
        elif action == "reservePair":
            self.origin = origin
            self.pair = [wheel(origin, self.now, pick)] * 2
            self.fired = [False, False]
        elif action == "armShort":
            self.origin = origin
            self.timer = {"period": pick, "next": self.now + pick, "deadline": wheel(origin, self.now, pick)}
            self.delivered = 0
        elif action == "cancel":
            self.timer = None
        elif action == "advance":
            self.now += pick
        elif action == "replaceClock":
            shift = pick - self.now
            if self.origin is not None:
                self.origin += shift
            move = lambda d: pick + max(d - self.now, 0)
            if self.pair:
                self.pair = [move(d) for d in self.pair]
            if self.timer:
                self.timer["next"] += shift
                self.timer["deadline"] = move(self.timer["deadline"])
            self.now = pick
        elif action == "poll":
            self.run()

    def run(self):
        fired_now = []
        if self.pair:
            for i, deadline in enumerate(self.pair):
                if not self.fired[i] and deadline <= self.now:
                    self.fired[i] = True
                    fired_now.append(i)
        if self.timer and self.timer["deadline"] <= self.now:
            expected = self.timer["next"] + self.timer["period"]
            self.timer["next"] = expected
            self.timer["deadline"] = self.now + max(expected - self.now, 1)
            self.delivered += 1
        return fired_now


def replay(states: list[dict]) -> str | None:
    real = Real()
    for k, model in enumerate(states):
        real.apply(model["a"], model["p"])
        if model["a"] != "poll":
            continue
        if model["c"] >= 0 and real.delivered != model["c"]:
            return f"step {k}: {real.delivered} deliveries, the model sent {model['c']}"
        if model["s"] >= 0:
            for i, key in enumerate(("s", "r")):
                if real.fired[i] != (model[key] <= model["n"]):
                    return f"step {k}: {key} fired={real.fired[i]} at {model['n']}, the model's deadline {model[key]}"
    last = states[-1]
    now0 = last["n"]
    expected = {}
    if last["s"] >= 0:
        for i, key in enumerate(("s", "r")):
            if not real.fired[i]:
                expected[key] = max(last[key], now0)
    if last["d"] >= 0:
        expected["delivery"] = max(last["d"], now0)
    seen = {}
    before = real.delivered
    for t in range(now0, now0 + PROBE_MS + 1):
        real.now = t
        for i in real.run():
            seen.setdefault(("s", "r")[i], t)
        if real.delivered > before:
            seen.setdefault("delivery", t)
    for key, at in expected.items():
        if seen.get(key) != at:
            return f"probe: {key} at {seen.get(key)}, the model's {at}"
    return None


def main() -> int:
    source = (ROOT / SPEC).read_text()
    clean = quint_run(SPEC, None, "--invariant", "invariant")
    print(f"spec: quint run --invariant exit {clean.returncode} (0 = no violation)")
    sets = {"spec": [[step(state) for state in trace] for trace in traces(SPEC)]}
    with tempfile.TemporaryDirectory() as tmp:
        for name, (before, after) in MUTANTS.items():
            if source.count(before) != 1:
                raise SystemExit(f"mutant {name}: `{before}` is not one place in the spec")
            path = Path(tmp, name, "executor_timer_deadline.qnt")
            path.parent.mkdir()
            path.write_text(source.replace(before, after))
            violated = quint_run(str(path), None, "--invariant", "invariant").returncode
            print(f"mutant {name}: quint run --invariant exit {violated} (1 = violation)")
            sets[name] = [[step(state) for state in trace] for trace in traces(str(path))]
    for name, runs in sets.items():
        failures = [(index, reason) for index, trace in enumerate(runs) if (reason := replay(trace))]
        first = f", first trace {failures[0][0]}: {failures[0][1]}" if failures else ""
        print(f"{name}: the replay rule rejects {len(failures)} of {len(runs)} traces{first}")
    lines = []
    for name, runs in sets.items():
        kept = [trace for trace in runs if name == "spec" or replay(trace)]
        kept = kept if name == "spec" else kept[:MUTANT_TRACES]
        lines.append(f'"{name}":{json.dumps(kept, sort_keys=True, separators=(",", ":"))}')
    fixture = "{\n" + ",\n".join(lines) + "\n}\n"
    if sys.argv[1:] == ["--check"]:
        if not FIXTURE.exists() or FIXTURE.read_text() != fixture:
            print(f"{FIXTURE.relative_to(ROOT)} differs; rerun scripts/executor_timer_deadline_traces.py", file=sys.stderr)
            return 1
        return 0
    if sys.argv[1:]:
        print("usage: python3 scripts/executor_timer_deadline_traces.py [--check]", file=sys.stderr)
        return 2
    FIXTURE.write_text(fixture)
    return 0


if __name__ == "__main__":
    sys.exit(main())
