"""Plans the replay of crates/fraktor-actor/specs/test_fsm_ref.qnt on a real TestFsmRef (#739, item 21).

The Rust replay is crates/fraktor-testkit/tests/test_fsm_ref_mbt_test.rs.

    python3 scripts/test_fsm_ref_traces.py             # print the selection
    python3 scripts/test_fsm_ref_traces.py --write     # rewrite the fixture
    python3 scripts/test_fsm_ref_traces.py --check     # fail if the fixture differs

Traces: `quint run --mbt` of the spec with the quint pinned in package-lock.json,
seed SEED, SAMPLES traces of at most STEPS steps.

The plan follows scripts/fsm_timing_traces.py: a timer fires late, at the step
that receives its mark and accepts it, where the replay sets the clock to its
deadline and runs until idle; a timer whose mark is not accepted gets a
deadline past the end. Here the marks are sets in the model, so the order in
which they were issued is read from the steps (`timerDue`, `stateTimerDue`).
Named timers are started from outside through the `TestFsmRef` (their delay is
the replay's choice). Only `set_state` arms the state timer: with an explicit
finite timeout (the replay's choice) or, for a synchronous call that leaves the
timeout out, the default of state 2 (a fixed DEFAULT_MS in the machine).

Excluded traces (each counted by reason; the first reason that applies):

- single_issued_twice, repeat_issued_twice: a named registration (`eid`) is
  issued more than once (as in fsm_timing, #769).
- not_fifo: a received mark is not the oldest mark issued and not received.
- prior_instance_mark: `acceptState` takes a mark from before a restart (the
  spec's generation-only check, `restart` sets `generation` back to 0). The
  replay fires a timer at the step that receives its mark, and the restart has
  cancelled that timer.
- missing_state_cleanup: a `set_state` (any route) names a state without a
  state function while a named timer or the state timer is live. The machine
  then runs Pekko's `terminate`, which cancels them; the spec leaves that
  cleanup to the Rust tests (its `applySetState` and
  docs/design/issue-375-sync-state-timeout.md) and keeps them.
- unplannable: with the deadlines above, a live real timer would pass its
  deadline at a step that does not accept its mark (a timer whose mark is
  issued and not yet received is live too), or a timer armed with the default
  would have to fire before the clock reading of the step before.

The fixture holds the traces in `traces`, one per line. Per step: the step
the model took (`step`, its `lastAction`), every pick (with "", 0, or false
where the step uses none), the clock reading (`time`), the delay the step uses
(`delay`: of the named timer it starts, or of an explicit finite timeout; 0
otherwise), and the state the replay compares (`snapState`, `snapData`,
`stActive`, the names in the named timer table, and whether a synchronous
`set_state` panicked).

For the negative control the fixture also holds, under each name of MUTANTS,
the traces of that one-place mutant of the spec that the replay can take and
that depart from the spec's trace of the same seed in the compared state.
"""

from __future__ import annotations

import collections
import json
from pathlib import Path
from pathlib import Path
import sys
import tempfile

from fsm_timing_traces import ROOT, big, generate_spec, plain

SPEC = "crates/fraktor-actor/specs/test_fsm_ref.qnt"
FIXTURE = ROOT / "crates/fraktor-testkit/tests/test_fsm_ref_traces.json"
SEED = "0x181"
SAMPLES = 40
STEPS = 20
# As in fsm_timing_traces.py: readings and delays are multiples of the 10 ms
# tick, and every delay stays under FSM_TIMER_MAX_DELAY.
STEP_MS = 10
DEFAULT_MS = 10**9
FIRST_JUMP_MS = 1000
FAR_MS = 10**10

SET_STATE = ("route", "useName", "target", "useData", "nextData", "arg")
NEEDED = {
    "sendEvent": ("target", "nextData"),
    "setState": SET_STATE,
    "publicQueue": SET_STATE,
    "publicDirect": SET_STATE,
    "startTimer": ("name", "repeat"),
    "cancelTimer": ("name",),
    "acceptNamed": ("target", "nextData"),
    "acceptState": ("target", "nextData"),
}
RECEIVES = ("acceptNamed", "dropNamed", "acceptState", "dropState")
REGISTERED = (1, 2, 3)


def marks(state: dict, kind: str) -> set:
    field = "namedMarks" if kind == "named" else "stateMarks"
    keys = ("name", "gen", "eid") if kind == "named" else ("gen", "sid")
    return {(kind,) + tuple(big(mark[key]) for key in keys) for mark in state[field]["#set"]}


def all_marks(state: dict) -> set:
    return marks(state, "named") | marks(state, "state")


# Every step carries every pick, with these values where the step uses none.
UNUSED = {"target": 0, "nextData": 0, "name": "", "repeat": False, "route": "", "useName": False, "useData": False, "arg": ""}


def picks(state: dict) -> dict:
    chosen = state["mbt::nondetPicks"]
    return {**UNUSED, **{name: plain(chosen[name]["value"]) for name in NEEDED.get(state["lastAction"], ())}}


def classify(states: list[dict]) -> str | None:
    queue: collections.deque = collections.deque()
    issued: collections.Counter = collections.Counter()
    for prev, now in zip(states, states[1:]):
        last = now["lastAction"]
        if last in ("setState", "publicQueue", "publicDirect"):
            chosen = now["mbt::nondetPicks"]
            named = plain(chosen["useName"]["value"]) and plain(chosen["target"]["value"]) not in REGISTERED
            if named and (prev["timers"]["#map"] or prev["stActive"]):
                return "missing_state_cleanup"
        if last == "timerDue":
            name = plain(now["mbt::nondetPicks"]["name"]["value"])
            row = dict((key, value) for key, value in prev["timers"]["#map"])[name]
            eid = big(row["eid"])
            issued[eid] += 1
            if issued[eid] > 1:
                return "repeat_issued_twice" if row["repeat"] else "single_issued_twice"
            queue.append(("named", name, big(row["gen"]), eid))
        elif last == "stateTimerDue":
            (mark,) = all_marks(now) - all_marks(prev)
            queue.append(mark)
        elif last in RECEIVES:
            (mark,) = all_marks(prev) - all_marks(now)
            if not queue or queue[0] != mark:
                return "not_fifo"
            queue.popleft()
            if last == "acceptState" and mark[2] < big(prev["instanceStartSid"]):
                return "prior_instance_mark"
    return None


def arming(prev: dict, now: dict) -> tuple[int, bool] | None:
    """The sid a `set_state` step armed, and whether it took the default."""
    if now["lastAction"] not in ("setState", "publicQueue", "publicDirect"):
        return None
    if big(now["nextSid"]) == big(prev["nextSid"]):
        return None
    return big(prev["nextSid"]), plain(now["mbt::nondetPicks"]["arg"]["value"]) != "Finite"


def plan(states: list[dict]) -> dict | None:
    times = [0]
    jump = FIRST_JUMP_MS
    started_at: dict[int, int] = {}
    armed_at: dict[int, tuple[int, bool]] = {}
    fire_at: dict[tuple, int] = {}
    for k, (prev, now) in enumerate(zip(states, states[1:]), start=1):
        last = now["lastAction"]
        for _, row in now["timers"]["#map"]:
            started_at.setdefault(big(row["eid"]), k)
        armed = arming(prev, now)
        if armed is not None:
            armed_at[armed[0]] = (k, armed[1])
        if last == "acceptNamed":
            (mark,) = all_marks(prev) - all_marks(now)
            times.append(times[-1] + jump)
            jump *= 3
            fire_at[("named", mark[3])] = k
        elif last == "acceptState":
            (mark,) = all_marks(prev) - all_marks(now)
            armed_step, by_default = armed_at[mark[2]]
            if by_default:
                if times[armed_step] + DEFAULT_MS <= times[-1]:
                    return None
                times.append(times[armed_step] + DEFAULT_MS)
            else:
                times.append(times[-1] + jump)
                jump *= 3
            fire_at[("state", mark[2])] = k
        else:
            times.append(times[-1] + STEP_MS)
    delays, deadlines = {}, {}
    for eid, start in started_at.items():
        firing = fire_at.get(("named", eid))
        delays[f"named:{eid}"] = times[firing] - times[start] if firing else FAR_MS
        deadlines[("named", eid)] = times[start] + delays[f"named:{eid}"]
    for sid, (armed_step, by_default) in armed_at.items():
        firing = fire_at.get(("state", sid))
        delays[f"state:{sid}"] = DEFAULT_MS if by_default else (times[firing] - times[armed_step] if firing else FAR_MS)
        deadlines[("state", sid)] = times[armed_step] + delays[f"state:{sid}"]
    step_delay = [0] * len(states)
    for eid, start in started_at.items():
        step_delay[start] = delays[f"named:{eid}"]
    for sid, (armed_step, by_default) in armed_at.items():
        if not by_default:
            step_delay[armed_step] = delays[f"state:{sid}"]
    # An explicit finite timeout that the model does not arm (into a state
    # without a state function) still reaches the machine; it must not fire.
    for k, state in enumerate(states):
        if state["lastAction"] in ("setState", "publicQueue", "publicDirect") and step_delay[k] == 0:
            if plain(state["mbt::nondetPicks"]["arg"]["value"]) == "Finite":
                step_delay[k] = FAR_MS
    def next_deadline(timer: tuple, k: int) -> int:
        # A repeating named timer accepted at step r is armed again one period
        # after it fired (a fixed delay counts from the firing), so after r its
        # next deadline is the firing time plus the period.
        fired = fire_at.get(timer)
        if timer[0] == "named" and fired is not None and k > fired:
            return times[fired] + delays[f"named:{timer[1]}"]
        return deadlines[timer]

    for k, (prev, now) in enumerate(zip(states, states[1:]), start=1):
        live = [("named", big(row["eid"])) for _, row in prev["timers"]["#map"]]
        live += [("state", big(sid)) for sid in prev["eligible"]["#set"]]
        # A state timer whose mark the model has issued but not received is
        # still armed in the system, which fires it at the receiving step.
        live += [("state", big(mark["sid"])) for mark in prev["stateMarks"]["#set"]
                 if big(mark["sid"]) >= big(prev["firstLiveSid"]) and ("state", big(mark["sid"])) not in live]
        for timer in live:
            if times[k - 1] < next_deadline(timer, k) <= times[k] and fire_at.get(timer) != k:
                return None
    return {"times": times, "delays": delays, "step_delay": step_delay}


def compared(state: dict) -> dict:
    return {
        "snapState": big(state["snapState"]),
        "snapData": big(state["snapData"]),
        "stActive": state["stActive"],
        "timers": sorted(name for name, _ in state["timers"]["#map"]),
        "panicked": state["lastAction"] == "setState" and state["lastCall"] == "moved-panicked",
    }


# Mutants for the negative control: one-place changes of the spec whose defect
# shows in the state the replay compares.
MUTANTS = {
    "cancel_keeps": ("timers' = without(timers, name),", "timers' = timers,"),
    "named_any_generation": (
        "if (timers.keys().contains(m.name) and timers.get(m.name).gen == m.gen) acceptNamed(m, target, nextData)",
        "if (timers.keys().contains(m.name)) acceptNamed(m, target, nextData)",
    ),
    "state_any_generation": (
        "if (m.gen == generation) acceptState(m, target, nextData) else dropState(m)",
        "if (true) acceptState(m, target, nextData) else dropState(m)",
    ),
    "restart_keeps_timers": ("    timers' = Map(),\n    timerGen' = timerGen,", "    timers' = timers,\n    timerGen' = timerGen,"),
    "default_ignored": (
        "if (target == 2) Finite else if (target == 3) OverLimit else Omitted",
        "if (target == 3) OverLimit else Omitted",
    ),
}
MUTANT_TRACES = 3


def fixture_steps(states: list[dict], planned: dict) -> list[dict]:
    return [
        {
            "step": state["lastAction"],
            "picks": picks(state),
            "time": planned["times"][k],
            "delay": planned["step_delay"][k],
            "compare": compared(state),
        }
        for k, state in enumerate(states)
    ]


def departs(spec: list[dict], mutant: list[dict]) -> bool:
    """Whether the mutant's trace takes the same steps with the same picks as
    the spec's trace from the same seed until the compared state differs."""
    for left, right in zip(spec, mutant):
        if left["mbt::actionTaken"] != right["mbt::actionTaken"] or left["mbt::nondetPicks"] != right["mbt::nondetPicks"]:
            return False
        if compared(left) != compared(right):
            return True
    return False


def mutant_sets(spec_traces: list[list[dict]]) -> dict[str, list[list[dict]]]:
    """For each mutant, the first MUTANT_TRACES traces that the replay can take
    and that depart from the spec's trace of the same seed."""
    source = (ROOT / SPEC).read_text()
    sets = {}
    with tempfile.TemporaryDirectory() as tmp:
        for name, (before, after) in MUTANTS.items():
            if source.count(before) != 1:
                raise SystemExit(f"mutant {name}: `{before}` is not one place in the spec")
            path = Path(tmp, name, "test_fsm_ref.qnt")
            path.parent.mkdir()
            path.write_text(source.replace(before, after))
            out = Path(tmp, name, "out")
            out.mkdir()
            chosen = []
            for spec_states, states in zip(spec_traces, generate_spec(str(path), SEED, SAMPLES, STEPS, str(out))):
                if classify(states) is None and (planned := plan(states)) and departs(spec_states, states):
                    chosen.append(fixture_steps(states, planned))
            sets[name] = chosen[:MUTANT_TRACES]
    return sets


def main() -> int:
    with tempfile.TemporaryDirectory() as out:
        traces = generate_spec(SPEC, SEED, SAMPLES, STEPS, out)
    reasons: collections.Counter = collections.Counter()
    covered: collections.Counter = collections.Counter()
    lines = []
    for index, states in enumerate(traces):
        reason = classify(states)
        planned = None if reason else plan(states)
        if reason is None and planned is None:
            reason = "unplannable"
        reasons[reason or "replayed"] += 1
        if reason is not None:
            continue
        covered.update({state["lastAction"] for state in states})
        lines.append(json.dumps(fixture_steps(states, planned), sort_keys=True, separators=(",", ":")))
    for reason, count in sorted(reasons.items()):
        print(f"{reason}: {count}")
    print("replayed traces that take each step:", ", ".join(f"{step} {count}" for step, count in sorted(covered.items())))
    mutants = mutant_sets(traces)
    for name, chosen in mutants.items():
        print(f"mutant {name}: {len(chosen)} traces for the negative control")
    compact = lambda value: json.dumps(value, sort_keys=True, separators=(",", ":"))
    parts = ['"traces":[\n' + ",\n".join(lines) + "\n]"] + [f'"{name}":{compact(chosen)}' for name, chosen in mutants.items()]
    fixture = "{" + ",\n".join(parts) + "}\n"
    if sys.argv[1:] == ["--write"]:
        FIXTURE.write_text(fixture)
    elif sys.argv[1:] == ["--check"]:
        if not FIXTURE.exists() or FIXTURE.read_text() != fixture:
            print(f"{FIXTURE.relative_to(ROOT)} differs; rerun scripts/test_fsm_ref_traces.py --write", file=sys.stderr)
            return 1
    elif sys.argv[1:]:
        print("usage: python3 scripts/test_fsm_ref_traces.py [--write | --check]", file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main())
