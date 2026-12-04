"""Plans the replay of crates/fraktor-actor/specs/fsm_timing.qnt on the real Fsm (#739, item 9).

The Rust replay is crates/fraktor-actor/tests/fsm_timing_mbt_test.rs.

    python3 scripts/fsm_timing_traces.py             # print the selection
    python3 scripts/fsm_timing_traces.py --write     # rewrite the fixture
    python3 scripts/fsm_timing_traces.py --check     # fail if the fixture differs

Traces: `quint run --mbt` of the spec with the quint pinned in package-lock.json,
seed SEED, SAMPLES traces of at most STEPS steps.

Why a plan is needed. The model issues a timer mark (`namedTimerDue`,
`stateTimerDue`) whenever its row exists, and receives any queued mark later
(`receiveNamedMark`, `receiveStateMark` pick an index). The real executor fires a
timer only when the clock passes its deadline, inside a run that also hands the
mark to the mailbox, and the mailbox is first in, first out. So the replay
chooses every deadline from the whole trace before it starts:

- A timer fires at the step that receives its mark and accepts it. The replay
  sets the clock to that deadline there and runs until idle (the firing is
  late, not at `*Due`: a mark the model drops never needs a real firing, because
  the real timer it came from was cancelled, replaced, or restarted away).
- A timer whose mark is not accepted in the trace gets a deadline past the end.
- The clock moves STEP_MS (one tick) per step, and by a growing jump at a step
  that accepts a named mark or a mark of a `forMax(After)` arming, so that a repeating timer
  accepted once does not fire again within the trace. A mark of an arming by
  the state's default timeout (a fixed DEFAULT_MS in the machine) is accepted
  at exactly arming time + DEFAULT_MS.

Excluded traces (each counted by reason; the first reason that applies):

- single_issued_twice: a `Single` registration (`eid`) is issued more than
  once. Pekko's scheduler fires a `Single` once (#769).
- repeat_issued_twice: a repeating registration is issued more than once; its
  intervals cannot be planned from a fixed period in general (#769).
- not_fifo: a received mark is not the oldest mark queued (the mailbox is first
  in, first out).
- prior_instance_state_mark: a state mark of an earlier instance is accepted
  (#424). Its real timer would have to fire before the restart, which the late
  firing above does not do; revisit with the real executor.
- unplannable: with the deadlines above, a live real timer would pass its
  deadline at a step that does not accept its mark.

The fixture holds the traces in `traces`, one per line. Per step: the step
the model took (`step`, its `lastAction`), the picks the replay needs for it,
the clock reading (`time`), the delay the step uses (`delay`: of the named
timer it starts, or of a `forMax(After)` arming; 0 otherwise), and the state
the replay compares (`alive`, `state`, `stActive`, and the names in the named
timer table).

For the negative control the fixture also holds, under the mutant's name in
lower case, the traces of each mutant in RUST_MUTANTS (one-place changes from
scripts/quint_fsm_timing_cases.py, which the spec side checks with
scripts/quint_fsm_timing_mutants.py) that the replay can take and that depart
from the spec's trace of the same seed in the compared state.

The stop reason and timer boundary cases use named runs. Boundary cases
carry the system tick and clock readings from the model. Each mutant
contributes the trace up to its first disagreement with the passing run.
"""

from __future__ import annotations

import collections
import json
from pathlib import Path
import subprocess
import sys
import tempfile

from quint_fsm_timing_cases import MUTANTS
from quint_fsm_timing_mutants import apply_edits

ROOT = Path(__file__).resolve().parent.parent
SPEC = "crates/fraktor-actor/specs/fsm_timing.qnt"
FIXTURE = ROOT / "crates/fraktor-actor/tests/fsm_timing_traces.json"
SEED = "0x198"
SAMPLES = 60
STEPS = 20
# Every reading and delay is a multiple of the 10 ms tick, so that the
# executor's rounding to the tick (#777) leaves the planned deadlines as they
# are, and every delay stays under FSM_TIMER_MAX_DELAY (21474835 s).
STEP_MS = 10
DEFAULT_MS = 10**9
FIRST_JUMP_MS = 1000
FAR_MS = 10**10
# Mutants of scripts/quint_fsm_timing_cases.py whose defect shows in the state
# the replay compares, for the negative control.
RUST_MUTANTS = ("M01", "M02", "M03", "M09", "M14", "M22")
MUTANT_TRACES = 3
STOP_REASON_RUNS = {
    "recorded_reason": ("recordedReasonKeepsTimerUntilItFiresTest", "M33"),
    "stop_from_state": ("fsmStateStopRecordsNormalTest", "M34"),
}
TIMED_RUNS = {
    "cancelBeforePanicDoesNotDeliverTest": {"M35": "cancelFromReceive"},
    "cancelFromFailingTestTransitionDoesNotDeliverTest": {"M36": "cancelFromTestTransition"},
    "zeroFixedDelayCancelsOldReservationTest": {"M37": "advanceTimedClock"},
    "zeroFixedRateCancelsOldReservationTest": {"M37": "advanceTimedClock"},
    "defaultTickNamedDelayLimitTest": {"M38": "startTimedPoisonPill"},
    "configuredTickNamedDelayLimitTest": {"M39": "startTimedPoisonPill"},
    "stateDeadlineCheckedAfterTransitionTest": {"M38": "setStateTimed", "M39": "setStateTimed"},
    "infiniteTimeoutSkipsDelayCheckTest": {},
}
CANCEL_IN_HANDLER = {"cancelFromReceive", "cancelFromTestTransition"}
TIMED_START = {"startTimedPoisonPill", "startZeroFixedDelay", "startZeroFixedRate"}


def big(value):
    return int(value["#bigint"]) if isinstance(value, dict) and "#bigint" in value else value


def tag(value):
    return value["tag"]


# The picks each action of the replay reads.
NEEDED = {
    "ordinary": ("kind", "target", "ov"),
    "start:new": ("name", "repeat"),
    "start:replace": ("name", "repeat"),
    "cancel:present": ("name",),
    "cancel:absent": ("name",),
    "acceptNamed": ("kind", "target", "ov"),
    "acceptState": ("kind", "target", "ov"),
}


def plain(value):
    if isinstance(value, dict) and "tag" in value:
        return value["tag"]
    return big(value)


# Every step carries every pick, with these values where the step uses none:
# the ITF decoder of the replay reads an empty object as a unit value.
UNUSED = {"kind": "", "target": 0, "ov": "", "name": "", "repeat": False}


def picks(state):
    needed = NEEDED.get(state["lastAction"], ())
    if not needed:
        return UNUSED
    if "mbt::nondetPicks" not in state:
        return fixed_picks(state)
    chosen = state["mbt::nondetPicks"]
    used = {name: plain(chosen[name]["value"]) for name in needed}
    return {**UNUSED, **used}


def fixed_picks(state: dict) -> dict:
    match state["lastAction"]:
        case "ordinary" | "acceptNamed" | "setStateTimed":
            return {**UNUSED, "kind": "Goto", "target": big(state["lastTarget"]), "ov": tag(state["lastOverride"])}
        case "start:new":
            [(name, row)] = state["timers"]["#map"]
            return {**UNUSED, "name": name, "repeat": row["repeat"]}
        case step:
            raise ValueError(f"unexpected step {step!r} in a stop reason run")


def generate_spec(spec: str, seed: str, samples: int, steps: int, out: str) -> list[list[dict]]:
    """The states of `samples` `quint run --mbt` traces of `spec`, in order."""
    subprocess.run(
        [
            str(ROOT / "node_modules/.bin/quint"), "run", spec, "--mbt", "--verbosity", "0",
            "--seed", seed, "--max-samples", str(samples), "--n-traces", str(samples),
            "--max-steps", str(steps), "--out-itf", f"{out}/run_{{seq}}.itf.json",
        ],
        cwd=ROOT, check=True, stdout=subprocess.DEVNULL,
    )
    files = sorted(Path(out).glob("run_*.itf.json"), key=lambda path: int(path.name.split("_")[1].split(".")[0]))
    return [json.loads(path.read_text())["states"] for path in files]


def mark_key(kind: str, mark: dict) -> tuple:
    if kind == "named":
        return ("named", big(mark["inst"]), mark["name"], big(mark["gen"]), big(mark["eid"]))
    return ("state", big(mark["inst"]), big(mark["gen"]), big(mark["sid"]))


def received(prev: dict, now: dict) -> tuple | None:
    """The mark a receive step took from the queue of `prev`, as (kind, mark)."""
    action = now.get("mbt::actionTaken")
    if action is None and now["lastAction"] == "acceptNamed":
        [mark] = prev["namedMarks"]
        return ("named", mark)
    if action not in ("receiveNamedMark", "receiveStateMark"):
        return None
    index = big(now["mbt::nondetPicks"]["i"]["value"])
    if action == "receiveNamedMark":
        return ("named", prev["namedMarks"][index])
    return ("state", prev["stateMarks"][index])


def classify(states: list[dict]) -> str | None:
    queue: collections.deque = collections.deque()
    issued: collections.Counter = collections.Counter()
    for prev, now in zip(states, states[1:]):
        last = now["lastAction"]
        if last == "namedDue":
            mark = now["namedMarks"][-1]
            eid = big(mark["eid"])
            issued[eid] += 1
            if issued[eid] > 1:
                repeat = any(row["repeat"] for _, row in prev["timers"]["#map"] if big(row["eid"]) == eid)
                return "repeat_issued_twice" if repeat else "single_issued_twice"
            queue.append(mark_key("named", mark))
        elif last == "stateDue":
            queue.append(mark_key("state", now["stateMarks"][-1]))
        taken = received(prev, now)
        if taken is not None:
            if not queue or queue[0] != mark_key(*taken):
                return "not_fifo"
            queue.popleft()
            if last == "acceptState" and big(now["lastAcceptedStateInst"]) != big(now["curInst"]):
                return "prior_instance_state_mark"
    return None


def plan(states: list[dict]) -> dict | None:
    """Clock times per step and the delay of each registration and arming, or
    None when a live timer would fire at a step that does not accept it."""
    times = [0]
    jump = FIRST_JUMP_MS
    started_at: dict[int, int] = {}
    armed_at: dict[int, tuple[int, bool]] = {}
    fire_at: dict[tuple, int] = {}
    for k, (prev, now) in enumerate(zip(states, states[1:]), start=1):
        last = now["lastAction"]
        for _, row in now["timers"]["#map"]:
            started_at.setdefault(big(row["eid"]), k)
        sid = big(now["stSid"])
        if sid != -1 and sid not in armed_at:
            armed_at[sid] = (k, tag(now["lastOverride"]) == "NoOverride")
        taken = received(prev, now)
        if last == "acceptNamed":
            times.append(times[-1] + jump)
            jump *= 3
            fire_at[("named", big(taken[1]["eid"]))] = k
        elif last == "acceptState":
            arming, by_default = armed_at[big(taken[1]["sid"])]
            if by_default:
                times.append(times[arming] + DEFAULT_MS)
            else:
                times.append(times[-1] + jump)
                jump *= 3
            fire_at[("state", big(taken[1]["sid"]))] = k
        else:
            times.append(times[-1] + STEP_MS)
    delays = {}
    for eid, start in started_at.items():
        firing = fire_at.get(("named", eid))
        delays[f"named:{eid}"] = times[firing] - times[start] if firing else FAR_MS
    for sid, (arming, by_default) in armed_at.items():
        firing = fire_at.get(("state", sid))
        delays[f"state:{sid}"] = DEFAULT_MS if by_default else (times[firing] - times[arming] if firing else FAR_MS)
    deadlines = {}
    for eid, start in started_at.items():
        deadlines[("named", eid)] = times[start] + delays[f"named:{eid}"]
    for sid, (arming, _) in armed_at.items():
        deadlines[("state", sid)] = times[arming] + delays[f"state:{sid}"]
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
        if big(prev["liveSid"]) != -1:
            live.append(("state", big(prev["liveSid"])))
        for timer in live:
            if times[k - 1] < next_deadline(timer, k) <= times[k] and fire_at.get(timer) != k:
                return None
    step_delay = [0] * len(states)
    for eid, start in started_at.items():
        step_delay[start] = delays[f"named:{eid}"]
    for sid, (arming, by_default) in armed_at.items():
        if not by_default:
            step_delay[arming] = delays[f"state:{sid}"]
    # A `forMax(After)` that the model does not arm still reaches the machine,
    # which must not arm a timer that fires within the trace (a zero delay
    # would fire at once, and the machine would arm it again forever).
    for k, state in enumerate(states):
        transition = NEEDED.get(state["lastAction"]) == ("kind", "target", "ov")
        if transition and step_delay[k] == 0 and picks(state)["ov"] == "OverrideAfter":
            step_delay[k] = FAR_MS
    return {"times": times, "delays": delays, "step_delay": step_delay}


def compared(state: dict) -> dict:
    return {
        "alive": state["alive"],
        "state": big(state["state"]),
        "stActive": state["stActive"],
        "timers": sorted(name for name, _ in state["timers"]["#map"]),
    }


def fixture_steps(states: list[dict], planned: dict) -> list[dict]:
    return [
        {
            "step": state["lastAction"],
            "picks": picks(state),
            "time": planned["times"][step],
            "delay": planned["step_delay"][step],
            "compare": compared(state),
        }
        for step, state in enumerate(states)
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
    """The negative controls: for each mutant of RUST_MUTANTS, the first
    MUTANT_TRACES traces that the replay can take and that depart from the
    spec's trace of the same seed in the compared state."""
    source = (ROOT / SPEC).read_text()
    cases = {mutant.ident: mutant for mutant in MUTANTS}
    sets = {}
    with tempfile.TemporaryDirectory() as tmp:
        for ident in RUST_MUTANTS:
            path = Path(tmp, ident, "fsm_timing.qnt")
            path.parent.mkdir()
            path.write_text(apply_edits(source, cases[ident].edits))
            out = Path(tmp, ident, "out")
            out.mkdir()
            chosen = []
            for spec_states, states in zip(spec_traces, generate_spec(str(path), SEED, SAMPLES, STEPS, str(out))):
                if classify(states) is None and (planned := plan(states)) and departs(spec_states, states):
                    chosen.append(fixture_steps(states, planned))
            sets[ident] = chosen[:MUTANT_TRACES]
    return sets


def named_run(source: str, run: str, expected_exit: int) -> list[dict]:
    with tempfile.TemporaryDirectory() as out:
        spec = Path(out, Path(SPEC).name)
        spec.write_text(source)
        trace = Path(out, "trace.itf.json")
        result = subprocess.run(
            [str(ROOT / "node_modules/.bin/quint"), "test", str(spec), "--seed", SEED,
             "--match", f"^{run}$", "--out-itf", str(trace)],
            cwd=ROOT, capture_output=True, text=True,
        )
        if result.returncode != expected_exit or not trace.exists():
            raise SystemExit(f"{run}: expected exit {expected_exit}\n{result.stdout}{result.stderr}")
        return json.loads(trace.read_text())["states"]


def require_divergence(run: str, ident: str, positive: list[dict], mutant: list[dict]) -> None:
    if not 0 < len(mutant) <= len(positive):
        raise SystemExit(f"{ident}: {run} must fail within the passing run's steps")
    index = len(mutant) - 1
    if (mutant[:index] != positive[:index]
            or mutant[index] != {**positive[index], "compare": mutant[index]["compare"]}
            or mutant[index]["compare"] == positive[index]["compare"]):
        raise SystemExit(f"{ident}: {run} must first disagree on the failed step's observed state")


def stop_reason_traces() -> dict:
    source = (ROOT / SPEC).read_text()
    cases = {mutant.ident: mutant for mutant in MUTANTS}
    traces = {}
    for label, (run, ident) in STOP_REASON_RUNS.items():
        states = named_run(source, run, expected_exit=0)
        planned = plan(states)
        if planned is None:
            raise SystemExit(f"{run}: cannot plan the clock")
        positive = fixture_steps(states, planned)
        broken = named_run(apply_edits(source, cases[ident].edits), run, expected_exit=1)
        mutant = fixture_steps(broken, planned)
        require_divergence(run, ident, positive, mutant)
        traces[label] = positive
        traces[ident.lower()] = mutant
    return traces


def timed_steps(states: list[dict]) -> list[dict]:
    steps = []
    remaining = iter(states)
    for state in remaining:
        action = state["lastAction"]
        timing = state["timing"]
        now = big(timing["nowMs"])
        delay = big(timing["delayMs"])
        observed = state
        chosen = UNUSED
        if action in CANCEL_IN_HANDLER:
            # Move the clock from inside the Rust callback, before it panics.
            # Observe after the executor has had a chance to fire the old timer.
            observed = next(remaining)
            if observed["lastAction"] != "advanceTimedClock":
                raise ValueError(f"{action} must cross the old timer's deadline")
            delay = big(observed["timing"]["nowMs"]) - now
            chosen = {**UNUSED, "name": timing["name"]}
        elif action in TIMED_START:
            chosen = {**UNUSED, "name": timing["name"]}
        elif action in {"setStateTimed", "ordinary"}:
            chosen = fixed_picks(state)
        elif action not in {"advanceTimedClock", "init"}:
            raise ValueError(f"unexpected timed step {action!r}")
        steps.append({
            "step": action, "time": now, "delay": delay, "picks": chosen,
            "compare": {**compared(observed), "failure": timing["failure"]},
        })
    return steps


def timed_traces() -> list[dict]:
    source = (ROOT / SPEC).read_text()
    cases = {mutant.ident: mutant for mutant in MUTANTS}
    traces = []
    for run, controls in TIMED_RUNS.items():
        states = named_run(source, run, expected_exit=0)
        steps = timed_steps(states)
        mutants = []
        for ident, action in controls.items():
            broken = named_run(apply_edits(source, cases[ident].edits), run, expected_exit=1)
            mutant = timed_steps(broken)
            require_divergence(run, ident, steps, mutant)
            if mutant[-1]["step"] != action:
                raise SystemExit(f"{ident}: {run} must disagree at {action}")
            mutants.append({"ident": ident, "steps": mutant})
        traces.append({"run": run, "tick_ms": big(states[0]["timing"]["tickMs"]), "steps": steps, "mutants": mutants})
        print(f"{run}: {', '.join(step['step'] for step in steps)}")
    return traces


def select() -> tuple[dict, collections.Counter, collections.Counter, dict]:
    with tempfile.TemporaryDirectory() as out:
        traces = generate_spec(SPEC, SEED, SAMPLES, STEPS, out)
    reasons: collections.Counter = collections.Counter()
    covered: collections.Counter = collections.Counter()
    selected = {}
    for index, states in enumerate(traces):
        reason = classify(states)
        planned = None if reason else plan(states)
        if reason is None and planned is None:
            reason = "unplannable"
        reasons[reason or "replayed"] += 1
        if reason is None:
            covered.update({state["lastAction"] for state in states})
            selected[f"trace_{index}"] = fixture_steps(states, planned)
    return selected, reasons, covered, mutant_sets(traces)


def main() -> int:
    selected, reasons, covered, mutants = select()
    for reason, count in sorted(reasons.items()):
        print(f"{reason}: {count}")
    print("replayed traces that take each step:", ", ".join(f"{step} {count}" for step, count in sorted(covered.items())))
    for ident, chosen in mutants.items():
        print(f"mutant {ident}: {len(chosen)} traces for the negative control")
    compact = lambda value: json.dumps(value, sort_keys=True, separators=(",", ":"))
    lines = [compact(trace) for trace in selected.values()]
    parts = ['"traces":[\n' + ",\n".join(lines) + "\n]"]
    parts += [f'"{ident.lower()}":{compact(chosen)}' for ident, chosen in mutants.items()]
    parts += [f'"{label}":{compact(trace)}' for label, trace in stop_reason_traces().items()]
    parts += ['"timer_boundaries":[\n' + ",\n".join(compact(trace) for trace in timed_traces()) + "\n]"]
    fixture = "{" + ",\n".join(parts) + "}\n"
    if sys.argv[1:] == ["--write"]:
        FIXTURE.write_text(fixture)
    elif sys.argv[1:] == ["--check"]:
        if not FIXTURE.exists() or FIXTURE.read_text() != fixture:
            print(f"{FIXTURE.relative_to(ROOT)} differs; rerun scripts/fsm_timing_traces.py --write", file=sys.stderr)
            return 1
    elif sys.argv[1:]:
        print("usage: python3 scripts/fsm_timing_traces.py [--write | --check]", file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main())
