# SPDX-License-Identifier: Apache-2.0
"""The link controls of A2 (#931 S10, docs/design/issue-931-s10-proposals.md
補足6 and 補足7): the scenarios under deadline/, and how their binaries'
lines are read (check.py)."""

from __future__ import annotations

import subprocess

from link_common import (
    DUPLICATE,
    EXE,
    HERE,
    MISSING,
    NO_NM,
    PORT_MANIFEST,
    RECORD_MANIFEST,
    WINDOWS,
    Scenario,
    count_definitions,
    deadline_symbol_for,
    read_observations,
    record_symbol_for,
    short,
    symbol_for,
)

# The message of the port's `deadline_timer` when the host and the timer come
# from two invocations of `define_execution_host!`.
PROVIDER_MISMATCH_WORDS = "come from different invocations of `define_execution_host!`"


# How a deadline scenario's binary ran: the host it resolved, then what the
# ask with a deadline came to.
WITH_DEADLINES = "with_deadlines"


HOST_ONLY = "host_only"


OLD_HOST = "old"


FIRED = "deadline fired"


SILENT = "deadline silent"


MARKER_PANIC = "marker mismatch panic"


def selected(host: str, result: str | None = None) -> str:
    """The outcome of a deadline binary: the host selected, and the result."""
    return f"{host} selected" if result is None else f"{host} selected, {result}"


# Control (ii): the host of `define_execution_host!(HostB, deadlines)` is
# selected and the ask succeeds, or the host of `define_execution_host!(HostA)`
# is selected and the marker check panics. Anything else, above all host A
# selected without the panic, is a failure.
B_SELECTED_OK = selected(WITH_DEADLINES, FIRED)


A_SELECTED_PANIC = selected(HOST_ONLY, MARKER_PANIC)


# The marker probe: two identical marker statics kept apart, or folded, and
# the positive control, two identical functions.
MARKERS_DISTINCT = "markers distinct"


MARKERS_FOLDED = "markers folded"


def probe_outcome(stdout: str) -> str | None:
    """What the marker probe printed: the markers, then the control."""
    seen = read_observations(stdout).get("probe", {})
    if "markers" not in seen or "functions" not in seen:
        return None
    return f"markers {seen['markers']}, functions {seen['functions']}"


def deadline_scenarios() -> list[Scenario]:
    """The link controls of A2, under option (a) (the real port) and option
    (c) (deadline/port-record), and the marker probe."""
    common = {"workspace": "deadline", "package": "deadline-user", "kind": "deadline"}
    listed = [
        Scenario(
            "deadline: marker probe, two `static PROVIDER: u8 = 0` of two crates",
            (),
            ("marker_probe",),
            f"{MARKERS_DISTINCT}, functions folded",
            recorded_only=True,
            workspace="deadline",
            package="deadline-user",
            kind="probe",
        )
    ]
    for option, extra, manifest in (("a", (), PORT_MANIFEST), ("c", ("variant-record",), RECORD_MANIFEST)):
        text = manifest.read_text()
        host = symbol_for(text)
        deadline = deadline_symbol_for(text) if option == "a" else record_symbol_for(text)
        own = (host, deadline)
        name = f"deadline ({option})"
        mixed = {"allowed": (A_SELECTED_PANIC, DUPLICATE), "symbols": own, **common}
        listed += [
            Scenario(f"{name}: host with deadlines, ask", extra + ("with-deadlines", "blocking-api"), ("ask",), B_SELECTED_OK, symbols=own, **common),
            Scenario(f"{name}: host only, no blocking-api", extra + ("host-only",), ("no_ask",), selected(HOST_ONLY), symbols=own, **common),
            Scenario(f"{name}: control (i) deadline symbol missing", extra + ("host-only", "blocking-api"), ("ask",), MISSING, symbols=(deadline,), **common),
            Scenario(f"{name}: control (ii) host-only and deadline macros mixed", extra + ("host-only", "with-deadlines", "blocking-api"), ("ask",), B_SELECTED_OK, **mixed),
            Scenario(f"{name}: control (ii) mixed, host A's object taken first", extra + ("host-only-first", "with-deadlines", "blocking-api"), ("ask",), B_SELECTED_OK, **mixed),
            Scenario(f"{name}: control (ii) mixed, host A defined in the binary", extra + ("host-only-in-binary", "with-deadlines", "blocking-api"), ("ask",), B_SELECTED_OK, **mixed),
            Scenario(
                f"{name}: control (iii) blocking-api on, ask never called",
                extra + ("host-only", "blocking-api"),
                ("no_ask",),
                MISSING,
                symbols=(deadline,),
                **common,
            ),
            Scenario(f"{name}: old host (v0_0_0, before A2) and host with deadlines", extra + ("old-host", "with-deadlines", "blocking-api"), ("ask",), B_SELECTED_OK, symbols=own, **common),
            Scenario(f"{name}: old host's object taken first, and host with deadlines", extra + ("old-host-first", "with-deadlines", "blocking-api"), ("ask",), B_SELECTED_OK, symbols=own, **common),
            Scenario(f"{name}: old host alone, new kernel, no ask", extra + ("old-host",), ("no_ask",), MISSING, symbols=(host,), **common),
            Scenario(
                f"{name}: port version mismatch (host with deadlines on port 0.99.0)",
                extra + ("with-deadlines-on-port-v0-99-0", "blocking-api"),
                ("ask",),
                MISSING,
                symbols=own,
                **common,
            ),
        ]
        if option == "a":
            # The mechanisms of control (iii) not chosen, each in place of the
            # system start's call of `deadline_timer`: recorded only.
            for knob, what in (
                ("start-reference-none", "no reference at the start"),
                ("start-reference-used-static", "a #[used] static holding the accessor"),
                ("start-reference-address", "the accessor's address through black_box"),
            ):
                listed.append(
                    Scenario(
                        f"{name}: control (iii) mechanism not chosen: {what}",
                        extra + ("host-only", "blocking-api", knob),
                        ("no_ask",),
                        MISSING,
                        recorded_only=True,
                        symbols=(deadline,),
                        **common,
                    )
                )
    return listed


def deadline_outcome(returncode: int, stdout: str, stderr: str) -> str:
    """What a deadline binary came to: the host it resolved, and for an ask,
    whether the deadline fired or the marker check panicked."""
    seen = read_observations(stdout).get("ask", {})
    host = seen.get("host", "no host")
    if returncode != 0:
        return selected(host, MARKER_PANIC if PROVIDER_MISMATCH_WORDS in stderr else f"exit {returncode}")
    deadline = seen.get("deadline")
    if deadline is None:
        return selected(host)
    return selected(host, FIRED if deadline == "fired" else SILENT)


def run_deadline_binaries(scenario: Scenario, profile: str) -> tuple[str, str]:
    """Runs each binary of a deadline scenario, and returns what it came to
    and the definitions `nm` lists of each symbol."""
    outcomes, details = [], []
    for binary in scenario.bins:
        path = HERE / scenario.workspace / "target" / profile / (binary + EXE)
        ran = subprocess.run([str(path)], capture_output=True, text=True, check=False)
        outcomes.append(deadline_outcome(ran.returncode, ran.stdout, ran.stderr))
        if WINDOWS:
            details.append(f"{binary}: {NO_NM}")
        else:
            listing = subprocess.run(["nm", str(path)], capture_output=True, text=True, check=True).stdout
            counts = ", ".join(f"{short(symbol)} {count_definitions(listing, symbol)}" for symbol in scenario.symbols)
            details.append(f"{binary}: nm {counts}")
        if ran.returncode != 0:
            lines = ran.stderr.strip().splitlines()
            message = next((line for line in lines if PROVIDER_MISMATCH_WORDS in line), lines[-1] if lines else "")
            details.append(message[-200:])
    return " and ".join(outcomes), "; ".join(details)


def run_probe(scenario: Scenario, profile: str) -> tuple[str, str]:
    """Runs the marker probe, and returns whether the two markers kept apart."""
    path = HERE / scenario.workspace / "target" / profile / (scenario.bins[0] + EXE)
    ran = subprocess.run([str(path)], capture_output=True, text=True, check=False)
    outcome = probe_outcome(ran.stdout)
    if ran.returncode != 0 or outcome is None:
        return f"exit {ran.returncode}", ran.stderr.strip()[-200:]
    # Folded functions show that identical code folding was in effect, so
    # distinct markers then mean it kept them apart; with the functions apart
    # too, the probe says nothing about the markers.
    meaning = "folding in effect" if "functions folded" in outcome else "folding not in effect: markers not measured"
    return outcome, f"{scenario.bins[0]}: {meaning}"
