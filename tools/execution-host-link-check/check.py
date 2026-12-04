# SPDX-License-Identifier: Apache-2.0
"""Builds each scenario of the execution host link check, and checks that it
links and runs with the expected host, or fails to link naming the symbol.

#931 design §2.8, the second stage of the check of H4 (#946). Every scenario
runs in both profiles before the script exits, and the results go to stdout
and, on GitHub Actions, to the job summary.

The scenarios under deadline/ are the link controls of A2 (#931 S10,
docs/design/issue-931-s10-proposals.md §11-16 and 補足6): the deadline timer
is a second symbol that `define_execution_host!(Host, deadlines)` defines with
the host. Each runs under two options: (a), the real port, whose host and
deadline symbols each return the marker of their invocation with the value,
and (c), the fixture port deadline/port-record, where a host with deadlines
is one record symbol holding both.

Usage: python3 tools/execution-host-link-check/check.py [--only deadline]
       [--profiles debug,release] [--label TEXT]

On Windows, binaries carry `.exe`, and `nm` is not run: the definitions and
the objects are not inspected, and the rows say so.
"""

from __future__ import annotations

import argparse
import json
import os
import platform
import re
import subprocess
import sys
from dataclasses import dataclass
from pathlib import Path

HERE = Path(__file__).resolve().parent
PORT_MANIFEST = HERE.parents[1] / "crates" / "fraktor-actor-port" / "Cargo.toml"
# Option (c) of A2: a host with deadlines is one record symbol.
RECORD_MANIFEST = HERE / "deadline" / "port-record" / "Cargo.toml"
# Another version of the port, for the version mismatch.
OTHER_PORT_MANIFEST = HERE / "port-v0-99-0" / "Cargo.toml"
THUMB = "thumbv7em-none-eabihf"
PROFILES = ("debug", "release")
WINDOWS = platform.system() == "Windows"
EXE = ".exe" if WINDOWS else ""
NO_NM = "nm skipped on Windows"

# What a build came to.
LINKED = "linked"
MISSING = "missing symbol"
DUPLICATE = "duplicate symbol"
LINK_FAILED = "link failed without naming the symbol"
LINKS_CONFLICT = "links conflict"
BUILD_FAILED = "failed before linking"

# The `links` value of the single-definer bundle (single-definer/bundle).
LINKS_VALUE = "fraktor_actor_execution_host"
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

# lld, GNU ld, ld64, and MSVC's link.exe (LNK2019, LNK2005).
MISSING_WORDS = re.compile(r"undefined symbol|undefined reference|Undefined symbols|unresolved external symbol")
DUPLICATE_WORDS = re.compile(r"duplicate symbol|multiple definition|already defined in")

# What each host does, as observe.rs prints it.
HOSTS = {
    "std": {"caught_panic": "true", "reentry": "Reused", "contexts": "distinct"},
    "noop": {"caught_panic": "false", "reentry": "Refused", "contexts": "unnamed"},
    "own_host.rs": {"caught_panic": "false", "reentry": "Reused", "contexts": "same"},
}


@dataclass(frozen=True)
class Scenario:
    name: str
    features: tuple[str, ...]
    bins: tuple[str, ...]
    # The host every system of the binaries runs on, or for a scenario that
    # must not link, MISSING or DUPLICATE. LINKED alone is for a target the
    # host cannot run.
    expect: str
    default_features: bool = True
    target: str | None = None
    workspace: str = "."
    package: str = "link-check-user"
    locked: bool = True
    # Measured and shown, but never a failure: a result that is a known
    # constraint rather than a property of the design (#999).
    recorded_only: bool = False
    # Other outcomes that are also expected (control (ii)).
    allowed: tuple[str, ...] = ()
    # The symbols a link error must name, and whose definitions `nm` counts.
    # Empty means the host symbol of the real port.
    symbols: tuple[str, ...] = ()
    # "host": the binaries print what the host did (user/src/observe.rs).
    # "deadline": they print the host they resolved and what an ask with a
    # deadline came to (deadline/user). "probe": the marker probe.
    kind: str = "host"


def scenarios() -> list[Scenario]:
    both = ("example1", "example2")
    listed = []
    for combination, extra in (("std", ()), ("std+tokio", ("fraktor-actor/tokio",))):
        listed += [
            Scenario(f"{combination}", extra, both, "std"),
            Scenario(f"{combination}, anchor only", extra + ("fraktor-actor/no-channel-boundary",), ("example1",), "std"),
            Scenario(
                f"{combination}, control: no anchor",
                extra + ("fraktor-actor/no-link-anchor", "fraktor-actor/no-channel-boundary"),
                ("example1",),
                MISSING,
            ),
            Scenario(f"{combination}, no anchor, ChannelBoundary kept", extra + ("fraktor-actor/no-link-anchor",), both, "std"),
        ]
    listed += [
        Scenario("no_std", (), ("example1",), "noop", default_features=False),
        Scenario("no_std, thumbv7em", ("embedded",), ("embedded",), LINKED, default_features=False, target=THUMB),
        Scenario("missing: no host", ("fraktor-actor/no-default-host",), ("example1",), MISSING, default_features=False),
        Scenario(
            "missing: no host, thumbv7em",
            ("embedded", "fraktor-actor/no-default-host"),
            ("embedded",),
            MISSING,
            default_features=False,
            target=THUMB,
        ),
        Scenario(
            "duplicate: bundle and adaptor-std",
            ("fraktor-actor/force-default-host",),
            ("example1",),
            DUPLICATE,
            recorded_only=True,
        ),
        Scenario("duplicate: user and adaptor-std", ("own-host",), ("own_host",), DUPLICATE, recorded_only=True),
        Scenario("port version mismatch", ("fraktor-actor/adaptor-on-port-v0-99-0",), ("example1",), MISSING),
    ]
    return listed + single_definer_scenarios() + deadline_scenarios()


def single_definer_scenarios() -> list[Scenario]:
    """The prototype of #999: the bundle alone defines the symbol, and
    declares `links`."""
    both = ("example1", "example2")
    single = {"workspace": "single-definer", "package": "link-check-single-user"}
    indirect = {"workspace": "single-definer", "package": "link-check-indirect-user"}
    return [
        Scenario("single: std", (), both, "std", **single),
        Scenario("single: std+tokio", ("fraktor-actor/tokio",), both, "std", **single),
        Scenario("single: no_std", (), ("example1",), "noop", default_features=False, **single),
        Scenario("single: no_std, thumbv7em", ("embedded",), ("embedded",), LINKED, default_features=False, target=THUMB, **single),
        Scenario("single: through a library, std", (), both, "std", **indirect),
        Scenario("single: through a library, no_std", (), ("example1",), "noop", default_features=False, **indirect),
        Scenario(
            "single: no_std asked directly, std through a library",
            (),
            ("example1",),
            "std",
            workspace="single-definer",
            package="link-check-unified-user",
        ),
        Scenario(
            "single: two versions of the bundle",
            (),
            (),
            LINKS_CONFLICT,
            workspace="single-definer/two-bundles",
            package="link-check-two-bundles",
            locked=False,
        ),
        Scenario("single: user and bundle (#953)", ("own-host",), ("own_host",), DUPLICATE, recorded_only=True, **single),
    ]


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


def port_version(port_manifest: str) -> str:
    """The version of the port of this manifest, as the symbols carry it."""
    version = re.search(r'^version\s*=\s*"([^"]+)"', port_manifest, re.MULTILINE)
    if version is None:
        raise SystemExit("the port's Cargo.toml names no version")
    return version.group(1).replace(".", "_")


def symbol_for(port_manifest: str) -> str:
    """The name the port of this manifest gives the host symbol."""
    return "__fraktor_actor_port_execution_host_v" + port_version(port_manifest)


def deadline_symbol_for(port_manifest: str) -> str:
    """The name the port of this manifest gives the deadline timer symbol."""
    return "__fraktor_actor_port_deadline_timer_v" + port_version(port_manifest)


def record_symbol_for(port_manifest: str) -> str:
    """The name option (c) gives the record of a host with deadlines."""
    return "__fraktor_actor_port_execution_host_with_deadlines_v" + port_version(port_manifest)


def read_build(returncode: int, output: str, symbols: str | tuple[str, ...]) -> str:
    """What a build came to, from cargo's exit code and output. A link error
    counts only when it names one of `symbols`."""
    if isinstance(symbols, str):
        symbols = (symbols,)
    if returncode == 0:
        return LINKED
    if "links to the native library" in output and f"`{LINKS_VALUE}`" in output:
        return LINKS_CONFLICT
    if not re.search(r"error: linking with `[^`]+` failed", output):
        return BUILD_FAILED
    named = [line for line in output.splitlines() if any(symbol in line for symbol in symbols)]
    if not named:
        return LINK_FAILED
    if MISSING_WORDS.search(output):
        return MISSING
    if DUPLICATE_WORDS.search(output):
        return DUPLICATE
    return LINK_FAILED


def read_observations(stdout: str) -> dict[str, dict[str, str]]:
    """The `label.key=value` lines of a binary, by label."""
    observed: dict[str, dict[str, str]] = {}
    for line in stdout.splitlines():
        head, _, value = line.partition("=")
        label, _, key = head.partition(".")
        if key:
            observed.setdefault(label, {})[key] = value
    return observed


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


def host_of(observations: dict[str, str]) -> str | None:
    """The host whose behaviour these are, if any."""
    return next((host for host, behaviour in HOSTS.items() if behaviour == observations), None)


def count_definitions(nm_listing: str, symbol: str) -> int:
    """How many symbols of an `nm` listing define `symbol`."""
    count = 0
    for line in nm_listing.splitlines():
        fields = line.split()
        if len(fields) == 3 and fields[1] in "TtDdRrSs" and fields[2] in (symbol, "_" + symbol):
            count += 1
    return count


def verdict(scenario: Scenario, observed: str) -> str:
    if scenario.recorded_only:
        return "recorded"
    return "ok" if observed == scenario.expect or observed in scenario.allowed else "unexpected"


def cargo_build(scenario: Scenario, profile: str) -> list[str]:
    command = ["cargo", "build", "-p", scenario.package]
    if scenario.locked:
        command.append("--locked")
    if profile == "release":
        command.append("--release")
    if scenario.target:
        command += ["--target", scenario.target]
    if not scenario.default_features:
        command.append("--no-default-features")
    if scenario.features:
        command += ["--features", ",".join(scenario.features)]
    for binary in scenario.bins:
        command += ["--bin", binary]
    return command


def run_binaries(scenario: Scenario, profile: str, symbol: str) -> tuple[str, str]:
    """Runs each binary, and returns the hosts they ran on and a detail."""
    hosts, details = [], []
    for binary in scenario.bins:
        path = HERE / scenario.workspace / "target" / profile / binary
        ran = subprocess.run([str(path)], capture_output=True, text=True, check=False)
        if ran.returncode != 0:
            return "exit " + str(ran.returncode), f"{binary}: {ran.stderr.strip()[-300:]}"
        for label, observations in read_observations(ran.stdout).items():
            hosts.append(host_of(observations) or f"unknown {observations}")
            details.append(f"{binary}/{label}")
        listing = subprocess.run(["nm", str(path)], capture_output=True, text=True, check=True).stdout
        definitions = count_definitions(listing, symbol)
        if definitions != 1:
            return f"{definitions} definitions", f"{binary}: nm lists {definitions} definitions of {symbol}"
    observed = sorted(set(hosts))
    return (observed[0] if len(observed) == 1 else " and ".join(observed)), ", ".join(details)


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


# The libraries whose objects a deadline scenario inspects with `nm`.
INSPECTED_LIBRARIES = ("deadline-kernel", "fraktor-actor-port", "deadline-host-only", "deadline-old-host")


def built_libraries(scenario: Scenario, profile: str) -> dict[str, str]:
    """The rlib each inspected package of the scenario's build produced, by
    package name. It asks cargo again, for the build it just made, since the
    intermediate artifacts may live outside `target`."""
    command = cargo_build(scenario, profile) + ["--message-format=json"]
    built = subprocess.run(command, cwd=HERE / scenario.workspace, capture_output=True, text=True, check=False)
    return rlibs_of(built.stdout)


def rlibs_of(messages: str) -> dict[str, str]:
    """The rlibs of the inspected packages among cargo's JSON messages. Two
    packages of one name (two versions of the port) are told apart by the
    version in the package id."""
    rlibs = {}
    for line in messages.splitlines():
        if not line.startswith("{"):
            continue
        message = json.loads(line)
        if message.get("reason") != "compiler-artifact":
            continue
        name = message["target"]["name"].replace("_", "-")
        if name not in INSPECTED_LIBRARIES:
            continue
        version = re.search(r"[@#](\d+\.\d+\.\d+)", message.get("package_id", ""))
        for filename in message.get("filenames", []):
            if filename.endswith(".rlib"):
                rlibs[f"{name} {version.group(1) if version else '?'}"] = filename
    return rlibs


def undefined_in(nm_listing: str, symbol: str) -> bool:
    """Whether an `nm -u` listing names `symbol` as undefined."""
    return any(line.split()[-1] in (symbol, "_" + symbol) for line in nm_listing.splitlines() if line.split())


def object_defining(nm_listing: str, symbol: str) -> str | None:
    """The member of an archive that defines `symbol`, from an `nm -A`
    listing: `archive(member): address type name` on macOS,
    `archive:member:address type name` with GNU nm."""
    return member_listing(nm_listing, symbol, "TtDdRrSs")


def object_referring(nm_listing: str, symbol: str) -> str | None:
    """The member of an archive that refers to `symbol` without defining it,
    from an `nm -A` listing."""
    return member_listing(nm_listing, symbol, "U")


def member_listing(nm_listing: str, symbol: str, types: str) -> str | None:
    for line in nm_listing.splitlines():
        fields = line.split()
        if len(fields) >= 2 and fields[-1] in (symbol, "_" + symbol) and fields[-2] in types:
            head = fields[0].rstrip(":")
            if "(" in head:
                return head[head.index("(") + 1 : head.rindex(")")]
            parts = head.split(":")
            return parts[1] if len(parts) > 1 else head
    return None


def inspect_objects(scenario: Scenario, profile: str) -> str:
    """Which inspected rlibs hold an undefined reference to the deadline
    symbol (control (iii)), and for a scenario that takes a host's object
    first, whether that host's `pull_first` shares the host symbol's object."""
    if WINDOWS:
        return NO_NM
    deadline = next((symbol for symbol in scenario.symbols if "deadline" in symbol), None)
    host = next((symbol for symbol in scenario.symbols if "execution_host_v" in symbol), None)
    notes = []
    for package, rlib in sorted(built_libraries(scenario, profile).items()):
        if deadline:
            listing = subprocess.run(["nm", "-u", rlib], capture_output=True, text=True, check=False).stdout
            if undefined_in(listing, deadline):
                note = f"{package} refers to {short(deadline)}"
                if package.startswith("deadline-kernel"):
                    # Whether the object that refers to it is the one the
                    # binary needs for the host (control (iii)).
                    listing = subprocess.run(["nm", "-A", rlib], capture_output=True, text=True, check=False).stdout
                    referring = object_referring(listing, deadline)
                    hosting = [object_defining(listing, name) for name in symbols_named(listing, "execution_context")]
                    if referring and hosting:
                        note += f" from {'the object of' if referring in hosting else 'another object than'} execution_context"
                notes.append(note)
        if "first" in scenario.name and package.split()[0] in ("deadline-host-only", "deadline-old-host"):
            listing = subprocess.run(["nm", "-A", rlib], capture_output=True, text=True, check=False).stdout
            pulled = [object_defining(listing, name) for name in symbols_named(listing, "pull_first")]
            # The old host is written by hand under option (a) too, so its
            # host symbol is always the real port's.
            defined = object_defining(listing, host) or object_defining(listing, OLD_HOST_SYMBOL)
            if pulled and defined:
                notes.append(f"{package}: pull_first {'shares' if defined in pulled else 'does not share'} the host symbol's object")
    return "; ".join(notes) if notes else "no inspected rlib refers to the deadline symbol"


# The name the host of a bundle built before A2 defines.
OLD_HOST_SYMBOL = "__fraktor_actor_port_execution_host_v0_0_0"


def symbols_named(nm_listing: str, part: str) -> list[str]:
    """The defined symbols of an `nm -A` listing whose names contain `part`."""
    found = []
    for line in nm_listing.splitlines():
        fields = line.split()
        if len(fields) >= 3 and part in fields[-1] and fields[-2] in "Tt":
            found.append(fields[-1])
    return found


def short(symbol: str) -> str:
    """The part of a symbol's name that tells it from the others."""
    return symbol.removeprefix("__fraktor_actor_port_")


def check(scenario: Scenario, profile: str, symbol: str) -> tuple[str, str]:
    """What the scenario came to in the profile, and a detail for the table."""
    command = cargo_build(scenario, profile)
    built = subprocess.run(command, cwd=HERE / scenario.workspace, capture_output=True, text=True, check=False)
    output = built.stdout + built.stderr
    symbols = scenario.symbols or (symbol,)
    outcome = read_build(built.returncode, output, symbols)
    if outcome != LINKED:
        lines = [
            line.strip()
            for line in output.splitlines()
            if any(name in line for name in symbols) or LINKS_VALUE in line or "error" in line
        ]
        print(f"--- {scenario.name} ({profile}): {' '.join(command)}\n{output}", file=sys.stderr)
        return outcome, " / ".join(lines[:3])
    if scenario.target:
        return LINKED, scenario.target
    if scenario.kind == "probe":
        return run_probe(scenario, profile)
    if scenario.kind == "deadline":
        observed, detail = run_deadline_binaries(scenario, profile)
        return observed, f"{detail}; {inspect_objects(scenario, profile)}"
    return run_binaries(scenario, profile, symbol)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--only", choices=("deadline",), help="run only the scenarios under deadline/")
    parser.add_argument("--profiles", default=",".join(PROFILES), help="the profiles to build, comma-separated")
    parser.add_argument("--label", default="", help="added to the system's name in each row, e.g. the linker flags")
    arguments = parser.parse_args()
    profiles = tuple(profile for profile in arguments.profiles.split(",") if profile)
    system = f"{platform.system()} {arguments.label}".strip()
    symbol = symbol_for(PORT_MANIFEST.read_text())
    where = f"{platform.system()} {platform.machine()} {arguments.label}".strip()
    rows = [f"### Execution host link check, {where}", "", f"Symbol: `{symbol}`", ""]
    rows += [f"RUSTFLAGS: `{os.environ.get('RUSTFLAGS', '')}`", ""]
    rows += [
        "| scenario | os | profile | expected | observed | verdict | detail |",
        "|:--|:--|:--|:--|:--|:--|:--|",
    ]
    failed = 0
    chosen = deadline_scenarios() if arguments.only == "deadline" else scenarios()
    for scenario in chosen:
        for profile in profiles:
            observed, detail = check(scenario, profile, symbol)
            result = verdict(scenario, observed)
            failed += result == "unexpected"
            mark = f"**{result}**" if result == "unexpected" else result
            expected = " or ".join((scenario.expect,) + scenario.allowed)
            rows.append(
                f"| {scenario.name} | {system} | {profile} | {expected} | {observed} | {mark} | {detail.replace('|', '/')} |"
            )
    report = "\n".join(rows) + "\n"
    print(report)
    summary = os.environ.get("GITHUB_STEP_SUMMARY")
    if summary:
        with open(summary, "a", encoding="utf-8") as out:
            out.write(report)
    if failed:
        print(f"{failed} results differ from the expected", file=sys.stderr)
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
