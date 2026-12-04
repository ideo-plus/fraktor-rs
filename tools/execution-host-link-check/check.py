# SPDX-License-Identifier: Apache-2.0
"""Builds each scenario of the execution host link check, and checks that it
links and runs with the expected host, or fails to link naming the symbol.

#931 design §2.8, the second stage of the check of H4 (#946). Every scenario
runs in both profiles before the script exits, and the results go to stdout
and, on GitHub Actions, to the job summary.

Usage: python3 tools/execution-host-link-check/check.py
"""

from __future__ import annotations

import os
import platform
import re
import subprocess
import sys
from dataclasses import dataclass
from pathlib import Path

HERE = Path(__file__).resolve().parent
PORT_MANIFEST = HERE.parents[1] / "crates" / "fraktor-actor-port" / "Cargo.toml"
THUMB = "thumbv7em-none-eabihf"
PROFILES = ("debug", "release")

# What a build came to.
LINKED = "linked"
MISSING = "missing symbol"
DUPLICATE = "duplicate symbol"
LINK_FAILED = "link failed without naming the symbol"
LINKS_CONFLICT = "links conflict"
BUILD_FAILED = "failed before linking"

# The `links` value of the single-definer bundle (single-definer/bundle).
LINKS_VALUE = "fraktor_actor_execution_host"
MISSING_WORDS = re.compile(r"undefined symbol|undefined reference|Undefined symbols")
DUPLICATE_WORDS = re.compile(r"duplicate symbol|multiple definition")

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
    return listed + single_definer_scenarios()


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


def symbol_for(port_manifest: str) -> str:
    """The name the port of this manifest gives the host symbol."""
    version = re.search(r'^version\s*=\s*"([^"]+)"', port_manifest, re.MULTILINE)
    if version is None:
        raise SystemExit("the port's Cargo.toml names no version")
    return "__fraktor_actor_port_execution_host_v" + version.group(1).replace(".", "_")


def read_build(returncode: int, output: str, symbol: str) -> str:
    """What a build came to, from cargo's exit code and output."""
    if returncode == 0:
        return LINKED
    if "links to the native library" in output and f"`{LINKS_VALUE}`" in output:
        return LINKS_CONFLICT
    if not re.search(r"error: linking with `[^`]+` failed", output):
        return BUILD_FAILED
    named = [line for line in output.splitlines() if symbol in line]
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
    return "ok" if observed == scenario.expect else "unexpected"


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


def check(scenario: Scenario, profile: str, symbol: str) -> tuple[str, str]:
    """What the scenario came to in the profile, and a detail for the table."""
    command = cargo_build(scenario, profile)
    built = subprocess.run(command, cwd=HERE / scenario.workspace, capture_output=True, text=True, check=False)
    output = built.stdout + built.stderr
    outcome = read_build(built.returncode, output, symbol)
    if outcome != LINKED:
        lines = [line.strip() for line in output.splitlines() if symbol in line or LINKS_VALUE in line or "error" in line]
        print(f"--- {scenario.name} ({profile}): {' '.join(command)}\n{output}", file=sys.stderr)
        return outcome, " / ".join(lines[:3])
    if scenario.target:
        return LINKED, scenario.target
    return run_binaries(scenario, profile, symbol)


def main() -> int:
    symbol = symbol_for(PORT_MANIFEST.read_text())
    where = f"{platform.system()} {platform.machine()}"
    rows = [f"### Execution host link check, {where}", "", f"Symbol: `{symbol}`", ""]
    rows += ["| scenario | profile | expected | observed | verdict | detail |", "|:--|:--|:--|:--|:--|:--|"]
    failed = 0
    for scenario in scenarios():
        for profile in PROFILES:
            observed, detail = check(scenario, profile, symbol)
            result = verdict(scenario, observed)
            failed += result == "unexpected"
            mark = f"**{result}**" if result == "unexpected" else result
            rows.append(f"| {scenario.name} | {profile} | {scenario.expect} | {observed} | {mark} | {detail.replace('|', '/')} |")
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
