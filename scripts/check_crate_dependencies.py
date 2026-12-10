#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Checks declared actor dependencies in the product and kernel test workspaces (#930).

The kernel's domain crate declares no dependency at all, of any kind and on
any crate (#1760): the whole crate is translated to Lean with Charon and Aeneas.
The stream kernel's and the typed actors' domain crates do the same.

The port, the kernel and the kernel's test packages also declare no logging
facade (#1219): the kernel only publishes log events, and the logger that
hands them to `tracing` lives in the bundle.

Cargo reports declarations even when their feature or target is inactive and
when no Rust source uses them. The kernel test workspace resolves dependencies
so the same check can examine its separate execution host package.

Usage:
    python3 scripts/check_crate_dependencies.py                    # both workspaces
    python3 scripts/check_crate_dependencies.py --metadata <file>  # saved root workspace metadata
"""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
from pathlib import Path

PORT = "fraktor-actor-port"
ADAPTOR_STD = "fraktor-actor-adaptor-std"
ADAPTOR_TOKIO = "fraktor-actor-adaptor-tokio"
KERNEL = "fraktor-actor-kernel"
KERNEL_DOMAIN = "fraktor-actor-kernel-domain"
BUNDLE = "fraktor-actor"
TYPED = "fraktor-actor-typed"
TYPED_DOMAIN = "fraktor-actor-typed-domain"
STREAM_KERNEL_DOMAIN = "fraktor-stream-kernel-domain"
STREAM_KERNEL = "fraktor-stream-kernel"
STREAM_TESTKIT = "fraktor-stream-testkit"
TESTKIT_TYPED = "fraktor-testkit-typed"
KERNEL_TESTS = "kernel-source-tests"
KERNEL_TEST_HOST = "kernel-test-host"

ALLOWED = {
    PORT: set(),
    ADAPTOR_STD: {PORT},
    ADAPTOR_TOKIO: {PORT},
    KERNEL_DOMAIN: set(),
    KERNEL: {PORT, KERNEL_DOMAIN},
    BUNDLE: {PORT, KERNEL, ADAPTOR_STD, ADAPTOR_TOKIO},
    TYPED: {PORT, KERNEL, TYPED_DOMAIN},
    TYPED_DOMAIN: set(),
    STREAM_KERNEL_DOMAIN: set(),
    STREAM_KERNEL: {PORT, KERNEL, STREAM_KERNEL_DOMAIN},
    STREAM_TESTKIT: {STREAM_KERNEL, BUNDLE},
    # As actor-testkit-typed depends on testkit in Pekko's build.sbt (owner, 2026-12-07, #1728).
    TESTKIT_TYPED: {PORT, KERNEL, TYPED, BUNDLE, "fraktor-testkit"},
}
KERNEL_TEST_ALLOWED = {KERNEL_TESTS: {PORT, KERNEL_DOMAIN}, KERNEL_TEST_HOST: {PORT}}
DEV_ONLY = {BUNDLE: {"fraktor-testkit"}, STREAM_KERNEL: {BUNDLE}, KERNEL_TESTS: {KERNEL_TEST_HOST}}
LOGGING_FACADES = {"log", "tracing", "tracing-core", "tracing-log", "tracing-subscriber"}
FACADE_FREE = {PORT, KERNEL, STREAM_KERNEL, KERNEL_TESTS, KERNEL_TEST_HOST}
DEPENDENCY_FREE = {KERNEL_DOMAIN, STREAM_KERNEL_DOMAIN, TYPED_DOMAIN}
# Only the kernel's side may use the kernel's domain crate (#1760), also among the packages the
# tables above do not list (the classic test kit, the tools).
DOMAIN_USERS = {KERNEL, KERNEL_TESTS}


def violations(metadata: dict, allowed: dict[str, set[str]] = ALLOWED) -> list[str]:
    """Returns one line for each forbidden dependency, sorted."""
    found = []
    for package in metadata["packages"]:
        name = package["name"]
        if name not in allowed:
            if name not in DOMAIN_USERS:
                found.extend(
                    f"{name} depends on {KERNEL_DOMAIN} ({dependency.get('kind') or 'normal'})"
                    for dependency in package["dependencies"]
                    if dependency["name"] == KERNEL_DOMAIN
                )
            continue
        for dependency in package["dependencies"]:
            target = dependency["name"]
            kind = dependency.get("kind") or "normal"
            local = dependency.get("path") is not None or target.startswith("fraktor-") or target in KERNEL_TEST_ALLOWED
            platform = dependency.get("target")
            suffix = f" for {platform}" if platform else ""
            if name in DEPENDENCY_FREE:
                found.append(f"{name} depends on {target} ({kind}){suffix}")
                continue
            if not local:
                if name in FACADE_FREE and target in LOGGING_FACADES:
                    found.append(f"{name} depends on the logging facade {target} ({kind}){suffix}")
                continue
            if target in allowed[name] or (kind == "dev" and target in DEV_ONLY.get(name, ())):
                continue
            found.append(f"{name} depends on {target} ({kind}){suffix}")
    missing = set(allowed) - {package["name"] for package in metadata["packages"]}
    found.extend(f"{name} is missing from Cargo metadata" for name in missing)
    return sorted(found)


def cargo_metadata(*flags: str) -> dict:
    result = subprocess.run(
        ["cargo", "metadata", "--format-version", "1", *flags],
        cwd=Path(__file__).resolve().parents[1],
        check=True,
        stdout=subprocess.PIPE,
        text=True,
    )
    return json.loads(result.stdout)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--metadata", type=Path, help="check saved root workspace metadata only")
    args = parser.parse_args(argv)
    checked = len(ALLOWED)
    if args.metadata is None:
        found = violations(cargo_metadata("--no-deps"))
        if not found:
            test_metadata = cargo_metadata(
                "--locked", "--all-features", "--manifest-path", "tools/kernel-source-tests/Cargo.toml"
            )
            found = violations(test_metadata, KERNEL_TEST_ALLOWED)
            checked += len(KERNEL_TEST_ALLOWED)
    else:
        found = violations(json.loads(args.metadata.read_text(encoding="utf-8")))
    for line in found:
        print(f"ERROR {line}", file=sys.stderr)
    print(f"crate dependencies: {checked} crate(s) checked, {len(found)} violation(s)")
    return 1 if found else 0


if __name__ == "__main__":
    sys.exit(main())
