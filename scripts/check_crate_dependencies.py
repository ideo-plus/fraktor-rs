#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Checks the directions of the dependencies between the fraktor crates (#931, design §9.4).

The port depends on no other fraktor crate, in the workspace or outside it. The kernel depends on the port
alone among them, and knows nothing of the adaptors nor of the bundle. Each adaptor depends on the port
alone among them: it knows nothing of the kernel, nor of the crate that
assembles the actor system. Every kind of dependency counts, normal, dev and
build, so a test cannot reach the kernel either.

Reads `cargo metadata --format-version 1 --no-deps`, which reads the manifests
without building. #930 replaces this check with ArchUnitRust.

Usage:
    python3 scripts/check_crate_dependencies.py              # runs cargo metadata
    python3 scripts/check_crate_dependencies.py --metadata <file>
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

# The fraktor crates each crate may depend on.
ALLOWED = {
    PORT: set(),
    ADAPTOR_STD: {PORT},
    ADAPTOR_TOKIO: {PORT},
    KERNEL: {PORT},
}


def violations(metadata: dict) -> list[str]:
    """Returns one line for each forbidden dependency, sorted."""
    found = []
    for package in metadata["packages"]:
        name = package["name"]
        if name not in ALLOWED:
            continue
        for dependency in package["dependencies"]:
            target = dependency["name"]
            if target.startswith("fraktor-") and target not in ALLOWED[name]:
                kind = dependency.get("kind") or "normal"
                found.append(f"{name} depends on {target} ({kind})")
    missing = sorted(set(ALLOWED) - {package["name"] for package in metadata["packages"]})
    found.extend(f"{name} is not in the workspace" for name in missing)
    return sorted(found)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--metadata", type=Path, help="read saved `cargo metadata` output instead of running it")
    args = parser.parse_args(argv)
    if args.metadata is None:
        out = subprocess.run(
            ["cargo", "metadata", "--format-version", "1", "--no-deps"], check=True, capture_output=True, text=True
        ).stdout
    else:
        out = args.metadata.read_text(encoding="utf-8")
    found = violations(json.loads(out))
    for line in found:
        print(f"ERROR {line}", file=sys.stderr)
    print(f"crate dependencies: {len(ALLOWED)} crate(s) checked, {len(found)} violation(s)")
    return 1 if found else 0


if __name__ == "__main__":
    sys.exit(main())
