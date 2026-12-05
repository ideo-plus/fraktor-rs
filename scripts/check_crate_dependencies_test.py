#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Tests for check_crate_dependencies.py."""

from __future__ import annotations

import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from check_crate_dependencies import violations  # noqa: E402


def package(name: str, *dependencies: tuple[str, str | None]) -> dict:
    return {"name": name, "dependencies": [{"name": target, "kind": kind} for target, kind in dependencies]}


def workspace(adaptor: dict, port: dict | None = None, *, tokio: dict | None = None) -> dict:
    return {
        "packages": [
            port or package("fraktor-actor-port"),
            adaptor,
            tokio or package("fraktor-actor-adaptor-tokio", ("fraktor-actor-port", None), ("tokio", None)),
            package("fraktor-actor-kernel", ("fraktor-actor-port", None)),
            package(
                "fraktor-actor",
                ("fraktor-actor-port", None),
                ("fraktor-actor-adaptor-std", None),
                ("fraktor-actor-kernel", None),
            ),
            package("fraktor-testkit", ("fraktor-actor", None)),
        ]
    }


class CrateDependenciesTest(unittest.TestCase):
    def test_the_adaptor_on_the_port_and_external_crates_passes(self) -> None:
        adaptor = package("fraktor-actor-adaptor-std", ("fraktor-actor-port", None), ("getrandom", None))
        self.assertEqual(violations(workspace(adaptor)), [])

    def test_the_adaptor_reaching_the_bundle_fails_in_every_kind(self) -> None:
        for kind in (None, "dev", "build"):
            adaptor = package("fraktor-actor-adaptor-std", ("fraktor-actor-port", None), ("fraktor-actor", kind))
            self.assertEqual(
                violations(workspace(adaptor)),
                [f"fraktor-actor-adaptor-std depends on fraktor-actor ({kind or 'normal'})"],
            )

    def test_the_adaptor_reaching_the_testkit_fails(self) -> None:
        adaptor = package("fraktor-actor-adaptor-std", ("fraktor-testkit", "dev"))
        self.assertEqual(violations(workspace(adaptor)), ["fraktor-actor-adaptor-std depends on fraktor-testkit (dev)"])

    def test_the_tokio_adaptor_reaching_the_kernel_fails_in_every_kind(self) -> None:
        adaptor = package("fraktor-actor-adaptor-std", ("fraktor-actor-port", None))
        for kind in (None, "dev", "build"):
            tokio = package("fraktor-actor-adaptor-tokio", ("fraktor-actor-kernel", kind))
            self.assertEqual(
                violations(workspace(adaptor, tokio=tokio)),
                [f"fraktor-actor-adaptor-tokio depends on fraktor-actor-kernel ({kind or 'normal'})"],
            )

    def test_the_port_on_any_fraktor_crate_fails(self) -> None:
        adaptor = package("fraktor-actor-adaptor-std", ("fraktor-actor-port", None))
        port = package("fraktor-actor-port", ("fraktor-actor", "dev"))
        self.assertEqual(violations(workspace(adaptor, port)), ["fraktor-actor-port depends on fraktor-actor (dev)"])

    def test_a_fraktor_crate_outside_the_workspace_still_fails(self) -> None:
        port = package("fraktor-actor-port", ("fraktor-unlisted", None))
        adaptor = package("fraktor-actor-adaptor-std", ("fraktor-actor-port", None))
        self.assertEqual(
            violations(workspace(adaptor, port)), ["fraktor-actor-port depends on fraktor-unlisted (normal)"]
        )

    def test_a_missing_crate_fails(self) -> None:
        metadata = {"packages": [package("fraktor-actor-port")]}
        self.assertEqual(
            violations(metadata),
            [
                "fraktor-actor-adaptor-std is not in the workspace",
                "fraktor-actor-adaptor-tokio is not in the workspace",
                "fraktor-actor-kernel is not in the workspace",
            ],
        )

    def test_the_kernel_reaching_the_bundle_or_an_adaptor_fails_in_every_kind(self) -> None:
        adaptor = package("fraktor-actor-adaptor-std", ("fraktor-actor-port", None))
        for target in ("fraktor-actor", "fraktor-actor-adaptor-std", "fraktor-actor-adaptor-tokio", "fraktor-testkit"):
            for kind in (None, "dev", "build"):
                kernel = package("fraktor-actor-kernel", ("fraktor-actor-port", None), (target, kind))
                metadata = workspace(adaptor)
                metadata["packages"] = [kernel if p["name"] == "fraktor-actor-kernel" else p for p in metadata["packages"]]
                self.assertEqual(
                    violations(metadata), [f"fraktor-actor-kernel depends on {target} ({kind or 'normal'})"]
                )


if __name__ == "__main__":
    unittest.main()
