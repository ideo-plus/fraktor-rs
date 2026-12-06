#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Check which crates scripts/check_pr.sh selects for a change (#1317)."""

from __future__ import annotations

import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from select_rust_scope import scope_for_paths  # noqa: E402

GRAPH = {
    "fraktor-actor-port": ("crates/fraktor-actor-port", set()),
    "fraktor-actor-kernel": ("crates/fraktor-actor-kernel", {"fraktor-actor-port"}),
    "fraktor-actor-typed": ("crates/fraktor-actor-typed", {"fraktor-actor-kernel"}),
    "fraktor-actor": ("crates/fraktor-actor", {"fraktor-actor-kernel", "fraktor-actor-port", "fraktor-testkit"}),
    "fraktor-testkit": ("crates/fraktor-testkit", {"fraktor-actor", "fraktor-actor-kernel"}),
    "fraktor-testkit-typed": ("crates/fraktor-testkit-typed", {"fraktor-actor-kernel", "fraktor-actor-typed"}),
}


class SelectRustScopeTest(unittest.TestCase):
    def test_changed_crate_pulls_in_its_dependents_transitively(self) -> None:
        self.assertEqual(
            scope_for_paths(["crates/fraktor-actor-kernel/src/lib.rs"], GRAPH),
            {"fraktor-actor-kernel", "fraktor-actor-typed", "fraktor-actor",
             "fraktor-testkit", "fraktor-testkit-typed"},
        )

    def test_dev_dependency_cycle_selects_both_crates_only(self) -> None:
        self.assertEqual(
            scope_for_paths(["crates/fraktor-testkit/src/lib.rs"], GRAPH),
            {"fraktor-testkit", "fraktor-actor"},
        )

    def test_crate_name_prefix_is_not_ownership(self) -> None:
        self.assertEqual(
            scope_for_paths(["crates/fraktor-actor-typed/tests/a.rs"], GRAPH),
            {"fraktor-actor-typed", "fraktor-testkit-typed"},
        )

    def test_non_rust_changes_select_nothing(self) -> None:
        self.assertEqual(
            scope_for_paths([
                "docs/pekko-differences.md", "ledger/nodes.yaml", "scripts/check_pr.sh",
                "docs/design/issue-206-file-origin.tsv", "docs/baseline/v2.0.0-undocumented-nodes.tsv",
                "quint-verify/switch.json", "mbt-replays/stash-overflow.json", "ledger/mbt-targets/bug-708.json",
                "tools/kernel-loom-tests/src/lib.rs", "NOTICE",
            ], GRAPH),
            set(),
        )

    def test_inputs_outside_the_cargo_graph_select_the_whole_workspace(self) -> None:
        for path in (
            "Cargo.toml", "Cargo.lock", "rust-toolchain.toml", "tools/syn-check/src/main.rs",
            "tools/actor-architecture/tests/dependency_directions/main.rs",
            "tools/no-std-reentry-verify/src/lib.rs",
            "docs/design/specs/frequency_sketch_test.qnt", "crates/stray.txt",
            "scripts/check_crate_dependencies.py",
        ):
            with self.subTest(path=path):
                self.assertIsNone(scope_for_paths(["crates/fraktor-actor-port/src/lib.rs", path], GRAPH))


if __name__ == "__main__":
    unittest.main()
