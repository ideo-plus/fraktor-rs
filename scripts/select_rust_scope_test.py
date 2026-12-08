#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Check which crates scripts/check_pr.sh selects for a change (#1317)."""

from __future__ import annotations

import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from select_rust_scope import SYN_CHECK, replay_sources, scope_for_paths  # noqa: E402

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
            "tools/no-std-reentry-verify/src/lib.rs", "tools/no-test-support-verify/src/lib.rs",
            "docs/design/specs/frequency_sketch_test.qnt", "crates/stray.txt",
            "scripts/check_crate_dependencies.py", "scripts/check_execution_host_definers_test.py",
            "scripts/check_kernel_source_tests_manifest.py",
        ):
            with self.subTest(path=path):
                self.assertIsNone(scope_for_paths(["crates/fraktor-actor-port/src/lib.rs", path], GRAPH))


    def test_syn_check_alone_selects_only_the_syn_check_runs(self) -> None:
        self.assertEqual(
            scope_for_paths(["tools/syn-check/src/main.rs", "tools/syn-check/notes/x.md", "docs/a.md"], GRAPH),
            SYN_CHECK,
        )
        self.assertEqual(scope_for_paths(["scripts/syn_check_at_base.sh"], GRAPH), SYN_CHECK)

    def test_syn_check_with_anything_rust_selects_the_whole_workspace(self) -> None:
        for path in (
            "crates/fraktor-actor-port/src/lib.rs", "Cargo.lock", "tools/actor-architecture/src/lib.rs",
            "scripts/check_crate_dependencies.py", "crates/stray.txt",
        ):
            for order in ((path, "tools/syn-check/src/main.rs"), ("tools/syn-check/src/main.rs", path)):
                with self.subTest(order=order):
                    self.assertIsNone(scope_for_paths(list(order), GRAPH))

    def test_a_qnt_spec_is_a_rust_input_of_its_crate(self) -> None:
        self.assertEqual(
            scope_for_paths(["crates/fraktor-actor-typed/specs/x.qnt"], GRAPH),
            {"fraktor-actor-typed", "fraktor-testkit-typed"},
        )
    def test_traces_the_kernel_reads_select_the_kernel(self) -> None:
        self.assertEqual(
            scope_for_paths(["crates/fraktor-actor/tests/retry_traces.json"], GRAPH),
            set(GRAPH) - {"fraktor-actor-port"},
        )
        self.assertNotIn("fraktor-actor-kernel", scope_for_paths(["crates/fraktor-actor/tests/retry_test.rs"], GRAPH))

    def test_a_replay_registration_names_the_test_it_checks(self) -> None:
        rows = {
            "mbt-replays/a.json": '{"source": "crates/fraktor-actor-kernel/src/kernel/a_mbt_test.rs", "job": "kernel-no-std"}',
            "mbt-replays/broken.json": "{",
            "mbt-replays/gone.json": None,
            "ledger/mbt-targets/a.json": '{"source": "crates/fraktor-actor-typed/src/lib.rs"}',
        }
        self.assertEqual(
            replay_sources(rows, rows.get),
            {"crates/fraktor-actor-kernel/src/kernel/a_mbt_test.rs"},
        )


    def test_workspace_member_outside_crates_selects_the_whole_workspace(self) -> None:
        graph = {
            **GRAPH,
            "fraktor-examples": ("examples", {"fraktor-actor", "fraktor-actor-kernel"}),
        }
        self.assertIsNone(scope_for_paths(["examples/examples/smoke_hello.rs"], graph))


if __name__ == "__main__":
    unittest.main()
