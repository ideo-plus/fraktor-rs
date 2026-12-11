#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Verify the split select_fast_gates modules match pre-split gate selection on 25 real diffs (#2522)."""

from __future__ import annotations

import json
import sys
import unittest
from pathlib import Path
from unittest import mock

SCRIPTS = Path(__file__).resolve().parent
CASES_PATH = SCRIPTS / "select_fast_gates_parity_cases.json"
sys.path.insert(0, str(SCRIPTS))

import select_fast_gates  # noqa: E402
import select_fast_gates_git  # noqa: E402


def select_gates_for_case(paths: set[str], spdx_changed: bool) -> list[str]:
    def fake_tracked_paths(base: str, *filters: str) -> set[str]:
        if filters == ("-G", "SPDX-License-Identifier:"):
            return {"spdx"} if spdx_changed else set()
        return paths

    with (
        mock.patch.object(select_fast_gates, "merge_base", return_value="base"),
        mock.patch.object(select_fast_gates, "changed_paths", return_value=paths),
        mock.patch.object(select_fast_gates_git, "tracked_paths", side_effect=fake_tracked_paths),
    ):
        return select_fast_gates.select_gates(False)


class SelectFastGatesParityTest(unittest.TestCase):
    def test_real_recent_diffs_select_the_same_gates_as_before_the_split(self) -> None:
        cases = json.loads(CASES_PATH.read_text(encoding="utf-8"))
        self.assertGreaterEqual(len(cases), 20)
        for case in cases:
            with self.subTest(sha=case["sha"]):
                actual = select_gates_for_case(set(case["paths"]), bool(case["spdx_changed"]))
                self.assertEqual(actual, case["gates"])

    def test_negative_control_detects_missing_dynamic_ledger_matching(self) -> None:
        cases = json.loads(CASES_PATH.read_text(encoding="utf-8"))
        target = next(case for case in cases if case["sha"] == "175c22e1b")
        with mock.patch.object(select_fast_gates, "ledger_path_matcher", return_value=lambda _path: False):
            actual = select_gates_for_case(set(target["paths"]), bool(target["spdx_changed"]))
        self.assertNotEqual(actual, target["gates"])
        self.assertNotIn("ledger", actual)


if __name__ == "__main__":
    unittest.main()
