#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Tests for scripts/check_file_line_limits.py (#1847)."""

from __future__ import annotations

import contextlib
import io
import json
import sys
import tempfile
import unittest
from pathlib import Path

SCRIPTS = Path(__file__).resolve().parent
sys.path.insert(0, str(SCRIPTS))

import check_file_line_limits  # noqa: E402


class FileLineLimitsTests(unittest.TestCase):
    def setUp(self) -> None:
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)

    def write_lines(self, rel: str, count: int) -> None:
        target = self.root / rel
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text("x = 1\n" * count, encoding="utf-8")

    def test_fails_on_python_file_over_440_lines_like_pr_1710(self) -> None:
        self.write_lines("scripts/quint_lean_inventory.py", 441)
        errors = io.StringIO()
        with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(errors):
            code = check_file_line_limits.main(["--root", str(self.root)])
        self.assertEqual(code, 1)
        self.assertIn("scripts/quint_lean_inventory.py", errors.getvalue())
        self.assertIn("441", errors.getvalue())
        self.assertIn("上限 440", errors.getvalue())
        self.assertIn("責務ごとにファイルを分割すること", errors.getvalue())

    def test_fails_on_rust_file_over_1100_lines_like_pr_1808(self) -> None:
        self.write_lines("crates/fraktor-actor-kernel/src/kernel/actor_system/actor_system_value.rs", 1101)
        violations, checked = check_file_line_limits.check_paths(self.root)
        self.assertEqual(checked, 1)
        self.assertEqual(len(violations), 1)
        self.assertEqual(violations[0].lines, 1101)
        self.assertEqual(violations[0].limit, 1100)

    def test_allows_at_limit_and_test_files_and_accepted_files(self) -> None:
        self.write_lines("scripts/ok.py", 440)
        self.write_lines("crates/a/src/ok.rs", 1100)
        self.write_lines("scripts/big_test.py", 900)
        self.write_lines("crates/a/tests/big.rs", 2000)
        self.write_lines("crates/a/src/accepted.rs", 1500)
        accepted = {
            "accepted": [
                {
                    "reason": "test",
                    "findings": [
                        {"rule": "complexity/file-too-large", "file": "crates/a/src/accepted.rs"},
                    ],
                }
            ]
        }
        accepted_path = self.root / "scripts/aislop-accepted.json"
        accepted_path.parent.mkdir(parents=True, exist_ok=True)
        accepted_path.write_text(json.dumps(accepted), encoding="utf-8")
        violations, checked = check_file_line_limits.check_paths(self.root)
        self.assertEqual(violations, [])
        self.assertEqual(checked, 2)

    def test_current_repository_passes(self) -> None:
        violations, checked = check_file_line_limits.check_paths(SCRIPTS.parent)
        self.assertGreater(checked, 0)
        self.assertEqual(violations, [])


if __name__ == "__main__":
    unittest.main()
