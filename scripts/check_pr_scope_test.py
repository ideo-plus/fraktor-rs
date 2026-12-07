#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Which fast gates scripts/check_pr.sh asks for when no Rust input changed (#1847).

aislop finds Python and JavaScript problems too, not only Rust ones, so a change
without Rust still runs it whenever scripts/select_fast_gates.py selects it for
the changed paths. #1710 passed check_pr.sh with a Python file over aislop's
size limit and failed in the PR's CI: check_pr.sh asked the fast gates to skip
aislop for every change without Rust. The negative control is that form.
"""

from __future__ import annotations

import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

import check_workflows_check_pr  # noqa: E402

CHECK_PR = Path(check_workflows_check_pr.CHECK_PR)
FAST_GATES = "scripts/check_fast_gates.sh"
# The branch of the fast gates stage that check_pr.sh had before #1847.
SKIPPING = '''elif [ -z "$scope" ] || [ "$scope" = syn-check ]; then
  FAST_GATES_SKIPPED_REPORT="$skipped_report" bash scripts/check_fast_gates.sh --skip-aislop
'''


def fast_gates_calls(check_pr: Path, scope: str) -> list[str]:
    _, ran = check_workflows_check_pr.check_pr_run(check_pr, scope=scope)
    return [line for line in ran if line.startswith(FAST_GATES)]


class FastGatesWithoutRustTest(unittest.TestCase):
    def test_a_change_without_rust_leaves_aislop_to_the_fast_gates(self):
        for scope in ("", "syn-check"):
            with self.subTest(scope=scope or "no Rust input"):
                calls = fast_gates_calls(CHECK_PR, scope)
                self.assertEqual(len(calls), 1, calls)
                self.assertNotIn("--skip-aislop", calls[0])

    def test_check_pr_before_1847_skips_aislop_for_a_python_change(self):
        text = CHECK_PR.read_text(encoding="utf-8")
        stage = text.index('stage "fast gates"')
        branch = text.index("\nelse\n", stage) + 1
        with tempfile.TemporaryDirectory() as temporary:
            before = Path(temporary) / "check_pr.sh"
            before.write_text(text[:branch] + SKIPPING + text[branch:], encoding="utf-8")
            calls = fast_gates_calls(before, "")
        self.assertEqual(len(calls), 1, calls)
        self.assertIn("--skip-aislop", calls[0])


if __name__ == "__main__":
    unittest.main()
