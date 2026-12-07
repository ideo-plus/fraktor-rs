#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Tests for scripts/check_quint_invariants.py (#1834)."""

from __future__ import annotations

import contextlib
import io
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

SCRIPTS = Path(__file__).resolve().parent
sys.path.insert(0, str(SCRIPTS))

import check_quint_invariants  # noqa: E402

BASE_SPEC = """module stash_buffer {
  var buffer: List[int]
  var delivered: List[int]
  var cleared: Set[int]
  var overflows: int
  var nextId: int

  val withinCapacity = buffer.length() <= 2
  val invariant = withinCapacity
}
"""

BAD_PR_1834_SPEC = """module stash_buffer {
  var buffer: List[int]
  var delivered: List[int]
  var cleared: Set[int]
  var overflows: int
  var nextId: int

  val withinCapacity = buffer.length() <= 2
  val messagesConserved = buffer.length() + delivered.length() + cleared.size() + overflows == nextId - 1
  val invariant = withinCapacity and messagesConserved
}
"""

FIXED_PR_1834_SPEC = """module stash_buffer {
  var buffer: List[int]
  var delivered: List[int]
  var cleared: Set[int]
  var clearedCount: int
  var overflows: int
  var nextId: int

  val withinCapacity = buffer.length() <= 2
  val messagesConserved = buffer.length() + delivered.length() + clearedCount + overflows == nextId - 1
  val invariant = withinCapacity and messagesConserved
}
"""

ACTION_ONLY_SIZE_SPEC = """module stash_buffer {
  var buffer: List[int]
  var cleared: Set[int]

  action step = all {
    cleared.size() >= 0,
    buffer' = buffer,
    cleared' = cleared,
  }
  val withinCapacity = buffer.length() <= 2
  val invariant = withinCapacity
}
"""


class QuintInvariantsTests(unittest.TestCase):
    def setUp(self) -> None:
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.git("init", "-q", "-b", "main")
        self.write("crates/a/specs/stash_buffer.qnt", BASE_SPEC)
        self.commit("base")
        self.git("update-ref", "refs/remotes/origin/main", "HEAD")
        self.git("switch", "-qc", "topic")

    def git(self, *args: str) -> None:
        subprocess.run(
            ["git", "-c", "user.name=Test", "-c", "user.email=test@example.invalid", *args],
            cwd=self.root, check=True, capture_output=True,
        )

    def write(self, rel: str, text: str) -> None:
        target = self.root / rel
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(text, encoding="utf-8")

    def commit(self, msg: str) -> None:
        self.git("add", "-A")
        self.git("commit", "-qm", msg)

    def test_fails_when_pr_1834_adds_cleared_size_to_invariant(self) -> None:
        self.write("crates/a/specs/stash_buffer.qnt", BAD_PR_1834_SPEC)
        errors = io.StringIO()
        with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(errors):
            code = check_quint_invariants.main(["--root", str(self.root)])
        self.assertEqual(code, 1)
        self.assertIn("messagesConserved", errors.getvalue())
        self.assertIn("整数カウンタ変数", errors.getvalue())

    def test_passes_when_fixed_with_integer_counter(self) -> None:
        self.write("crates/a/specs/stash_buffer.qnt", FIXED_PR_1834_SPEC)
        violations, checked = check_quint_invariants.check_diff(self.root)
        self.assertEqual(checked, 1)
        self.assertEqual(violations, [])

    def test_allows_size_outside_invariant_and_in_comments(self) -> None:
        self.write("crates/a/specs/stash_buffer.qnt", ACTION_ONLY_SIZE_SPEC + "\n// cleared.size()\n")
        violations, checked = check_quint_invariants.check_diff(self.root)
        self.assertEqual(checked, 1)
        self.assertEqual(violations, [])

    def test_allows_existing_size_calls_when_count_does_not_increase(self) -> None:
        self.git("switch", "-q", "main")
        self.write("crates/a/specs/stash_buffer.qnt", BAD_PR_1834_SPEC)
        self.commit("existing-size")
        self.git("update-ref", "refs/remotes/origin/main", "HEAD")
        self.git("switch", "-q", "topic")
        self.git("reset", "--hard", "main")
        self.write("crates/a/specs/stash_buffer.qnt", BAD_PR_1834_SPEC + "\n// harmless edit\n")
        violations, checked = check_quint_invariants.check_diff(self.root)
        self.assertEqual(checked, 1)
        self.assertEqual(violations, [])


if __name__ == "__main__":
    unittest.main()
