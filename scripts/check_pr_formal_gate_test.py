#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Verify Phase 1 -> Phase 2 (Quint) -> Phase 3 (Lean) formal gates in scripts/check_pr.sh (#2062)."""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

SCRIPTS = Path(__file__).resolve().parent
REPO_ROOT = SCRIPTS.parent
sys.path.insert(0, str(SCRIPTS))

import select_formal_targets  # noqa: E402

RECORD_SH = '#!/bin/sh\nprintf "%s %s\\n" "$(basename "$0")" "$*" >> "$CHECK_PR_FORMAL_LOG"\n'
SELECTOR_STUB = (
    "import json, os, sys\n"
    "kind = sys.argv[sys.argv.index('--kind') + 1]\n"
    "key = 'STUB_QUINT_TARGETS' if kind == 'quint' else 'STUB_LEAN_TARGETS'\n"
    "targets = json.loads(os.environ.get(key, '[]'))\n"
    "print(json.dumps({'kind': kind, 'targets': targets}))\n"
)


class CheckPrFormalGateTest(unittest.TestCase):
    def setUp(self) -> None:
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.repo = self.root / "repo"
        (self.repo / "scripts").mkdir(parents=True)
        (self.repo / "tools" / "lean" / "scripts").mkdir(parents=True)
        (self.repo / "tools" / "lean" / ".aeneas" / "backends" / "lean").mkdir(parents=True)
        shutil.copy(SCRIPTS / "check_pr.sh", self.repo / "scripts" / "check_pr.sh")
        self.write(self.repo / "scripts" / "local_rust_pause_guard.py", "pass\n")
        self.write(self.repo / "scripts" / "select_formal_targets.py", SELECTOR_STUB)
        self.bin = self.root / "bin"
        self.bin.mkdir()
        self.write(self.bin / "heavy-queue-remote-check", RECORD_SH)
        os.symlink(sys.executable, self.bin / "python3")
        self.log = self.root / "calls.log"
        self.log.touch()

    @staticmethod
    def write(path: Path, text: str) -> None:
        path.write_text(text, encoding="utf-8")
        path.chmod(0o755)

    def run_check_pr(self, *args: str, **extra: str) -> subprocess.CompletedProcess[str]:
        env = {
            "PATH": f"{self.bin}:/usr/bin:/bin",
            "HOME": str(self.root),
            "CHECK_PR_FORMAL_LOG": str(self.log),
            **extra,
        }
        return subprocess.run(
            ["bash", str(self.repo / "scripts" / "check_pr.sh"), *args],
            cwd=self.repo,
            env=env,
            capture_output=True,
            text=True,
            timeout=30,
            check=False,
        )

    def test_direct_queued_bypass_without_core_only_exits_2(self) -> None:
        result = self.run_check_pr(FRAKTOR_CHECK_PR_QUEUED="1")
        self.assertEqual(result.returncode, 2, result.stderr)
        self.assertIn("FRAKTOR_CHECK_PR_QUEUED=1 cannot bypass", result.stderr)

    def test_direct_core_only_without_queued_exits_2(self) -> None:
        result = self.run_check_pr("--core-only")
        self.assertEqual(result.returncode, 2, result.stderr)
        self.assertIn("--core-only is internal", result.stderr)

    def test_spark_phase1_then_host_phase2_quint_and_phase3_lean(self) -> None:
        self.write(self.bin / "heavy-queue-quint-verify", RECORD_SH)
        self.write(self.bin / "lake", "#!/bin/sh\n")
        self.write(
            self.repo / "tools" / "lean" / "scripts" / "build.sh",
            '#!/bin/sh\nprintf "build.sh %s\\n" "$*" >> "$CHECK_PR_FORMAL_LOG"\n'
            'if [ "$2" = "env" ]; then echo "\'t\' depends on axioms: [propext, Classical.choice, Quot.sound]"; fi\n',
        )
        quint = [{"spec": "crates/a/specs/s.qnt", "main": "s", "invariant": "inv", "max_steps": 5}]
        lean = [{"name": "RestartHistory", "lake_target": "RestartHistory", "axioms_file": "RestartHistory/Axioms.lean"}]
        result = self.run_check_pr(
            STUB_QUINT_TARGETS=json.dumps(quint),
            STUB_LEAN_TARGETS=json.dumps(lean),
        )
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        calls = self.log.read_text(encoding="utf-8").splitlines()
        self.assertEqual(calls[0], f"heavy-queue-remote-check --repo {self.repo.resolve()} --core-only")
        self.assertEqual(
            calls[1],
            f"heavy-queue-quint-verify --repo {self.repo.resolve()} -- --main s --invariant inv --max-steps 5 crates/a/specs/s.qnt",
        )
        self.assertEqual(calls[2], "build.sh lake build RestartHistory")
        self.assertEqual(calls[3], "build.sh lake env lean RestartHistory/Axioms.lean")

    def test_negative_control_broken_qnt_fails(self) -> None:
        self.write(self.bin / "heavy-queue-quint-verify", "#!/bin/sh\necho '[violation] counterexample' >&2\nexit 1\n")
        quint = [{"spec": "crates/a/specs/broken.qnt", "main": "broken", "invariant": "invariant", "max_steps": 5}]
        result = self.run_check_pr(STUB_QUINT_TARGETS=json.dumps(quint))
        self.assertEqual(result.returncode, 1, result.stdout + result.stderr)
        self.assertIn("counterexample", result.stderr)

    def test_negative_control_broken_lean_and_sorry_fail(self) -> None:
        self.write(self.bin / "lake", "#!/bin/sh\n")
        lean = [{"name": "FraktorBits", "lake_target": "FraktorBits", "axioms_file": None}]
        self.write(
            self.repo / "tools" / "lean" / "scripts" / "build.sh",
            "#!/bin/sh\necho \"warning: declaration uses 'sorry'\"\nexit 0\n",
        )
        result = self.run_check_pr(STUB_LEAN_TARGETS=json.dumps(lean))
        self.assertEqual(result.returncode, 1, result.stdout + result.stderr)
        self.assertIn("uses sorry", result.stderr)

        lean_ax = [{"name": "RestartHistory", "lake_target": "RestartHistory", "axioms_file": "RestartHistory/Axioms.lean"}]
        self.write(
            self.repo / "tools" / "lean" / "scripts" / "build.sh",
            '#!/bin/sh\nif [ "$2" = "env" ]; then echo "\'t\' depends on axioms: [propext, sorryAx]"; fi\n',
        )
        result_ax = self.run_check_pr(STUB_LEAN_TARGETS=json.dumps(lean_ax))
        self.assertEqual(result_ax.returncode, 1, result_ax.stdout + result_ax.stderr)
        self.assertIn("axioms check failed", result_ax.stderr)

    def test_negative_control_missing_tools_exit_2(self) -> None:
        quint = [{"spec": "crates/a/specs/s.qnt", "main": "s", "invariant": "inv", "max_steps": 5}]
        result_q = self.run_check_pr(STUB_QUINT_TARGETS=json.dumps(quint))
        self.assertEqual(result_q.returncode, 2, result_q.stdout + result_q.stderr)
        self.assertIn("heavy-queue-quint-verify", result_q.stderr)

        lean = [{"name": "FraktorBits", "lake_target": "FraktorBits", "axioms_file": None}]
        result_l = self.run_check_pr(STUB_LEAN_TARGETS=json.dumps(lean))
        self.assertEqual(result_l.returncode, 2, result_l.stdout + result_l.stderr)
        self.assertIn("lake", result_l.stderr)


class SelectFormalTargetsTest(unittest.TestCase):
    def test_selects_changed_quint_and_lean_targets(self) -> None:
        q = select_formal_targets.select_quint_targets(
            REPO_ROOT,
            {"crates/fraktor-testkit/specs/dead_letter_warning_subscription.qnt"},
            run_all=False,
        )
        self.assertTrue(any(item["main"] == "dead_letter_warning_subscription" for item in q))

        l_bits = select_formal_targets.select_lean_targets(
            REPO_ROOT,
            {"crates/fraktor-actor-kernel/src/kernel/frequency_sketch/bits.rs"},
            run_all=False,
        )
        self.assertEqual([item["name"] for item in l_bits], ["FraktorBits"])

        l_shared = select_formal_targets.select_lean_targets(
            REPO_ROOT,
            {"tools/lean/lakefile.lean"},
            run_all=False,
        )
        self.assertGreaterEqual(len(l_shared), 7)

        self.assertEqual(select_formal_targets.select_lean_targets(REPO_ROOT, {"README.md"}, run_all=False), [])


if __name__ == "__main__":
    unittest.main()
