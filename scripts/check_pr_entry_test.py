#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Check which queue scripts/check_pr.sh waits through (#1601).

check_pr.sh runs in a copy of the scripts directory, with stand-ins on PATH for
cargo, rustup and heavy-queue and in the copy for the pause guard. Each
stand-in writes its arguments to a log, so the test sees which queue the entry
hands itself to, without running any gate.
"""

from __future__ import annotations

import os
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

SCRIPTS = Path(__file__).resolve().parent
RECORD = '#!/bin/sh\nprintf "%s %s\\n" "$(basename "$0")" "$*" >> "$CHECK_PR_ENTRY_LOG"\n'
RECORD_PY = (
    "import os, sys\n"
    "with open(os.environ['CHECK_PR_ENTRY_LOG'], 'a') as log:\n"
    "    log.write(os.path.basename(sys.argv[0]) + ' ' + ' '.join(sys.argv[1:]) + '\\n')\n"
)


class CheckPrEntryTest(unittest.TestCase):
    def setUp(self) -> None:
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.repo = self.root / "repo"
        (self.repo / "scripts").mkdir(parents=True)
        shutil.copy(SCRIPTS / "check_pr.sh", self.repo / "scripts" / "check_pr.sh")
        self.write(self.repo / "scripts" / "local_rust_pause_guard.py", RECORD_PY)
        self.write(
            self.repo / "scripts" / "select_formal_targets.py",
            'import json; print(json.dumps({"kind": "none", "targets": []}))\n',
        )
        self.bin = self.root / "bin"
        self.bin.mkdir()
        self.write(self.bin / "cargo", RECORD)
        self.write(self.bin / "rustup", "#!/bin/sh\necho thumbv7em-none-eabihf\n")
        os.symlink(sys.executable, self.bin / "python3")
        self.log = self.root / "calls.log"

    @staticmethod
    def write(path: Path, text: str) -> None:
        path.write_text(text, encoding="utf-8")
        path.chmod(0o755)

    def run_entry(self, *args: str, code: int = 0, **extra: str) -> list[str]:
        env = {
            "PATH": f"{self.bin}:/usr/bin:/bin", "HOME": str(self.root),
            "CHECK_PR_ENTRY_LOG": str(self.log), **extra,
        }
        result = subprocess.run(
            ["bash", str(self.repo / "scripts" / "check_pr.sh"), *args], cwd=self.root, env=env,
            capture_output=True, text=True, timeout=30,
        )
        self.assertEqual(result.returncode, code, result.stderr)
        self.stderr = result.stderr
        return self.log.read_text(encoding="utf-8").splitlines()

    def test_the_machine_heavy_queue_runs_the_check_when_it_is_on_path(self) -> None:
        self.write(self.bin / "heavy-queue", RECORD)
        calls = self.run_entry()
        self.assertEqual(
            calls[-1],
            f"heavy-queue run -- env FRAKTOR_CHECK_PR_QUEUED=1 bash {self.repo.resolve()}/scripts/check_pr.sh --core-only",
        )

    def test_without_heavy_queue_the_check_stops_and_says_where_to_get_it(self) -> None:
        calls = self.run_entry(code=2)
        self.assertEqual([call.split(" ", 1)[0] for call in calls], ["local_rust_pause_guard.py"])
        self.assertIn("heavy-queue is not on PATH", self.stderr)
        self.assertIn("j5ik2o/heavy-queue", self.stderr)

    def test_the_remote_check_takes_the_run_when_it_is_on_path(self) -> None:
        self.write(self.bin / "heavy-queue", RECORD)
        self.write(self.bin / "heavy-queue-remote-check", RECORD)
        calls = self.run_entry("--all")
        self.assertEqual(calls[-1], f"heavy-queue-remote-check --repo {self.repo.resolve()} --core-only --all")
        self.assertNotIn("heavy-queue run", "\n".join(calls))
        self.assertNotIn("cargo", "\n".join(calls))

    def test_the_remote_check_falls_back_to_the_machine_queue_with_local_set(self) -> None:
        self.write(self.bin / "heavy-queue", RECORD)
        self.write(self.bin / "heavy-queue-remote-check", RECORD)
        calls = self.run_entry(FRAKTOR_CHECK_PR_LOCAL="1")
        self.assertEqual(
            calls[-1],
            f"heavy-queue run -- env FRAKTOR_CHECK_PR_QUEUED=1 bash {self.repo.resolve()}/scripts/check_pr.sh --core-only",
        )
        self.assertNotIn("heavy-queue-remote-check", "\n".join(calls))


if __name__ == "__main__":
    unittest.main()
