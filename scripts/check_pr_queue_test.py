#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Run real check_pr_queue.py processes against a temporary queue (#1317)."""

from __future__ import annotations

import os
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path

QUEUE = Path(__file__).resolve().parent / "check_pr_queue.py"
WORK = (
    "import sys, time\n"
    "log, name = sys.argv[1], sys.argv[2]\n"
    "open(log, 'a').write(f'start {name} {time.time()}\\n')\n"
    "time.sleep(1.0)\n"
    "open(log, 'a').write(f'end {name} {time.time()}\\n')\n"
)


class CheckPrQueueTest(unittest.TestCase):
    def setUp(self) -> None:
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.workspace = Path(temporary.name)
        self.queue = self.workspace / "queue"
        self.log = self.workspace / "work.log"

    def env(self, slots: int) -> dict[str, str]:
        return {
            **os.environ,
            "FRAKTOR_CHECK_PR_QUEUE_DIR": str(self.queue),
            "FRAKTOR_CHECK_PR_SLOTS": str(slots),
        }

    def start(self, name: str, slots: int) -> subprocess.Popen:
        process = subprocess.Popen(
            [sys.executable, str(QUEUE), "run", "--", sys.executable, "-c", WORK, str(self.log), name],
            env=self.env(slots), stderr=subprocess.PIPE, text=True,
        )
        time.sleep(0.2)
        return process

    def finish(self, processes: list[subprocess.Popen]) -> list[str]:
        errors = []
        for process in processes:
            _, error = process.communicate(timeout=30)
            self.assertEqual(process.returncode, 0, error)
            errors.append(error)
        return errors

    def runs(self) -> dict[str, tuple[float, float]]:
        events = {}
        for line in self.log.read_text(encoding="utf-8").splitlines():
            kind, name, at = line.split()
            events.setdefault(name, {})[kind] = float(at)
        return {name: (times["start"], times["end"]) for name, times in events.items()}

    def max_concurrency(self) -> int:
        edges = sorted(
            (at, 1 if index == 0 else -1)
            for start_end in self.runs().values()
            for index, at in enumerate(start_end)
        )
        running = peak = 0
        for _, step in edges:
            running += step
            peak = max(peak, running)
        return peak

    def test_limit_one_runs_in_enqueue_order_and_reports_the_position(self) -> None:
        processes = [self.start(name, slots=1) for name in ("a", "b", "c")]
        errors = self.finish(processes)
        self.assertEqual(self.max_concurrency(), 1)
        runs = self.runs()
        self.assertEqual(sorted(runs, key=lambda name: runs[name][0]), ["a", "b", "c"])
        self.assertEqual(errors[0], "")
        self.assertIn("順番待ち 1 番目（同時実行の上限 1", errors[1])
        self.assertIn("順番待ち 2 番目", errors[2])
        self.assertIn(f"pid {processes[0].pid}", errors[2])
        self.assertIn("順番が来ました", errors[2])
        self.assertEqual(list(self.queue.glob("*.ticket")), [])

    def test_limit_two_lets_two_runs_overlap(self) -> None:
        self.finish([self.start(name, slots=2) for name in ("a", "b", "c")])
        self.assertEqual(self.max_concurrency(), 2)

    def test_ticket_of_a_dead_owner_is_removed_instead_of_blocking(self) -> None:
        self.queue.mkdir()
        dead = self.queue / f"{0:020d}-1.ticket"
        dead.write_text('{"pid": 1, "worktree": "/gone", "enqueued": 0}', encoding="utf-8")
        self.finish([self.start("a", slots=1)])
        self.assertFalse(dead.exists())
        self.assertIn("a", self.runs())

    def test_status_lists_running_and_waiting_runs(self) -> None:
        processes = [self.start(name, slots=1) for name in ("a", "b")]
        listing = subprocess.run(
            [sys.executable, str(QUEUE), "status"], env=self.env(1),
            capture_output=True, text=True, check=True,
        ).stdout
        self.finish(processes)
        self.assertIn(f"実行中: pid {processes[0].pid}", listing)
        self.assertIn(f"順番待ち 1 番目: pid {processes[1].pid}", listing)

    def test_exit_status_of_the_command_is_returned(self) -> None:
        result = subprocess.run(
            [sys.executable, str(QUEUE), "run", "--", sys.executable, "-c", "raise SystemExit(3)"],
            env=self.env(1), capture_output=True, text=True,
        )
        self.assertEqual(result.returncode, 3)


if __name__ == "__main__":
    unittest.main()
