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
from collections.abc import Callable
from pathlib import Path

QUEUE = Path(__file__).resolve().parent / "check_pr_queue.py"
# Records its start, then holds its slot until the test creates release-<name>.
WORK = (
    "import os, sys, time\n"
    "log, name = sys.argv[1], sys.argv[2]\n"
    "open(log, 'a').write(name + '\\n')\n"
    "release = os.path.join(os.path.dirname(log), 'release-' + name)\n"
    "while not os.path.exists(release):\n"
    "    time.sleep(0.05)\n"
)
TIMEOUT = 30.0


def wait_until(condition: Callable[[], bool]) -> None:
    deadline = time.monotonic() + TIMEOUT
    while not condition():
        if time.monotonic() > deadline:
            raise AssertionError("timed out")
        time.sleep(0.05)


class CheckPrQueueTest(unittest.TestCase):
    def setUp(self) -> None:
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.workspace = Path(temporary.name)
        self.queue = self.workspace / "queue"
        self.log = self.workspace / "started.log"
        self.processes: list[subprocess.Popen] = []
        self.addCleanup(self.release_all)

    def env(self, slots: int) -> dict[str, str]:
        return {
            **os.environ,
            "FRAKTOR_CHECK_PR_QUEUE_DIR": str(self.queue),
            "FRAKTOR_CHECK_PR_SLOTS": str(slots),
        }

    def tickets(self) -> int:
        return len(list(self.queue.glob("*.ticket"))) if self.queue.is_dir() else 0

    def start(self, name: str, slots: int) -> subprocess.Popen:
        expected = self.tickets() + 1
        process = subprocess.Popen(
            [sys.executable, str(QUEUE), "run", "--", sys.executable, "-c", WORK, str(self.log), name],
            env=self.env(slots), stderr=subprocess.PIPE, text=True,
        )
        self.processes.append(process)
        wait_until(lambda: self.tickets() == expected)
        return process

    def started(self) -> list[str]:
        return self.log.read_text(encoding="utf-8").split() if self.log.exists() else []

    def release(self, name: str) -> None:
        (self.workspace / f"release-{name}").touch()

    def release_all(self) -> None:
        for name in "abc":
            self.release(name)
        for process in self.processes:
            process.communicate(timeout=TIMEOUT)

    def finish(self, process: subprocess.Popen) -> str:
        _, error = process.communicate(timeout=TIMEOUT)
        self.assertEqual(process.returncode, 0, error)
        return error

    def test_limit_one_runs_one_at_a_time_in_enqueue_order(self) -> None:
        a, b, c = (self.start(name, slots=1) for name in "abc")
        wait_until(lambda: self.started() == ["a"])
        time.sleep(0.5)
        self.assertEqual(self.started(), ["a"])
        self.release("a")
        wait_until(lambda: self.started() == ["a", "b"])
        self.release("b")
        wait_until(lambda: self.started() == ["a", "b", "c"])
        self.release("c")
        self.assertEqual(self.finish(a), "")
        self.assertIn("順番待ち 1 番目（同時実行の上限 1", self.finish(b))
        waited = self.finish(c)
        self.assertIn("順番待ち 2 番目", waited)
        self.assertIn(f"pid {a.pid}", waited)
        self.assertIn("順番が来ました", waited)
        self.assertEqual(self.tickets(), 0)

    def test_limit_two_lets_two_runs_overlap(self) -> None:
        for name in "abc":
            self.start(name, slots=2)
        wait_until(lambda: self.started() == ["a", "b"])
        time.sleep(0.5)
        self.assertEqual(self.started(), ["a", "b"])

    def test_ticket_of_a_dead_owner_is_removed_instead_of_blocking(self) -> None:
        self.queue.mkdir()
        dead = self.queue / f"{0:020d}-1.ticket"
        dead.write_text('{"pid": 1, "worktree": "/gone", "enqueued": 0}', encoding="utf-8")
        process = subprocess.Popen(
            [sys.executable, str(QUEUE), "run", "--", sys.executable, "-c", WORK, str(self.log), "a"],
            env=self.env(1), stderr=subprocess.PIPE, text=True,
        )
        self.processes.append(process)
        wait_until(lambda: self.started() == ["a"])
        self.assertFalse(dead.exists())

    def test_status_lists_running_and_waiting_runs(self) -> None:
        a = self.start("a", slots=1)
        b = self.start("b", slots=1)
        listing = subprocess.run(
            [sys.executable, str(QUEUE), "status"], env=self.env(1),
            capture_output=True, text=True, check=True,
        ).stdout
        self.assertIn(f"実行中: pid {a.pid}", listing)
        self.assertIn(f"順番待ち 1 番目: pid {b.pid}", listing)

    def test_exit_status_of_the_command_is_returned(self) -> None:
        result = subprocess.run(
            [sys.executable, str(QUEUE), "run", "--", sys.executable, "-c", "raise SystemExit(3)"],
            env=self.env(1), capture_output=True, text=True,
        )
        self.assertEqual(result.returncode, 3)


if __name__ == "__main__":
    unittest.main()
