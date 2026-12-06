#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Run real heavy-queue processes against a temporary queue (#1317).

HEAVY_QUEUE_UNDER_TEST points the suite at another copy, such as
~/.local/bin/heavy-queue.
"""

from __future__ import annotations

import dataclasses
from collections import Counter
import fcntl
import importlib.machinery
import importlib.util
import json
import os
import shutil
import signal
import subprocess
import sys
import tempfile
import time
import types
import unittest
from collections.abc import Callable
from pathlib import Path

QUEUE = Path(os.environ.get("HEAVY_QUEUE_UNDER_TEST") or Path(__file__).resolve().parent / "check_pr_queue.py")
# Records its start, holds its slot until the test creates release-<name>, then
# creates done-<name>.
WORK = (
    "import os, sys, time\n"
    "log, name = sys.argv[1], sys.argv[2]\n"
    "open(log, 'a').write(name + '\\n')\n"
    "release = os.path.join(os.path.dirname(log), 'release-' + name)\n"
    "while not os.path.exists(release):\n"
    "    time.sleep(0.05)\n"
    "open(os.path.join(os.path.dirname(log), 'done-' + name), 'w').close()\n"
)
TIMEOUT = 30.0


def wait_until(condition: Callable[[], bool]) -> None:
    deadline = time.monotonic() + TIMEOUT
    while not condition():
        if time.monotonic() > deadline:
            raise AssertionError("timed out")
        time.sleep(0.05)


def load_queue_module():
    """Load the entry and its two sibling modules as one namespace, from the directory QUEUE resolves to."""
    directory = str(QUEUE.resolve().parent)
    if directory not in sys.path:
        sys.path.insert(0, directory)
    # The installed link has no .py suffix, so the loader is named rather than inferred.
    loader = importlib.machinery.SourceFileLoader("heavy_queue_under_test", str(QUEUE))
    spec = importlib.util.spec_from_loader(loader.name, loader)
    module = importlib.util.module_from_spec(spec)
    # dataclass resolves string annotations through sys.modules[cls.__module__].
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    parts = (sys.modules["check_pr_queue_rules"], sys.modules["check_pr_queue_tickets"], module)
    return types.SimpleNamespace(**{name: value for part in parts for name, value in vars(part).items()})


def start_order(queue, tickets: list, limit: int) -> list[str]:
    """Start tickets as the queue would; when every slot is full, the run that started first ends."""
    tickets, order = list(tickets), []
    while any(not ticket.started for ticket in tickets):
        startable = [i for i in range(len(tickets)) if not tickets[i].started and queue.may_start(tickets, i, limit)]
        if startable:
            index = startable[0]
            tickets[index] = dataclasses.replace(tickets[index], started=True)
            order.append(tickets[index].name)
        else:
            first = next(name for name in order if any(t.name == name for t in tickets))
            tickets = [t for t in tickets if t.name != first]
    return order


def ticket(queue, name: str, repo: str, exclusive: bool = False, priority: str | None = None):
    ticket = queue.Ticket(name, 1, "/w", 0.0, exclusive, None, False, False, repo)
    return dataclasses.replace(ticket, priority=priority) if priority else ticket


def fair_rule_before_55a8b371b(tickets: list, index: int, limit: int) -> bool:
    """The fair rule of 88c4a1685 and 53a71eae8, which waiting processes of those copies still run."""
    if tickets[index].exclusive:
        return index == 0
    running = [t for position, t in enumerate(tickets) if t.started or (t.legacy and position < limit)]
    if len(running) >= limit:
        return False
    per_repo = Counter(t.repo for t in running)
    candidates = []
    for position, t in enumerate(tickets):
        if t.exclusive:
            break
        if not (t.started or t.legacy):
            candidates.append((per_repo[t.repo], position))
    return bool(candidates) and min(candidates)[1] == index


def rule_without_aging(tickets: list, index: int, limit: int) -> bool:
    """The rule of c37e905e4 to 11ac39c49 (priority, no aging), which waiting processes of those copies still run."""
    if tickets[index].exclusive:
        return index == 0
    if tickets[index].repo is None:
        ahead = tickets[:index]
        return len(ahead) < limit and not any(t.exclusive for t in ahead)
    running = [t for position, t in enumerate(tickets) if t.started or (t.repo is None and position < limit)]
    if len(running) >= limit:
        return False
    per_repo = Counter(t.repo for t in running)
    candidates = []
    for position, t in enumerate(tickets):
        if t.exclusive:
            break
        if not t.started and t.repo is not None:
            candidates.append((0 if t.priority else 1 + per_repo[t.repo], position))
    return bool(candidates) and min(candidates)[1] == index


def mixed_queues(queue, count: int, seed: int):
    """Random queues whose tickets come from the copies that may still wait side by side."""
    import random
    chooser, now = random.Random(seed), 100_000.0
    for _ in range(count):
        tickets = []
        for position in range(chooser.randint(1, 8)):
            kind = chooser.choice(("positional", "without-aging", "current"))
            tickets.append(dataclasses.replace(
                ticket(queue, f"{position:02d}-{kind}", None if kind == "positional" else chooser.choice(("o/a", "o/b"))),
                started=chooser.random() < 0.25,
                enqueued=now - chooser.choice((60, 2 * queue.AGED_SECONDS)),
                priority=chooser.choice((None, None, "bug:#1")) if kind != "positional" else None,
                requested=chooser.choice((None, None, 1, 2)) if kind != "without-aging" else None,
                ages=kind == "current",
            ))
        yield tickets, chooser.randint(1, 5), now


class CheckPrQueueTest(unittest.TestCase):
    def setUp(self) -> None:
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.workspace = Path(temporary.name)
        self.queue = self.workspace / "queue"
        self.log = self.workspace / "started.log"
        self.config = self.workspace / "slots"
        self.processes: list[subprocess.Popen] = []
        self.addCleanup(self.release_all)

    def env(self, slots: int | None) -> dict[str, str]:
        env = {
            name: value for name, value in os.environ.items()
            if name not in (
                "HEAVY_QUEUE_SLOTS", "HEAVY_QUEUE_HELD", "HEAVY_QUEUE_CONFIG",
                "FRAKTOR_CHECK_PR_SLOTS", "FRAKTOR_CHECK_PR_QUEUE_DIR",
            )
        }
        env["HEAVY_QUEUE_DIR"] = str(self.queue)
        env["HEAVY_QUEUE_CONFIG"] = str(self.config)
        if slots is not None:
            env["HEAVY_QUEUE_SLOTS"] = str(slots)
        return env

    def set_machine_limit(self, slots: int) -> None:
        self.config.write_text(f"{slots}\n", encoding="utf-8")

    def tickets(self) -> int:
        return len(list(self.queue.glob("*.ticket"))) if self.queue.is_dir() else 0

    def start(
        self, name: str, slots: int | None, exclusive: bool = False, env: dict[str, str] | None = None,
        priority: str | None = None,
    ) -> subprocess.Popen:
        expected = self.tickets() + 1
        flags = ["--exclusive"] if exclusive else []
        flags += ["--priority", priority] if priority else []
        with self.stderr(name).open("w", encoding="utf-8") as stderr:
            process = subprocess.Popen(
                [sys.executable, str(QUEUE), "run", *flags, "--", sys.executable, "-c", WORK, str(self.log), name],
                env=env or self.env(slots), stderr=stderr,
            )
        self.processes.append(process)
        wait_until(lambda: self.tickets() == expected)
        return process

    def stderr(self, name: str) -> Path:
        return self.workspace / f"stderr-{name}"

    def reported(self, name: str) -> str:
        return self.stderr(name).read_text(encoding="utf-8")

    def started(self) -> list[str]:
        return self.log.read_text(encoding="utf-8").split() if self.log.exists() else []

    def release(self, name: str) -> None:
        (self.workspace / f"release-{name}").touch()

    def release_all(self) -> None:
        for name in "abcd":
            self.release(name)
        for process in self.processes:
            process.wait(timeout=TIMEOUT)

    def finish(self, process: subprocess.Popen) -> None:
        process.wait(timeout=TIMEOUT)
        self.assertEqual(process.returncode, 0)

    def test_limit_one_runs_one_at_a_time_in_enqueue_order(self) -> None:
        a, b, c = (self.start(name, slots=1) for name in "abc")
        wait_until(lambda: self.started() == ["a"])
        wait_until(lambda: "順番待ち（前に 1 本、同時実行の上限 1" in self.reported("b"))
        wait_until(lambda: "順番待ち（前に 2 本" in self.reported("c"))
        self.assertEqual(self.started(), ["a"])
        self.assertIn(f"pid {a.pid}", self.reported("c"))
        self.release("a")
        wait_until(lambda: self.started() == ["a", "b"])
        self.release("b")
        wait_until(lambda: self.started() == ["a", "b", "c"])
        self.release("c")
        for process in (a, b, c):
            self.finish(process)
        self.assertEqual(self.reported("a"), "")
        self.assertIn("順番が来ました", self.reported("c"))
        self.assertEqual(self.tickets(), 0)

    def test_limit_two_lets_two_runs_overlap(self) -> None:
        for name in "abc":
            self.start(name, slots=2)
        wait_until(lambda: sorted(self.started()) == ["a", "b"])
        wait_until(lambda: "順番待ち（前に 2 本、同時実行の上限 2" in self.reported("c"))
        self.assertEqual(sorted(self.started()), ["a", "b"])

    def test_ticket_of_a_dead_owner_is_removed_instead_of_blocking(self) -> None:
        self.queue.mkdir()
        dead = self.queue / f"{0:020d}-1.ticket"
        dead.write_text('{"pid": 1, "worktree": "/gone", "enqueued": 0}', encoding="utf-8")
        self.processes.append(subprocess.Popen(
            [sys.executable, str(QUEUE), "run", "--", sys.executable, "-c", WORK, str(self.log), "a"],
            env=self.env(1), stderr=subprocess.DEVNULL,
        ))
        wait_until(lambda: self.started() == ["a"])
        self.assertFalse(dead.exists())

    def test_lost_counter_does_not_put_a_ticket_ahead_of_a_running_one(self) -> None:
        self.queue.mkdir()
        (self.queue / ".sequence").write_text("40", encoding="utf-8")
        self.start("a", slots=1)
        wait_until(lambda: self.started() == ["a"])
        (self.queue / ".sequence").write_text("", encoding="utf-8")
        self.start("b", slots=1)
        wait_until(lambda: "順番待ち（前に 1 本" in self.reported("b"))
        self.assertEqual(self.started(), ["a"])

    def test_status_lists_running_and_waiting_runs(self) -> None:
        a = self.start("a", slots=1)
        b = self.start("b", slots=1)
        wait_until(lambda: self.started() == ["a"])
        listing = subprocess.run(
            [sys.executable, str(QUEUE), "status"], env=self.env(1),
            capture_output=True, text=True, check=True,
        ).stdout
        self.assertIn(f"実行中: pid {a.pid}", listing)
        self.assertIn(f"順番待ち 1 番目: pid {b.pid}", listing)

    def test_a_priority_ticket_starts_before_the_normal_tickets_ahead_of_it(self) -> None:
        a = self.start("a", slots=1)
        wait_until(lambda: self.started() == ["a"])
        self.start("b", slots=1)
        self.start("c", slots=1)
        d = self.start("d", slots=1, priority="bug:#1510")
        wait_until(lambda: "順番待ち" in self.reported("d"))
        listing = self.status_listing()
        self.assertIn(f"pid {d.pid}", listing)
        self.assertIn("[優先 bug:#1510]", listing)
        self.release("a")
        wait_until(lambda: self.started() == ["a", "d"])
        self.release("d")
        wait_until(lambda: self.started() == ["a", "d", "b"])
        self.finish(a)

    def test_priority_needs_a_reason_with_an_issue_number(self) -> None:
        for reason in ("bug", "", "bug:1510", "bug fix:#1510"):
            result = subprocess.run(
                [sys.executable, str(QUEUE), "run", "--priority", reason, "--", sys.executable, "-c", "pass"],
                env=self.env(1), capture_output=True, text=True, timeout=TIMEOUT,
            )
            self.assertEqual(result.returncode, 2, reason)
            self.assertIn("--priority", result.stderr)
        self.assertEqual(self.tickets(), 0)
        combined = subprocess.run(
            [sys.executable, str(QUEUE), "run", "--exclusive", "--priority", "bug:#1", "--", "true"],
            env=self.env(1), capture_output=True, text=True, timeout=TIMEOUT,
        )
        self.assertEqual(combined.returncode, 2)

    def test_the_installed_link_runs_the_modules_from_the_lib_directory(self) -> None:
        installer = Path(__file__).resolve().parent / "install_heavy_queue.sh"
        lib, bin_dir = self.workspace / "lib", self.workspace / "bin"
        subprocess.run(
            ["bash", str(installer)],
            env={**os.environ, "HEAVY_QUEUE_LIB": "lib", "HEAVY_QUEUE_BIN": "bin", "CDPATH": str(self.workspace)},
            check=True, capture_output=True, timeout=TIMEOUT, cwd=self.workspace,
        )
        link = bin_dir / "heavy-queue"
        self.assertEqual(link.resolve(), (lib / "check_pr_queue.py").resolve())
        result = subprocess.run(
            [str(link), "run", "--", sys.executable, "-c", "raise SystemExit(4)"],
            env=self.env(1), capture_output=True, text=True, timeout=TIMEOUT, cwd=self.workspace,
        )
        self.assertEqual(result.returncode, 4, result.stderr)
        self.assertEqual(self.tickets(), 0)

    def test_exit_status_of_the_command_is_returned(self) -> None:
        result = subprocess.run(
            [sys.executable, str(QUEUE), "run", "--", sys.executable, "-c", "raise SystemExit(3)"],
            env=self.env(1), capture_output=True, text=True,
        )
        self.assertEqual(result.returncode, 3)


    def test_default_limit_is_three(self) -> None:
        for name in "abcd":
            self.start(name, slots=None)
        wait_until(lambda: sorted(self.started()) == ["a", "b", "c"])
        wait_until(lambda: "同時実行の上限 3" in self.reported("d"))
        self.assertEqual(sorted(self.started()), ["a", "b", "c"])

    def test_fraktor_check_pr_slots_is_read_when_the_generic_name_is_unset(self) -> None:
        env = {**self.env(None), "FRAKTOR_CHECK_PR_SLOTS": "2"}
        self.start("a", slots=None, env=env)
        self.start("b", slots=None, env=env)
        wait_until(lambda: sorted(self.started()) == ["a", "b"])

    def test_exclusive_run_waits_until_the_running_ones_end(self) -> None:
        self.start("a", slots=2)
        self.start("b", slots=2)
        wait_until(lambda: sorted(self.started()) == ["a", "b"])
        self.start("c", slots=2, exclusive=True)
        wait_until(lambda: "順番待ち（前に 2 本" in self.reported("c"))
        self.release("a")
        wait_until(lambda: "順番待ち（前に 1 本" in self.reported("c"))
        self.assertEqual(sorted(self.started()), ["a", "b"])
        self.release("b")
        wait_until(lambda: self.started()[-1:] == ["c"])

    def test_nothing_runs_beside_an_exclusive_run_and_nothing_overtakes_it(self) -> None:
        self.start("a", slots=3)
        wait_until(lambda: self.started() == ["a"])
        self.start("b", slots=3, exclusive=True)
        self.start("c", slots=3)
        wait_until(lambda: "[独占]" in self.reported("c"))
        self.assertEqual(self.started(), ["a"])
        self.release("a")
        wait_until(lambda: self.started() == ["a", "b"])
        wait_until(lambda: "前に 1 本" in self.reported("c") and self.reported("c").count("前の札") >= 2)
        self.assertEqual(self.started(), ["a", "b"])
        self.release("b")
        wait_until(lambda: self.started() == ["a", "b", "c"])

    def test_killed_queue_process_gives_its_slot_back(self) -> None:
        a = self.start("a", slots=1)
        self.start("b", slots=1, exclusive=True)
        wait_until(lambda: self.started() == ["a"])
        os.kill(a.pid, signal.SIGKILL)
        a.wait(timeout=TIMEOUT)
        wait_until(lambda: self.started() == ["a", "b"])
        self.assertEqual(self.tickets(), 1)
        # The command of the killed queue process is an orphan no cleanup waits for.
        self.release("a")
        wait_until(lambda: (self.workspace / "done-a").exists())

    def test_status_marks_an_exclusive_ticket(self) -> None:
        a = self.start("a", slots=1, exclusive=True)
        wait_until(lambda: self.started() == ["a"])
        listing = subprocess.run(
            [sys.executable, str(QUEUE), "status"], env=self.env(1),
            capture_output=True, text=True, check=True,
        ).stdout
        self.assertIn(f"実行中: pid {a.pid}", listing)
        self.assertIn("[独占]", listing)

    def test_run_nested_in_a_running_command_does_not_wait_for_its_parent(self) -> None:
        nested = [sys.executable, str(QUEUE), "run", "--", sys.executable, "-c", "raise SystemExit(3)"]
        result = subprocess.run(
            [sys.executable, str(QUEUE), "run", "--exclusive", "--", *nested],
            env=self.env(1), capture_output=True, text=True, timeout=TIMEOUT,
        )
        self.assertEqual(result.returncode, 3)
        self.assertEqual(result.stderr, "")

    def test_status_judges_each_ticket_by_its_own_request(self) -> None:
        a = self.start("a", slots=1)
        b = self.start("b", slots=2)
        wait_until(lambda: sorted(self.started()) == ["a", "b"])
        listing = subprocess.run(
            [sys.executable, str(QUEUE), "status"], env=self.env(1),
            capture_output=True, text=True, check=True,
        ).stdout
        self.assertIn(f"実行中: pid {a.pid}", listing)
        self.assertIn(f"実行中: pid {b.pid}", listing)

    def test_status_shows_a_ticket_without_a_marker_as_running_while_its_owner_has_a_child(self) -> None:
        self.queue.mkdir()
        sleeper = subprocess.Popen(["sleep", "30"])
        self.addCleanup(sleeper.wait)
        self.addCleanup(sleeper.kill)
        older = self.queue / f"{1:020d}-{os.getpid()}.ticket"
        older.write_text(
            f'{{"pid": {os.getpid()}, "worktree": "/older", "enqueued": 0, "requested": null}}', encoding="utf-8",
        )
        with older.open("rb") as held:
            fcntl.flock(held, fcntl.LOCK_EX)
            listing = self.status_listing()
        self.assertIn(f"実行中: pid {os.getpid()} /older", listing)

    def test_status_shows_when_a_running_ticket_began_apart_from_when_it_queued(self) -> None:
        queue = load_queue_module()
        self.queue.mkdir()
        ticket = self.queue / f"{1:020d}-{os.getpid()}.ticket"
        ticket.write_text(
            f'{{"pid": {os.getpid()}, "worktree": "/marked", "enqueued": 0, "requested": null, "repo": "r"}}',
            encoding="utf-8",
        )
        began = 3 * 3600 + 25 * 60 + 7
        marker = queue.started_marker(ticket)
        marker.touch()
        os.utime(marker, (began, began))
        with ticket.open("rb") as held:
            fcntl.flock(held, fcntl.LOCK_EX)
            listing = self.status_listing()
        self.assertIn(
            f"実行中: pid {os.getpid()} /marked（{queue.clock(0)} に並び、{queue.clock(began)} から実行）", listing,
        )

    def test_status_takes_the_start_of_a_ticket_without_a_marker_from_its_owners_child(self) -> None:
        queue = load_queue_module()
        self.queue.mkdir()
        # An owner of its own, so no child left over from another test sets the start.
        owner = subprocess.Popen([
            sys.executable, "-c",
            "import subprocess, time; subprocess.Popen(['sleep', '30']);"
            " time.sleep(30)",
        ], start_new_session=True)
        self.addCleanup(owner.wait)
        self.addCleanup(lambda: os.killpg(owner.pid, signal.SIGKILL))
        older = self.queue / f"{1:020d}-{owner.pid}.ticket"
        older.write_text(f'{{"pid": {owner.pid}, "worktree": "/older", "enqueued": 0}}', encoding="utf-8")
        with older.open("rb") as held:
            fcntl.flock(held, fcntl.LOCK_EX)
            wait_until(lambda: f"実行中: pid {owner.pid}" in self.status_listing())
            listing = self.status_listing()
        now = time.time()
        recent = {queue.clock(now - delta) for delta in range(0, 10)}
        line = next(line for line in listing.splitlines() if line.startswith(f"実行中: pid {owner.pid} /older"))
        self.assertIn(f"（{queue.clock(0)} に並び、", line)
        self.assertTrue(any(f"{moment} から実行）" in line for moment in recent), line)

    def test_a_waiting_owners_own_helpers_are_not_its_command(self) -> None:
        queue = load_queue_module()
        table = queue.parse_processes(
            " 100 1 10:00 /usr/bin/python3\n"
            " 101 100 00:00 (ps)\n"
            " 200 1 10:00 /usr/bin/python3\n"
            " 201 200 05:00 /bin/bash\n"
            " 300 1 10:00 /usr/bin/python3\n"
            " 301 300 03:00 /usr/bin/python3\n",
        )
        self.assertEqual(set(queue.command_starts(table)), {200, 300, 1})

    def test_a_ticket_that_asked_for_fewer_slots_does_not_hold_up_the_others(self) -> None:
        queue = load_queue_module()
        tickets = [
            dataclasses.replace(ticket(queue, "00-a", "o/a"), started=True),
            dataclasses.replace(ticket(queue, "01-b", "o/b"), requested=1),
            ticket(queue, "02-a", "o/a"),
        ]
        self.assertFalse(queue.may_start(tickets, 1, 2))
        self.assertTrue(queue.may_start(tickets, 2, 2))
        older = [ticket(queue, "00-older", None), dataclasses.replace(ticket(queue, "01-older", None), requested=1)]
        self.assertTrue(queue.may_start([*older, ticket(queue, "02-a", "o/a")], 2, 3))

    def test_a_waiter_decides_and_marks_its_start_under_the_queue_lock(self) -> None:
        self.queue.mkdir()
        with (self.queue / ".start.lock").open("a") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            a = self.start("a", slots=2)
            time.sleep(1.5)
            self.assertEqual(self.started(), [])
            self.assertEqual(list(self.queue.glob("*.started")), [])
        wait_until(lambda: self.started() == ["a"])
        self.release("a")
        self.finish(a)

    def test_a_ticket_that_writes_a_repository_is_started_only_by_its_marker(self) -> None:
        queue = load_queue_module()
        tickets = [
            dataclasses.replace(ticket(queue, "00", "o/a"), pid=100),
            dataclasses.replace(ticket(queue, "01", None), pid=200),
        ]
        marked = queue.with_running_owners(tickets, {100: 5.0, 200: 7.0})
        self.assertEqual([(t.started, t.began) for t in marked], [(False, None), (True, 7.0)])
        # With the owner of "00" taken for running, "01" and "00" would both start under a limit of 1.
        self.assertTrue(queue.may_start(marked, 0, 2))

    def test_elapsed_seconds_reads_ps_etime(self) -> None:
        queue = load_queue_module()
        self.assertEqual(queue.elapsed_seconds("05:07"), 307.0)
        self.assertEqual(queue.elapsed_seconds("1:02:03"), 3723.0)
        self.assertEqual(queue.elapsed_seconds("2-01:00:00"), 2 * 86400 + 3600.0)
        self.assertIsNone(queue.elapsed_seconds("-"))
        self.assertIsNone(queue.elapsed_seconds("07"))

    def test_status_shows_a_ticket_of_an_older_copy_as_waiting_while_its_owner_has_no_child(self) -> None:
        self.queue.mkdir()
        owner = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(30)"])
        self.addCleanup(owner.wait)
        self.addCleanup(owner.kill)
        legacy = self.queue / f"{1:020d}-{owner.pid}.ticket"
        legacy.write_text(f'{{"pid": {owner.pid}, "worktree": "/old", "enqueued": 0}}', encoding="utf-8")
        with legacy.open("rb") as held:
            fcntl.flock(held, fcntl.LOCK_EX)
            listing = self.status_listing()
        self.assertIn(f"順番待ち 1 番目: pid {owner.pid} /old", listing)
        self.assertNotIn("実行中: pid", listing)

    def fake_cargo(self, name: str) -> tuple[list[str], dict[str, str], Path]:
        """Return a command named cargo that creates `started` and sleeps, its env and its directory.

        It is the Python interpreter under the name cargo: macOS kills copies of
        system binaries such as /bin/sleep, and a hard link keeps the signature.
        """
        directory = (self.workspace / name).resolve()
        directory.mkdir()
        cargo = directory / "cargo"
        interpreter = os.path.realpath(sys.executable)
        try:
            os.link(interpreter, cargo)
        except OSError:
            shutil.copy2(interpreter, cargo)
        env = {**self.env(1), "PYTHONHOME": sys.base_prefix}
        sleep = "open('started', 'w').close(); import time; time.sleep(30)"
        return [str(cargo), "-c", sleep], env, directory

    def status_listing(self) -> str:
        return subprocess.run(
            [sys.executable, str(QUEUE), "status"], env=self.env(1),
            capture_output=True, text=True, check=True,
        ).stdout

    def test_status_lists_cargo_running_outside_the_queue(self) -> None:
        command, env, directory = self.fake_cargo("outside")
        cargo = subprocess.Popen(command, env=env, cwd=directory)
        self.addCleanup(cargo.wait)
        self.addCleanup(cargo.kill)
        wait_until(lambda: f"列の外: pid {cargo.pid} cargo {directory}" in self.status_listing())

    def test_status_does_not_list_cargo_started_under_a_ticket(self) -> None:
        command, env, directory = self.fake_cargo("inside")
        outside_command, outside_env, outside = self.fake_cargo("outside")
        queued = subprocess.Popen([sys.executable, str(QUEUE), "run", "--", *command], env=env, cwd=directory)
        self.addCleanup(queued.wait)
        self.addCleanup(queued.terminate)
        control = subprocess.Popen(outside_command, env=outside_env, cwd=outside)
        self.addCleanup(control.wait)
        self.addCleanup(control.kill)
        wait_until(lambda: (directory / "started").exists() and (outside / "started").exists())
        wait_until(lambda: f"cargo {outside}" in self.status_listing())
        self.assertNotIn(f"cargo {directory}", self.status_listing())

    def test_raising_the_machine_limit_starts_a_ticket_already_waiting(self) -> None:
        self.set_machine_limit(1)
        self.start("a", slots=None)
        self.start("b", slots=None)
        wait_until(lambda: self.started() == ["a"])
        wait_until(lambda: "同時実行の上限 1" in self.reported("b"))
        self.set_machine_limit(2)
        wait_until(lambda: self.started() == ["a", "b"])

    def test_lowering_the_machine_limit_starts_nothing_new(self) -> None:
        self.set_machine_limit(2)
        for name in "abc":
            self.start(name, slots=None)
        wait_until(lambda: sorted(self.started()) == ["a", "b"])
        self.set_machine_limit(1)
        wait_until(lambda: "同時実行の上限 1" in self.reported("c"))
        self.release("a")
        wait_until(lambda: "前に 1 本、同時実行の上限 1" in self.reported("c"))
        self.assertEqual(sorted(self.started()), ["a", "b"])
        self.release("b")
        wait_until(lambda: sorted(self.started()) == ["a", "b", "c"])

    def test_a_request_above_the_machine_limit_does_not_raise_it(self) -> None:
        self.set_machine_limit(1)
        self.start("a", slots=3)
        self.start("b", slots=3)
        wait_until(lambda: self.started() == ["a"])
        wait_until(lambda: "同時実行の上限 1" in self.reported("b"))
        self.assertEqual(self.started(), ["a"])

    def test_a_broken_limit_file_means_the_default(self) -> None:
        self.config.write_text("many\n", encoding="utf-8")
        for name in "abcd":
            self.start(name, slots=None)
        wait_until(lambda: sorted(self.started()) == ["a", "b", "c"])
        wait_until(lambda: "同時実行の上限 3" in self.reported("d"))

    def test_exclusive_run_nested_in_a_normal_slot_is_refused(self) -> None:
        nested = [sys.executable, str(QUEUE), "run", "--exclusive", "--", sys.executable, "-c", "raise SystemExit(0)"]
        result = subprocess.run(
            [sys.executable, str(QUEUE), "run", "--", *nested],
            env=self.env(2), capture_output=True, text=True, timeout=TIMEOUT,
        )
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("--exclusive は通常の枠の中からは走らせられません", result.stderr)

    def test_a_held_ticket_that_is_gone_does_not_skip_the_queue(self) -> None:
        self.start("a", slots=1, exclusive=True)
        wait_until(lambda: self.started() == ["a"])
        stale = {**self.env(1), "HEAVY_QUEUE_HELD": str((self.queue / f"{1:020d}-1.ticket").resolve())}
        self.start("b", slots=1, env=stale)
        wait_until(lambda: "順番待ち（前に 1 本" in self.reported("b"))
        self.assertEqual(self.started(), ["a"])

    def test_status_keeps_showing_started_runs_after_the_limit_drops(self) -> None:
        self.set_machine_limit(2)
        a = self.start("a", slots=None)
        b = self.start("b", slots=None)
        wait_until(lambda: sorted(self.started()) == ["a", "b"])
        self.set_machine_limit(1)
        listing = self.status_listing()
        self.assertIn(f"実行中: pid {a.pid}", listing)
        self.assertIn(f"実行中: pid {b.pid}", listing)

    def test_a_limit_file_with_non_ascii_digits_means_the_default(self) -> None:
        self.config.write_text("\u00b2\n", encoding="utf-8")
        for name in "abcd":
            self.start(name, slots=None)
        wait_until(lambda: sorted(self.started()) == ["a", "b", "c"])
        wait_until(lambda: "同時実行の上限 3" in self.reported("d"))

    def test_a_requested_limit_with_non_ascii_digits_is_refused_with_a_message(self) -> None:
        result = subprocess.run(
            [sys.executable, str(QUEUE), "run", "--", sys.executable, "-c", "pass"],
            env={**self.env(None), "HEAVY_QUEUE_SLOTS": "\u00b2"}, capture_output=True, text=True, timeout=TIMEOUT,
        )
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("1 以上の整数にしてください", result.stderr)
        self.assertNotIn("Traceback", result.stderr)

    def test_the_1530_queue_gives_another_repository_the_second_slot(self) -> None:
        queue = load_queue_module()
        repos = ["fraktor", "fraktor", "takt", "takt", *["fraktor"] * 16, "takt", "takt"]
        tickets = [ticket(queue, f"{i:02d}-{repo}", f"o/{repo}") for i, repo in enumerate(repos)]
        order = start_order(queue, tickets, limit=2)
        takt = [position for position, name in enumerate(order, 1) if name.endswith("takt")]
        self.assertEqual(takt[0], 2)
        self.assertLessEqual(takt[-1], 8)
        self.assertEqual(sorted(order), sorted(t.name for t in tickets))

    def test_priority_tickets_go_first_in_queue_order_whatever_their_repository(self) -> None:
        queue = load_queue_module()
        tickets = [
            ticket(queue, "00-fraktor", "o/fraktor"), ticket(queue, "01-takt", "o/takt"),
            ticket(queue, "02-fraktor", "o/fraktor"),
            ticket(queue, "03-fraktor-bug", "o/fraktor", priority="bug:#1"),
            ticket(queue, "04-takt", "o/takt"),
            ticket(queue, "05-fraktor-bug", "o/fraktor", priority="bug:#2"),
        ]
        order = start_order(queue, tickets, limit=1)
        self.assertEqual(order[:2], ["03-fraktor-bug", "05-fraktor-bug"])
        self.assertEqual(order[2:], ["00-fraktor", "01-takt", "02-fraktor", "04-takt"])

    def test_a_ticket_that_waited_an_hour_goes_ahead_like_a_priority_ticket(self) -> None:
        queue = load_queue_module()
        now = 100_000.0
        old = dataclasses.replace(ticket(queue, "00-old", "o/fraktor"), enqueued=now - queue.AGED_SECONDS - 1, ages=True)
        busy = dataclasses.replace(ticket(queue, "01-busy", "o/fraktor"), started=True, enqueued=now - 60)
        later = [
            dataclasses.replace(ticket(queue, f"0{i}-bug", "o/takt", priority=f"bug:#{i}"), enqueued=now - 10)
            for i in (2, 3)
        ]
        tickets = [old, busy, *later]
        self.assertTrue(queue.may_start(tickets, 0, 2, now))
        self.assertFalse(queue.may_start(tickets, 2, 2, now))
        fresh = dataclasses.replace(old, enqueued=now - queue.AGED_SECONDS + 60)
        self.assertFalse(queue.may_start([fresh, busy, *later], 0, 2, now))
        self.assertTrue(queue.may_start([fresh, busy, *later], 2, 2, now))

    def test_a_long_waiting_ticket_of_an_owner_that_does_not_age_is_not_waited_for(self) -> None:
        queue = load_queue_module()
        now = 100_000.0
        tickets = [
            dataclasses.replace(ticket(queue, "00-older", "o/fraktor"), enqueued=now - 2 * queue.AGED_SECONDS),
            dataclasses.replace(ticket(queue, "01-running", None), started=True),
            dataclasses.replace(ticket(queue, "02-bug", "o/fraktor", priority="bug:#1"), enqueued=now - 60, ages=True),
        ]
        self.assertTrue(queue.may_start(tickets, 2, 5, now))
        self.assertFalse(queue.may_start(tickets, 0, 5, now))

    def test_waiting_processes_of_mixed_copies_never_all_wait_for_each_other(self) -> None:
        """Each ticket is judged by the rule its own owner runs, and a free slot does not stay empty.

        One of them starts while nothing runs, and while a ticket of the current
        copy has room under its own limit. An older copy may wait for a run to end
        (it counts every ticket ahead of it), so its room is not asked for. The
        current copy passes over a ticket it has seen chosen for STALL_SECONDS
        without starting, which `stalled` stands for here (2026-12-07, takt/ratfish).
        """
        queue = load_queue_module()

        def owner_says_start(tickets: list, index: int, limit: int, now: float, stalled: frozenset) -> bool:
            if tickets[index].ages or tickets[index].repo is None:
                return queue.may_start(tickets, index, limit, now, stalled)
            return rule_without_aging(tickets, index, limit)

        def someone_starts(tickets: list, limit: int, now: float) -> bool:
            stalled: frozenset = frozenset()
            for _ in range(len(tickets) + 1):
                if any(owner_says_start(tickets, i, limit, now, stalled) for i, t in enumerate(tickets) if not t.started):
                    return True
                chosen = queue.next_index(tickets, limit, now, stalled)
                if chosen is None:
                    return False
                stalled |= {tickets[chosen].name}
            return False

        for tickets, limit, now in mixed_queues(queue, 3000, seed=1504):
            def running(t, position: int) -> bool:
                return t.started or (t.repo is None and position < queue.effective_slots(limit, t.requested))

            count = sum(running(t, position) for position, t in enumerate(tickets))
            room = any(
                t.ages and not t.started and count < queue.effective_slots(limit, t.requested) for t in tickets
            )
            if count and not room:
                continue
            with self.subTest(tickets=[(t.name, t.repo, t.priority, t.requested) for t in tickets], limit=limit):
                self.assertTrue(someone_starts(tickets, limit, now))

    def test_a_ticket_an_older_owner_will_not_start_is_passed_over_after_a_while(self) -> None:
        queue = load_queue_module()
        tickets = [
            dataclasses.replace(ticket(queue, "00-low", "o/c"), requested=1, ages=True),
            dataclasses.replace(ticket(queue, "01-running", "o/a"), started=True, ages=True),
            ticket(queue, "02-older", "o/b"),
            dataclasses.replace(ticket(queue, "03-current", "o/b"), ages=True),
        ]
        # The older owner waits for "00-low", whose own limit of 1 is taken; this copy chose "02-older".
        self.assertFalse(rule_without_aging(tickets, 2, 3))
        self.assertTrue(rule_without_aging(tickets, 0, 3))
        self.assertFalse(queue.may_start(tickets, 0, 3))
        self.assertEqual(queue.next_index(tickets, 3), 2)
        self.assertFalse(queue.may_start(tickets, 3, 3))
        self.assertTrue(queue.may_start(tickets, 3, 3, None, frozenset({"02-older"})))

    def test_status_marks_a_started_ticket_whose_owner_runs_no_command(self) -> None:
        self.queue.mkdir()
        owner = subprocess.Popen(["sleep", "30"])
        self.addCleanup(owner.wait)
        self.addCleanup(owner.kill)
        path = self.write_ticket(1, {"pid": owner.pid, "worktree": "/idle", "enqueued": 0, "exclusive": False,
                                     "requested": None, "repo": "o/r", "ages": True})
        (self.queue / (path.name + ".started")).touch()
        with path.open("rb") as held:
            fcntl.flock(held, fcntl.LOCK_EX)
            listing = self.status_listing()
        self.assertIn(f"実行中（コマンドのプロセスが無い）: pid {owner.pid} /idle", listing)

    def test_status_shows_a_started_ticket_running_a_command_named_like_a_helper_as_running(self) -> None:
        self.queue.mkdir()
        # The owner's only child is git, which the queue also runs as a helper while it waits.
        owner = subprocess.Popen([
            sys.executable, "-c",
            "import subprocess; subprocess.Popen(['git', 'cat-file', '--batch'], stdin=subprocess.PIPE).wait()",
        ], start_new_session=True)
        self.addCleanup(owner.wait)
        self.addCleanup(lambda: os.killpg(owner.pid, signal.SIGKILL))
        path = self.write_ticket(1, {"pid": owner.pid, "worktree": "/git", "enqueued": 0, "exclusive": False,
                                     "requested": None, "repo": "o/r", "ages": True})
        (self.queue / (path.name + ".started")).touch()
        queue = load_queue_module()
        wait_until(lambda: (owner.pid, "git") in {(parent, name) for parent, name, _ in queue.process_table().values()})
        with path.open("rb") as held:
            fcntl.flock(held, fcntl.LOCK_EX)
            listing = self.status_listing()
        self.assertIn(f"実行中: pid {owner.pid} /git", listing)

    def test_a_new_ticket_says_that_it_ages(self) -> None:
        queue = load_queue_module()
        self.start("a", slots=1)
        wait_until(lambda: self.started() == ["a"])
        self.assertTrue(all(t.ages for t in queue.live_tickets(self.queue)))

    def test_a_priority_ticket_does_not_pass_an_exclusive_ticket(self) -> None:
        queue = load_queue_module()
        tickets = [
            ticket(queue, "00", "o/a"), ticket(queue, "01x", "o/bench", exclusive=True),
            ticket(queue, "02-bug", "o/a", priority="bug:#1"),
        ]
        self.assertEqual(start_order(queue, tickets, limit=2), ["00", "01x", "02-bug"])

    def test_one_repository_alone_uses_every_slot_in_order(self) -> None:
        queue = load_queue_module()
        tickets = [ticket(queue, f"{i:02d}", "o/fraktor") for i in range(5)]
        self.assertTrue(queue.may_start(tickets, 0, 3))
        running = [dataclasses.replace(t, started=i < 2) for i, t in enumerate(tickets)]
        self.assertEqual([queue.may_start(running, i, 3) for i in range(2, 5)], [True, False, False])

    def test_an_exclusive_ticket_is_not_pushed_back_by_fair_order(self) -> None:
        queue = load_queue_module()
        repos = ["fraktor", "fraktor", "takt", *["fraktor"] * 6, *["takt"] * 3]
        tickets = [ticket(queue, f"{i:02d}-{repo}", f"o/{repo}") for i, repo in enumerate(repos)]
        tickets.insert(3, ticket(queue, "03x-exclusive", "o/bench", exclusive=True))
        self.assertFalse(queue.may_start(tickets, 3, 2))
        order = start_order(queue, tickets, limit=2)
        self.assertEqual(order[3], "03x-exclusive")
        self.assertEqual(order[:3], ["00-fraktor", "02-takt", "01-fraktor"])

    def run_in_git(self, setup: list[list[str]]) -> dict:
        repo = self.workspace / "repo"
        repo.mkdir()
        for command in setup:
            subprocess.run(command, cwd=repo, check=True, capture_output=True)
        record = self.workspace / "record.json"
        reader = f"import glob, shutil; shutil.copy(glob.glob({str(self.queue / '*.ticket')!r})[0], {str(record)!r})"
        subprocess.run(
            [sys.executable, str(QUEUE), "run", "--", sys.executable, "-c", reader],
            env=self.env(1), cwd=repo, check=True, timeout=TIMEOUT,
        )
        return json.loads(record.read_text(encoding="utf-8"))

    def test_the_repository_is_the_owner_and_name_of_origin(self) -> None:
        for url in (
            "git@github.com:Ideo-Plus/Fraktor-RS.git", "https://github.com/ideo-plus/fraktor-rs",
            "https://alice:secret@github.com/ideo-plus/fraktor-rs.git",
        ):
            with self.subTest(url=url):
                shutil.rmtree(self.workspace / "repo", ignore_errors=True)
                record = self.run_in_git([["git", "init", "-q"], ["git", "remote", "add", "origin", url]])
                self.assertEqual(record["repo"], "ideo-plus/fraktor-rs")

    def test_credentials_in_origin_never_reach_the_ticket(self) -> None:
        common = str((self.workspace / "repo" / ".git").resolve())
        # Without a path the URL names no owner/repo, so the git common directory stands for it.
        for url, expected in (
            ("https://alice:secret@git.example/repo.git", "git.example/repo"),
            ("https://alice:se:cret@git.example", common),
        ):
            with self.subTest(url=url):
                shutil.rmtree(self.workspace / "repo", ignore_errors=True)
                record = self.run_in_git([["git", "init", "-q"], ["git", "remote", "add", "origin", url]])
                self.assertEqual(record["repo"], expected)

    def test_without_origin_the_repository_is_the_git_common_directory(self) -> None:
        record = self.run_in_git([["git", "init", "-q"]])
        self.assertEqual(record["repo"], str((self.workspace / "repo" / ".git").resolve()))

    def test_outside_git_the_repository_is_the_working_directory(self) -> None:
        record = self.run_in_git([])
        self.assertEqual(record["repo"], str((self.workspace / "repo").resolve()))

    def test_a_ticket_of_an_older_copy_does_not_hold_up_the_fair_order(self) -> None:
        queue = load_queue_module()
        tickets = [
            dataclasses.replace(ticket(queue, "00-running", "o/fraktor"), started=True),
            ticket(queue, "01-fair", "o/fraktor"),
            ticket(queue, "02-fair", "o/fraktor"),
            *[ticket(queue, f"{i:02d}-older", None) for i in range(3, 6)],
        ]
        self.assertTrue(queue.may_start(tickets, 1, 3))
        self.assertFalse(queue.may_start(tickets, 3, 3))
        self.assertEqual(start_order(queue, tickets[1:], limit=3)[:2], ["01-fair", "02-fair"])

    def write_ticket(self, number: int, record: dict) -> Path:
        self.queue.mkdir(exist_ok=True)
        path = self.queue / f"{number:020d}-{record['pid']}.ticket"
        path.write_text(json.dumps(record), encoding="utf-8")
        return path

    def test_positional_tickets_are_rewritten_in_place_under_their_owner_lock(self) -> None:
        queue = load_queue_module()
        positional = self.write_ticket(1, {"pid": 11, "worktree": "/w", "enqueued": 0, "exclusive": False, "requested": 3})
        fair = self.write_ticket(2, {"pid": 12, "worktree": "/w", "enqueued": 0, "exclusive": False,
                                     "requested": None, "repo": "o/r"})
        before_fair = fair.read_bytes()
        inode = positional.stat().st_ino
        with positional.open("rb") as owner:
            fcntl.flock(owner, fcntl.LOCK_EX)
            queue.mark_positional(self.queue)
            self.assertEqual(positional.stat().st_ino, inode)
            with positional.open("rb") as other, self.assertRaises(BlockingIOError):
                fcntl.flock(other, fcntl.LOCK_EX | fcntl.LOCK_NB)
        self.assertEqual(
            json.loads(positional.read_text(encoding="utf-8")),
            {"pid": 11, "worktree": "/w", "enqueued": 0, "exclusive": False, "limit": 3},
        )
        self.assertEqual(fair.read_bytes(), before_fair)

    def test_the_mixed_copy_deadlock_of_1858_clears_once_positional_tickets_are_marked(self) -> None:
        queue = load_queue_module()
        held = []
        for number, record in enumerate([
            {"pid": 21, "requested": None, "repo": "o/fraktor"},
            {"pid": 22, "requested": None, "repo": "o/fraktor"},
            {"pid": 25, "requested": None, "repo": "o/fraktor"},
            {"pid": 26, "requested": None, "repo": "o/fraktor"},
            {"pid": 23, "requested": 3},
            {"pid": 24, "requested": None, "repo": "o/other"},
        ]):
            path = self.write_ticket(number, {"worktree": "/w", "enqueued": 0, "exclusive": False, **record})
            handle = path.open("rb")
            fcntl.flock(handle, fcntl.LOCK_EX)
            held.append(handle)
            self.addCleanup(handle.close)
        (self.queue / f"{0:020d}-21.ticket.started").touch()

        def startable() -> list[int]:
            tickets = queue.live_tickets(self.queue)
            # Each process runs its own copy: the fair copies from before 55a8b371b, and the
            # #1475 copy (no repository) that starts by position.
            old = [i for i, t in enumerate(tickets) if t.repo is not None and fair_rule_before_55a8b371b(tickets, i, 3)]
            own = [i for i, t in enumerate(tickets) if t.repo is None and queue.may_start(tickets, i, 3)]
            return [tickets[i].pid for i in old + own]

        self.assertEqual(startable(), [])
        queue.mark_positional(self.queue)
        self.assertEqual(startable(), [24])

    def test_a_marked_positional_ticket_keeps_the_limit_its_owner_waits_by(self) -> None:
        queue = load_queue_module()
        current = self.write_ticket(1, {"pid": 41, "worktree": "/w", "enqueued": 0, "exclusive": False,
                                        "requested": 1, "repo": "o/a", "ages": True})
        positional = self.write_ticket(2, {"pid": 42, "worktree": "/w", "enqueued": 0, "exclusive": False, "requested": 1})
        handles = [path.open("rb") for path in (current, positional)]
        for handle in handles:
            fcntl.flock(handle, fcntl.LOCK_EX)
            self.addCleanup(handle.close)
        queue.mark_positional(self.queue)
        tickets = queue.live_tickets(self.queue)
        self.assertEqual([(t.legacy, t.requested) for t in tickets], [(False, 1), (True, 1)])
        # The owner of the positional ticket still waits by its limit 1, so the ticket ahead of it must start.
        self.assertTrue(queue.may_start(tickets, 0, 2))
        self.assertFalse(queue.may_start(tickets, 1, 2))

    def test_a_waiting_run_marks_positional_tickets_ahead_of_it(self) -> None:
        positional = self.write_ticket(1, {"pid": 31, "worktree": "/w", "enqueued": 0, "exclusive": False, "requested": 1})
        with positional.open("rb") as owner:
            fcntl.flock(owner, fcntl.LOCK_EX)
            self.start("a", slots=1)
            wait_until(lambda: "requested" not in json.loads(positional.read_text(encoding="utf-8")))
            self.assertEqual(self.started(), [])

if __name__ == "__main__":
    unittest.main()
