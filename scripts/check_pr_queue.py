#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Limit how many scripts/check_pr.sh runs share the machine at once (#1317).

Usage:
    python3 scripts/check_pr_queue.py run -- <command> [args...]
    python3 scripts/check_pr_queue.py status

`run` takes a ticket in the machine-wide queue, waits until the ticket is among
the first FRAKTOR_CHECK_PR_SLOTS live tickets (default 3), runs the command and
exits with its status. While waiting it prints its position and the runs ahead
of it to stderr. `status` prints every live ticket.

A ticket is a file in FRAKTOR_CHECK_PR_QUEUE_DIR (default
$HOME/.cache/fraktor-rs/check-pr-queue) named by its enqueue time. Its owner
holds an flock on it for as long as it lives, so a ticket whose lock can be
taken belongs to a dead process and is removed by whoever finds it. Tickets are
ordered by name, so the queue is first in, first out and nobody is ever killed.
"""

from __future__ import annotations

import argparse
import fcntl
import json
import os
import signal
import subprocess
import sys
import time
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path

SLOTS_ENV = "FRAKTOR_CHECK_PR_SLOTS"
QUEUE_DIR_ENV = "FRAKTOR_CHECK_PR_QUEUE_DIR"
DEFAULT_SLOTS = 3
POLL_SECONDS = 0.5
REPORT_SECONDS = 60.0


@dataclass(frozen=True)
class Ticket:
    name: str
    pid: int
    worktree: str
    enqueued: float

    def describe(self) -> str:
        started = time.strftime("%H:%M:%S", time.localtime(self.enqueued))
        return f"pid {self.pid} {self.worktree}（{started} から）"


def slots(env: Mapping[str, str]) -> int:
    raw = env.get(SLOTS_ENV, "")
    if not raw:
        return DEFAULT_SLOTS
    if not raw.isdigit() or int(raw) < 1:
        raise SystemExit(f"error: {SLOTS_ENV} は 1 以上の整数にしてください（{raw!r}）")
    return int(raw)


def queue_dir(env: Mapping[str, str]) -> Path:
    explicit = env.get(QUEUE_DIR_ENV)
    if explicit:
        return Path(explicit)
    return Path(env.get("HOME", "~")).expanduser() / ".cache/fraktor-rs/check-pr-queue"


def read_ticket(path: Path) -> Ticket | None:
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
        return Ticket(path.name, int(data["pid"]), str(data["worktree"]), float(data["enqueued"]))
    except (OSError, ValueError, KeyError, TypeError):
        return None


def live_tickets(directory: Path) -> list[Ticket]:
    """Return the live tickets in queue order and remove the ones of dead owners."""
    live = []
    for path in sorted(directory.glob("*.ticket")):
        try:
            handle = path.open("rb")
        except FileNotFoundError:
            continue
        with handle:
            try:
                fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                ticket = read_ticket(path)
                if ticket is not None:
                    live.append(ticket)
                continue
            path.unlink(missing_ok=True)
    return live


def enqueue(directory: Path, worktree: str) -> tuple[Path, object]:
    """Create a locked ticket.

    The ticket is locked before it becomes visible, and names are taken and
    made visible under one queue-wide lock, so a ticket never appears behind a
    later-named one that already counted itself among the running.
    """
    directory.mkdir(parents=True, exist_ok=True)
    pid = os.getpid()
    with (directory / ".enqueue.lock").open("a") as guard:
        fcntl.flock(guard, fcntl.LOCK_EX)
        enqueued = time.time()
        name = f"{time.time_ns():020d}-{pid}.ticket"
        staging = directory / f".{name}.tmp"
        handle = staging.open("w", encoding="utf-8")
        fcntl.flock(handle, fcntl.LOCK_EX)
        json.dump({"pid": pid, "worktree": worktree, "enqueued": enqueued}, handle)
        handle.flush()
        staging.rename(directory / name)
    return directory / name, handle


def wait_for_slot(directory: Path, own: str, limit: int) -> None:
    waited_since = time.monotonic()
    reported = None
    last_report = 0.0
    while True:
        tickets = live_tickets(directory)
        names = [ticket.name for ticket in tickets]
        if own not in names:
            raise SystemExit("error: check_pr の順番待ちの札が消えました")
        position = names.index(own)
        if position < limit:
            if reported is not None:
                waited = int(time.monotonic() - waited_since)
                print(f"check_pr: 順番が来ました（待ち {waited // 60} 分 {waited % 60} 秒）", file=sys.stderr)
            return
        now = time.monotonic()
        state = (position, tuple(names[:position]))
        if state != reported or now - last_report >= REPORT_SECONDS:
            running = "、".join(ticket.describe() for ticket in tickets[:limit])
            print(
                f"check_pr: 順番待ち {position - limit + 1} 番目（同時実行の上限 {limit}、"
                f"{SLOTS_ENV} で変更可）。実行中: {running}",
                file=sys.stderr,
            )
            reported = state
            last_report = now
        time.sleep(POLL_SECONDS)


def run(command: list[str], env: Mapping[str, str]) -> int:
    limit = slots(env)
    directory = queue_dir(env)
    path, handle = enqueue(directory, os.getcwd())
    try:
        wait_for_slot(directory, path.name, limit)
        child = subprocess.Popen(command)
        forward = lambda signum, _frame: child.send_signal(signum)  # noqa: E731
        signal.signal(signal.SIGTERM, forward)
        signal.signal(signal.SIGHUP, forward)
        while True:
            try:
                code = child.wait()
                return 128 - code if code < 0 else code
            except KeyboardInterrupt:
                continue
    except KeyboardInterrupt:
        return 130
    finally:
        path.unlink(missing_ok=True)
        handle.close()


def status(env: Mapping[str, str]) -> int:
    limit = slots(env)
    directory = queue_dir(env)
    tickets = live_tickets(directory) if directory.is_dir() else []
    print(f"check_pr の同時実行の上限: {limit}（{directory}）")
    if not tickets:
        print("実行中も順番待ちもありません")
    for index, ticket in enumerate(tickets):
        label = "実行中" if index < limit else f"順番待ち {index - limit + 1} 番目"
        print(f"{label}: {ticket.describe()}")
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(prog="python3 scripts/check_pr_queue.py")
    subcommands = parser.add_subparsers(dest="action", required=True)
    run_parser = subcommands.add_parser("run")
    run_parser.add_argument("command", nargs=argparse.REMAINDER)
    subcommands.add_parser("status")
    args = parser.parse_args()
    if args.action == "status":
        return status(os.environ)
    command = args.command[1:] if args.command[:1] == ["--"] else args.command
    if not command:
        parser.error("run にはコマンドが要ります")
    return run(command, os.environ)


if __name__ == "__main__":
    sys.exit(main())
