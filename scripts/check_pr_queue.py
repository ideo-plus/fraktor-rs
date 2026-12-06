#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""heavy-queue: run a heavy command only when the machine-wide queue gives it a slot.

Usage:
    heavy-queue run [--exclusive | --priority <kind>:#<issue>] -- <command> [args...]
    heavy-queue status

Only the Python 3 standard library is used. This file and its two sibling
modules (check_pr_queue_rules.py, check_pr_queue_tickets.py) are installed in
~/.local/lib/heavy-queue/ by scripts/install_heavy_queue.sh, and
~/.local/bin/heavy-queue is a link to this file, so scripts/check_pr.sh and any
other heavy job on the machine wait in one queue. The rules, the files and the
limits are described in docs/design/heavy-queue.md.
"""

from __future__ import annotations

import argparse
import fcntl
import os
import signal
import subprocess
import sys
import time
from collections.abc import Mapping, Sequence
from pathlib import Path

from check_pr_queue_rules import (
    PRIORITY_REASON, STALL_SECONDS, Process, command_starts, count, effective_slots, may_start, next_index,
    parse_processes,
    unqueued, with_running_owners,
)
from check_pr_queue_tickets import enqueue, held_ticket, live_tickets, mark_positional, started_marker

SLOTS_ENV = ("HEAVY_QUEUE_SLOTS", "FRAKTOR_CHECK_PR_SLOTS")
CONFIG_ENV = "HEAVY_QUEUE_CONFIG"
QUEUE_DIR_ENV = ("HEAVY_QUEUE_DIR", "FRAKTOR_CHECK_PR_QUEUE_DIR")
HELD_ENV = "HEAVY_QUEUE_HELD"
START_LOCK = ".start.lock"
DEFAULT_SLOTS = 3
POLL_SECONDS = 0.5
REPORT_SECONDS = 60.0
PROCESS_SECONDS = 5.0
USAGE = "重い処理をマシン全体の順番待ち（上限は ~/.config/heavy-queue/slots、既定3本、--exclusive は単独、--priority は理由つきで先頭へ）に並べて実行する"


def first_set(env: Mapping[str, str], names: Sequence[str]) -> str:
    return next((env[name] for name in names if env.get(name)), "")


def requested_slots(env: Mapping[str, str]) -> int | None:
    """Return the limit this run asks for, or None when it takes the machine-wide one."""
    raw = first_set(env, SLOTS_ENV)
    if not raw:
        return None
    slots = count(raw)
    if slots is None or slots < 1:
        raise SystemExit(f"error: {SLOTS_ENV[0]} は 1 以上の整数にしてください（{raw!r}）")
    return slots


def config_path(env: Mapping[str, str]) -> Path:
    explicit = env.get(CONFIG_ENV)
    if explicit:
        return Path(explicit)
    return Path(env.get("HOME", "~")).expanduser() / ".config/heavy-queue/slots"


def machine_slots(env: Mapping[str, str]) -> int:
    """Read the machine-wide limit again; a missing or broken file means the default."""
    try:
        raw = config_path(env).read_text(encoding="utf-8").strip()
    except (OSError, UnicodeError):
        return DEFAULT_SLOTS
    slots = count(raw)
    return slots if slots is not None and slots >= 1 else DEFAULT_SLOTS


def queue_dir(env: Mapping[str, str]) -> Path:
    explicit = first_set(env, QUEUE_DIR_ENV)
    if explicit:
        return Path(explicit)
    return Path(env.get("HOME", "~")).expanduser() / ".cache/fraktor-rs/check-pr-queue"


def repository(worktree: str) -> str:
    """Name the repository a run belongs to: owner/repo of origin, its git common directory, or the path."""
    def git(*args: str) -> str:
        try:
            result = subprocess.run(["git", "-C", worktree, *args], capture_output=True, text=True, timeout=10)
        except (OSError, subprocess.SubprocessError):
            return ""
        return result.stdout.strip() if result.returncode == 0 else ""

    url = git("config", "--get", "remote.origin.url")
    if "://" in url:
        # Drop the userinfo of the authority first, so no part of the credentials can be taken for the owner.
        scheme, _, rest = url.partition("://")
        authority, slash, path = rest.partition("/")
        url = f"{scheme}://{authority.rsplit('@', 1)[-1]}{slash}{path}"
    if url:
        # Only what follows the last "@" of a part, so credentials in the URL never reach the ticket.
        name = [part.rsplit("@", 1)[-1] for part in url.rstrip("/").removesuffix(".git").replace(":", "/").split("/")]
        if len(name) >= 2 and name[-1] and name[-2]:
            return f"{name[-2]}/{name[-1]}".lower()
    common = git("rev-parse", "--path-format=absolute", "--git-common-dir")
    return common or str(Path(worktree).resolve())


def wait_for_slot(directory: Path, path: Path, requested: int | None, env: Mapping[str, str]) -> None:
    """Wait until the ticket at `path` may start, then mark it started.

    The decision and the marker are made under one queue-wide lock, so two
    waiters never both start on the same free slot before either marker exists.
    """
    waited_since = time.monotonic()
    reported = None
    last_report = 0.0
    parents: dict[int, float | None] = {}
    parents_read = -PROCESS_SECONDS
    chosen_since: dict[str, float] = {}
    stalled: set[str] = set()
    with (directory / START_LOCK).open("a") as start_lock:
        while True:
            if time.monotonic() - parents_read >= PROCESS_SECONDS:
                parents = command_starts(process_table())
                parents_read = time.monotonic()
            fcntl.flock(start_lock, fcntl.LOCK_EX)
            try:
                mark_positional(directory)
                tickets = with_running_owners(live_tickets(directory), parents)
                names = [ticket.name for ticket in tickets]
                if path.name not in names:
                    raise SystemExit("error: heavy-queue の順番待ちの札が消えました")
                position = names.index(path.name)
                machine = machine_slots(env)
                waiting_names = {ticket.name for ticket in tickets if not ticket.started}
                stalled &= waiting_names
                if may_start(tickets, position, machine, time.time(), frozenset(stalled)):
                    started_marker(path).touch()
                    break
                chosen = next_index(tickets, machine, time.time(), frozenset(stalled))
                chosen_name = tickets[chosen].name if chosen is not None and chosen != position else None
                chosen_since = {chosen_name: chosen_since.get(chosen_name, time.monotonic())} if chosen_name else {}
                if chosen_name and time.monotonic() - chosen_since[chosen_name] >= STALL_SECONDS:
                    stalled.add(chosen_name)
            finally:
                fcntl.flock(start_lock, fcntl.LOCK_UN)
            limit = effective_slots(machine, requested)
            now = time.monotonic()
            state = (position, limit, tuple(names[:position]))
            if state != reported or now - last_report >= REPORT_SECONDS:
                ahead = "、".join(ticket.describe() for ticket in tickets[:position])
                print(
                    f"heavy-queue: 順番待ち（前に {position} 本、同時実行の上限 {limit}、"
                    f"{config_path(env)} で変更可）。前の札: {ahead}",
                    file=sys.stderr,
                )
                reported = state
                last_report = now
            time.sleep(POLL_SECONDS)
    if reported is not None:
        waited = int(time.monotonic() - waited_since)
        print(f"heavy-queue: 順番が来ました（待ち {waited // 60} 分 {waited % 60} 秒）", file=sys.stderr)


def run(command: list[str], exclusive: bool, env: Mapping[str, str], priority: str | None = None) -> int:
    requested = requested_slots(env)
    directory = queue_dir(env).resolve()
    parent = held_ticket(env.get(HELD_ENV, ""), directory)
    if parent is not None:
        if exclusive and not parent.exclusive:
            raise SystemExit(
                "error: heavy-queue run --exclusive は通常の枠の中からは走らせられません。"
                "外側の heavy-queue run に --exclusive を付けてください",
            )
        os.execvp(command[0], command)
    path, handle = enqueue(directory, os.getcwd(), exclusive, requested, repository(os.getcwd()), priority)
    try:
        wait_for_slot(directory, path, requested, env)
        child = subprocess.Popen(command, env={**env, HELD_ENV: str(path)})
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
        started_marker(path).unlink(missing_ok=True)
        handle.close()


def process_table() -> dict[int, Process]:
    """Map each pid to its parent pid, executable name and elapsed time, or return {} when ps fails."""
    try:
        listing = subprocess.run(
            ["ps", "-A", "-o", "pid=,ppid=,etime=,comm="], capture_output=True, text=True, check=True,
        ).stdout
    except (OSError, subprocess.CalledProcessError):
        return {}
    return parse_processes(listing)


def working_directory(pid: int) -> str:
    proc = Path(f"/proc/{pid}/cwd")
    try:
        if proc.exists():
            return os.readlink(proc)
        listing = subprocess.run(
            ["lsof", "-a", "-p", str(pid), "-d", "cwd", "-Fn"], capture_output=True, text=True,
        ).stdout
    except OSError:
        return "?"
    return next((line[1:] for line in listing.splitlines() if line.startswith("n")), "?")


def status(env: Mapping[str, str]) -> int:
    machine = machine_slots(env)
    directory = queue_dir(env)
    tickets = live_tickets(directory) if directory.is_dir() else []
    print(f"heavy-queue の同時実行の上限: {machine}（{config_path(env)}、列 {directory}）")
    if not tickets:
        print("実行中も順番待ちもありません")
    table = process_table()
    # A queue process has a child only while its command runs, so a ticket with
    # a child is running even when an older copy wrote no started marker.
    starts = command_starts(table)
    # A started ticket runs its command as a direct child, whatever its name (git, ps and lsof included).
    parents = {parent for parent, _, _ in table.values()}
    tickets = with_running_owners(tickets, starts)
    now = time.time()
    waiting = 0
    for index, ticket in enumerate(tickets):
        if ticket.started:
            label = "実行中" if not table or ticket.pid in parents else "実行中（コマンドのプロセスが無い）"
        elif ticket.legacy and not table:
            label = "旧版の札（実行中か順番待ちかは分からない）"
        elif not ticket.legacy and may_start(tickets, index, machine, now):
            # An owner that writes no "ages" runs an older rule and may wait for another ticket.
            label = "開始するところ" if ticket.ages else "開始するところ（旧版の持ち主。始まらなければ2分で飛ばされる）"
        else:
            waiting += 1
            label = f"順番待ち {waiting} 番目"
        print(f"{label}: {ticket.describe()}")
    for pid in unqueued(table, {ticket.pid for ticket in tickets}):
        print(f"列の外: pid {pid} {table[pid][1]} {working_directory(pid)}")
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(prog="heavy-queue", description=USAGE)
    subcommands = parser.add_subparsers(dest="action", required=True)
    run_parser = subcommands.add_parser("run", help="順番が来たらコマンドを実行する")
    run_parser.add_argument("--exclusive", action="store_true", help="ほかに何も走っていないときに単独で実行する（計測・ベンチ用）")
    run_parser.add_argument(
        "--priority", metavar="<種類>:#<番号>",
        help="普通の札より先に始める。理由を書く（例：bug:#1510）。status に出る",
    )
    run_parser.add_argument("command", nargs=argparse.REMAINDER)
    subcommands.add_parser("status", help="実行中と順番待ちの札を表示する")
    args = parser.parse_args()
    if args.action == "status":
        return status(os.environ)
    command = args.command[1:] if args.command[:1] == ["--"] else args.command
    if not command:
        parser.error("run にはコマンドが要ります")
    if args.priority is not None and not PRIORITY_REASON.fullmatch(args.priority):
        parser.error("--priority には理由を <種類>:#<番号> の形で書きます（例：bug:#1510）")
    if args.priority is not None and args.exclusive:
        parser.error("--priority と --exclusive は併用できません")
    return run(command, args.exclusive, os.environ, args.priority)


if __name__ == "__main__":
    sys.exit(main())
