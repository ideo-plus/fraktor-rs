#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""heavy-queue: run a heavy command only when the machine-wide queue gives it a slot.

Usage:
    heavy-queue run [--exclusive | --priority <kind>:#<issue>] -- <command> [args...]
    heavy-queue status

This file depends only on the Python 3 standard library. It is the source of
both scripts/check_pr_queue.py in fraktor-rs (#1317) and the copy installed as
~/.local/bin/heavy-queue, so scripts/check_pr.sh and any other heavy job on the
machine wait in one queue.

`run` takes a ticket, waits until the ticket may start, runs the command and
exits with its status. While waiting it prints its position and the runs ahead
of it to stderr. When fewer runs than its limit are running and no exclusive
ticket is ahead of it, the waiting ticket whose repository runs the fewest
tickets starts, the earlier ticket first among equals (#1504), so one
repository cannot hold every slot while another waits. A `--priority` ticket
(for example the local checks of a bug fix, `--priority bug:#1510`) starts
before every normal ticket, priority tickets in queue order; its reason is
written in the ticket and shown by `status`, so each use can be traced. A
ticket's repository
is the owner/repo of its remote.origin.url, else its git common directory,
else its working directory. `--exclusive` (for
measurements and benchmarks) starts only when no ticket at all is ahead of it,
so it runs alone and the tickets behind it wait until it ends. `status` prints
every live ticket. A `run` inside a command that holds a slot of the same
queue runs its command at once, so a nested heavy job never waits behind its
own parent. HEAVY_QUEUE_HELD names the parent's ticket, and the shortcut holds
only while that ticket is alive: a process that outlives its parent's ticket
queues again. `run --exclusive` inside a normal slot is refused, since it
could not run alone there.

A ticket is a file in HEAVY_QUEUE_DIR (default
$HOME/.cache/fraktor-rs/check-pr-queue, the directory older copies of
check_pr.sh already use) named by its place in the queue. Its owner holds an
flock on it for as long as it lives, so a ticket whose lock can be taken
belongs to a dead process and is removed by whoever finds it. Tickets are
ordered by name, so the queue is first in, first out and nobody is ever killed.
FRAKTOR_CHECK_PR_QUEUE_DIR is read when HEAVY_QUEUE_DIR is unset.

The machine-wide limit is the integer in HEAVY_QUEUE_CONFIG (default
~/.config/heavy-queue/slots), or 3 when the file is missing or not a positive
integer. Every waiting ticket reads the file again on each check, so changing
the file changes the limit for the tickets already in the queue. A ticket may
ask for less with HEAVY_QUEUE_SLOTS (or FRAKTOR_CHECK_PR_SLOTS when that is
unset); the request is written in the ticket and counts only while it is below
the machine-wide limit.

The limit is cooperative: it holds among the runs that use the same directory.
The lock belongs to this process, not to the command, so a SIGKILL of this
process frees the slot while the command may still run; handing the lock to
the command would let any daemon it spawns hold the slot forever.
So `--exclusive` isolates tickets, not processes: after such a kill it can
start while the orphaned command still runs. Older copies of
check_pr_queue.py write tickets without a limit and start by position alone,
so they may run beside an exclusive ticket, and `status` shows their tickets
as of unknown state.

A ticket's owner creates <ticket>.started when its command starts, so
`status` shows a run as running even after the limit drops below it. Older
copies write no marker, so a ticket without a repository counts as running
while its queue process has a child other than the queue's own helpers.

`status` also lists the cargo and rustc processes that run outside the queue:
those with no ticket owner among their ancestors, with their working
directory. It reads only the pid, the parent pid and the executable name of
each process (ps -o comm), never the arguments or the environment.
"""

from __future__ import annotations

import argparse
import re
import fcntl
import json
import os
import signal
import subprocess
import sys
import time
from collections import Counter
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, replace
from pathlib import Path

SLOTS_ENV = ("HEAVY_QUEUE_SLOTS", "FRAKTOR_CHECK_PR_SLOTS")
CONFIG_ENV = "HEAVY_QUEUE_CONFIG"
QUEUE_DIR_ENV = ("HEAVY_QUEUE_DIR", "FRAKTOR_CHECK_PR_QUEUE_DIR")
HELD_ENV = "HEAVY_QUEUE_HELD"
DEFAULT_SLOTS = 3
POLL_SECONDS = 0.5
REPORT_SECONDS = 60.0
PROCESS_SECONDS = 5.0
UNQUEUED_NAMES = frozenset({"cargo", "rustc"})
# What a queue process starts by itself while it waits; such a child is not its command.
HELPER_NAMES = frozenset({"ps", "git", "lsof"})
PRIORITY_REASON = re.compile(r"[^\s:]+:#[0-9]+")
USAGE = "重い処理をマシン全体の順番待ち（上限は ~/.config/heavy-queue/slots、既定3本、--exclusive は単独、--priority は理由つきで先頭へ）に並べて実行する"


@dataclass(frozen=True)
class Ticket:
    name: str
    pid: int
    worktree: str
    enqueued: float
    exclusive: bool
    requested: int | None
    legacy: bool
    started: bool
    repo: str | None = None
    began: float | None = None
    priority: str | None = None

    def describe(self) -> str:
        enqueued = clock(self.enqueued)
        mark = " [独占]" if self.exclusive else f" [優先 {self.priority}]" if self.priority else ""
        if not self.started:
            return f"pid {self.pid} {self.worktree}{mark}（{enqueued} から）"
        began = f"{clock(self.began)} から実行" if self.began is not None else "実行の開始時刻は不明"
        return f"pid {self.pid} {self.worktree}{mark}（{enqueued} に並び、{began}）"


def clock(seconds: float) -> str:
    return time.strftime("%H:%M:%S", time.localtime(seconds))


def first_set(env: Mapping[str, str], names: Sequence[str]) -> str:
    return next((env[name] for name in names if env.get(name)), "")


def count(raw: str) -> int | None:
    """Parse ASCII digits only: str.isdigit() also accepts characters such as "²" that int() rejects."""
    return int(raw) if raw.isascii() and raw.isdigit() else None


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


def effective_slots(machine: int, requested: int | None) -> int:
    return machine if requested is None else min(machine, requested)


def queue_dir(env: Mapping[str, str]) -> Path:
    explicit = first_set(env, QUEUE_DIR_ENV)
    if explicit:
        return Path(explicit)
    return Path(env.get("HOME", "~")).expanduser() / ".cache/fraktor-rs/check-pr-queue"


def started_marker(ticket: Path) -> Path:
    """The file a ticket's owner creates when its command starts; status reads it."""
    return ticket.with_name(ticket.name + ".started")


def read_ticket(path: Path) -> Ticket | None:
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
        # Copies between #1317 and this one wrote their limit as "slots".
        requested = data.get("requested", data.get("slots"))
        return Ticket(
            path.name, int(data["pid"]), str(data["worktree"]), float(data["enqueued"]),
            bool(data.get("exclusive", False)), requested if isinstance(requested, int) else None,
            "requested" not in data and "slots" not in data, started_marker(path).exists(),
            data.get("repo") if isinstance(data.get("repo"), str) else None,
            marker_time(path),
            data.get("priority") if isinstance(data.get("priority"), str) else None,
        )
    except (OSError, ValueError, KeyError, TypeError, AttributeError):
        return None


def marker_time(ticket: Path) -> float | None:
    try:
        return started_marker(ticket).stat().st_mtime
    except OSError:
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
            started_marker(path).unlink(missing_ok=True)
    return live


def may_start(tickets: Sequence[Ticket], index: int, limit: int) -> bool:
    """Whether tickets[index] may start now.

    An exclusive ticket starts only when no ticket at all is ahead of it, and no
    ticket behind it starts before it, so it is never pushed back. Otherwise,
    while fewer than `limit` run, the earliest waiting priority ticket starts,
    and without one the waiting ticket whose repository runs the fewest tickets
    starts, the earlier one first among equals. A ticket of an
    older copy (no repository written) decides by its own position, so it is
    judged that way here, counts as running while it is among the first
    `limit` tickets, and is never the one the fair order waits for.
    """
    if tickets[index].exclusive:
        return index == 0
    if tickets[index].repo is None:
        ahead = tickets[:index]
        return len(ahead) < limit and not any(ticket.exclusive for ticket in ahead)
    running = [
        ticket for position, ticket in enumerate(tickets)
        if ticket.started or (ticket.repo is None and position < limit)
    ]
    if len(running) >= limit:
        return False
    per_repo = Counter(ticket.repo for ticket in running)
    candidates = []
    for position, ticket in enumerate(tickets):
        if ticket.exclusive:
            break
        if not ticket.started and ticket.repo is not None:
            rank = 0 if ticket.priority else 1 + per_repo[ticket.repo]
            candidates.append((rank, position))
    return bool(candidates) and min(candidates)[1] == index


def ticket_numbers(directory: Path) -> list[int]:
    numbers = (path.name.split("-", 1)[0] for path in directory.glob("*.ticket"))
    return [number for number in map(count, numbers) if number is not None]


def repository(worktree: str) -> str:
    """Name the repository a run belongs to: owner/repo of origin, its git common directory, or the path."""
    def git(*args: str) -> str:
        try:
            result = subprocess.run(["git", "-C", worktree, *args], capture_output=True, text=True, timeout=10)
        except (OSError, subprocess.SubprocessError):
            return ""
        return result.stdout.strip() if result.returncode == 0 else ""

    url = git("config", "--get", "remote.origin.url")
    if url:
        name = url.rstrip("/").removesuffix(".git").replace(":", "/").split("/")
        if len(name) >= 2 and name[-1] and name[-2]:
            return f"{name[-2]}/{name[-1]}".lower()
    common = git("rev-parse", "--path-format=absolute", "--git-common-dir")
    return common or str(Path(worktree).resolve())


def enqueue(
    directory: Path, worktree: str, exclusive: bool, requested: int | None, repo: str,
    priority: str | None = None,
) -> tuple[Path, object]:
    """Create a locked ticket.

    The ticket is locked before it becomes visible. Its name is a number above
    both the queue-wide counter and every ticket present, taken and made
    visible under the counter's lock, so a ticket never appears ahead of or
    behind one that already counted itself among the running, whatever the
    wall clock does and even if the counter was lost or left empty. The keys
    pid, worktree and enqueued stay as older copies read them.
    """
    directory.mkdir(parents=True, exist_ok=True)
    pid = os.getpid()
    with os.fdopen(os.open(directory / ".sequence", os.O_RDWR | os.O_CREAT, 0o644), "r+") as sequence:
        fcntl.flock(sequence, fcntl.LOCK_EX)
        counted = sequence.read().strip()
        number = max([count(counted) or 0, *ticket_numbers(directory)]) + 1
        sequence.seek(0)
        sequence.truncate()
        sequence.write(str(number))
        sequence.flush()
        enqueued = time.time()
        name = f"{number:020d}-{pid}.ticket"
        staging = directory / f".{name}.tmp"
        handle = staging.open("w", encoding="utf-8")
        fcntl.flock(handle, fcntl.LOCK_EX)
        record = {
            "pid": pid, "worktree": worktree, "enqueued": enqueued,
            "exclusive": exclusive, "requested": requested, "repo": repo, "priority": priority,
        }
        json.dump(record, handle)
        handle.flush()
        staging.rename(directory / name)
    return directory / name, handle


def command_starts(table: Mapping[int, Process]) -> dict[int, float | None]:
    """Map each process that runs a child other than the queue's helpers to when its oldest such child began."""
    now, starts = time.time(), {}
    for parent, name, elapsed in table.values():
        # A child named as its parent is forked but not yet running its own program.
        if name in HELPER_NAMES or name == table.get(parent, (0, "", None))[1]:
            continue
        began = None if elapsed is None else now - elapsed
        known = starts.get(parent, began)
        starts[parent] = None if began is None or known is None else min(began, known)
    return starts


def mark_positional(directory: Path) -> None:
    """Make tickets that write no repository read as ones that start by position.

    Copies from #1475 write their limit but no repository and start by
    position. A fair copy from before 55a8b371b took such a ticket for the one
    to start next and waited for it while it waited by position: a deadlock
    (2026-12-06). Dropping the limit keys makes those copies read the ticket as
    an older one, which they judge by position, as its owner does. The owner
    holds a lock on the file's inode, so the ticket is rewritten in place, in
    one write of the same length (JSON allows trailing spaces), never replaced.
    """
    for path in directory.glob("*.ticket"):
        try:
            old = path.read_bytes()
            data = json.loads(old)
        except (OSError, ValueError):
            continue
        if not isinstance(data, dict) or "repo" in data or not {"requested", "slots"} & data.keys():
            continue
        new = json.dumps({key: value for key, value in data.items() if key not in ("requested", "slots")})
        try:
            descriptor = os.open(path, os.O_WRONLY)
        except OSError:
            continue
        try:
            os.pwrite(descriptor, new.ljust(len(old)).encode(), 0)
        finally:
            os.close(descriptor)


def with_running_owners(tickets: list[Ticket], starts: Mapping[int, float | None]) -> list[Ticket]:
    """Mark as started the tickets of older copies whose queue process runs a child.

    Copies that write a repository also write the started marker, so only the
    marker counts for their tickets: a waiting owner's own helpers would
    otherwise make it look started, and then it and the ticket behind it both
    start, past the limit (2026-12-06). An older copy writes no marker, so its
    ticket counts as started while its owner runs a child, and takes its start
    time from the oldest one.
    """
    return [
        replace(ticket, started=True, began=starts[ticket.pid])
        if ticket.repo is None and not ticket.started and ticket.pid in starts else ticket
        for ticket in tickets
    ]


def wait_for_slot(directory: Path, own: str, requested: int | None, env: Mapping[str, str]) -> None:
    waited_since = time.monotonic()
    reported = None
    last_report = 0.0
    parents: dict[int, float | None] = {}
    parents_read = -PROCESS_SECONDS
    while True:
        if time.monotonic() - parents_read >= PROCESS_SECONDS:
            parents = command_starts(process_table())
            parents_read = time.monotonic()
        mark_positional(directory)
        tickets = with_running_owners(live_tickets(directory), parents)
        names = [ticket.name for ticket in tickets]
        if own not in names:
            raise SystemExit("error: heavy-queue の順番待ちの札が消えました")
        position = names.index(own)
        limit = effective_slots(machine_slots(env), requested)
        if may_start(tickets, position, limit):
            if reported is not None:
                waited = int(time.monotonic() - waited_since)
                print(f"heavy-queue: 順番が来ました（待ち {waited // 60} 分 {waited % 60} 秒）", file=sys.stderr)
            return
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


def held_ticket(held: str, directory: Path) -> Ticket | None:
    """Return the parent's ticket named by HEAVY_QUEUE_HELD while its owner still holds it."""
    path = Path(held) if held else None
    if path is None or path.parent != directory:
        return None
    try:
        handle = path.open("rb")
    except OSError:
        return None
    with handle:
        try:
            fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return read_ticket(path)
    return None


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
        wait_for_slot(directory, path.name, requested, env)
        started_marker(path).touch()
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


# A process's parent pid, executable name and seconds since it began (None when ps gives no such time).
Process = tuple[int, str, "float | None"]


def elapsed_seconds(raw: str) -> float | None:
    """Parse ps etime, [[dd-]hh:]mm:ss, the same on macOS and Linux."""
    days, _, clock_part = raw.rpartition("-")
    parts = [count(part) for part in clock_part.split(":")]
    whole_days = count(days) if days else 0
    if whole_days is None or not 2 <= len(parts) <= 3 or None in parts:
        return None
    seconds = 0
    for part in parts:
        seconds = seconds * 60 + part
    return float(whole_days * 86400 + seconds)


def process_table() -> dict[int, Process]:
    """Map each pid to its parent pid, executable name and elapsed time, or return {} when ps fails."""
    try:
        listing = subprocess.run(
            ["ps", "-A", "-o", "pid=,ppid=,etime=,comm="], capture_output=True, text=True, check=True,
        ).stdout
    except (OSError, subprocess.CalledProcessError):
        return {}
    return parse_processes(listing)


def parse_processes(listing: str) -> dict[int, Process]:
    """Read the lines of ps -o pid=,ppid=,etime=,comm=."""
    table = {}
    for line in listing.splitlines():
        fields = line.split(None, 3)
        pid, parent = (count(field) for field in fields[:2]) if len(fields) == 4 else (None, None)
        if pid is not None and parent is not None:
            # ps shows an exited child that is not yet reaped as "(name)".
            name = os.path.basename(fields[3].strip().removeprefix("(").removesuffix(")"))
            table[pid] = (parent, name, elapsed_seconds(fields[2]))
    return table


def unqueued(table: Mapping[int, Process], owners: set[int]) -> list[int]:
    """Return the outermost cargo/rustc pids that no ticket owner started."""
    def heavy(pid: int) -> bool:
        return table.get(pid, (0, "", None))[1] in UNQUEUED_NAMES

    found = []
    for pid in sorted(table):
        if not heavy(pid) or heavy(table[pid][0]):
            continue
        ancestor, seen = table[pid][0], set()
        while ancestor > 1 and ancestor not in owners and ancestor not in seen:
            seen.add(ancestor)
            ancestor = table.get(ancestor, (0, "", None))[0]
        if ancestor not in owners:
            found.append(pid)
    return found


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
    tickets = with_running_owners(tickets, command_starts(table))
    waiting = 0
    for index, ticket in enumerate(tickets):
        if ticket.started:
            label = "実行中"
        elif ticket.legacy and not table:
            label = "旧版の札（実行中か順番待ちかは分からない）"
        elif not ticket.legacy and may_start(tickets, index, effective_slots(machine, ticket.requested)):
            label = "開始するところ"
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
