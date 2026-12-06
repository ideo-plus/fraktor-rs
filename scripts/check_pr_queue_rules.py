# SPDX-License-Identifier: Apache-2.0
"""heavy-queue の判定：どの札が始まってよいか、どのプロセスが札の実行中のコマンドか。

入出力をしない純粋な関数だけを置く。全体の説明は docs/design/heavy-queue.md。
"""

from __future__ import annotations

import os
import re
import time
from collections import Counter
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, replace

UNQUEUED_NAMES = frozenset({"cargo", "rustc"})
# What a queue process starts by itself while it waits; such a child is not its command.
HELPER_NAMES = frozenset({"ps", "git", "lsof"})
PRIORITY_REASON = re.compile(r"[^\s:]+:#[0-9]+")
# A ticket that has waited this long starts as a priority ticket does, so later priority tickets cannot pass it forever.
AGED_SECONDS = 3600.0
# A ticket chosen this long without starting is passed over by the waiting processes of this copy.
STALL_SECONDS = 120.0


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
    ages: bool = False

    def describe(self) -> str:
        enqueued = clock(self.enqueued)
        mark = " [独占]" if self.exclusive else f" [優先 {self.priority}]" if self.priority else ""
        if not self.started:
            return f"pid {self.pid} {self.worktree}{mark}（{enqueued} から）"
        began = f"{clock(self.began)} から実行" if self.began is not None else "実行の開始時刻は不明"
        return f"pid {self.pid} {self.worktree}{mark}（{enqueued} に並び、{began}）"


def clock(seconds: float) -> str:
    return time.strftime("%H:%M:%S", time.localtime(seconds))


def count(raw: str) -> int | None:
    """Parse ASCII digits only: str.isdigit() also accepts characters such as "²" that int() rejects."""
    return int(raw) if raw.isascii() and raw.isdigit() else None


def effective_slots(machine: int, requested: int | None) -> int:
    return machine if requested is None else min(machine, requested)


def may_start(
    tickets: Sequence[Ticket], index: int, machine: int, now: float | None = None,
    skip: frozenset[str] = frozenset(),
) -> bool:
    """Whether tickets[index] may start now under the machine-wide limit `machine`.

    Each ticket's limit is the machine-wide one, lowered by its own request. An
    exclusive ticket starts only when no ticket at all is ahead of it, and no
    ticket behind it starts before it, so it is never pushed back. Otherwise,
    while fewer than its limit run, the earliest waiting priority ticket starts
    (a ticket queued AGED_SECONDS before `now` counts as one when its owner
    applies the same rule, which it writes as "ages"; an owner that does not
    would wait for another ticket while the others wait for it, as on
    2026-12-06; no ticket ages when `now` is None), and without one the waiting ticket whose repository
    runs the fewest tickets, the earlier one first among equals. Only tickets
    whose own limit leaves room are chosen, so a ticket that asked for fewer
    slots never holds up the others. A ticket of an older copy (no repository
    written) decides by its own position, so it is judged that way here, counts
    as running while it is within its own limit, and is never the one chosen.
    Tickets named in `skip` are never chosen either (see next_index).
    """
    def limit(ticket: Ticket) -> int:
        return effective_slots(machine, ticket.requested)

    own = tickets[index]
    if own.exclusive:
        return index == 0
    if own.repo is None:
        ahead = tickets[:index]
        return len(ahead) < limit(own) and not any(ticket.exclusive for ticket in ahead)
    running = [
        ticket for position, ticket in enumerate(tickets)
        if ticket.started or (ticket.repo is None and position < limit(ticket))
    ]
    if len(running) >= limit(own):
        return False
    return next_index(tickets, machine, now, skip) == index


def next_index(
    tickets: Sequence[Ticket], machine: int, now: float | None = None, skip: frozenset[str] = frozenset(),
) -> int | None:
    """The waiting ticket the fair order starts next, or None.

    A waiting process passes in `skip` the tickets it has seen chosen for
    STALL_SECONDS without starting: an older copy may wait for another ticket
    while this rule waits for it, and the slot would stay empty (2026-12-07).
    """
    def limit(ticket: Ticket) -> int:
        return effective_slots(machine, ticket.requested)

    running = [
        ticket for position, ticket in enumerate(tickets)
        if ticket.started or (ticket.repo is None and position < limit(ticket))
    ]
    per_repo = Counter(ticket.repo for ticket in running)
    candidates = []
    for position, ticket in enumerate(tickets):
        if ticket.exclusive:
            break
        if (
            not ticket.started and ticket.repo is not None and ticket.name not in skip
            and len(running) < limit(ticket)
        ):
            aged = ticket.ages and now is not None and now - ticket.enqueued >= AGED_SECONDS
            rank = 0 if ticket.priority or aged else 1 + per_repo[ticket.repo]
            candidates.append((rank, position))
    return min(candidates)[1] if candidates else None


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


def command_starts(table: Mapping[int, Process]) -> dict[int, float | None]:
    """Map each process that runs a child other than the queue's helpers to when its oldest such child began."""
    now, starts = time.time(), {}
    for parent, name, elapsed in table.values():
        if name in HELPER_NAMES:
            continue
        began = None if elapsed is None else now - elapsed
        known = starts.get(parent, began)
        starts[parent] = None if began is None or known is None else min(began, known)
    return starts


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
