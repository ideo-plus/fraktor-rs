# SPDX-License-Identifier: Apache-2.0
"""heavy-queue の札のファイル：作る、読む、死んだ持ち主の札を消す、旧版の札を書き換える。

全体の説明は docs/design/heavy-queue.md。
"""

from __future__ import annotations

import fcntl
import json
import os
import time
from pathlib import Path

from check_pr_queue_rules import Ticket, count


def started_marker(ticket: Path) -> Path:
    """The file a ticket's owner creates when its command starts; status reads it."""
    return ticket.with_name(ticket.name + ".started")


def read_ticket(path: Path) -> Ticket | None:
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
        # Copies between #1317 and this one wrote their limit as "slots"; mark_positional renames it "limit".
        requested = data.get("requested", data.get("slots", data.get("limit")))
        return Ticket(
            path.name, int(data["pid"]), str(data["worktree"]), float(data["enqueued"]),
            bool(data.get("exclusive", False)), requested if isinstance(requested, int) else None,
            "requested" not in data and "slots" not in data, started_marker(path).exists(),
            data.get("repo") if isinstance(data.get("repo"), str) else None,
            marker_time(path),
            data.get("priority") if isinstance(data.get("priority"), str) else None,
            data.get("ages") is True,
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


def ticket_numbers(directory: Path) -> list[int]:
    numbers = (path.name.split("-", 1)[0] for path in directory.glob("*.ticket"))
    return [number for number in map(count, numbers) if number is not None]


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
            "exclusive": exclusive, "requested": requested, "repo": repo, "priority": priority, "ages": True,
        }
        json.dump(record, handle)
        handle.flush()
        staging.rename(directory / name)
    return directory / name, handle


def mark_positional(directory: Path) -> None:
    """Make tickets that write no repository read as ones that start by position.

    Copies from #1475 write their limit but no repository and start by
    position. A fair copy from before 55a8b371b took such a ticket for the one
    to start next and waited for it while it waited by position: a deadlock
    (2026-12-06). Renaming the limit key to "limit" makes those copies read the
    ticket as an older one, which they judge by position, as its owner does,
    while this copy still reads the limit its owner keeps in memory. The owner
    holds a lock on the file's inode, so the ticket is rewritten in place, in
    one write no shorter than the old text (JSON allows trailing spaces).
    """
    for path in directory.glob("*.ticket"):
        try:
            old = path.read_bytes()
            data = json.loads(old)
        except (OSError, ValueError):
            continue
        if not isinstance(data, dict) or "repo" in data or not {"requested", "slots"} & data.keys():
            continue
        limit = data.get("requested", data.get("slots"))
        new = json.dumps({
            **{key: value for key, value in data.items() if key not in ("requested", "slots")}, "limit": limit,
        })
        try:
            descriptor = os.open(path, os.O_WRONLY)
        except OSError:
            continue
        try:
            os.pwrite(descriptor, new.ljust(len(old)).encode(), 0)
        finally:
            os.close(descriptor)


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
