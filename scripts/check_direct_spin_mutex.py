#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Keeps the kernel's direct `spin::Mutex` from growing (#1286, stage 0).

The kernel's locks go through the port's `LockCell` (`crate::kernel::sync::LockCell`), so that the
re-entry check of #1294 names the lock and the place it was taken, and so that an adaptor's lock
factory reaches them. A direct `spin::Mutex` gets neither. This check counts, per file of the
kernel's non-test code, the mentions of a direct `spin::Mutex` or `spin::MutexGuard` (types,
constructors, guards, and the bare `Mutex` of a file that imports it from `spin`), and fails when a
file has more than it is allowed:

- the count in `scripts/direct-spin-mutex-baseline.json` (a file not listed is allowed 0), and
- the count of the same file at the base commit, when the base is known, so that a count that went
  down on main cannot grow back up to a baseline nobody lowered.

The baseline may only go down: a baseline that grows against the base's fails. A file whose count
went below its baseline is reported, so the baseline can be lowered with `--update`.

The places in `scripts/direct-spin-mutex-exclusions.json` are not counted. Adding to that list
needs the owner's permission: every entry must be one the owner approved, by its digest in
`APPROVED_EXCLUSION_DIGESTS`, and must still match a line of its file. Removing an entry needs no
permission.

Usage (from the repository root):
    python3 scripts/check_direct_spin_mutex.py [--base COMMIT] [--update]

The base is, in order: --base, the first parent of HEAD on a pull_request CI run, MBT_BASE_SHA
(the merge group's base), and the merge-base with origin/main. Without one, only the baseline counts.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import subprocess
import sys
from pathlib import Path

KERNEL_SRC = "crates/fraktor-actor-kernel/src"
BASELINE_REL = "scripts/direct-spin-mutex-baseline.json"
EXCLUSIONS_REL = "scripts/direct-spin-mutex-exclusions.json"
ZERO_SHA = "0" * 40

# The digests of the exclusion entries the owner approved (2026-12-08, 元帥の項目2404).
# An entry whose digest is not here fails. Add a digest only with the owner's permission.
APPROVED_EXCLUSION_DIGESTS = frozenset({
    "7eb80b48046326dc0dc4e891da85f97e58c4d47af68ad5805d153f90d70d6d5d",  # sync-lock-fn
    "583f6b4b16ca46673f78e643cf5ead0695b29eef908f8f30d1c41e76fef84d87",  # spin-raw-lock
    "be7456bb81110ba8bb93fdef23d719b3c6e360ecf9523aef08b43d2b034c0901",  # permit
    "783a36bef7f6b6f4425233742c41c78f64afdb2174de8bec3c7c7ffa65fdf0bb",  # static-locks
    "e23694e498074ea97690bf49a70906cec2514dad56a88ecffeea6f815b2f86b8",  # fsm-control-set-state-data
})

FIX = (
    "直し方：直の spin::Mutex を足さず、crate::kernel::sync::LockCell を使う"
    "（LockCell::new(factory.new_lock(), \"<型>::<フィールド>\", value) で作り、with の閉区間で取る）。"
    "factory が届かない所は SpinLockFactory.new_lock() を渡す。"
    "移せない理由があるときは、一覧（" + EXCLUSIONS_REL + "）に足すのにオーナーの許可が要る。"
)

TOKEN = re.compile(r"(spin::)?\b(MutexGuard|Mutex)\b")
STRING = re.compile(r'"(?:\\.|[^"\\])*"')
SPIN_IMPORT = re.compile(r"\buse\s+spin::(?:Mutex\b|MutexGuard\b|\{[^}]*\bMutex)")


def is_test_path(path: str) -> bool:
    name = path.rsplit("/", 1)[-1]
    return (
        name.endswith("_test.rs")
        or name.endswith("_tests.rs")
        or name == "tests.rs"
        or "/tests/" in path
    )


def code_lines(text: str) -> list[str]:
    """The lines of `text` without string literals and `//` comments, stripped."""
    lines = []
    for line in text.splitlines():
        line = STRING.sub('""', line)
        cut = line.find("//")
        if cut >= 0:
            line = line[:cut]
        lines.append(line.strip())
    return lines


def count_line(line: str, imports_spin: bool) -> int:
    count = 0
    for match in TOKEN.finditer(line):
        if match.group(1):
            count += 1
        elif imports_spin and not line[: match.start()].endswith("::"):
            count += 1
    return count


def count_text(text: str, excluded: set[str]) -> int:
    """Mentions of a direct spin mutex in `text`, skipping the lines in `excluded`."""
    lines = code_lines(text)
    imports_spin = any(SPIN_IMPORT.search(line) for line in lines)
    return sum(count_line(line, imports_spin) for line in lines if line and line not in excluded)


def entry_digest(entry: dict) -> str:
    canonical = json.dumps(entry, sort_keys=True, ensure_ascii=False, separators=(",", ":"))
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def load_json(path: Path) -> dict:
    return json.loads(path.read_text(encoding="utf-8"))


def check_exclusions(root: Path, exclusions: dict, approved: frozenset[str]) -> tuple[list[str], dict[str, set[str]]]:
    """Returns the errors of the exclusion list and the excluded lines per file."""
    errors: list[str] = []
    excluded: dict[str, set[str]] = {}
    seen: set[str] = set()
    for entry in exclusions.get("entries", []):
        name = entry.get("id", "<no id>")
        if name in seen:
            errors.append(f"{EXCLUSIONS_REL}: the entry `{name}` appears twice")
        seen.add(name)
        if entry_digest(entry) not in approved:
            errors.append(
                f"{EXCLUSIONS_REL}: the entry `{name}` is not one the owner approved "
                f"(digest {entry_digest(entry)}). Adding to or widening this list needs the owner's permission. {FIX}"
            )
            continue
        for location in entry.get("locations", []):
            file, line = location["file"], location["line"]
            path = root / file
            if not path.is_file() or line not in code_lines(path.read_text(encoding="utf-8")):
                errors.append(
                    f"{EXCLUSIONS_REL}: the entry `{name}` names a line that {file} no longer has: {line!r}. "
                    "Remove the location (or the entry) from the list."
                )
                continue
            excluded.setdefault(file, set()).add(line)
    return errors, excluded


def kernel_files(root: Path) -> list[str]:
    base = root / KERNEL_SRC
    return sorted(
        path.relative_to(root).as_posix()
        for path in base.rglob("*.rs")
        if not is_test_path(path.relative_to(root).as_posix())
    )


def git(root: Path, *args: str, check: bool = False) -> subprocess.CompletedProcess:
    return subprocess.run(["git", "-C", str(root), *args], check=check, capture_output=True, text=True)


def first_parent(root: Path) -> str | None:
    header = git(root, "cat-file", "commit", "HEAD").stdout
    parents = [line.split()[1] for line in header.split("\n\n", 1)[0].splitlines() if line.startswith("parent ")]
    return parents[0] if parents else None


def resolve_base(root: Path, explicit: str | None) -> str | None:
    pull_request = os.environ.get("GITHUB_EVENT_NAME") == "pull_request"
    for sha in (explicit, first_parent(root) if pull_request else None, os.environ.get("MBT_BASE_SHA")):
        if sha and sha != ZERO_SHA:
            if git(root, "cat-file", "-e", f"{sha}^{{commit}}").returncode != 0:
                git(root, "fetch", "--no-tags", "--depth=1", "origin", sha)
            return sha
    for ref in ("refs/remotes/origin/main", "refs/heads/main"):
        found = git(root, "merge-base", "HEAD", ref)
        if found.returncode == 0:
            return found.stdout.strip()
    return None


def show(root: Path, base: str, path: str) -> str | None:
    shown = git(root, "show", f"{base}:{path}")
    return shown.stdout if shown.returncode == 0 else None


def check(root: Path, base: str | None, approved: frozenset[str]) -> tuple[list[str], list[str], dict[str, int]]:
    """Returns the errors, the notices, and the count per file of the working tree under `root`."""
    baseline = load_json(root / BASELINE_REL).get("files", {})
    exclusions = load_json(root / EXCLUSIONS_REL)
    errors, excluded = check_exclusions(root, exclusions, approved)
    notices: list[str] = []

    base_baseline = None
    if base is not None:
        shown = show(root, base, BASELINE_REL)
        base_baseline = json.loads(shown).get("files", {}) if shown is not None else None
    if base_baseline is not None:
        for file, allowed in sorted(baseline.items()):
            if allowed > base_baseline.get(file, 0):
                errors.append(
                    f"{BASELINE_REL}: the baseline of {file} grows from {base_baseline.get(file, 0)} to {allowed}. "
                    f"The baseline may only go down. {FIX}"
                )

    counts: dict[str, int] = {}
    for file in kernel_files(root):
        count = count_text((root / file).read_text(encoding="utf-8"), excluded.get(file, set()))
        if count:
            counts[file] = count
        allowed = baseline.get(file, 0)
        if base is not None:
            at_base = show(root, base, file)
            base_count = count_text(at_base, excluded.get(file, set())) if at_base is not None else 0
            allowed = min(allowed, base_count)
        if count > allowed:
            errors.append(f"{file}: {count} direct spin::Mutex mention(s), {allowed} allowed. {FIX}")
        elif count < baseline.get(file, 0):
            notices.append(
                f"{file}: {count} direct spin::Mutex mention(s), below the baseline {baseline[file]}; "
                "lower it with `python3 scripts/check_direct_spin_mutex.py --update`."
            )
    for file in sorted(set(baseline) - set(kernel_files(root))):
        notices.append(f"{file}: listed in the baseline but not a non-test kernel file; --update removes it.")
    return errors, notices, counts


def update_baseline(root: Path, counts: dict[str, int]) -> None:
    """Lowers the baseline to the counts of the working tree. It never raises one."""
    path = root / BASELINE_REL
    data = load_json(path)
    old = data.get("files", {})
    data["files"] = {file: min(count, old.get(file, 0)) for file, count in sorted(counts.items()) if min(count, old.get(file, 0))}
    path.write_text(json.dumps(data, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--root", type=Path, default=Path.cwd())
    parser.add_argument("--base", default=None)
    parser.add_argument("--update", action="store_true", help="lower the baseline to the current counts")
    args = parser.parse_args(argv)
    root = args.root.resolve()
    base = resolve_base(root, args.base)
    errors, notices, counts = check(root, base, APPROVED_EXCLUSION_DIGESTS)
    if args.update:
        update_baseline(root, counts)
    for notice in notices:
        print(f"notice: {notice}")
    for error in errors:
        print(f"error: {error}", file=sys.stderr)
    total = sum(counts.values())
    print(
        f"direct spin::Mutex: {total} mention(s) in {len(counts)} file(s), {len(errors)} error(s)"
        + ("" if base else " (no base commit; checked against the baseline only)")
    )
    return 1 if errors else 0


if __name__ == "__main__":
    raise SystemExit(main())
