#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Fail when a change adds `.size()` calls reachable from `invariant` in `.qnt` specs (#1834).

In Apalache (SMT verification), set cardinality `.size()` inside invariants
frequently causes 60-second CI timeouts (#1834, #1577, #1602). Existing specs
already contain some `.size()` calls, so this check is strictly incremental:
it compares each changed `.qnt` file against its merge-base with `origin/main`
(or `--base`) and fails only when the count of `.size()` calls reachable from
`val invariant` increases.

Usage:
    python3 scripts/check_quint_invariants.py [--root DIR] [--base REF] [--head REF]
"""

from __future__ import annotations

import argparse
import os
import re
import subprocess
import sys
from collections import deque
from dataclasses import dataclass
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
DECL_START_RE = re.compile(
    r"^(?P<indent>[ \t]*)(?:pure\s+)?(?P<kind>val|def|action|run|var|type|const|assume|module|import|export)\s+(?P<name>[A-Za-z_][A-Za-z0-9_]*)\b"
)
SIZE_CALL_RE = re.compile(r"\.size\s*\(\s*\)")
IDENT_RE = re.compile(r"\b[A-Za-z_][A-Za-z0-9_]*\b")
STRING_OR_COMMENT_RE = re.compile(
    r"//[^\n]*|/\*.*?\*/|\"(?:\\.|[^\"\\])*\"",
    re.DOTALL,
)


@dataclass(frozen=True)
class SizeHit:
    decl: str
    line: int


@dataclass(frozen=True)
class Violation:
    path: str
    before: int
    after: int
    hits: tuple[SizeHit, ...]

    def message(self) -> str:
        places = ", ".join(f"{hit.decl}:{hit.line}" for hit in self.hits[:5])
        if len(self.hits) > 5:
            places += f" ほか {len(self.hits) - 5} 件"
        return (
            f"error: {self.path}: invariant から到達する .size() が {self.before} 件から {self.after} 件に増えている"
            f"（該当: {places}）。Apalache の不変条件で集合の濃度 .size() を使うと 60 秒上限で時間切れしやすい（#1834）。"
            "整数カウンタ変数（例: clearedCount）か forall/exists に置き換えること"
        )


def strip_comments_and_strings(text: str) -> str:
    """Replace comments and string literals with spaces while preserving newlines."""
    def replacer(match: re.Match[str]) -> str:
        return re.sub(r"[^\n]", " ", match.group(0))

    return STRING_OR_COMMENT_RE.sub(replacer, text)


def parse_declarations(text: str) -> dict[str, tuple[int, str]]:
    """Extract `val` and `def` declarations as `{name: (start_line, body_text)}`."""
    cleaned = strip_comments_and_strings(text)
    lines = cleaned.splitlines()
    starts: list[tuple[int, str, str]] = []
    for index, line in enumerate(lines):
        match = DECL_START_RE.match(line)
        if match and len(match.group("indent")) <= 2:
            starts.append((index, match.group("kind"), match.group("name")))
    decls: dict[str, tuple[int, str]] = {}
    for pos, (start_idx, kind, name) in enumerate(starts):
        end_idx = starts[pos + 1][0] if pos + 1 < len(starts) else len(lines)
        if kind in ("val", "def"):
            body = "\n".join(lines[start_idx:end_idx])
            decls[name] = (start_idx + 1, body)
    return decls


def invariant_size_hits(text: str) -> list[SizeHit]:
    """Return all `.size()` occurrences reachable from `val invariant` in `text`."""
    decls = parse_declarations(text)
    if "invariant" not in decls:
        return []
    reachable: list[str] = []
    visited = {"invariant"}
    queue: deque[str] = deque(["invariant"])
    while queue:
        current = queue.popleft()
        reachable.append(current)
        _, body = decls[current]
        for ident in IDENT_RE.findall(body):
            if ident in decls and ident not in visited:
                visited.add(ident)
                queue.append(ident)
    hits: list[SizeHit] = []
    for name in reachable:
        start_line, body = decls[name]
        for match in SIZE_CALL_RE.finditer(body):
            line = start_line + body.count("\n", 0, match.start())
            hits.append(SizeHit(name, line))
    return hits


def git_run(root: Path, *args: str) -> subprocess.CompletedProcess[bytes]:
    return subprocess.run(["git", "-C", str(root), *args], capture_output=True)


def resolve_base(root: Path, explicit_base: str | None, head_ref: str) -> str | None:
    if explicit_base:
        return explicit_base
    for candidate in ("refs/remotes/origin/main", "refs/heads/main"):
        result = git_run(root, "merge-base", head_ref, candidate)
        if result.returncode == 0:
            return result.stdout.strip().decode("ascii")
    result = git_run(root, "rev-parse", "--verify", f"{head_ref}^")
    if result.returncode == 0:
        return result.stdout.strip().decode("ascii")
    return None


def changed_qnt_files(root: Path, base: str, head_ref: str | None) -> list[str]:
    if head_ref is not None:
        out = git_run(root, "diff", "--name-only", "-z", "--diff-filter=AM", f"{base}..{head_ref}", "--", "*.qnt")
        if out.returncode != 0:
            return []
        return sorted(set(os.fsdecode(out.stdout).split("\0")) - {""})
    working = git_run(root, "diff", "--name-only", "-z", "--diff-filter=AM", base, "--", "*.qnt").stdout
    staged = git_run(root, "diff", "--name-only", "-z", "--diff-filter=AM", "--cached", base, "--", "*.qnt").stdout
    untracked = git_run(root, "ls-files", "-z", "--others", "--exclude-standard", "--", "*.qnt").stdout
    return sorted(set(os.fsdecode(working + staged + untracked).split("\0")) - {""})


def file_at_ref(root: Path, ref: str, path: str) -> str:
    out = git_run(root, "show", f"{ref}:{path}")
    return out.stdout.decode("utf-8", errors="replace") if out.returncode == 0 else ""


def check_diff(root: Path, base: str | None = None, head_ref: str | None = None) -> tuple[list[Violation], int]:
    """Compare changed `.qnt` files against `base` and return `(violations, checked_count)`."""
    effective_base = resolve_base(root, base, head_ref or "HEAD")
    if not effective_base:
        return [], 0
    files = changed_qnt_files(root, effective_base, head_ref)
    violations: list[Violation] = []
    for rel in files:
        before_text = file_at_ref(root, effective_base, rel)
        if head_ref is not None:
            after_text = file_at_ref(root, head_ref, rel)
        else:
            full = root / rel
            if not full.is_file():
                continue
            after_text = full.read_text(encoding="utf-8", errors="replace")
        before_hits = invariant_size_hits(before_text)
        after_hits = invariant_size_hits(after_text)
        if len(after_hits) > len(before_hits):
            violations.append(Violation(rel, len(before_hits), len(after_hits), tuple(after_hits)))
    return violations, len(files)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--root", type=Path, default=ROOT)
    parser.add_argument("--base", default=None)
    parser.add_argument("--head", default=None)
    args = parser.parse_args(argv)
    violations, checked = check_diff(args.root, base=args.base, head_ref=args.head)
    for violation in violations:
        print(violation.message(), file=sys.stderr)
    if violations:
        print(f"quint invariants: {len(violations)} spec(s) added .size() in invariant", file=sys.stderr)
        return 1
    print(f"quint invariants: OK (checked {checked} changed spec(s))")
    return 0


if __name__ == "__main__":
    sys.exit(main())
