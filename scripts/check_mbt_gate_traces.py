#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Trace-loading and negative-control rules of scripts/check_mbt_gate.py (#2306).

Every registered replay must read a Quint trace (its registered fixture through
`include_str!`/file reads, or `quint_connect`), every MBT test file must read one,
and every spec with a non-negative replay must have a negative-control replay.
Known gaps live in `scripts/mbt-trace-gate-baseline.json`, one row per violation
with the issue that removes it. A violation outside the baseline fails; a row
that no longer matches a violation is reported so the baseline can shrink.
Design: docs/design/mbt-definition-and-gate.md section 7.
"""

from __future__ import annotations

import json
import re
from dataclasses import dataclass
from pathlib import Path

from check_mbt_gate_scan import ReplayEntry, Violation, fail, iter_repo_files, strip_comments, TEST_ATTR_RE

BASELINE_REL = "scripts/mbt-trace-gate-baseline.json"
TRACE_CODES = ("TRACE_NOT_LOADED", "MBT_FILE_WITHOUT_TRACE", "SPEC_WITHOUT_NEGATIVE_CONTROL")
# The baseline only shrinks: its size and issues when #2306 was last rebased onto main at dec18a4b4.
BASELINE_CEILING = 151
BASELINE_ISSUES = frozenset({"#1889", "#1891", "#1893", "#1895", "#1896", "#1898", "#1900", "#1901", "#2175"})
JSON_LITERAL_RE = re.compile(r'"([^"\\\n]*\.json)"')
TRACE_LOADER_RE = re.compile(r"\binclude_str!\s*\(|\bread_to_string\s*\(|\bfs::read\s*\(|\bFile::open\s*\(")
QUINT_CONNECT_RE = re.compile(r"\bquint_connect\b|#\[\s*quint_(?:run|test)\b")
ISSUE_RE = re.compile(r"^#[1-9][0-9]*$")


@dataclass(frozen=True)
class TraceEvidence:
    """What a comment-stripped MBT source shows about reading Quint traces."""

    has_loader: bool
    uses_quint_connect: bool
    json_names: frozenset[str]

    @classmethod
    def of(cls, text: str) -> TraceEvidence:
        clean = strip_comments(text)
        return cls(
            has_loader=bool(TRACE_LOADER_RE.search(clean)),
            uses_quint_connect=bool(QUINT_CONNECT_RE.search(clean)),
            json_names=frozenset(Path(name).name for name in JSON_LITERAL_RE.findall(clean)),
        )

    def reads_any_trace(self) -> bool:
        return self.uses_quint_connect or (self.has_loader and bool(self.json_names))

    def missing_fixtures(self, fixtures: list[str]) -> list[str]:
        if not self.has_loader:
            return list(fixtures)
        return [fixture for fixture in fixtures if Path(fixture).name not in self.json_names]


def registered_fixtures(data: dict) -> list[str]:
    fixture, fixtures = data.get("fixture"), data.get("fixtures")
    if isinstance(fixture, str) and fixture:
        return [fixture]
    if isinstance(fixtures, list):
        return [item for item in fixtures if isinstance(item, str) and item]
    return []


def check_replay_trace_loading(root: Path, replays: dict[str, ReplayEntry], evidence: dict[str, TraceEvidence], violations: list[Violation]) -> None:
    """A replay reads each registered fixture, or reads a trace through quint-connect when it has none."""
    for entry in replays.values():
        source = entry.data.get("source")
        if not isinstance(source, str) or not source or not (root / source).is_file():
            fail(violations, "TRACE_NOT_LOADED", entry.path, "replay has no MBT source that reads a Quint trace")
            continue
        found = evidence[source]
        fixtures = registered_fixtures(entry.data)
        if fixtures:
            missing = found.missing_fixtures(fixtures)
            if missing:
                fail(violations, "TRACE_NOT_LOADED", entry.path, f"`{source}` does not load registered fixture(s) {missing}")
        elif not found.reads_any_trace():
            fail(violations, "TRACE_NOT_LOADED", entry.path, f"`{source}` reads neither a trace fixture nor quint-connect traces")


def mbt_test_files(root: Path) -> list[str]:
    """Return `*mbt*.rs` / `*_replay_test.rs` files with a test attribute, as check_unregistered_mbt_files sees them."""
    found: list[str] = []
    for base_name in ("crates", "tools"):
        base_dir = root / base_name
        if not base_dir.is_dir():
            continue
        for rs_path in iter_repo_files(base_dir, ".rs"):
            rel = rs_path.relative_to(root).as_posix()
            name = rs_path.name.lower()
            if rel.startswith("tools/syn-check/tests/ui/") or ("mbt" not in name and not name.endswith("_replay_test.rs")):
                continue
            if TEST_ATTR_RE.search(strip_comments(rs_path.read_text(encoding="utf-8"))):
                found.append(rel)
    return found


def check_mbt_files_read_traces(evidence: dict[str, TraceEvidence], mbt_files: list[str], violations: list[Violation]) -> None:
    for rel in mbt_files:
        if not evidence[rel].reads_any_trace():
            fail(violations, "MBT_FILE_WITHOUT_TRACE", rel, "MBT test file reads no Quint trace (fixture JSON or quint-connect)")


def check_specs_have_negative_controls(replays: dict[str, ReplayEntry], violations: list[Violation]) -> None:
    """A spec with a non-negative replay needs a replay of its own with `role: negative`.

    Being named in `negative_controls` does not count: a positive replay could name itself.
    """
    negatives = {rid for rid, entry in replays.items() if entry.data.get("role") == "negative"}
    by_spec: dict[str, list[str]] = {}
    for rid, entry in replays.items():
        spec = entry.data.get("spec")
        if isinstance(spec, str) and spec:
            by_spec.setdefault(spec, []).append(rid)
    for spec, ids in sorted(by_spec.items()):
        if any(rid not in negatives for rid in ids) and not any(rid in negatives for rid in ids):
            fail(violations, "SPEC_WITHOUT_NEGATIVE_CONTROL", spec, f"no negative-control replay among {sorted(ids)}")


def load_baseline(root: Path, violations: list[Violation]) -> set[tuple[str, str]]:
    """Read `(code, path)` keys from the baseline; a row without a tracking issue is itself a violation."""
    path = root / BASELINE_REL
    if not path.is_file():
        return set()
    try:
        rows = json.loads(path.read_text(encoding="utf-8"))
    except json.JSONDecodeError as error:
        fail(violations, "INVALID_TRACE_BASELINE", BASELINE_REL, f"invalid JSON: {error}")
        return set()
    keys: set[tuple[str, str]] = set()
    for row in rows if isinstance(rows, list) else [None]:
        if not (isinstance(row, dict) and row.get("code") in TRACE_CODES and isinstance(row.get("path"), str)
                and isinstance(row.get("issue"), str) and ISSUE_RE.match(row["issue"])):
            fail(violations, "INVALID_TRACE_BASELINE", BASELINE_REL, f"row needs a known `code`, `path`, and `issue` like `#2294`: {row!r}")
            continue
        if row["issue"] not in BASELINE_ISSUES:
            fail(violations, "INVALID_TRACE_BASELINE", BASELINE_REL, f"issue {row['issue']} is not one the baseline was created with")
        keys.add((row["code"], row["path"]))
    if isinstance(rows, list) and len(rows) > BASELINE_CEILING:
        fail(violations, "INVALID_TRACE_BASELINE", BASELINE_REL, f"{len(rows)} rows exceed the ceiling {BASELINE_CEILING}; fix the violation instead")
    return keys


def check_trace_rules(root: Path, replays: dict[str, ReplayEntry]) -> tuple[list[Violation], list[str]]:
    """Return `(violations outside the baseline, stale baseline keys)`."""
    found: list[Violation] = []
    mbt_files = mbt_test_files(root)
    sources = {entry.data["source"] for entry in replays.values() if isinstance(entry.data.get("source"), str)}
    evidence = {
        rel: TraceEvidence.of((root / rel).read_text(encoding="utf-8"))
        for rel in sorted(sources | set(mbt_files))
        if rel and (root / rel).is_file()
    }
    check_replay_trace_loading(root, replays, evidence, found)
    check_mbt_files_read_traces(evidence, mbt_files, found)
    check_specs_have_negative_controls(replays, found)
    baseline_problems: list[Violation] = []
    baseline = load_baseline(root, baseline_problems)
    current = {(v.code, v.path) for v in found}
    stale = sorted(f"{code} {path}" for code, path in baseline - current)
    return baseline_problems + [v for v in found if (v.code, v.path) not in baseline], stale
