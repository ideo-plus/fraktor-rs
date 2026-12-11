#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Trace-loading and negative-control rules of scripts/check_mbt_gate.py (#2306).

Every registered replay must read a Quint trace (its registered fixture as the
argument of an `include_str!`/file read reachable from its test, or
`quint_connect`), every MBT test file must read one, and every spec with a non-negative replay must have a negative-control replay.
Known gaps live in `scripts/mbt-trace-gate-baseline.json`, one row per violation
with the issue that removes it. A violation outside the baseline fails; a row
that no longer matches a violation is reported so the baseline can shrink, and
a row whose key the base commit's baseline lacks fails.
Design: docs/design/mbt-definition-and-gate.md section 7.
"""

from __future__ import annotations

import json
import re
from pathlib import Path

from check_direct_spin_mutex import _git_show_text, detect_base_ref
from bug_pr_mbt_routes import rust_identifier, rust_tokens
from check_mbt_gate_negative import ReplaySource, RustPath, fixture_paths, fixture_references, read_paths
from check_mbt_gate_scan import ReplayEntry, Violation, fail, iter_repo_files, strip_comments, TEST_ATTR_RE

BASELINE_REL = "scripts/mbt-trace-gate-baseline.json"
TRACE_CODES = ("TRACE_NOT_LOADED", "MBT_FILE_WITHOUT_TRACE", "SPEC_WITHOUT_NEGATIVE_CONTROL")
# The baseline only shrinks: its size and issues when #2306 was last rebased onto main at dec18a4b4.
BASELINE_CEILING = 151
BASELINE_ISSUES = frozenset({"#1889", "#1891", "#1893", "#1895", "#1896", "#1898", "#1900", "#1901", "#2175"})
QUINT_ATTRIBUTES = frozenset({"quint_run", "quint_test"})
ISSUE_RE = re.compile(r"^#[1-9][0-9]*$")


class TraceSource:
    """An MBT source parsed with the negative-control reader, so a fixture counts only as a read argument."""

    def __init__(self, text: str) -> None:
        self.parsed = ReplaySource.parse(text)
        self.has_quint_attribute = has_quint_attribute(list(rust_tokens(text)))

    def all_items(self) -> dict[RustPath, list[str]]:
        return {**self.parsed.constants, **{path: function.body for path, function in self.parsed.functions.items()}}

    def reads_trace(self, bodies: dict[RustPath, list[str]], calls_quint: bool) -> bool:
        """A `#[quint_run]`/`#[quint_test]` test, a quint-connect runner call, or a `.json` read in `bodies`."""
        reads = (value for path, body in bodies.items() for value, _ in read_paths(self.parsed, path[:-1], body))
        return self.has_quint_attribute or calls_quint or any(value.suffix == ".json" for value in reads)

    def reads_any_trace(self) -> bool:
        calls_quint = any(self.parsed.reachable(path)[1] for path in self.parsed.functions)
        return self.reads_trace(self.all_items(), calls_quint)

    def test_reads_trace(self, entry: ReplayEntry) -> bool:
        """The registered test (or the whole file when it is unresolved) reads a trace."""
        test = entry.data.get("test")
        path = self.parsed.test_path(test) if isinstance(test, str) and test else None
        return self.reads_trace(*self.parsed.reachable(path)) if path else self.reads_any_trace()

    def unread_fixtures(self, entry: ReplayEntry) -> list[str]:
        """Registered fixtures that the registered test (or the whole file when it is unresolved) never reads."""
        test = entry.data.get("test")
        path = self.parsed.test_path(test) if isinstance(test, str) and test else None
        bodies = self.parsed.reachable(path)[0] if path else self.all_items()
        return sorted(str(missing) for missing in fixture_paths(entry) - fixture_references(entry, self.parsed, bodies))


def has_quint_attribute(tokens: list[str]) -> bool:
    """A `#[quint_run(...)]` or `#[quint_test(...)]` attribute, possibly path-qualified; string tokens never match."""
    for index in range(len(tokens) - 2):
        if tokens[index:index + 2] == ["#", "["]:
            end = next((i for i in range(index + 2, len(tokens)) if tokens[i] in {"(", "]"}), len(tokens))
            if end > index + 2 and rust_identifier(tokens[end - 1]) in QUINT_ATTRIBUTES:
                return True
    return False


def check_replay_trace_loading(root: Path, replays: dict[str, ReplayEntry], evidence: dict[str, TraceSource], violations: list[Violation]) -> None:
    """A replay reads each registered fixture, or reads a trace through quint-connect when it has none."""
    for entry in replays.values():
        source = entry.data.get("source")
        if not isinstance(source, str) or not source or not (root / source).is_file():
            fail(violations, "TRACE_NOT_LOADED", entry.path, "replay has no MBT source that reads a Quint trace")
            continue
        found = evidence[source]
        if fixture_paths(entry):
            missing = found.unread_fixtures(entry)
            if missing:
                fail(violations, "TRACE_NOT_LOADED", entry.path, f"`{source}` does not load registered fixture(s) {missing}")
        elif not found.test_reads_trace(entry):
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


def check_mbt_files_read_traces(evidence: dict[str, TraceSource], mbt_files: list[str], violations: list[Violation]) -> None:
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


def base_baseline_keys(root: Path, base_ref: str | None) -> set[tuple[str, str]] | None:
    """Keys of the baseline at the base commit, or None when the base has no baseline yet."""
    text = _git_show_text(root, base_ref, BASELINE_REL) if base_ref else None
    try:
        rows = json.loads(text) if text is not None else None
    except json.JSONDecodeError:
        return None
    if not isinstance(rows, list):
        return None
    return {(row.get("code"), row.get("path")) for row in rows if isinstance(row, dict)}


def load_baseline(root: Path, violations: list[Violation], base_keys: set[tuple[str, str]] | None) -> set[tuple[str, str]]:
    """Read `(code, path)` keys from the baseline; a row without a tracking issue, or new since the base, is itself a violation."""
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
        key = (row["code"], row["path"])
        if base_keys is not None and key not in base_keys:
            fail(violations, "INVALID_TRACE_BASELINE", BASELINE_REL, f"row {row['code']} {row['path']} is not in the base baseline; fix the violation instead")
            continue
        keys.add(key)
    if isinstance(rows, list) and len(rows) > BASELINE_CEILING:
        fail(violations, "INVALID_TRACE_BASELINE", BASELINE_REL, f"{len(rows)} rows exceed the ceiling {BASELINE_CEILING}; fix the violation instead")
    return keys


def check_trace_rules(
    root: Path, replays: dict[str, ReplayEntry], base_ref: str | None = None,
) -> tuple[list[Violation], list[str]]:
    """Return `(violations outside the baseline, stale baseline keys)`; the baseline may only lose keys against `base_ref`."""
    found: list[Violation] = []
    mbt_files = mbt_test_files(root)
    sources = {entry.data["source"] for entry in replays.values() if isinstance(entry.data.get("source"), str)}
    evidence = {
        rel: TraceSource((root / rel).read_text(encoding="utf-8"))
        for rel in sorted(sources | set(mbt_files))
        if rel and (root / rel).is_file()
    }
    check_replay_trace_loading(root, replays, evidence, found)
    check_mbt_files_read_traces(evidence, mbt_files, found)
    check_specs_have_negative_controls(replays, found)
    baseline_problems: list[Violation] = []
    baseline = load_baseline(root, baseline_problems, base_baseline_keys(root, base_ref or detect_base_ref(root, None)))
    current = {(v.code, v.path) for v in found}
    stale = sorted(f"{code} {path}" for code, path in baseline - current)
    return baseline_problems + [v for v in found if (v.code, v.path) not in baseline], stale
