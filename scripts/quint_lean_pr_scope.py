#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""PR-scoped coverage check for newly added Quint Verify items and Lean theorems.

Checks only items added by the current PR (pull_request diff or each PR commit
in merge_group) so concurrent PRs landing on main never break unrelated PRs.
Each newly added Quint Verify invariant/transition or Lean theorem must either:
(1) already appear in docs/design/quint-lean-coverage.md, or
(2) reference a tracking issue (#N or GitHub issue URL) in the PR/commit or file.
"""

from __future__ import annotations

import json
import re
from pathlib import Path

from quint_lean_coverage_check import (
    ISSUE_URL_RE,
    ITEM_CELL_RE,
    LEAN_THM_RE,
    _extract_detail_rows,
    _extract_sec4_lean_refs,
    strip_lean_comments,
)
from quint_lean_coverage_guard import git

HASH_ISSUE_RE = re.compile(r"(?<![A-Za-z0-9_])#(\d+)\b")
SQUASH_PR_SUFFIX_RE = re.compile(r"\s*\(#\d+\)\s*$")


def _read_at(repo: Path, rev: str | None, rel: str) -> str | None:
    if rev is None:
        target = repo / rel
        return target.read_text(encoding="utf-8") if target.is_file() else None
    res = git(repo, "show", f"{rev}:{rel}", check=False)
    return res.stdout if res.returncode == 0 else None


def _qv_map_at(repo: Path, rev: str | None) -> dict[str, dict[str, str]]:
    result: dict[str, dict[str, str]] = {}
    if rev is None:
        qv_dir = repo / "quint-verify"
        if not qv_dir.is_dir():
            return result
        for cfg in sorted(qv_dir.glob("*.json")):
            data = json.loads(cfg.read_text(encoding="utf-8"))
            spec = str(data["spec"])
            result[spec] = {
                "main": str(data["main"]),
                "invariant": str(data["invariant"]),
                "_file": f"quint-verify/{cfg.name}",
            }
        return result
    ls = git(repo, "ls-tree", "--name-only", "-r", rev, "--", "quint-verify", check=False)
    if ls.returncode != 0:
        return result
    for rel in sorted(ls.stdout.splitlines()):
        if not rel.endswith(".json"):
            continue
        raw = _read_at(repo, rev, rel)
        if raw is None:
            continue
        data = json.loads(raw)
        spec = str(data["spec"])
        result[spec] = {
            "main": str(data["main"]),
            "invariant": str(data["invariant"]),
            "_file": rel,
        }
    return result


def _qv_items_for_spec(
    repo: Path, rev: str | None, spec_path: str, cfg: dict[str, str]
) -> tuple[set[str], set[str]]:
    from quint_lean_inventory import classify_actions, extract_module_invariants, parse_qnt_text

    raw = _read_at(repo, rev, spec_path)
    if raw is None:
        return set(), set()
    mods = parse_qnt_text(raw)
    target_mods = [m for m in mods if m.name == cfg["main"]]
    invs: set[str] = set()
    acts: set[str] = set()
    for mod in target_mods:
        m_invs, _temps = extract_module_invariants(mod, cfg["invariant"])
        invs.update(item.name for item in m_invs)
        acts.update(a.name for a in classify_actions(mod) if a.role == "transition")
    return invs, acts


def _lean_theorems_at(repo: Path, rev: str | None, lean_path: str) -> set[str]:
    raw = _read_at(repo, rev, lean_path)
    if raw is None:
        return set()
    cleaned = strip_lean_comments(raw)
    return {m.group(1) for line in cleaned.splitlines() if (m := LEAN_THM_RE.match(line))}


def _has_issue_ref(text: str, *, exclude_pr: int | None = None) -> bool:
    for m in ISSUE_URL_RE.finditer(text):
        num = int(m.group(2))
        if exclude_pr is None or num != exclude_pr:
            return True
    for m in HASH_ISSUE_RE.finditer(text):
        num = int(m.group(1))
        if exclude_pr is None or num != exclude_pr:
            return True
    return False


def _strip_squash_pr_suffix(message: str) -> str:
    """Strip a single trailing `(#PR)` from the commit subject on merge_group."""
    lines = message.splitlines()
    if not lines:
        return message
    lines[0] = SQUASH_PR_SUFFIX_RE.sub("", lines[0])
    return "\n".join(lines)


def _changed_paths(repo: Path, old_rev: str, new_rev: str | None) -> set[str]:
    if new_rev is None:
        paths: set[str] = set()
        for extra in ((), ("--cached",)):
            res = git(repo, "diff", "--name-only", *extra, old_rev, check=False)
            paths.update(p for p in res.stdout.splitlines() if p)
        untracked = git(repo, "ls-files", "--others", "--exclude-standard", check=False)
        paths.update(p for p in untracked.stdout.splitlines() if p)
        return paths
    res = git(repo, "diff", "--name-only", old_rev, new_rev, check=False)
    return {p for p in res.stdout.splitlines() if p}


def _added_items_in_range(
    repo: Path, old_rev: str, new_rev: str | None
) -> list[tuple[str, str, str]]:
    changed = _changed_paths(repo, old_rev, new_rev)
    if not changed:
        return []
    added: list[tuple[str, str, str]] = []
    qv_old = _qv_map_at(repo, old_rev)
    qv_new = _qv_map_at(repo, new_rev)
    candidates = sorted(
        spec
        for spec, cfg in qv_new.items()
        if spec in changed or cfg["_file"] in changed or spec not in qv_old
    )
    for spec in candidates:
        new_invs, new_acts = _qv_items_for_spec(repo, new_rev, spec, qv_new[spec])
        old_invs, old_acts = (
            _qv_items_for_spec(repo, old_rev, spec, qv_old[spec])
            if spec in qv_old
            else (set(), set())
        )
        for name in sorted(new_invs - old_invs):
            added.append(("qv_invariant", spec, name))
        for name in sorted(new_acts - old_acts):
            added.append(("qv_transition", spec, name))

    lean_files = sorted(p for p in changed if p.startswith("tools/lean/") and p.endswith(".lean"))
    for lf in lean_files:
        new_thms = _lean_theorems_at(repo, new_rev, lf)
        old_thms = _lean_theorems_at(repo, old_rev, lf)
        for name in sorted(new_thms - old_thms):
            added.append(("lean_theorem", lf, name))
    return added


def _doc_coverage_sets(doc_path: Path) -> tuple[set[tuple[str, str]], set[tuple[str, str]]]:
    if not doc_path.is_file():
        return set(), set()
    text = doc_path.read_text(encoding="utf-8")
    qv_set: set[tuple[str, str]] = set()
    for _ln, item_col, _cls, _detail in _extract_detail_rows(text):
        m = ITEM_CELL_RE.match(item_col)
        if m:
            qv_set.add((m.group(2), m.group(1)))
    return qv_set, _extract_sec4_lean_refs(text)


def _check_unit(
    repo: Path,
    old_rev: str,
    new_rev: str | None,
    context_text: str,
    exclude_pr: int | None,
    qv_covered: set[tuple[str, str]],
    lean_covered: set[tuple[str, str]],
    label: str,
) -> list[str]:
    added = _added_items_in_range(repo, old_rev, new_rev)
    if not added:
        return []
    context_has_issue = _has_issue_ref(context_text, exclude_pr=exclude_pr)
    file_issue_cache: dict[str, bool] = {}
    errors: list[str] = []
    for kind, path, name in added:
        covered_in_doc = (
            (path, name) in lean_covered
            if kind == "lean_theorem"
            else (path, name) in qv_covered
        )
        if covered_in_doc or context_has_issue:
            continue
        if path not in file_issue_cache:
            file_issue_cache[path] = _has_issue_ref(
                _read_at(repo, new_rev, path) or "", exclude_pr=exclude_pr
            )
        if file_issue_cache[path]:
            continue
        errors.append(
            f"{label}: newly added {kind} `{name}` ({path}) has neither a row in coverage doc nor a tracking issue (#N)"
        )
    return errors


def check_pr_scope(
    repo: Path,
    base: str,
    doc_path: Path,
    *,
    event: str | None = None,
    pr_number: int | None = None,
    pr_text: str = "",
) -> tuple[list[str], int]:
    """Return (errors, checked_added_count) for items added by this PR or merge_group."""
    qv_covered, lean_covered = _doc_coverage_sets(doc_path)
    if event == "merge_group":
        commits = [
            c
            for c in git(repo, "rev-list", "--first-parent", "--reverse", f"{base}..HEAD", check=False).stdout.splitlines()
            if c.strip()
        ]
        errors: list[str] = []
        total_added = 0
        prev = base
        for commit in commits:
            raw_msg = git(repo, "log", "--format=%B", f"{prev}..{commit}", check=False).stdout
            msg = _strip_squash_pr_suffix(raw_msg)
            added = _added_items_in_range(repo, prev, commit)
            total_added += len(added)
            errors.extend(
                _check_unit(repo, prev, commit, msg, None, qv_covered, lean_covered, f"commit {commit[:9]}")
            )
            prev = commit
        return errors, total_added

    commit_msgs = git(repo, "log", "--format=%B", f"{base}..HEAD", check=False).stdout
    context_text = f"{commit_msgs}\n{pr_text}"
    added = _added_items_in_range(repo, base, None)
    errors = _check_unit(
        repo, base, None, context_text, pr_number, qv_covered, lean_covered, f"PR diff ({base[:9]}..HEAD)"
    )
    return errors, len(added)
