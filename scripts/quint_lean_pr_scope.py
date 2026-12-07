#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""PR-scoped coverage check for newly added Quint Verify items and Lean theorems.

Checks only items added by the current PR (pull_request diff or each PR commit
in merge_group). Every newly added Quint Verify leaf invariant/transition or
tools/lean/ theorem must be covered by one of:
(1) an existing row in docs/design/quint-lean-coverage.md,
(2) an explicit ``Lean #<issue>：<item>`` line in the PR body or commit message
    referencing an OPEN issue (verified via GitHub GraphQL when check_closed is
    enabled, failing closed with Indeterminate / exit 2 on API errors, matching
    scripts/check_ignored_tests.py),
(3) an explicit ``Lean 対象外：<item>（<reason>）`` line with a non-empty reason,
(4) the one-time grandfather list of PRs that were already open before #1710.

File-body ``#N`` comments are NOT counted.
"""

from __future__ import annotations

import json
import re
from dataclasses import dataclass
from pathlib import Path

from check_ignored_tests import DEFAULT_REPOSITORY, gh_graphql_response, issue_states
from quint_lean_coverage_check import (
    EMPTY_REASONS,
    ITEM_CELL_RE,
    LEAN_THM_RE,
    _extract_detail_rows,
    _extract_sec4_lean_refs,
    strip_lean_comments,
)
from quint_lean_coverage_guard import git

# One-time grandfather list for PRs already open before #1710 (4 of the original
# 13 — #1508, #1806, #1711, #1807 — are already merged). Cleaned up once the
# daily workflow reports all listed PRs are closed.
GRANDFATHERED_OPEN_PRS: frozenset[int] = frozenset(
    {1681, 1716, 1721, 1729, 1738, 1770, 1808, 1811, 1817}
)

LIST_MARKER = r"^\s*(?:[-*+]\s+)?"
LEAN_ISSUE_LINE_RE = re.compile(LIST_MARKER + r"Lean\s+#(\d+)\s*[:：]\s*(.+?)\s*$")
LEAN_EXEMPT_LINE_RE = re.compile(LIST_MARKER + r"Lean\s*対象外\s*[:：]\s*(.+?)\s*$")
EXEMPT_PAREN_RE = re.compile(r"^(.+?)\s*[（(]([^）)]*)[）)]\s*$")
SQUASH_PR_NUM_RE = re.compile(r"\(#(\d+)\)\s*$")
MERGE_PR_NUM_RE = re.compile(r"Merge pull request #(\d+)\b")
ITEM_SPLIT_RE = re.compile(r"[,、・\s]+")


@dataclass(frozen=True)
class CoverageSets:
    qv: set[tuple[str, str]]
    lean: set[tuple[str, str]]


@dataclass(frozen=True)
class DiffUnit:
    old_rev: str
    new_rev: str | None
    context_text: str
    pr_number: int | None
    label: str


@dataclass(frozen=True)
class ExplicitDirectives:
    issue_claims: tuple[tuple[int, str], ...]
    exemptions: tuple[tuple[str, str], ...]
    format_errors: tuple[str, ...]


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
            result[str(data["spec"])] = {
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
        result[str(data["spec"])] = {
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


def _split_item_names(raw: str) -> list[str]:
    return [tok.strip("`") for tok in ITEM_SPLIT_RE.split(raw.strip()) if tok.strip("`")]


def parse_explicit_directives(text: str) -> ExplicitDirectives:
    """Parse ``Lean #<issue>：<items>`` and ``Lean 対象外：<items>（<reason>）`` lines."""
    issue_claims: list[tuple[int, str]] = []
    exemptions: list[tuple[str, str]] = []
    format_errors: list[str] = []
    for raw_line in text.splitlines():
        line = raw_line.strip()
        if m := LEAN_ISSUE_LINE_RE.match(line):
            issue_num = int(m.group(1))
            names = _split_item_names(m.group(2))
            if not names:
                format_errors.append(f"`{line}` に項目名が書かれていない")
            for name in names:
                issue_claims.append((issue_num, name))
        elif m := LEAN_EXEMPT_LINE_RE.match(line):
            body = m.group(1).strip()
            pm = EXEMPT_PAREN_RE.match(body)
            if pm is None:
                format_errors.append(f"`{line}` に理由（`（理由）`）が無い")
                continue
            names = _split_item_names(pm.group(1))
            reason = pm.group(2).strip()
            if not names:
                format_errors.append(f"`{line}` に項目名が書かれていない")
            if reason in EMPTY_REASONS:
                format_errors.append(f"`{line}` の対象外理由が空")
                continue
            for name in names:
                exemptions.append((name, reason))
    return ExplicitDirectives(tuple(issue_claims), tuple(exemptions), tuple(format_errors))


def extract_commit_pr_number(message: str) -> int | None:
    """Extract the PR number from a GitHub squash or merge commit subject."""
    first = message.splitlines()[0] if message.splitlines() else ""
    if m := SQUASH_PR_NUM_RE.search(first):
        return int(m.group(1))
    if m := MERGE_PR_NUM_RE.search(first):
        return int(m.group(1))
    return None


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


def _doc_coverage_sets(doc_path: Path) -> CoverageSets:
    if not doc_path.is_file():
        return CoverageSets(set(), set())
    text = doc_path.read_text(encoding="utf-8")
    qv_set: set[tuple[str, str]] = set()
    for _ln, item_col, _cls, _detail in _extract_detail_rows(text):
        m = ITEM_CELL_RE.match(item_col)
        if m:
            qv_set.add((m.group(2), m.group(1)))
    return CoverageSets(qv_set, _extract_sec4_lean_refs(text))


def _check_unit(
    repo: Path,
    unit: DiffUnit,
    covered: CoverageSets,
    *,
    grandfathered: frozenset[int],
    issue_state_map: dict[int, str | None] | None,
) -> tuple[list[str], int]:
    added = _added_items_in_range(repo, unit.old_rev, unit.new_rev)
    if not added:
        return [], 0
    if unit.pr_number is not None and unit.pr_number in grandfathered:
        return [], len(added)

    directives = parse_explicit_directives(unit.context_text)
    errors = [f"{unit.label}: {msg}" for msg in directives.format_errors]
    added_names = {name for _kind, _path, name in added}

    claimed_by_issue: dict[str, list[int]] = {}
    for issue_num, name in directives.issue_claims:
        if name not in added_names:
            errors.append(f"{unit.label}: `Lean #{issue_num}：{name}` の項目名 `{name}` がこの PR の追加項目に一致しない")
            continue
        if issue_state_map is not None:
            state = issue_state_map.get(issue_num)
            if state is None:
                errors.append(f"{unit.label}: `Lean #{issue_num}：{name}` の #{issue_num} は存在しない")
                continue
            if state != "OPEN":
                errors.append(f"{unit.label}: `Lean #{issue_num}：{name}` の #{issue_num} は閉じている（{state}）")
                continue
        claimed_by_issue.setdefault(name, []).append(issue_num)

    exempt_names: set[str] = set()
    for name, _reason in directives.exemptions:
        if name not in added_names:
            errors.append(f"{unit.label}: `Lean 対象外：{name}` の項目名 `{name}` がこの PR の追加項目に一致しない")
            continue
        exempt_names.add(name)

    for kind, path, name in added:
        in_doc = (path, name) in (covered.lean if kind == "lean_theorem" else covered.qv)
        if in_doc or name in claimed_by_issue or name in exempt_names:
            continue
        errors.append(
            f"{unit.label}: newly added {kind} `{name}` ({path}) needs a coverage-doc row, "
            f"`Lean #<issue>：{name}`, or `Lean 対象外：{name}（理由）`"
        )
    return errors, len(added)


def _collect_units(
    repo: Path, base: str, event: str | None, pr_number: int | None, pr_text: str
) -> list[DiffUnit]:
    if event == "merge_group":
        commits = [
            c
            for c in git(repo, "rev-list", "--first-parent", "--reverse", f"{base}..HEAD", check=False).stdout.splitlines()
            if c.strip()
        ]
        units: list[DiffUnit] = []
        prev = base
        for commit in commits:
            raw_msg = git(repo, "log", "--format=%B", f"{prev}..{commit}", check=False).stdout
            units.append(DiffUnit(prev, commit, raw_msg, extract_commit_pr_number(raw_msg), f"commit {commit[:9]}"))
            prev = commit
        return units
    commit_msgs = git(repo, "log", "--format=%B", f"{base}..HEAD", check=False).stdout
    return [DiffUnit(base, None, f"{commit_msgs}\n{pr_text}", pr_number, f"PR diff ({base[:9]}..HEAD)")]


@dataclass(frozen=True)
class PrScopeOptions:
    event: str | None = None
    pr_number: int | None = None
    pr_text: str = ""
    check_closed: bool = False
    repository: str = DEFAULT_REPOSITORY
    issue_state_map: dict[int, str | None] | None = None
    grandfathered: frozenset[int] = GRANDFATHERED_OPEN_PRS
    graphql_response: object = gh_graphql_response


def check_pr_scope(
    repo: Path,
    base: str,
    doc_path: Path,
    options: PrScopeOptions | None = None,
) -> tuple[list[str], int]:
    """Return (errors, checked_added_count) for items added by this PR or merge_group."""
    opts = options or PrScopeOptions()
    covered = _doc_coverage_sets(doc_path)
    units = _collect_units(repo, base, opts.event, opts.pr_number, opts.pr_text)

    resolved_states = opts.issue_state_map
    if resolved_states is None and opts.check_closed:
        needed_issues = {
            issue_num
            for u in units
            if not (u.pr_number is not None and u.pr_number in opts.grandfathered)
            for issue_num, _name in parse_explicit_directives(u.context_text).issue_claims
        }
        resolved_states = (
            issue_states(opts.graphql_response, opts.repository, needed_issues) if needed_issues else {}
        )

    errors: list[str] = []
    total_added = 0
    for unit in units:
        u_errs, u_count = _check_unit(
            repo,
            unit,
            covered,
            grandfathered=opts.grandfathered,
            issue_state_map=resolved_states,
        )
        errors.extend(u_errs)
        total_added += u_count
    return errors, total_added
