#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Daily full-repo Quint→Lean coverage check, Lean-exempt tally, and issue upserter.

Runs on .github/workflows/quint-lean-coverage.yml (daily):
(1) Full coverage + P-baseline ratchet check (scripts/quint_lean_coverage_check.py).
(2) Stale-exemption check: fails if all PRs in GRANDFATHERED_OPEN_PRS are closed
    so the temporary list is emptied promptly (kept out of per-PR / merge_group).
(3) Collects candidate originating PRs for drifted files and all `Lean 対象外：`
    lines merged since the coverage doc's baseline commit.
(4) On failure with --upsert-issue, creates or updates a single open GitHub issue.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import subprocess
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from bug_pr_mbt_github import Indeterminate  # noqa: E402
from check_ignored_tests import DEFAULT_REPOSITORY, gh_graphql_response, issue_states  # noqa: E402
from quint_lean_coverage_check import check_coverage_doc  # noqa: E402
from quint_lean_coverage_guard import COVERAGE_DOC, git  # noqa: E402
from quint_lean_inventory import build_inventory  # noqa: E402
from quint_lean_pr_scope import GRANDFATHERED_OPEN_PRS, parse_explicit_directives  # noqa: E402

ROOT = Path(__file__).resolve().parents[1]
DAILY_ISSUE_TITLE = "ci(lean): Quint→Lean 対応表の定時検査で差分・ラチェット超過を検出"
BASE_COMMIT_RE = re.compile(r"基準コミット：`origin/main`（`([0-9a-f]+)`）")
FILE_PATH_RE = re.compile(r"(crates/[^: )`]+\.qnt|tools/lean/[^: )`]+\.lean)")


def check_stale_grandfathered(
    grandfathered: frozenset[int],
    repository: str,
    *,
    state_map: dict[int, str | None] | None = None,
    graphql_response=gh_graphql_response,
) -> tuple[list[str], dict[int, str | None]]:
    """Fail when all PRs in GRANDFATHERED_OPEN_PRS are closed so the list is cleared."""
    if not grandfathered:
        return [], {}
    states = (
        state_map
        if state_map is not None
        else issue_states(graphql_response, repository, set(grandfathered))
    )
    still_open = sorted(n for n in grandfathered if states.get(n) == "OPEN")
    if not still_open:
        nums = ", ".join(f"#{n}" for n in sorted(grandfathered))
        return [
            f"一時除外リスト GRANDFATHERED_OPEN_PRS（{nums}）の PR がすべて閉じた。scripts/quint_lean_pr_scope.py の一覧を空にしてください"
        ], states
    return [], states


def collect_exempt_lines_since(repo: Path, doc_path: Path) -> list[tuple[str, str, str, str]]:
    """Collect (commit_sha, subject, item_name, reason) for `Lean 対象外：` lines since doc baseline."""
    rev_range = None
    if doc_path.is_file():
        m = BASE_COMMIT_RE.search(doc_path.read_text(encoding="utf-8"))
        if m and git(repo, "cat-file", "-e", f"{m.group(1)}^{{commit}}", check=False).returncode == 0:
            rev_range = f"{m.group(1)}..HEAD"
    args = ["log", "--format=%h%x1f%s%x1f%B%x1e"]
    args.append(rev_range if rev_range else "--since=30 days ago")
    out = git(repo, *args, check=False).stdout
    entries: list[tuple[str, str, str, str]] = []
    for rec in out.split("\x1e"):
        rec = rec.strip()
        if not rec or "\x1f" not in rec:
            continue
        parts = rec.split("\x1f", 2)
        if len(parts) < 3:
            continue
        sha, subj, body = parts
        for item, reason in parse_explicit_directives(body).exemptions:
            entries.append((sha, subj, item, reason))
    return entries


def collect_candidate_commits(repo: Path, errors: list[str]) -> list[tuple[str, str]]:
    """Return (path, latest commit line) for each .qnt/.lean path mentioned in errors."""
    paths = sorted({m.group(1) for err in errors for m in FILE_PATH_RE.finditer(err)})
    out: list[tuple[str, str]] = []
    for path in paths:
        line = git(repo, "log", "-n", "1", "--format=%h %s", "--", path, check=False).stdout.strip()
        out.append((path, line or "(履歴なし)"))
    return out


def render_report(
    head_sha: str,
    errors: list[str],
    warnings: list[str],
    candidates: list[tuple[str, str]],
    exempts: list[tuple[str, str, str, str]],
    gf_states: dict[int, str | None],
) -> str:
    lines = [
        "## Quint→Lean 対応表の毎日定時検査（#1701）",
        "",
        f"- 基準コミット: `{head_sha}`",
        f"- 結果: {'**FAIL**' if errors else '**PASS**'}（エラー {len(errors)} 件・警告 {len(warnings)} 件）",
        "",
    ]
    if errors:
        lines.extend(["### 検出されたエラー", "", "```text", *errors[:80], "```", ""])
        if len(errors) > 80:
            lines.append(f"（ほか {len(errors) - 80} 件省略）\n")
    if warnings:
        lines.extend(["### 警告", "", *[f"- {w}" for w in warnings], ""])
    if candidates:
        lines.extend(["### 差分の起点 PR 候補（6.4 手順）", ""])
        lines.extend(f"- `{p}`: {c}" for p, c in candidates)
        lines.append("")
    if gf_states:
        open_nums = [f"#{n}" for n, st in sorted(gf_states.items()) if st == "OPEN"]
        closed_nums = [f"#{n}({st or 'NONE'})" for n, st in sorted(gf_states.items()) if st != "OPEN"]
        lines.extend([
            "### 一時除外リスト（`GRANDFATHERED_OPEN_PRS`）の状態",
            "",
            f"- OPEN: {', '.join(open_nums) if open_nums else 'なし（一覧を空にする）'}",
            f"- CLOSED/MERGED: {', '.join(closed_nums) if closed_nums else 'なし'}",
            "",
        ])
    lines.extend([f"### `Lean 対象外` の行一覧（計 {len(exempts)} 件）", ""])
    if exempts:
        lines.extend(["| コミット | 項目名 | 理由 | PR / コミット題 |", "|---|---|---|---|"])
        for sha, subj, item, reason in exempts:
            lines.append(f"| `{sha}` | `{item}` | {reason} | {subj} |")
    else:
        lines.append("- （該当なし）")
    lines.append("")
    return "\n".join(lines)


def upsert_daily_issue(repository: str, body: str, *, run_cmd=subprocess.run) -> str:
    """Create or update the single open daily tracking issue via title search."""
    listed = run_cmd(
        [
            "gh",
            "issue",
            "list",
            "--repo",
            repository,
            "--state",
            "open",
            "--search",
            f'in:title "{DAILY_ISSUE_TITLE}"',
            "--limit",
            "20",
            "--json",
            "number,title",
        ],
        check=True,
        capture_output=True,
        text=True,
    ).stdout
    existing = next((i["number"] for i in json.loads(listed) if i["title"] == DAILY_ISSUE_TITLE), None)
    if existing is not None:
        run_cmd(
            ["gh", "issue", "edit", str(existing), "--repo", repository, "--body-file", "-"],
            input=body,
            text=True,
            check=True,
            capture_output=True,
        )
        return f"updated #{existing}"
    out = run_cmd(
        ["gh", "issue", "create", "--repo", repository, "--title", DAILY_ISSUE_TITLE, "--body-file", "-"],
        input=body,
        text=True,
        check=True,
        capture_output=True,
    ).stdout.strip()
    return f"created {out}"


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--doc", type=Path, default=ROOT / COVERAGE_DOC)
    parser.add_argument("--repo", default=os.environ.get("GITHUB_REPOSITORY", DEFAULT_REPOSITORY))
    parser.add_argument("--check-closed", action="store_true")
    parser.add_argument("--upsert-issue", action="store_true")
    args = parser.parse_args(argv)

    inv = build_inventory(ROOT)
    try:
        errors, warnings = check_coverage_doc(ROOT, inv, args.doc, check_closed=args.check_closed)
        gf_errors, gf_states = (
            check_stale_grandfathered(GRANDFATHERED_OPEN_PRS, args.repo)
            if args.check_closed
            else ([], {})
        )
    except Indeterminate as error:
        print(f"GitHub を読めない: {error}", file=sys.stderr)
        return 2

    all_errors = errors + gf_errors
    head_sha = git(ROOT, "rev-parse", "--short", "HEAD", check=False).stdout.strip()
    report = render_report(
        head_sha,
        all_errors,
        warnings,
        collect_candidate_commits(ROOT, all_errors),
        collect_exempt_lines_since(ROOT, args.doc),
        gf_states,
    )
    sys.stdout.write(report)
    if all_errors and args.upsert_issue:
        action = upsert_daily_issue(args.repo, report)
        print(f"daily issue: {action}", file=sys.stderr)
    return 1 if all_errors else 0


if __name__ == "__main__":
    raise SystemExit(main())
