#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Sweep all currently open PRs (including drafts) against #1710's PR-scope check.

Fetches `main` and every open PR head from GitHub, merges each PR onto
`origin/main + HEAD` (falling back to the PR's merge-base + #1710 files on
unrelated Rust conflicts), and runs:
  - `quint_lean_coverage_guard.py`
  - `quint_lean_pr_scope.check_pr_scope` (pull_request & merge_group)
    * with `--ignore-exemptions`: discovers which open PRs fail without grandfathering
    * default: verifies 0 FAIL with the current GRANDFATHERED_OPEN_PRS list

Usage:
  python3 scripts/quint_lean_probe_open_prs.py --exclude-pr 1710 --ignore-exemptions
  python3 scripts/quint_lean_probe_open_prs.py --exclude-pr 1710
"""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import tempfile
from pathlib import Path

SCRIPTS = Path(__file__).resolve().parent
ROOT = SCRIPTS.parent
sys.path.insert(0, str(SCRIPTS))

from quint_lean_coverage_guard import COVERAGE_DOC, guard_errors  # noqa: E402
from quint_lean_pr_scope import GRANDFATHERED_OPEN_PRS, PrScopeOptions, check_pr_scope  # noqa: E402

DEFAULT_REPO = "ideo-plus/fraktor-rs"
OVERLAY_FILES = (
    COVERAGE_DOC,
    "scripts/quint_qnt_parser.py",
    "scripts/quint_lean_inventory.py",
    "scripts/quint_lean_coverage_check.py",
    "scripts/quint_lean_coverage_guard.py",
    "scripts/quint_lean_pr_scope.py",
    "scripts/quint_lean_daily_report.py",
    "scripts/quint_lean_inventory_test.py",
    "scripts/quint_lean_pr_scope_test.py",
)


def _run(cmd: list[str], cwd: Path, env: dict[str, str] | None = None) -> subprocess.CompletedProcess:
    return subprocess.run(cmd, cwd=cwd, env=env, capture_output=True, text=True)


def list_open_prs(repository: str, exclude: set[int]) -> list[dict]:
    out = subprocess.check_output(
        [
            "gh",
            "pr",
            "list",
            "-R",
            repository,
            "--state",
            "open",
            "--limit",
            "200",
            "--json",
            "number,isDraft,headRefOid,title",
        ],
        text=True,
    )
    prs = [p for p in json.loads(out) if int(p["number"]) not in exclude]
    return sorted(prs, key=lambda p: int(p["number"]))


def fetch_open_pr_refs(repository: str, pr_numbers: list[int]) -> None:
    url = f"https://github.com/{repository}.git"
    specs = ["main:refs/remotes/qlprobe/main"] + [
        f"pull/{n}/head:refs/remotes/qlprobe/pr-{n}" for n in pr_numbers
    ]
    res = _run(["git", "fetch", "--no-tags", url, *specs], ROOT)
    if res.returncode != 0:
        raise SystemExit(f"git fetch failed: {res.stderr.strip()}")


def cleanup_probe_refs() -> None:
    refs = _run(["git", "for-each-ref", "--format=%(refname)", "refs/remotes/qlprobe"], ROOT).stdout
    for ref in refs.splitlines():
        if ref.strip():
            _run(["git", "update-ref", "-d", ref.strip()], ROOT)


def _prepare_pr_tree(wt: Path, base_head: str, origin_main: str, pr_num: int) -> tuple[str | None, str]:
    pr_ref = f"refs/remotes/qlprobe/pr-{pr_num}"
    mb = _run(["git", "merge-base", origin_main, pr_ref], wt).stdout.strip()
    _run(["git", "reset", "--hard", base_head], wt)
    _run(["git", "clean", "-fd"], wt)
    _run(["git", "merge", "--no-edit", origin_main], wt)
    base_after = _run(["git", "rev-parse", "HEAD"], wt).stdout.strip()
    m_pr = _run(["git", "merge", "--no-edit", "-m", f"Merge pull request #{pr_num}", pr_ref], wt)
    if m_pr.returncode == 0:
        return base_after, f"main(`{origin_main[:7]}`)+#1710"

    _run(["git", "merge", "--abort"], wt)
    _run(["git", "reset", "--hard", mb], wt)
    _run(["git", "clean", "-fd"], wt)
    for rel in OVERLAY_FILES:
        _run(["git", "checkout", base_head, "--", rel], wt)
    _run(["git", "commit", "-q", "-m", "apply #1710 on PR base"], wt)
    base_after = _run(["git", "rev-parse", "HEAD"], wt).stdout.strip()
    m_pr2 = _run(["git", "merge", "--no-edit", "-m", f"Merge pull request #{pr_num}", pr_ref], wt)
    if m_pr2.returncode == 0:
        return base_after, f"pr-base(`{mb[:7]}`)+#1710"
    _run(["git", "merge", "--abort"], wt)
    return None, "conflict"


def _evaluate_pr(
    wt: Path,
    base_after: str,
    pr: dict,
    *,
    grandfathered: frozenset[int],
) -> tuple[bool, bool, bool, int, str]:
    pr_num = int(pr["number"])
    doc_path = wt / COVERAGE_DOC
    g_errs = guard_errors(wt, base_after, "pull_request", f"pr-{pr_num}", True)
    pr_errs, pr_cnt = check_pr_scope(
        wt,
        base_after,
        doc_path,
        PrScopeOptions(event="pull_request", pr_number=pr_num, pr_text=pr["title"], grandfathered=grandfathered),
    )
    mg_errs, _mg_cnt = check_pr_scope(
        wt,
        base_after,
        doc_path,
        PrScopeOptions(event="merge_group", grandfathered=grandfathered),
    )
    first_err = (g_errs + pr_errs + mg_errs)[0] if (g_errs or pr_errs or mg_errs) else ""
    return not g_errs, not pr_errs, not mg_errs, pr_cnt, first_err


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--repo", default=os.environ.get("GITHUB_REPOSITORY", DEFAULT_REPO))
    parser.add_argument("--exclude-pr", type=int, action="append", default=[])
    parser.add_argument(
        "--ignore-exemptions",
        action="store_true",
        help="Run with empty GRANDFATHERED_OPEN_PRS to discover every open PR that fails",
    )
    args = parser.parse_args(argv)

    prs = list_open_prs(args.repo, set(args.exclude_pr))
    base_head = _run(["git", "rev-parse", "HEAD"], ROOT).stdout.strip()
    grandfathered = frozenset() if args.ignore_exemptions else GRANDFATHERED_OPEN_PRS

    fetch_open_pr_refs(args.repo, [int(p["number"]) for p in prs])
    origin_main = _run(["git", "rev-parse", "refs/remotes/qlprobe/main"], ROOT).stdout.strip()
    print(f"Base (#1710 HEAD): `{base_head[:9]}` | upstream main: `{origin_main[:9]}` | open PRs: {len(prs)}")
    print("| PR | 種別 | PR HEAD | マージ基準 | 追加項目数 | guard | `pull_request` | `merge_group` |")
    print("|---:|---|---|---|---:|---|---|---|")

    failing_prs: list[int] = []
    with tempfile.TemporaryDirectory(prefix="ql-open-probe-") as tmp:
        wt = Path(tmp) / "wt"
        res = _run(["git", "worktree", "add", "--detach", str(wt), base_head], ROOT)
        if res.returncode != 0:
            cleanup_probe_refs()
            raise SystemExit(f"worktree add failed: {res.stderr.strip()}")
        try:
            for pr in prs:
                n = int(pr["number"])
                kind = "DRAFT" if pr["isDraft"] else "OPEN"
                sha = pr["headRefOid"][:9]
                base_after, note = _prepare_pr_tree(wt, base_head, origin_main, n)
                if base_after is None:
                    failing_prs.append(n)
                    print(f"| #{n} | {kind} | `{sha}` | conflict | - | SKIP | SKIP | SKIP |")
                    continue
                g_ok, pr_ok, mg_ok, cnt, _err = _evaluate_pr(wt, base_after, pr, grandfathered=grandfathered)
                if not (g_ok and pr_ok and mg_ok):
                    failing_prs.append(n)
                print(
                    f"| #{n} | {kind} | `{sha}` | {note} | {cnt} | "
                    f"{'PASS' if g_ok else 'FAIL'} | {'PASS' if pr_ok else 'FAIL'} | {'PASS' if mg_ok else 'FAIL'} |"
                )
        finally:
            _run(["git", "worktree", "remove", "--force", str(wt)], ROOT)
            cleanup_probe_refs()

    print(f"\nFailing PRs ({len(failing_prs)} / {len(prs)}): {failing_prs}")
    return 1 if failing_prs else 0


if __name__ == "__main__":
    raise SystemExit(main())
