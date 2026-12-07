#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Tests for PR-scoped Quint→Lean check, refresh guard, and daily issue reporter."""

from __future__ import annotations

import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

SCRIPTS = Path(__file__).resolve().parent
sys.path.insert(0, str(SCRIPTS))

from bug_pr_mbt_github import Indeterminate  # noqa: E402
from quint_lean_coverage_guard import (  # noqa: E402
    COVERAGE_DOC,
    REFRESH_BRANCH_PREFIX,
    REFRESH_TITLE,
    guard_errors,
    is_refresh_pr,
)
from quint_lean_daily_report import (  # noqa: E402
    DAILY_ISSUE_TITLE,
    check_stale_grandfathered,
    collect_exempt_lines_since,
    upsert_daily_issue,
)
from quint_lean_pr_scope import PrScopeOptions, check_pr_scope  # noqa: E402


def _git(repo: Path, *args: str) -> str:
    res = subprocess.run(["git", "-C", str(repo), *args], check=True, capture_output=True, text=True)
    return res.stdout.strip()


def _init_repo(tmp: Path) -> Path:
    repo = tmp / "repo"
    repo.mkdir()
    _git(repo, "init", "-b", "main")
    _git(repo, "config", "user.name", "Test")
    _git(repo, "config", "user.email", "test@example.com")
    return repo


def _write_and_commit(repo: Path, files: dict[str, str], msg: str) -> str:
    for rel, content in files.items():
        dst = repo / rel
        dst.parent.mkdir(parents=True, exist_ok=True)
        dst.write_text(content, encoding="utf-8")
    _git(repo, "add", *files.keys())
    _git(repo, "commit", "-q", "-m", msg)
    return _git(repo, "rev-parse", "HEAD")


class QuintLeanPrScopeTest(unittest.TestCase):
    def _seed_repo(self, tmp: Path) -> tuple[Path, str]:
        repo = _init_repo(tmp)
        qnt_base = (
            "module other {\n"
            "  var x: int\n"
            "  action init = { x' = 0 }\n"
            "  action step = { x' = x }\n"
            "  val otherUnclassified = x >= 0\n"
            "  val invariant = all { otherUnclassified }\n"
            "}\n"
        )
        qv_base = json.dumps({"spec": "crates/a/specs/other.qnt", "main": "other", "invariant": "invariant"})
        base = _write_and_commit(
            repo,
            {
                COVERAGE_DOC: "# Empty table\n## 4.\n",
                "crates/a/specs/other.qnt": qnt_base,
                "quint-verify/other.json": qv_base,
            },
            "base commit with unclassified item from another PR (#10)",
        )
        return repo, base

    def _add_mine_spec(self, repo: Path, msg: str, *, file_comment: str = "") -> str:
        qnt_new = (
            f"{file_comment}"
            "module mine {\n"
            "  var y: int\n"
            "  action init = { y' = 0 }\n"
            "  action bump = { y' = y + 1 }\n"
            "  action step = bump\n"
            "  val myNewInv = y >= 0\n"
            "  val invariant = all { myNewInv }\n"
            "}\n"
        )
        qv_new = json.dumps({"spec": "crates/a/specs/mine.qnt", "main": "mine", "invariant": "invariant"})
        return _write_and_commit(repo, {"crates/a/specs/mine.qnt": qnt_new, "quint-verify/mine.json": qv_new}, msg)

    def test_ignores_unclassified_item_added_by_other_pr_in_base(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            repo, base = self._seed_repo(Path(tmp))
            _write_and_commit(repo, {"README.md": "unrelated change\n"}, "docs: touch readme")
            errors, checked = check_pr_scope(repo, base, repo / COVERAGE_DOC, PrScopeOptions(event="pull_request"))
            self.assertEqual(errors, [])
            self.assertEqual(checked, 0)

    def test_fails_when_only_file_body_has_issue_ref(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            repo, base = self._seed_repo(Path(tmp))
            self._add_mine_spec(repo, "feat: add mine spec (#999)", file_comment="// issue #999\n")
            errors, checked = check_pr_scope(repo, base, repo / COVERAGE_DOC, PrScopeOptions(event="pull_request"))
            self.assertEqual(checked, 2)
            self.assertTrue(any("myNewInv" in e for e in errors), errors)
            self.assertTrue(any("bump" in e for e in errors), errors)

    def test_passes_with_explicit_open_issue_and_exempt_lines(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            repo, base = self._seed_repo(Path(tmp))
            self._add_mine_spec(
                repo,
                "feat: add mine spec\n\nLean #1703：myNewInv\nLean 対象外：bump（並行順序のため MBT 受け持ち）",
            )
            errors, checked = check_pr_scope(
                repo,
                base,
                repo / COVERAGE_DOC,
                PrScopeOptions(event="pull_request", issue_state_map={1703: "OPEN"}),
            )
            self.assertEqual(errors, [])
            self.assertEqual(checked, 2)

    def test_fails_when_explicit_lean_line_cites_closed_issue(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            repo, base = self._seed_repo(Path(tmp))
            self._add_mine_spec(repo, "feat: add mine\n\nLean #1703：myNewInv, bump")
            errors, _ = check_pr_scope(
                repo,
                base,
                repo / COVERAGE_DOC,
                PrScopeOptions(event="pull_request", issue_state_map={1703: "CLOSED"}),
            )
            self.assertTrue(any("#1703 は閉じている（CLOSED）" in e for e in errors), errors)

    def test_fails_when_explicit_lean_line_has_mismatched_item_name(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            repo, base = self._seed_repo(Path(tmp))
            self._add_mine_spec(repo, "feat: add mine\n\nLean #1703：wrongName")
            errors, _ = check_pr_scope(
                repo,
                base,
                repo / COVERAGE_DOC,
                PrScopeOptions(event="pull_request", issue_state_map={1703: "OPEN"}),
            )
            self.assertTrue(any("`wrongName` がこの PR の追加項目に一致しない" in e for e in errors), errors)

    def test_fails_when_exempt_line_has_empty_reason(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            repo, base = self._seed_repo(Path(tmp))
            self._add_mine_spec(repo, "feat: add mine\n\nLean 対象外：myNewInv（）\nLean 対象外：bump")
            errors, _ = check_pr_scope(repo, base, repo / COVERAGE_DOC, PrScopeOptions(event="pull_request"))
            self.assertTrue(any("対象外理由が空" in e for e in errors), errors)
            self.assertTrue(any("に理由（`（理由）`）が無い" in e for e in errors), errors)

    def test_passes_for_grandfathered_open_pr_in_pull_request_and_merge_group(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            repo, base = self._seed_repo(Path(tmp))
            self._add_mine_spec(repo, "feat: legacy PR without explicit lines (#1808)")
            pr_errs, _ = check_pr_scope(
                repo,
                base,
                repo / COVERAGE_DOC,
                PrScopeOptions(event="pull_request", pr_number=1808, grandfathered=frozenset({1808})),
            )
            mg_errs, _ = check_pr_scope(
                repo,
                base,
                repo / COVERAGE_DOC,
                PrScopeOptions(event="merge_group", grandfathered=frozenset({1808})),
            )
            self.assertEqual(pr_errs, [])
            self.assertEqual(mg_errs, [])

    def test_merge_group_picks_up_lean_lines_from_squash_commit_body(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            repo, base = self._seed_repo(Path(tmp))
            squash_msg = (
                "feat(actor): add mine spec (#1659) (#2001)\n\n"
                "* feat(actor): initial spec (#1659)\n\n"
                "Lean #1705：myNewInv\n\n"
                "* fix(actor): follow-up (#1659)\n"
                "  Lean 対象外：bump（並行順序のため MBT 受け持ち）\n"
            )
            self._add_mine_spec(repo, squash_msg)
            errors, checked = check_pr_scope(
                repo,
                base,
                repo / COVERAGE_DOC,
                PrScopeOptions(event="merge_group", issue_state_map={1705: "OPEN"}),
            )
            self.assertEqual(errors, [])
            self.assertEqual(checked, 2)

    def test_allows_extra_bug_and_init_actions_in_touched_qnt_and_backtick_lines(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            repo, base = self._seed_repo(Path(tmp))
            qnt_new = (
                "module mine {\n"
                "  var y: int\n"
                "  action init = { y' = 0 }\n"
                "  action initExtra = { y' = 1 }\n"
                "  action bump = { y' = y + 1 }\n"
                "  action bumpBugDrops = { y' = y }\n"
                "  action step = bump\n"
                "  val myNewInv = y >= 0\n"
                "  val invariant = all { myNewInv }\n"
                "}\n"
            )
            qv_new = json.dumps({"spec": "crates/a/specs/mine.qnt", "main": "mine", "invariant": "invariant"})
            msg = (
                "feat: add mine with bug mutants\n\n"
                "- `Lean 対象外：myNewInv, bump, initExtra, bumpBugDrops（実行時ライフサイクルのため MBT 受け持ち）`"
            )
            _write_and_commit(repo, {"crates/a/specs/mine.qnt": qnt_new, "quint-verify/mine.json": qv_new}, msg)
            errors, checked = check_pr_scope(repo, base, repo / COVERAGE_DOC, PrScopeOptions(event="pull_request"))
            self.assertEqual(errors, [])
            self.assertEqual(checked, 2)

    def test_missing_error_prints_actionable_summary_with_item_names_and_format(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            repo, base = self._seed_repo(Path(tmp))
            self._add_mine_spec(repo, "feat: missing lines")
            errors, _ = check_pr_scope(repo, base, repo / COVERAGE_DOC, PrScopeOptions(event="pull_request"))
            self.assertTrue(
                any("不足項目（2件）: myNewInv, bump" in e and "Lean #<open_issue>：" in e for e in errors),
                errors,
            )

    def test_api_failure_raises_indeterminate(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            repo, base = self._seed_repo(Path(tmp))
            self._add_mine_spec(repo, "feat: add mine\n\nLean #1703：myNewInv, bump")

            def broken_graphql(_query, _variables):
                raise Indeterminate("network down")

            with self.assertRaises(Indeterminate):
                check_pr_scope(
                    repo,
                    base,
                    repo / COVERAGE_DOC,
                    PrScopeOptions(event="pull_request", check_closed=True, graphql_response=broken_graphql),
                )


class QuintLeanCoverageGuardTest(unittest.TestCase):
    def test_allows_introducing_pr_when_doc_absent_in_base(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            repo = _init_repo(Path(tmp))
            base = _write_and_commit(repo, {"README.md": "init\n"}, "init")
            _write_and_commit(repo, {COVERAGE_DOC: "# New\n"}, "docs: introduce coverage doc (#1701)")
            self.assertEqual(guard_errors(repo, base, "pull_request", "docs/quint-lean-coverage", True), [])
            self.assertEqual(guard_errors(repo, base, "merge_group", None, False), [])

    def test_blocks_non_refresh_and_allows_refresh_pr(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            repo = _init_repo(Path(tmp))
            base = _write_and_commit(repo, {COVERAGE_DOC: "# v1\n"}, "init")
            _write_and_commit(repo, {COVERAGE_DOC: "# v2\n"}, "docs: manual edit")
            self.assertTrue(guard_errors(repo, base, "pull_request", "feat/other", True))
            self.assertTrue(guard_errors(repo, base, "pull_request", f"{REFRESH_BRANCH_PREFIX}1-1", False))
            self.assertEqual(guard_errors(repo, base, "pull_request", f"{REFRESH_BRANCH_PREFIX}1-1", True), [])
            self.assertTrue(is_refresh_pr(repo, base, "pull_request", f"{REFRESH_BRANCH_PREFIX}1-1", True))
            self.assertTrue(guard_errors(repo, base, "merge_group", None, False))

        with tempfile.TemporaryDirectory() as tmp:
            repo = _init_repo(Path(tmp))
            base = _write_and_commit(repo, {COVERAGE_DOC: "# v1\n"}, "init")
            _write_and_commit(repo, {COVERAGE_DOC: "# v2\n"}, f"{REFRESH_TITLE} (#999)")
            self.assertEqual(guard_errors(repo, base, "merge_group", None, False), [])
            self.assertTrue(is_refresh_pr(repo, base, "merge_group", None, False))


class QuintLeanDailyReportTest(unittest.TestCase):
    def test_stale_grandfathered_fails_when_all_closed_and_passes_when_any_open(self) -> None:
        errs_open, _ = check_stale_grandfathered(
            frozenset({1808, 1770}), "ideo-plus/fraktor-rs", state_map={1808: "MERGED", 1770: "OPEN"}
        )
        self.assertEqual(errs_open, [])
        errs_all_closed, _ = check_stale_grandfathered(
            frozenset({1808, 1770}), "ideo-plus/fraktor-rs", state_map={1808: "MERGED", 1770: "CLOSED"}
        )
        self.assertTrue(any("一覧を空にしてください" in e for e in errs_all_closed), errs_all_closed)

    def test_collect_exempt_lines_since_baseline(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            repo = _init_repo(Path(tmp))
            base = _write_and_commit(repo, {"README.md": "init\n"}, "init")
            _write_and_commit(
                repo,
                {COVERAGE_DOC: f"- 基準コミット：`origin/main`（`{base[:9]}`）\n"},
                "docs: add doc",
            )
            _write_and_commit(
                repo,
                {"README.md": "change\n"},
                "feat: add spec (#2000)\n\nLean 対象外：myAction（並行順序のため MBT 受け持ち）",
            )
            exempts = collect_exempt_lines_since(repo, repo / COVERAGE_DOC)
            self.assertEqual(len(exempts), 1)
            self.assertEqual(exempts[0][2], "myAction")
            self.assertIn("並行順序", exempts[0][3])

    def test_upsert_daily_issue_updates_existing_past_100_open_issues(self) -> None:
        calls: list[list[str]] = []

        def fake_run(cmd, **_kwargs):
            calls.append(cmd)
            if cmd[:3] == ["gh", "issue", "list"]:
                self.assertIn("--search", cmd)
                self.assertIn(f'in:title "{DAILY_ISSUE_TITLE}"', cmd)
                payload = [{"number": 999, "title": DAILY_ISSUE_TITLE}]
                return subprocess.CompletedProcess(cmd, 0, json.dumps(payload), "")
            return subprocess.CompletedProcess(cmd, 0, "", "")

        result = upsert_daily_issue("ideo-plus/fraktor-rs", "report body", run_cmd=fake_run)
        self.assertEqual(result, "updated #999")
        self.assertEqual(len(calls), 2)
        self.assertEqual(calls[1][:4], ["gh", "issue", "edit", "999"])


if __name__ == "__main__":
    unittest.main()
