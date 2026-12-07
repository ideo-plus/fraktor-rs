#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Tests for quint_lean_inventory, coverage_check, coverage_guard, pr_scope, and daily_report."""

from __future__ import annotations

import copy
import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

SCRIPTS = Path(__file__).resolve().parent
sys.path.insert(0, str(SCRIPTS))

from bug_pr_mbt_github import Indeterminate  # noqa: E402
from quint_lean_coverage_check import check_coverage_doc, lean_theorem_has_sorry, strip_lean_comments  # noqa: E402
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
from quint_lean_inventory import LEAN_THM_RE  # noqa: E402
from quint_lean_pr_scope import PrScopeOptions, check_pr_scope  # noqa: E402

SAMPLE_DOC = """# Sample Coverage
- 基準値：`P 基準値: 1`

## 3.
### 3.1 `crates/demo/specs/sample.qnt`

| 不変条件（file:line） | 分類 | 対応定理 / Aeneas 抽出先 Rust 関数 / M・? の理由 | 翻訳した Lean 命題 |
|---|---|---|---|
| `invL` (`crates/demo/specs/sample.qnt:10`) | **L** | `tools/lean/Demo/Proofs.lean:1` (`demo_ok`) | `theorem demo_ok` |
| `invP` (`crates/demo/specs/sample.qnt:11`) | **P** | `crates/demo/src/lib.rs` (`check`)（https://github.com/ideo-plus/fraktor-rs/issues/1703） | `theorem inv_p` |
| `invM` (`crates/demo/specs/sample.qnt:12`) | **M** | 並行順序のため Quint + MBT 受け持ち | `theorem inv_m` |

| 遷移 `action`（file:line） | 分類 | 対応定理 / Rust 関数 / M・? の理由 | Hoare | 翻訳した Lean 命題 |
|---|---|---|---|---|
| `doStep` (`crates/demo/specs/sample.qnt:15`) | **M** | 並行順序のため Quint + MBT 受け持ち | 不可 | `theorem do_step` |

## 4.
| `demo_ok` (`tools/lean/Demo/Proofs.lean:1`) | `Demo` | 由来 |

## 5.
"""

SAMPLE_INV = {
    "specs": [
        {
            "path": "crates/demo/specs/sample.qnt",
            "scope": "crates-spec",
            "quint_verify": True,
            "quint_verify_main": "sample",
            "quint_verify_invariant": "invariant",
            "modules": ("sample",),
            "invariants": (
                {"module": "sample", "name": "invL", "line": 10, "kind": "val", "summary": ""},
                {"module": "sample", "name": "invP", "line": 11, "kind": "val", "summary": ""},
                {"module": "sample", "name": "invM", "line": 12, "kind": "val", "summary": ""},
            ),
            "temporals": (),
            "actions": (
                {"module": "sample", "name": "doStep", "line": 15, "role": "transition", "signature": ""},
            ),
        }
    ],
    "lean_theorems": [
        {"path": "tools/lean/Demo/Proofs.lean", "line": 1, "kind": "theorem", "name": "demo_ok", "suite": "Demo"}
    ],
}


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


class QuintLeanCoverageCheckTest(unittest.TestCase):
    def _make_root(
        self,
        tmp: str,
        doc_text: str = SAMPLE_DOC,
        lean_body: str = "theorem demo_ok : True := by\n  trivial\n",
    ) -> tuple[Path, Path]:
        root = Path(tmp)
        (root / "crates/demo/src").mkdir(parents=True)
        (root / "crates/demo/src/lib.rs").write_text("pub fn check() {}\n", encoding="utf-8")
        (root / "tools/lean/Demo").mkdir(parents=True)
        (root / "tools/lean/Demo/Proofs.lean").write_text(lean_body, encoding="utf-8")
        doc = root / "coverage.md"
        doc.write_text(doc_text, encoding="utf-8")
        return root, doc

    def test_valid_coverage_doc_passes(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root, doc = self._make_root(tmp)
            errors, warnings = check_coverage_doc(root, SAMPLE_INV, doc)
            self.assertEqual(errors, [])
            self.assertEqual(warnings, [])

    def test_detects_new_unclassified_qv_invariant(self) -> None:
        mutated_inv = copy.deepcopy(SAMPLE_INV)
        mutated_inv["specs"][0]["invariants"] = (
            *mutated_inv["specs"][0]["invariants"],
            {"module": "sample", "name": "brandNewInv", "line": 99, "kind": "val", "summary": ""},
        )
        with tempfile.TemporaryDirectory() as tmp:
            root, doc = self._make_root(tmp)
            errors, _ = check_coverage_doc(root, mutated_inv, doc)
            self.assertTrue(any("unclassified QV invariant `brandNewInv`" in e for e in errors), errors)

    def test_detects_deleted_invariant_row(self) -> None:
        mutated = "\n".join(line for line in SAMPLE_DOC.splitlines() if "`invL`" not in line)
        with tempfile.TemporaryDirectory() as tmp:
            root, doc = self._make_root(tmp, doc_text=mutated)
            errors, _ = check_coverage_doc(root, SAMPLE_INV, doc)
            self.assertTrue(any("unclassified QV invariant `invL`" in e for e in errors), errors)

    def test_detects_missing_lean_theorem_in_l_row(self) -> None:
        mutated = SAMPLE_DOC.replace("(`demo_ok`)", "(`demo_renamed`)", 1)
        with tempfile.TemporaryDirectory() as tmp:
            root, doc = self._make_root(tmp, doc_text=mutated)
            errors, _ = check_coverage_doc(root, SAMPLE_INV, doc)
            self.assertTrue(any("L row theorem `demo_renamed` not found" in e for e in errors), errors)

    def test_detects_sorry_in_l_row_theorem(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root, doc = self._make_root(tmp, lean_body="theorem demo_ok : True := by\n  sorry\n")
            errors, _ = check_coverage_doc(root, SAMPLE_INV, doc)
            self.assertTrue(any("contains sorry" in e for e in errors), errors)

    def test_detects_missing_rust_path_in_p_row(self) -> None:
        mutated = SAMPLE_DOC.replace("crates/demo/src/lib.rs", "crates/demo/src/missing.rs")
        with tempfile.TemporaryDirectory() as tmp:
            root, doc = self._make_root(tmp, doc_text=mutated)
            errors, _ = check_coverage_doc(root, SAMPLE_INV, doc)
            self.assertTrue(any("P row Rust path missing: crates/demo/src/missing.rs" in e for e in errors), errors)

    def test_detects_missing_and_closed_issue_in_p_row(self) -> None:
        no_url = SAMPLE_DOC.replace("https://github.com/ideo-plus/fraktor-rs/issues/1703", "")
        with tempfile.TemporaryDirectory() as tmp:
            root, doc = self._make_root(tmp, doc_text=no_url)
            errors, _ = check_coverage_doc(root, SAMPLE_INV, doc)
            self.assertTrue(any("P row has no GitHub issue URL" in e for e in errors), errors)

        with tempfile.TemporaryDirectory() as tmp:
            root, doc = self._make_root(tmp)
            errors, _ = check_coverage_doc(
                root, SAMPLE_INV, doc, closed_issues={("ideo-plus/fraktor-rs", 1703)}
            )
            self.assertTrue(any("P row cites closed issue" in e for e in errors), errors)

    def test_detects_empty_reason_in_m_row(self) -> None:
        mutated = SAMPLE_DOC.replace("並行順序のため Quint + MBT 受け持ち", "", 1)
        with tempfile.TemporaryDirectory() as tmp:
            root, doc = self._make_root(tmp, doc_text=mutated)
            errors, _ = check_coverage_doc(root, SAMPLE_INV, doc)
            self.assertTrue(any("M row has empty reason" in e for e in errors), errors)

    def test_detects_p_count_above_baseline_and_warns_below(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root, doc = self._make_root(tmp, doc_text=SAMPLE_DOC.replace("P 基準値: 1", "P 基準値: 0"))
            errors, _ = check_coverage_doc(root, SAMPLE_INV, doc)
            self.assertTrue(any("P count (1) exceeds baseline (0)" in e for e in errors), errors)

        with tempfile.TemporaryDirectory() as tmp:
            root, doc = self._make_root(tmp, doc_text=SAMPLE_DOC.replace("P 基準値: 1", "P 基準値: 2"))
            errors2, warnings2 = check_coverage_doc(root, SAMPLE_INV, doc)
            self.assertEqual(errors2, [])
            self.assertTrue(any("P count (1) is below baseline (2)" in w for w in warnings2), warnings2)

    def test_detects_stale_classified_row(self) -> None:
        mutated_inv = copy.deepcopy(SAMPLE_INV)
        mutated_inv["specs"][0]["actions"] = ()
        with tempfile.TemporaryDirectory() as tmp:
            root, doc = self._make_root(tmp)
            errors, _ = check_coverage_doc(root, mutated_inv, doc)
            self.assertTrue(any("stale classified row `doStep`" in e for e in errors), errors)

    def test_lean_scanner_comments_strings_and_interpolated_braces(self) -> None:
        lean_src = (
            '@[simp] private theorem pref_thm : True := by\n'
            '  let _ := "-- not a comment"\n'
            '  let _ := s!"head {if True then sorry else ()} tail"\n'
            '  trivial\n'
            'protected lemma next_lem : True := by\n'
            '  -- sorry\n'
            '  /- sorry -/\n'
            '  let _ := "sorry"\n'
            '  trivial\n'
        )
        self.assertIsNotNone(LEAN_THM_RE.match("@[simp] private theorem pref_thm : True := by"))
        self.assertNotIn("sorry", strip_lean_comments('let _ := "sorry"\n-- sorry\n'))
        with tempfile.TemporaryDirectory() as tmp:
            lean_file = Path(tmp) / "Scan.lean"
            lean_file.write_text(lean_src, encoding="utf-8")
            self.assertTrue(lean_theorem_has_sorry(lean_file, "pref_thm"))
            self.assertFalse(lean_theorem_has_sorry(lean_file, "next_lem"))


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
