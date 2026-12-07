#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Tests for quint_lean_inventory, coverage_check, coverage_guard, and pr_scope."""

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

from quint_lean_coverage_check import check_coverage_doc, lean_theorem_has_sorry, strip_lean_comments  # noqa: E402
from quint_lean_coverage_guard import (  # noqa: E402
    COVERAGE_DOC,
    REFRESH_BRANCH_PREFIX,
    REFRESH_TITLE,
    guard_errors,
    is_refresh_pr,
)
from quint_lean_inventory import LEAN_THM_RE  # noqa: E402
from quint_lean_pr_scope import check_pr_scope  # noqa: E402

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
    def _make_root(self, tmp: str, doc_text: str = SAMPLE_DOC, lean_body: str = "theorem demo_ok : True := by\n  trivial\n") -> tuple[Path, Path]:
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

    def test_ignores_unclassified_item_added_by_other_pr_in_base(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            repo, base = self._seed_repo(Path(tmp))
            _write_and_commit(repo, {"README.md": "unrelated change\n"}, "docs: touch readme")
            errors, checked = check_pr_scope(repo, base, repo / COVERAGE_DOC, event="pull_request")
            self.assertEqual(errors, [])
            self.assertEqual(checked, 0)

    def test_fails_when_own_pr_adds_qv_invariant_without_row_or_issue(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            repo, base = self._seed_repo(Path(tmp))
            qnt_new = (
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
            _write_and_commit(
                repo,
                {"crates/a/specs/mine.qnt": qnt_new, "quint-verify/mine.json": qv_new},
                "feat: add mine spec without issue",
            )
            errors, checked = check_pr_scope(repo, base, repo / COVERAGE_DOC, event="pull_request")
            self.assertEqual(checked, 2)
            self.assertTrue(any("myNewInv" in e for e in errors), errors)
            self.assertTrue(any("bump" in e for e in errors), errors)

    def test_passes_when_own_pr_adds_qv_invariant_with_issue_or_row(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            repo, base = self._seed_repo(Path(tmp))
            qnt_new = (
                "module mine {\n"
                "  var y: int\n"
                "  action init = { y' = 0 }\n"
                "  action step = { y' = y }\n"
                "  val myNewInv = y >= 0\n"
                "  val invariant = all { myNewInv }\n"
                "}\n"
            )
            qv_new = json.dumps({"spec": "crates/a/specs/mine.qnt", "main": "mine", "invariant": "invariant"})
            _write_and_commit(
                repo,
                {"crates/a/specs/mine.qnt": qnt_new, "quint-verify/mine.json": qv_new},
                "feat: add mine spec (#999)",
            )
            errors, checked = check_pr_scope(repo, base, repo / COVERAGE_DOC, event="pull_request", pr_number=1000)
            self.assertEqual(errors, [])
            self.assertEqual(checked, 1)

    def test_pull_request_excludes_own_pr_number(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            repo, base = self._seed_repo(Path(tmp))
            _write_and_commit(
                repo,
                {"tools/lean/New/Proofs.lean": "theorem new_thm : True := by\n  trivial\n"},
                "test(lean): add proof (#500)",
            )
            errors, checked = check_pr_scope(
                repo, base, repo / COVERAGE_DOC, event="pull_request", pr_number=500, pr_text="Title (#500)"
            )
            self.assertEqual(checked, 1)
            self.assertTrue(any("new_thm" in e for e in errors), errors)

    def test_merge_group_checks_commits_independently_and_strips_squash_pr_suffix(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            repo, base = self._seed_repo(Path(tmp))
            _write_and_commit(
                repo,
                {"tools/lean/A/Proofs.lean": "theorem ok_thm : True := by\n  trivial\n"},
                "test(lean): tracked proof (#100) (#200)",
            )
            _write_and_commit(
                repo,
                {"tools/lean/B/Proofs.lean": "theorem untracked_thm : True := by\n  trivial\n"},
                "test(lean): untracked proof (#201)",
            )
            errors, checked = check_pr_scope(repo, base, repo / COVERAGE_DOC, event="merge_group")
            self.assertEqual(checked, 2)
            self.assertFalse(any("ok_thm" in e for e in errors), errors)
            self.assertTrue(any("untracked_thm" in e for e in errors), errors)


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


if __name__ == "__main__":
    unittest.main()
