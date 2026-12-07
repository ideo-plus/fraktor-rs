#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Tests for scripts/quint_lean_inventory.py and quint_lean_coverage_check.py."""

from __future__ import annotations

import copy
import sys
import tempfile
import unittest
from pathlib import Path

SCRIPTS = Path(__file__).resolve().parent
REPO = SCRIPTS.parent
sys.path.insert(0, str(SCRIPTS))

from quint_lean_coverage_check import check_coverage_doc, lean_theorem_has_sorry, strip_lean_comments  # noqa: E402
from quint_lean_inventory import LEAN_THM_RE, build_inventory  # noqa: E402


class QuintLeanCoverageCheckTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.inv = build_inventory(REPO)
        cls.doc = REPO / "docs/design/quint-lean-coverage.md"
        cls.doc_text = cls.doc.read_text(encoding="utf-8")

    def _check_modified_doc(
        self,
        text: str,
        *,
        inv: dict[str, object] | None = None,
        closed_issues: set[tuple[str, int]] | None = None,
    ) -> tuple[list[str], list[str]]:
        with tempfile.TemporaryDirectory() as tmp:
            doc_path = Path(tmp) / "coverage.md"
            doc_path.write_text(text, encoding="utf-8")
            return check_coverage_doc(
                REPO,
                self.inv if inv is None else inv,
                doc_path,
                closed_issues=closed_issues,
            )

    def test_real_coverage_doc_passes(self) -> None:
        errors, _warnings = check_coverage_doc(REPO, self.inv, self.doc)
        self.assertEqual(errors, [])

    def test_detects_new_unclassified_qv_invariant(self) -> None:
        mutated_inv = copy.deepcopy(self.inv)
        qv_spec = next(s for s in mutated_inv["specs"] if s["quint_verify"])
        qv_spec["invariants"] = (
            *qv_spec["invariants"],
            {"module": qv_spec["quint_verify_main"], "name": "brandNewInv", "line": 999, "kind": "val", "summary": ""},
        )
        errors, _ = self._check_modified_doc(self.doc_text, inv=mutated_inv)
        self.assertTrue(any("unclassified QV invariant `brandNewInv`" in e for e in errors), errors)

    def test_detects_deleted_invariant_row(self) -> None:
        mutated = "\n".join(
            line for line in self.doc_text.splitlines() if "`availableWithinCapacity`" not in line
        )
        errors, _ = self._check_modified_doc(mutated)
        self.assertTrue(any("unclassified QV invariant `availableWithinCapacity`" in e for e in errors), errors)

    def test_detects_missing_lean_theorem_in_l_row(self) -> None:
        mutated = self.doc_text.replace("`offer_keeps_state`", "`offer_keeps_state_renamed`", 1)
        errors, _ = self._check_modified_doc(mutated)
        self.assertTrue(any("L row theorem `offer_keeps_state_renamed` not found" in e for e in errors), errors)

    def test_detects_sorry_in_l_row_theorem(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_root = Path(tmp)
            lean_rel = Path("tools/lean/TokenBucket/Proofs.lean")
            lean_dst = tmp_root / lean_rel
            lean_dst.parent.mkdir(parents=True, exist_ok=True)
            lean_src = (REPO / lean_rel).read_text(encoding="utf-8")
            lean_dst.write_text(
                lean_src.replace("  unfold TokenBucket.offer TokenBucket.current_time", "  sorry"),
                encoding="utf-8",
            )
            self.assertTrue(lean_theorem_has_sorry(lean_dst, "offer_keeps_state"))
            doc_path = tmp_root / "coverage.md"
            l_row = next(
                line for line in self.doc_text.splitlines() if "| **L** |" in line and "`offer_keeps_state`" in line
            )
            doc_path.write_text(
                "P 基準値: 0\n"
                + l_row
                + "\n\n## 4.\n| `offer_keeps_state` (`tools/lean/TokenBucket/Proofs.lean:156`) |\n",
                encoding="utf-8",
            )
            errors, _ = check_coverage_doc(
                tmp_root,
                {"specs": [], "lean_theorems": [t for t in self.inv["lean_theorems"] if t["name"] == "offer_keeps_state"]},
                doc_path,
            )
            self.assertTrue(any("contains sorry" in e for e in errors), errors)

    def test_detects_missing_rust_path_in_p_row(self) -> None:
        mutated = self.doc_text.replace(
            "`crates/fraktor-actor-typed/src/stash/stash_buffer.rs`",
            "`crates/fraktor-actor-typed/src/stash/does_not_exist.rs`",
        )
        errors, _ = self._check_modified_doc(mutated)
        self.assertTrue(
            any("P row Rust path missing: crates/fraktor-actor-typed/src/stash/does_not_exist.rs" in e for e in errors),
            errors,
        )

    def test_detects_missing_issue_url_in_p_row(self) -> None:
        mutated = self.doc_text.replace("https://github.com/ideo-plus/fraktor-rs/issues/1703", "", 1)
        errors, _ = self._check_modified_doc(mutated)
        self.assertTrue(any("P row has no GitHub issue URL" in e for e in errors), errors)

    def test_detects_closed_issue_in_p_row(self) -> None:
        errors, _ = self._check_modified_doc(
            self.doc_text, closed_issues={("ideo-plus/fraktor-rs", 1703)}
        )
        self.assertTrue(
            any("P row cites closed issue https://github.com/ideo-plus/fraktor-rs/issues/1703" in e for e in errors),
            errors,
        )

    def test_detects_empty_reason_in_m_row(self) -> None:
        lines = self.doc_text.splitlines()
        for idx, line in enumerate(lines):
            cols = [c.strip() for c in line.strip().strip("|").split("|")]
            if len(cols) >= 4 and cols[1] == "**M**":
                cols[2] = ""
                lines[idx] = "| " + " | ".join(cols) + " |"
                break
        errors, _ = self._check_modified_doc("\n".join(lines))
        self.assertTrue(any("M row has empty reason" in e for e in errors), errors)

    def test_detects_p_count_above_baseline_and_warns_below(self) -> None:
        import re

        match = re.search(r"P 基準値:\s*(\d+)", self.doc_text)
        self.assertIsNotNone(match)
        assert match is not None
        base = int(match.group(1))

        above = self.doc_text.replace(f"P 基準値: {base}", f"P 基準値: {base - 1}", 1)
        errors, _ = self._check_modified_doc(above)
        self.assertTrue(any(f"P count ({base}) exceeds baseline ({base - 1})" in e for e in errors), errors)

        below = self.doc_text.replace(f"P 基準値: {base}", f"P 基準値: {base + 1}", 1)
        errors2, warnings2 = self._check_modified_doc(below)
        self.assertEqual(errors2, [])
        self.assertTrue(any(f"P count ({base}) is below baseline ({base + 1})" in w for w in warnings2), warnings2)

    def test_ignores_sorry_inside_lean_comments(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            lean_file = Path(tmp) / "Clean.lean"
            lean_file.write_text(
                "theorem ok_thm : True := by\n  -- sorry\n  /- sorry -/\n  trivial\n",
                encoding="utf-8",
            )
            self.assertFalse(lean_theorem_has_sorry(lean_file, "ok_thm"))

    def test_detects_prefixed_lean_theorem_with_sorry(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            lean_file = Path(tmp) / "Prefixed.lean"
            lean_file.write_text(
                "@[simp] private theorem pref_thm : True := by\n  sorry\n"
                "protected lemma next_lem : True := by\n  trivial\n",
                encoding="utf-8",
            )
            self.assertTrue(lean_theorem_has_sorry(lean_file, "pref_thm"))
            self.assertFalse(lean_theorem_has_sorry(lean_file, "next_lem"))

    def test_detects_stale_classified_row(self) -> None:
        mutated_inv = copy.deepcopy(self.inv)
        qv_spec = next(s for s in mutated_inv["specs"] if s["path"] == "crates/fraktor-actor-typed/specs/stash_buffer.qnt")
        qv_spec["actions"] = tuple(a for a in qv_spec["actions"] if a["name"] != "stash")
        errors, _ = self._check_modified_doc(self.doc_text, inv=mutated_inv)
        self.assertTrue(
            any("stale classified row `stash` (crates/fraktor-actor-typed/specs/stash_buffer.qnt)" in e for e in errors),
            errors,
        )

    def test_detects_deleted_section4_lean_theorem_row(self) -> None:
        mutated = "\n".join(
            line for line in self.doc_text.splitlines()
            if not line.startswith("| `offer_step` (`tools/lean/TokenBucket/Proofs.lean:")
        )
        errors, _ = self._check_modified_doc(mutated)
        self.assertTrue(
            any("missing Lean theorem `offer_step` (tools/lean/TokenBucket/Proofs.lean:" in e and "in section 4" in e for e in errors),
            errors,
        )

    def test_keeps_theorem_after_string_with_comment_marker(self) -> None:
        src = (
            'def quote : Char := \'"\'\n'
            '-- Document the "/-" marker.\n'
            'def marker : String := "/-"\n'
            'theorem after_marker : True := by\n'
            '  let s : String := "/- sorry -/"\n'
            '  trivial\n'
        )
        cleaned = strip_lean_comments(src)
        found = [m.group(2) for line in cleaned.splitlines() if (m := LEAN_THM_RE.match(line))]
        self.assertEqual(found, ["after_marker"])
        with tempfile.TemporaryDirectory() as tmp:
            lean_file = Path(tmp) / "Literals.lean"
            lean_file.write_text(src, encoding="utf-8")
            self.assertFalse(lean_theorem_has_sorry(lean_file, "after_marker"))

    def test_preserves_string_gap_newline_and_detects_interpolated_sorry(self) -> None:
        gap_src = 'def label := "a\\\n  b"\ntheorem after_gap : True := by trivial\n'
        cleaned_lines = strip_lean_comments(gap_src).splitlines()
        self.assertEqual(len(cleaned_lines), 3)
        self.assertIsNotNone(LEAN_THM_RE.match(cleaned_lines[2]))

        interp_src = 'theorem unchecked : True := by\n  let marker := s!"{(/- } -/ (sorry : Nat))}"\n  trivial\n'
        with tempfile.TemporaryDirectory() as tmp:
            lean_file = Path(tmp) / "Interp.lean"
            lean_file.write_text(interp_src, encoding="utf-8")
            self.assertTrue(lean_theorem_has_sorry(lean_file, "unchecked"))

        open_brace_src = 'def label := s!"{(/- { -/ (0 : Nat))}"\ntheorem after_label : True := by trivial\n'
        cleaned = strip_lean_comments(open_brace_src)
        found = [m.group(2) for line in cleaned.splitlines() if (m := LEAN_THM_RE.match(line))]
        self.assertEqual(found, ["after_label"])


if __name__ == "__main__":
    unittest.main()
