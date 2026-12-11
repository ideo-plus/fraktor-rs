#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Unit tests and negative controls for scripts/check_domain_lean_coverage.py (#2164)."""

from __future__ import annotations

import contextlib
import io
import json
import shutil
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import check_domain_lean_coverage  # noqa: E402

ROOT = Path(__file__).resolve().parent.parent
SRC = "crates/fraktor-actor-kernel-domain/src"
DECISION = f"{SRC}/executor/pool_drain_decision.rs"
PROOFS = "tools/lean/PoolDrain/Proofs.lean"
TARGETS_DIR = "tools/lean/targets"
GOOD_PROOFS = "/- not a sorry -/\ntheorem drains_idle : True := trivial -- admit nothing\n"


class DomainLeanCoverageTest(unittest.TestCase):
    def setUp(self) -> None:
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.write(f"{SRC}/lib.rs", "#![no_std]\n//! Domain.\npub mod executor;\n")
        self.write(
            f"{SRC}/executor.rs",
            "mod pool_drain_decision;\n#[cfg(test)]\nmod pool_drain_decision_test;\n"
            "pub use pool_drain_decision::{PoolDrainDecision};\n",
        )
        self.write(DECISION, "pub enum PoolDrainDecision { Drain }\n")
        self.write(f"{SRC}/executor/pool_drain_decision_test.rs", "fn untested() {}\n")
        self.write(PROOFS, GOOD_PROOFS)
        self.targets = {"PoolDrain": {"rust_paths": [DECISION], "lean_paths": ["tools/lean/PoolDrain/*"]}}
        self.save_targets()

    def write(self, rel: str, text: str) -> None:
        path = self.root / rel
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text, encoding="utf-8")

    def save_targets(self) -> None:
        shutil.rmtree(self.root / TARGETS_DIR, ignore_errors=True)
        for name, body in self.targets.items():
            self.write(f"{TARGETS_DIR}/{name}.json", json.dumps(body))

    def run_main(self, root: Path) -> tuple[int, str]:
        stderr = io.StringIO()
        with contextlib.redirect_stderr(stderr), contextlib.redirect_stdout(io.StringIO()):
            code = check_domain_lean_coverage.main(["--root", str(root)])
        return code, stderr.getvalue()

    def test_real_repository_has_no_violations(self) -> None:
        self.assertEqual(check_domain_lean_coverage.check_all(ROOT), [])

    def test_registered_file_with_complete_proofs_passes(self) -> None:
        self.assertEqual(self.run_main(self.root), (0, ""))

    def test_missing_domain_source_directory_fails(self) -> None:
        shutil.rmtree(self.root / SRC)
        code, err = self.run_main(self.root)
        self.assertEqual(code, 1)
        self.assertIn(f"{SRC}: directory not found", err)

    def test_unregistered_domain_file_fails_and_names_it(self) -> None:
        self.targets["PoolDrain"]["rust_paths"] = []
        self.save_targets()
        code, err = self.run_main(self.root)
        self.assertEqual(code, 1)
        self.assertIn(f"{DECISION}: no target in {TARGETS_DIR} lists this domain file", err)
        self.assertIn(f'expected: "{DECISION}" in rust_paths of {TARGETS_DIR}/<Name>.json', err)
        self.assertIn("fix:", err)

    def test_registration_in_any_target_file_counts(self) -> None:
        self.targets = {
            "Another": {"rust_paths": [], "lean_paths": ["tools/lean/Another/*"]},
            "PoolDrain": {"rust_paths": [DECISION], "lean_paths": ["tools/lean/PoolDrain/*"]},
        }
        self.save_targets()
        self.assertEqual(self.run_main(self.root), (0, ""))

    def test_proofs_are_looked_up_under_the_target_file_name(self) -> None:
        self.targets = {"Renamed": self.targets["PoolDrain"]}
        self.save_targets()
        code, err = self.run_main(self.root)
        self.assertEqual(code, 1)
        self.assertIn(f"{DECISION}: target 'Renamed' in {TARGETS_DIR}/Renamed.json", err)
        self.assertIn("has no Lean proof file tools/lean/Renamed/Proofs.lean", err)

    def test_unreadable_target_files_fail(self) -> None:
        for body in ({"lake_target": "PoolDrain", "rust_paths": [DECISION], "lean_paths": []}, {"lean_paths": []}):
            with self.subTest(body=body):
                self.targets = {"PoolDrain": body}
                self.save_targets()
                code, err = self.run_main(self.root)
                self.assertEqual(code, 1)
                self.assertIn(f"{TARGETS_DIR}: cannot read targets", err)
        shutil.rmtree(self.root / TARGETS_DIR)
        code, err = self.run_main(self.root)
        self.assertEqual(code, 1)
        self.assertIn(f"{TARGETS_DIR}: cannot read targets", err)

    def test_glob_entry_does_not_count_as_registration(self) -> None:
        self.targets["PoolDrain"]["rust_paths"] = ["crates/fraktor-actor-kernel-domain/*"]
        self.save_targets()
        code, err = self.run_main(self.root)
        self.assertEqual(code, 1)
        self.assertIn(f"{DECISION}: no target", err)

    def test_missing_proofs_file_fails_and_names_expected_path(self) -> None:
        (self.root / PROOFS).unlink()
        code, err = self.run_main(self.root)
        self.assertEqual(code, 1)
        self.assertIn(f"{DECISION}: target 'PoolDrain' in {TARGETS_DIR}/PoolDrain.json", err)
        self.assertIn(f"has no Lean proof file {PROOFS}", err)

    def test_sorry_in_proofs_fails(self) -> None:
        self.write(PROOFS, "theorem drains_idle : True := by\n  sorry\n")
        code, err = self.run_main(self.root)
        self.assertEqual(code, 1)
        self.assertIn("contains `sorry`", err)

    def test_admit_and_axiom_in_proofs_fail(self) -> None:
        self.write(PROOFS, "axiom cheat : False\ntheorem drains_idle : True := by admit\n")
        code, err = self.run_main(self.root)
        self.assertEqual(code, 1)
        self.assertIn("contains `admit`", err)
        self.assertIn("contains `axiom`", err)

    def test_sorry_ax_in_proofs_fails(self) -> None:
        for body in ("exact sorryAx False", "exact Lean.sorryAx False true"):
            with self.subTest(body=body):
                self.write(PROOFS, f"theorem ok : True := trivial\ntheorem bad : False := by\n  {body}\n")
                code, err = self.run_main(self.root)
                self.assertEqual(code, 1)
                self.assertIn("contains `sorryAx`", err)

    def test_comment_marker_inside_lean_string_or_char_does_not_hide_sorry(self) -> None:
        for marker in ('def marker : String := "/-"', "def quote : Char := '\"'", 'def esc : String := "\\"/-"'):
            with self.subTest(marker=marker):
                self.write(PROOFS, f"theorem ok : True := trivial\n{marker}\ntheorem bad : False := by sorry\n")
                code, err = self.run_main(self.root)
                self.assertEqual(code, 1)
                self.assertIn("contains `sorry`", err)

    def test_sorry_inside_lean_interpolation_fails(self) -> None:
        for marker in ('s!"{(by sorry : Nat)}"', 's!"a {f "}" (by sorry : Nat)} b"', 'm!"{ {x := 1}.x } {sorryAx Nat}"'):
            with self.subTest(marker=marker):
                self.write(PROOFS, f"theorem ok : True := trivial\ndef msg := {marker}\n")
                code, err = self.run_main(self.root)
                self.assertEqual(code, 1)
                self.assertIn("contains `sorry", err)

    def test_sorry_inside_a_custom_lean_interpolation_fails(self) -> None:
        for separator in ("", " ", " /- separator -/ ", " -- separator\n    "):
            with self.subTest(separator=separator):
                self.write(
                    PROOFS,
                    'import Lean\n'
                    'macro "describe!" s:interpolatedStr(term) : term => `(s! $s)\n'
                    'theorem drains_idle : True := by\n'
                    f'  let _ := describe!{separator}"{{(by sorry : Nat)}}"\n'
                    '  trivial\n',
                )
                code, err = self.run_main(self.root)
                self.assertEqual(code, 1)
                self.assertIn("contains `sorry`", err)

    def test_bang_suffixed_function_can_take_a_plain_string_with_braces(self) -> None:
        self.write(
            PROOFS,
            '-- macro "describe!" s:interpolatedStr(term) : term\n'
            'def describe! (s : String) : String := s\n'
            'theorem drains_idle : True := by\n'
            '  let _ := describe! "{(by sorry : Nat)}"\n'
            '  trivial\n',
        )
        self.assertEqual(self.run_main(self.root), (0, ""))

    def test_sorry_inside_a_commented_interpolation_declaration_fails(self) -> None:
        self.write(
            PROOFS,
            'import Lean\n'
            'macro /- prefix -/ "describe!" /- /- nested -/ separator -/ '
            's:/- parser -/interpolatedStr(term) : term => `(s! $s)\n'
            'theorem drains_idle : True := by\n'
            '  let _ := describe! "{(by sorry : Nat)}"\n'
            '  trivial\n',
        )
        code, err = self.run_main(self.root)
        self.assertEqual(code, 1)
        self.assertIn("contains `sorry`", err)

    def test_sorry_inside_an_imported_interpolation_fails(self) -> None:
        self.write(
            "tools/lean/Proof/Notation.lean",
            'import Lean\n'
            'macro "describe!" s:interpolatedStr(term) : term => `(s! $s)\n',
        )
        self.write("tools/lean/Proof.lean", "import /- re-export -/ Proof.Notation\n")
        self.write(
            PROOFS,
            'import Proof\n'
            'theorem drains_idle : True := by\n'
            '  let _ := describe! "{(by sorry : Nat)}"\n'
            '  trivial\n',
        )
        code, err = self.run_main(self.root)
        self.assertEqual(code, 1)
        self.assertIn("contains `sorry`", err)

    def test_local_interpolation_does_not_change_literals_in_importing_files(self) -> None:
        self.write(
            "tools/lean/Proof/Notation.lean",
            'import Lean\n'
            'local macro "describe!" s:interpolatedStr(term) : term => `(s! $s)\n',
        )
        self.write(
            PROOFS,
            'import Proof.Notation\n'
            'def describe! (message : String) : String := message\n'
            'theorem drains_idle : True := by\n'
            '  let _ := describe! "{(by sorry : Nat)}"\n'
            '  trivial\n',
        )
        self.assertEqual(self.run_main(self.root), (0, ""))

    def test_scoped_interpolation_is_enabled_by_open_scoped(self) -> None:
        self.write(
            "tools/lean/Proof/Notation.lean",
            'import Lean\n'
            'namespace Proof.Notation\n'
            'scoped macro "describe!" s:interpolatedStr(term) : term => `(s! $s)\n'
            'end Proof.Notation\n',
        )
        body = (
            'theorem drains_idle : True := by\n'
            '  let _ := describe! "{(by sorry : Nat)}"\n'
            '  trivial\n'
        )
        for opened in (
            "open scoped Proof.Notation\n",
            "open Proof.Notation\n",
            "open Proof\nopen scoped Notation\n",
            "open scoped Proof.Notation in\nprivate ",
        ):
            with self.subTest(opened=opened):
                self.write(PROOFS, f"import Proof.Notation\n{opened}{body}")
                code, err = self.run_main(self.root)
                self.assertEqual(code, 1)
                self.assertIn("contains `sorry`", err)
        for opened in (
            "section UseNotation\nopen scoped Proof.Notation\nend UseNotation\n",
            "open scoped Proof.Notation in\ntheorem earlier : True := trivial\n",
            "namespace Proof.Notation\nend Proof.Notation\n",
        ):
            with self.subTest(opened=opened):
                self.write(PROOFS, f"import Proof.Notation\n{opened}def describe! (s : String) : String := s\n{body}")
                self.assertEqual(self.run_main(self.root), (0, ""))

        for invocation in (
            'open scoped Proof.Notation in describe! "{(by sorry : Nat)}"',
            '(open scoped Proof.Notation in describe! "{(by sorry : Nat)}")',
            'open Proof in open scoped Notation in describe! "{(by sorry : Nat)}"',
            'open scoped Proof.Notation in by let _ := 0; exact describe! "{(by sorry : Nat)}"',
        ):
            with self.subTest(invocation=invocation):
                self.write(
                    PROOFS,
                    f"import Proof.Notation\ntheorem drains_idle : True := by\n  let _ : String := {invocation}\n  trivial\n",
                )
                code, err = self.run_main(self.root)
                self.assertEqual(code, 1)
                self.assertIn("contains `sorry`", err)

        self.write(
            PROOFS,
            'import Proof.Notation\n'
            'def describe! (s : String) : String := s\n'
            'theorem drains_idle : True := by\n'
            '  let _ := (open scoped Proof.Notation in describe! "{0}", describe! "{(by sorry : Nat)}")\n'
            '  let _ := open scoped Proof.Notation in describe! "{0}"; let _ := describe! "{(by sorry : Nat)}"\n'
            '  let _ := open scoped Proof.Notation in describe! "{0}"\n'
            '  let _ := describe! "{(by sorry : Nat)}"\n'
            '  trivial\n',
        )
        self.assertEqual(self.run_main(self.root), (0, ""))

    def test_local_interpolation_ends_with_its_scope(self) -> None:
        macro = '  local macro "describe!" s:interpolatedStr(term) : term => `(s! $s)\n'
        body = (
            'theorem drains_idle : True := by\n'
            '  let _ := describe! "{(by sorry : Nat)}"\n'
            '  trivial\n'
        )
        for label in ("", " Example"):
            with self.subTest(label=label):
                declaration = f"import Lean\nsection{label}\n{macro}mutual\n  def first := 0\n  def second := 1\nend\n"
                self.write(PROOFS, f"{declaration}{body}end{label}\n")
                code, err = self.run_main(self.root)
                self.assertEqual(code, 1)
                self.assertIn("contains `sorry`", err)
                self.write(PROOFS, f"{declaration}end{label}\ndef describe! (s : String) : String := s\n{body}")
                self.assertEqual(self.run_main(self.root), (0, ""))

    def test_anonymous_receiver_in_qualified_admit_passes(self) -> None:
        for proof in (
            "(show Nat → Nat from (·.admit)) 0 = 0 := rfl",
            "(show Nat → Nat from (Nat.succ ·.admit)) 0 = 1 := rfl",
            "True := by\n  let f : Nat → Nat := (·.admit)\n  trivial",
        ):
            with self.subTest(proof=proof):
                self.write(PROOFS, f"def Nat.admit (n : Nat) : Nat := n\ntheorem drains_idle : {proof}\n")
                self.assertEqual(self.run_main(self.root), (0, ""))

    def test_adjacent_tactic_bullets_with_admit_fail(self) -> None:
        for proof in ("by .admit", "by ·.admit", "by (·.admit)", "(by ·.admit)", "by exact (by ·.admit)"):
            with self.subTest(proof=proof):
                self.write(PROOFS, f"theorem drains_idle : True := {proof}\n")
                code, err = self.run_main(self.root)
                self.assertEqual(code, 1)
                self.assertIn("contains `admit`", err)

    def test_quote_inside_lean_guillemet_identifier_does_not_hide_sorry(self) -> None:
        self.write(PROOFS, 'theorem ok : True := trivial\ndef «marker"» := 1\ntheorem bad : False := by sorry\n')
        code, err = self.run_main(self.root)
        self.assertEqual(code, 1)
        self.assertIn("contains `sorry`", err)

    def test_theorem_inside_lean_guillemet_identifier_is_not_a_theorem(self) -> None:
        self.write(PROOFS, 'def «"\ntheorem fake» : Nat := 0\n')
        code, err = self.run_main(self.root)
        self.assertEqual(code, 1)
        self.assertIn("states no theorem", err)

    def test_guillemet_sorry_ax_fails_and_real_theorem_after_fake_counts(self) -> None:
        self.write(PROOFS, "theorem t : False := «sorryAx» False\n")
        code, err = self.run_main(self.root)
        self.assertEqual(code, 1)
        self.assertIn("contains `sorryAx`", err)
        self.write(PROOFS, 'def «"\ntheorem fake» : Nat := 0\ntheorem real : True := trivial\n')
        self.assertEqual(self.run_main(self.root), (0, ""))

    def test_public_theorem_counts_as_theorem(self) -> None:
        for decl in ("public theorem t : True := trivial\n", "@[simp] public protected theorem t : True := trivial\n"):
            with self.subTest(decl=decl):
                self.write(PROOFS, decl)
                self.assertEqual(self.run_main(self.root), (0, ""))

    def test_tests_rs_and_tests_suffix_files_are_not_checked(self) -> None:
        for rel in ("executor/tests.rs", "executor/pool_tests.rs"):
            with self.subTest(rel=rel):
                self.write(f"{SRC}/{rel}", "fn helper() -> u8 { 0 }\n")
                self.assertEqual(self.run_main(self.root), (0, ""))

    def test_forbidden_words_in_lean_strings_and_primed_names_pass(self) -> None:
        self.write(PROOFS, 'theorem h\' : True := trivial\ndef msg : String := "no sorry here"\n')
        self.assertEqual(self.run_main(self.root), (0, ""))

    def test_comment_and_string_contents_do_not_hide_domain_items(self) -> None:
        for text in (
            "// /*\npub struct X;\n// */\n",
            '#[path = "a//b.rs"] mod a; pub struct X;\n',
            '#[doc = "Returns [0, capacity)."]\npub struct X;\n',
            "#[doc = r#\"quote \" and [\"#]\npub struct X;\n",
            "/* outer /* nested */ still comment */\npub struct X;\n",
            "#[doc = '['] mod a;\npub struct X;\n",
            "#[doc = stringify!(b'[')]\npub struct X;\n",
        ):
            with self.subTest(text=text):
                self.assertFalse(check_domain_lean_coverage.is_module_wiring(text))

    def test_wiring_with_comment_markers_in_comments_and_strings_stays_wiring(self) -> None:
        text = (
            "/* outer /* nested */ */\n// it's a \"note\" with /* and [\n"
            '#[path = "x//y.rs"]\nmod x;\n#[doc = "[["]\npub use x::X;\n'
            "mod r#type;\npub use r#type::*;\n"
        )
        self.assertTrue(check_domain_lean_coverage.is_module_wiring(text))

    def test_proofs_without_theorem_fail(self) -> None:
        self.write(PROOFS, "def drains_idle : Bool := true\n-- theorem in a comment\n")
        code, err = self.run_main(self.root)
        self.assertEqual(code, 1)
        self.assertIn("states no theorem", err)

    def test_file_with_struct_and_fn_named_like_wiring_is_checked(self) -> None:
        self.write(
            f"{SRC}/executor/foo.rs",
            "mod inner;\npub use inner::Inner;\npub struct Foo;\nfn helper() -> u8 { 0 }\n",
        )
        code, err = self.run_main(self.root)
        self.assertEqual(code, 1)
        self.assertIn(f"{SRC}/executor/foo.rs: no target", err)

    def test_inline_module_and_const_are_domain_content(self) -> None:
        for text in ("mod inner { pub struct X; }\n", "pub const LIMIT: u32 = 3;\n", "use a::b;\nimpl X {}\n"):
            with self.subTest(text=text):
                self.assertFalse(check_domain_lean_coverage.is_module_wiring(text))

    def test_mod_and_use_only_files_are_wiring(self) -> None:
        text = "// SPDX\n/* note */\n#![no_std]\n#[cfg(test)]\nmod a_test;\npub(crate) use a::{B, C};\nextern crate alloc;\n"
        self.assertTrue(check_domain_lean_coverage.is_module_wiring(text))

    def test_new_file_in_real_tree_without_registration_fails(self) -> None:
        tree = self.root / "real"
        shutil.copytree(ROOT / SRC, tree / SRC)
        for source in (*(ROOT / TARGETS_DIR).glob("*.json"), *(ROOT / "tools/lean").glob("*/Proofs.lean")):
            dest = tree / source.relative_to(ROOT)
            dest.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy(source, dest)
        self.assertEqual(self.run_main(tree), (0, ""))
        (tree / SRC / "supervision/new_policy.rs").write_text("pub struct NewPolicy;\n", encoding="utf-8")
        code, err = self.run_main(tree)
        self.assertEqual(code, 1)
        self.assertIn(f"{SRC}/supervision/new_policy.rs: no target", err)


if __name__ == "__main__":
    unittest.main()
