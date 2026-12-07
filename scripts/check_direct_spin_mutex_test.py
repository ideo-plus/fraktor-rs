#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Tests for scripts/check_direct_spin_mutex.py (#1286, stage 0)."""

from __future__ import annotations

import json
import subprocess
import sys
import tempfile
import unittest
from collections import Counter
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

import check_direct_spin_mutex as gate  # noqa: E402

REPO = Path(__file__).resolve().parent.parent
KERNEL = "crates/fraktor-actor-kernel/src/kernel"

APPROVED_ENTRY = {
    "id": "sample",
    "kind": "pending",
    "issue": 1,
    "reason": "a place the owner approved",
    "locations": [{"file": f"{KERNEL}/held.rs", "line": "held: spin::Mutex<u8>,"}],
}


class Fixture:
    """A repository with a kernel source tree, a baseline, and an exclusion list."""

    def __init__(self, files: dict[str, str], baseline: dict[str, int], entries: list[dict]) -> None:
        self._dir = tempfile.TemporaryDirectory()
        self.root = Path(self._dir.name)
        (self.root / "scripts").mkdir()
        for path, text in files.items():
            self.write(path, text)
        self.set_baseline(baseline)
        self.set_entries(entries)

    def close(self) -> None:
        self._dir.cleanup()

    def write(self, path: str, text: str) -> None:
        target = self.root / path
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(text, encoding="utf-8")

    def set_baseline(self, files: dict[str, int]) -> None:
        self.write(gate.BASELINE_REL, json.dumps({"files": files}))

    def set_entries(self, entries: list[dict]) -> None:
        self.write(gate.EXCLUSIONS_REL, json.dumps({"entries": entries}))

    def commit(self) -> str:
        def run(*args: str) -> str:
            return subprocess.run(["git", "-C", str(self.root), *args], check=True, capture_output=True, text=True).stdout

        if not (self.root / ".git").exists():
            run("init", "-q")
            run("config", "user.email", "test@example.com")
            run("config", "user.name", "test")
        run("add", "-A")
        run("commit", "-q", "-m", "base")
        return run("rev-parse", "HEAD").strip()

    def check(self, base: str | None = None, approved: frozenset[str] | None = None) -> tuple[list[str], list[str]]:
        approved = approved if approved is not None else frozenset({gate.entry_digest(APPROVED_ENTRY)})
        errors, notices, _ = gate.check(self.root, base, approved)
        return errors, notices


class CountTest(unittest.TestCase):
    def test_counts_spin_paths_and_bare_names_of_a_file_that_imports_them(self) -> None:
        text = "\n".join([
            "use spin::{Mutex, MutexGuard};",
            "struct A { a: Mutex<u8>, b: spin::Mutex<u8> }",
            "fn f(g: MutexGuard<'_, u8>) {}",
        ])
        # The grouped `use` names no path through `spin` and is not counted; its names are, where used.
        self.assertEqual(gate.count_text(text), 3)

    def test_ignores_other_mutexes_comments_and_strings(self) -> None:
        text = "\n".join([
            "use std::sync::Mutex;",
            "struct A { a: Mutex<u8>, c: critical_section::Mutex<u8> }",
            "// spin::Mutex in a comment",
            '/// a doc that names spin::Mutex',
            'const S: &str = "spin::Mutex";',
        ])
        self.assertEqual(gate.count_text(text), 0)

    def test_skips_the_excluded_lines(self) -> None:
        text = "a: spin::Mutex<u8>,\nb: spin::Mutex<u8>,"
        self.assertEqual(gate.count_text(text, Counter({"a: spin::Mutex<u8>,": 1})), 1)

    def test_a_second_copy_of_an_excluded_line_counts(self) -> None:
        text = "a: spin::Mutex<u8>,\na: spin::Mutex<u8>,"
        self.assertEqual(gate.count_text(text, Counter({"a: spin::Mutex<u8>,": 1})), 1)

    def test_counts_the_names_a_glob_import_brings_in(self) -> None:
        self.assertEqual(gate.count_text("use spin::*;\nstruct A { a: Mutex<u8> }\nfn f() { Mutex::new(0); }"), 2)

    def test_counts_the_names_of_a_split_import_with_aliases(self) -> None:
        text = "use spin::{\n  Mutex,\n  MutexGuard as Held,\n};\nstruct A { a: Mutex<u8>, b: Held<'_, u8> }"
        self.assertEqual(gate.count_text(text), 2)

    def test_counts_paths_through_spin_modules(self) -> None:
        text = "use spin::mutex::Mutex;\nstruct A { a: Mutex<u8>, b: spin::mutex::Mutex<u8>, c: ::spin::MutexGuard<'_, u8> }"
        self.assertEqual(gate.count_text(text), 4)

    def test_a_bare_name_counts_only_when_it_came_from_spin(self) -> None:
        text = "use spin::MutexGuard;\nuse critical_section::Mutex;\nstruct A { a: Mutex<u8>, b: MutexGuard<'_, u8> }"
        self.assertEqual(gate.count_text(text), 2)

    def test_ignores_block_comments_and_strings_across_lines(self) -> None:
        text = "\n".join([
            "/* spin::Mutex",
            "   /* nested spin::Mutex */ spin::Mutex */",
            'const S: &str = "a',
            'spin::Mutex";',
            'const R: &str = r#"spin::Mutex"#;',
            "fn f<'a>(x: &'a u8) -> char { '\"' }",
        ])
        self.assertEqual(gate.count_text(text), 0)

    def test_test_files_are_not_kernel_code(self) -> None:
        for path in ("a/b_test.rs", "a/stage4b_tests.rs", "a/tests.rs", "a/tests/x.rs"):
            self.assertTrue(gate.is_test_path(path), path)
        self.assertFalse(gate.is_test_path("a/testing.rs"))


class GrowthTest(unittest.TestCase):
    def setUp(self) -> None:
        self.fixture = Fixture(
            {f"{KERNEL}/old.rs": "struct Old { a: spin::Mutex<u8> }\n", f"{KERNEL}/old_test.rs": "spin::Mutex::new(0);\n"},
            {f"{KERNEL}/old.rs": 1},
            [],
        )

    def tearDown(self) -> None:
        self.fixture.close()

    def test_the_tree_at_its_baseline_passes(self) -> None:
        self.assertEqual(self.fixture.check(), ([], []))

    def test_one_more_in_a_new_file_fails(self) -> None:
        self.fixture.write(f"{KERNEL}/new.rs", "struct New { a: spin::Mutex<u8> }\n")
        errors, _ = self.fixture.check()
        self.assertEqual(len(errors), 1)
        self.assertIn("new.rs: 1 direct spin::Mutex mention(s), 0 allowed", errors[0])
        self.assertIn("LockCell", errors[0])

    def test_one_more_in_a_file_that_has_some_fails(self) -> None:
        self.fixture.write(f"{KERNEL}/old.rs", "struct Old { a: spin::Mutex<u8>, b: spin::Mutex<u8> }\n")
        errors, _ = self.fixture.check()
        self.assertEqual(len(errors), 1)
        self.assertIn("old.rs: 2 direct spin::Mutex mention(s), 1 allowed", errors[0])

    def test_a_test_file_may_add_some(self) -> None:
        self.fixture.write(f"{KERNEL}/more_test.rs", "spin::Mutex::new(0);\n")
        self.assertEqual(self.fixture.check()[0], [])

    def test_fewer_than_the_baseline_passes_with_a_notice(self) -> None:
        self.fixture.write(f"{KERNEL}/old.rs", "struct Old;\n")
        errors, notices = self.fixture.check()
        self.assertEqual(errors, [])
        self.assertIn("below the baseline 1", notices[0])

    def test_a_count_that_went_down_at_the_base_cannot_grow_back_to_the_baseline(self) -> None:
        self.fixture.write(f"{KERNEL}/old.rs", "struct Old;\n")
        base = self.fixture.commit()
        self.fixture.write(f"{KERNEL}/old.rs", "struct Old { a: spin::Mutex<u8> }\n")
        errors, _ = self.fixture.check(base)
        self.assertEqual(len(errors), 1)
        self.assertIn("1 direct spin::Mutex mention(s), 0 allowed", errors[0])

    def test_raising_the_baseline_against_the_base_fails(self) -> None:
        base = self.fixture.commit()
        self.fixture.write(f"{KERNEL}/old.rs", "struct Old { a: spin::Mutex<u8>, b: spin::Mutex<u8> }\n")
        self.fixture.set_baseline({f"{KERNEL}/old.rs": 2})
        errors, _ = self.fixture.check(base)
        self.assertTrue(any("grows from 1 to 2" in error for error in errors), errors)

    def test_update_lowers_the_baseline_and_never_raises_it(self) -> None:
        self.fixture.write(f"{KERNEL}/old.rs", "struct Old;\n")
        self.fixture.write(f"{KERNEL}/new.rs", "struct New { a: spin::Mutex<u8> }\n")
        _, _, counts = gate.check(self.fixture.root, None, frozenset())
        gate.update_baseline(self.fixture.root, counts)
        self.assertEqual(gate.load_json(self.fixture.root / gate.BASELINE_REL)["files"], {})


class ExclusionTest(unittest.TestCase):
    def setUp(self) -> None:
        self.fixture = Fixture(
            {f"{KERNEL}/held.rs": "struct Held {\n  held: spin::Mutex<u8>,\n  other: spin::Mutex<u8>,\n}\n"},
            {f"{KERNEL}/held.rs": 1},
            [APPROVED_ENTRY],
        )

    def tearDown(self) -> None:
        self.fixture.close()

    def test_an_approved_entry_is_not_counted(self) -> None:
        self.assertEqual(self.fixture.check(), ([], []))

    def test_adding_a_place_the_owner_did_not_approve_fails(self) -> None:
        unapproved = {**APPROVED_ENTRY, "id": "other", "locations": [{"file": f"{KERNEL}/held.rs", "line": "other: spin::Mutex<u8>,"}]}
        self.fixture.set_entries([APPROVED_ENTRY, unapproved])
        self.fixture.set_baseline({f"{KERNEL}/held.rs": 0})
        errors, _ = self.fixture.check()
        self.assertTrue(any("`other` is not one the owner approved" in error for error in errors), errors)
        self.assertTrue(any("held.rs: 1 direct spin::Mutex mention(s), 0 allowed" in error for error in errors), errors)

    def test_widening_an_approved_entry_fails(self) -> None:
        widened = {**APPROVED_ENTRY, "locations": [*APPROVED_ENTRY["locations"], {"file": f"{KERNEL}/held.rs", "line": "other: spin::Mutex<u8>,"}]}
        self.fixture.set_entries([widened])
        errors, _ = self.fixture.check()
        self.assertTrue(any("`sample` is not one the owner approved" in error for error in errors), errors)

    def test_an_entry_whose_line_is_gone_fails(self) -> None:
        self.fixture.write(f"{KERNEL}/held.rs", "struct Held {\n  other: spin::Mutex<u8>,\n}\n")
        errors, _ = self.fixture.check()
        self.assertTrue(any("no longer has" in error for error in errors), errors)

    def test_removing_an_entry_needs_no_approval(self) -> None:
        self.fixture.set_entries([])
        self.fixture.set_baseline({f"{KERNEL}/held.rs": 2})
        self.assertEqual(self.fixture.check()[0], [])


class RepositoryTest(unittest.TestCase):
    def test_the_repository_passes_against_its_baseline(self) -> None:
        errors, _, _ = gate.check(REPO, None, gate.APPROVED_EXCLUSION_DIGESTS)
        self.assertEqual(errors, [])

    def test_the_repository_list_has_only_approved_entries_and_names_the_issues(self) -> None:
        entries = gate.load_json(REPO / gate.EXCLUSIONS_REL)["entries"]
        self.assertLessEqual(len(entries), 5)
        for entry in entries:
            self.assertIn(gate.entry_digest(entry), gate.APPROVED_EXCLUSION_DIGESTS, entry["id"])
            if entry["kind"] == "pending":
                self.assertIsInstance(entry.get("issue"), int, entry["id"])


if __name__ == "__main__":
    unittest.main()
