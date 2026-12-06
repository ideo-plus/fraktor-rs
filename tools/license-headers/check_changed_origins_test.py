"""check_changed_origins.py の試験（#1220・#1416）。原典の git リポジトリは要らない。

    uv run --with pyyaml python3 tools/license-headers/check_changed_origins_test.py
"""
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

import check_changed_origins as o  # noqa: E402
from header_core import apply_header  # noqa: E402

LIGHTBEND = "// Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>"


def git(repo, *args):
    return subprocess.run(
        ["git", "-c", "user.name=t", "-c", "user.email=t@e", "-C", str(repo), *args],
        check=True, capture_output=True, text=True,
    ).stdout.strip()


class LostNotice(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.repo = Path(self.tmp.name)
        git(self.repo, "init", "-q")
        self.path = self.repo / "crates/a/src/x.rs"
        self.path.parent.mkdir(parents=True)
        self.headed = apply_header("pub fn x() {}\n", "pekko")
        self.assertIn(LIGHTBEND, self.headed)
        self.path.write_text(self.headed, encoding="utf-8")
        git(self.repo, "add", "-A")
        git(self.repo, "commit", "-qm", "base")
        self.base = git(self.repo, "rev-parse", "HEAD")

    def tearDown(self):
        self.tmp.cleanup()

    def errors(self):
        return o.lost_notice_errors(self.repo, self.base, o.changed_rust_files(self.repo, self.base))

    def test_an_unchanged_notice_passes(self):
        self.path.write_text(self.headed + "pub fn y() {}\n", encoding="utf-8")
        self.assertEqual(self.errors(), [])

    def test_a_removed_notice_fails(self):
        self.path.write_text(self.headed.replace(LIGHTBEND + "\n//\n", ""), encoding="utf-8")
        self.assertEqual(len(self.errors()), 1)
        self.assertIn("notice-lost crates/a/src/x.rs", self.errors()[0])

    def test_a_replaced_notice_fails(self):
        self.path.write_text(self.headed.replace("2009-2022", "2011-2022"), encoding="utf-8")
        self.assertIn("notice-lost", self.errors()[0])

    def test_an_added_notice_passes(self):
        self.path.write_text(self.headed.replace(LIGHTBEND, LIGHTBEND + "\n//\n// Copyright 2015 Example."), encoding="utf-8")
        self.assertEqual(self.errors(), [])

    def test_a_moved_file_is_compared_with_its_old_path(self):
        git(self.repo, "mv", "crates/a/src/x.rs", "crates/a/src/moved.rs")
        moved = self.repo / "crates/a/src/moved.rs"
        self.assertEqual(self.errors(), [])
        moved.write_text(self.headed.replace(LIGHTBEND + "\n//\n", ""), encoding="utf-8")
        self.assertIn("notice-lost crates/a/src/moved.rs（base では crates/a/src/x.rs）", self.errors()[0])

    def test_a_new_file_is_listed_without_a_base_path(self):
        new = self.repo / "crates/a/src/new.rs"
        new.write_text("pub fn n() {}\n", encoding="utf-8")
        git(self.repo, "add", "-N", "crates/a/src/new.rs")
        self.assertIn(("A", None, "crates/a/src/new.rs"), o.changed_rust_files(self.repo, self.base))
        self.assertEqual(self.errors(), [])


if __name__ == "__main__":
    unittest.main()
