#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
import json
import os
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

import bug_pr_mbt_routes  # noqa: E402
import mbt_registry  # noqa: E402
import mbt_test_selection  # noqa: E402

ROOT = Path(__file__).resolve().parents[1]
LEGACY = (mbt_registry.TARGETS_FILE, mbt_registry.REPLAYS_FILE, mbt_registry.QUINT_FILE)
GIT_ENV = {**os.environ, "GIT_CONFIG_GLOBAL": os.devnull, "GIT_CONFIG_NOSYSTEM": "1"}


def git(root, *args, check=True):
    command = ["git", "-C", str(root), "-c", "user.name=t", "-c", "user.email=t@example.invalid", *args]
    return subprocess.run(command, capture_output=True, text=True, env=GIT_ENV, check=check)


def write(root, path, value):
    target = root / path
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(json.dumps(value, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


def replay_row(spec, test):
    return {"spec": spec, "package": "p", "target": "t", "test": test, "job": "quint", "step": "s"}


def quint_entry(spec):
    return {"spec": spec, "main": Path(spec).stem, "invariant": "invariant", "max_steps": 5}


def target_row(spec, replay):
    return {"issue": 1, "spec": spec, "module": Path(spec).stem, "replay": replay}


def add_registration(root, name):
    spec = f"crates/c/specs/{name}.qnt"
    write(root, f"{mbt_registry.REPLAYS_DIR}/{name}-replay.json", replay_row(spec, f"{name}_test"))
    write(root, f"{mbt_registry.TARGETS_DIR}/bug-{name}.json", target_row(spec, f"{name}-replay"))
    write(root, f"{mbt_registry.QUINT_DIR}/{name}.json", quint_entry(spec))


def append_legacy_registration(root, name):
    spec = f"crates/c/specs/{name}.qnt"
    replays = json.loads((root / mbt_registry.REPLAYS_FILE).read_text())
    replays[spec] = {f"{name}-replay": {k: v for k, v in replay_row(spec, f"{name}_test").items() if k != "spec"}}
    write(root, mbt_registry.REPLAYS_FILE, replays)


class Repo:
    def __init__(self, root):
        self.root = root
        git(root, "init", "-q", "-b", "main")

    def commit(self, message):
        git(self.root, "add", "-A")
        git(self.root, "commit", "-q", "-m", message)
        return git(self.root, "rev-parse", "HEAD").stdout.strip()

    def branch(self, name, start, change):
        git(self.root, "checkout", "-q", "-b", name, start)
        change(self.root)
        return self.commit(name)

    def merge_tree(self, left, right):
        return git(self.root, "merge-tree", "--write-tree", left, right, check=False)


class SplitTests(unittest.TestCase):
    """Moving the real single files into the directories leaves every reader's result unchanged."""

    def setUp(self):
        self.root = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.root)
        for path in LEGACY:
            (self.root / path).parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(ROOT / path, self.root / path)

    def readers(self):
        tree = mbt_registry.WorkTree(self.root)
        snapshot = mbt_registry.GitTree(self.root, "HEAD")
        return {
            "dump": mbt_registry.dump(tree),
            "replays": mbt_test_selection.load_replays(self.root),
            "targets": mbt_test_selection.targets_by_replay(self.root),
            "routes": bug_pr_mbt_routes.catalog_routes(snapshot),
        }

    def test_split_keeps_every_reader_result(self):
        repo = Repo(self.root)
        repo.commit("single files")
        before = self.readers()
        self.assertTrue(before["dump"]["targets"]["targets"])
        self.assertTrue(before["routes"])
        self.assertEqual(mbt_registry.main(["--root", str(self.root), "split"]), 0)
        for path in LEGACY:
            self.assertFalse((self.root / path).exists(), path)
        repo.commit("one file per entry")
        self.assertEqual(self.readers(), before)

    def test_quint_manifest_has_every_spec_once(self):
        expected = json.loads((ROOT / mbt_registry.QUINT_FILE).read_text())["specs"]
        mbt_registry.split(self.root)
        output = self.root / "out/manifest.json"
        self.assertEqual(mbt_registry.main(["--root", str(self.root), "quint-manifest", str(output)]), 0)
        specs = json.loads(output.read_text())["specs"]
        key = lambda entry: entry["spec"]  # noqa: E731
        self.assertEqual(sorted(specs, key=key), sorted(expected, key=key))

    def test_quint_manifest_for_one_spec_has_only_that_spec(self):
        expected = json.loads((ROOT / mbt_registry.QUINT_FILE).read_text())["specs"][1]
        mbt_registry.split(self.root)
        output = self.root / "out/manifest.json"
        command = ["--root", str(self.root), "quint-manifest", str(output), "--spec"]
        self.assertEqual(mbt_registry.main([*command, expected["spec"]]), 0)
        self.assertEqual(json.loads(output.read_text())["specs"], [expected])
        output.unlink()
        self.assertEqual(mbt_registry.main([*command, "crates/none/specs/none.qnt"]), 1)
        self.assertFalse(output.exists())


class ParallelBranchTests(unittest.TestCase):
    """Two PRs that each register a different entry merge without a conflict."""

    def setUp(self):
        self.root = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.root)
        self.repo = Repo(self.root)
        add_registration(self.root, "base")
        write(self.root, mbt_registry.REPLAYS_FILE, {})
        self.base = self.repo.commit("base")

    def test_entries_added_as_files_do_not_conflict(self):
        left = self.repo.branch("left", self.base, lambda root: add_registration(root, "left"))
        right = self.repo.branch("right", self.base, lambda root: add_registration(root, "right"))
        merged = self.repo.merge_tree(left, right)
        self.assertEqual(merged.returncode, 0, merged.stdout)
        tree = mbt_registry.GitTree(self.root, merged.stdout.split()[0])
        self.assertEqual(set(mbt_registry.load_targets(tree)["targets"]), {"bug-base", "bug-left", "bug-right"})
        self.assertEqual({rid for rows in mbt_registry.load_replays(tree).values() for rid in rows},
                         {"base-replay", "left-replay", "right-replay"})
        self.assertEqual(len(mbt_registry.load_quint(tree)["specs"]), 3)

    def test_entries_appended_to_the_single_file_conflict(self):
        left = self.repo.branch("left", self.base, lambda root: append_legacy_registration(root, "left"))
        right = self.repo.branch("right", self.base, lambda root: append_legacy_registration(root, "right"))
        merged = self.repo.merge_tree(left, right)
        self.assertEqual(merged.returncode, 1, merged.stdout)
        self.assertIn(mbt_registry.REPLAYS_FILE, merged.stdout)

    def test_the_same_id_on_two_branches_conflicts(self):
        def register(test):
            return lambda root: write(root, f"{mbt_registry.REPLAYS_DIR}/same.json", replay_row("crates/c/specs/s.qnt", test))
        left = self.repo.branch("left", self.base, register("left_test"))
        right = self.repo.branch("right", self.base, register("right_test"))
        self.assertEqual(self.repo.merge_tree(left, right).returncode, 1)


class ValidationTests(unittest.TestCase):
    def setUp(self):
        self.root = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.root)
        self.tree = mbt_registry.WorkTree(self.root)

    def test_an_id_in_both_the_single_file_and_a_file_is_rejected(self):
        spec = "crates/c/specs/s.qnt"
        write(self.root, mbt_registry.REPLAYS_FILE, {spec: {"r": replay_row(spec, "t")}})
        write(self.root, f"{mbt_registry.REPLAYS_DIR}/r.json", replay_row(spec, "t"))
        with self.assertRaisesRegex(ValueError, "`r` が"):
            mbt_registry.load_replays(self.tree)
        write(self.root, mbt_registry.TARGETS_FILE, {"targets": {"bug-1": target_row(spec, "r")}, "retired": {}})
        write(self.root, f"{mbt_registry.TARGETS_DIR}/bug-1.json", target_row(spec, "r"))
        with self.assertRaisesRegex(ValueError, "`bug-1` が"):
            mbt_registry.load_targets(self.tree)
        write(self.root, mbt_registry.QUINT_FILE, {"specs": [quint_entry(spec)]})
        write(self.root, f"{mbt_registry.QUINT_DIR}/s.json", quint_entry(spec))
        with self.assertRaisesRegex(ValueError, f"`{spec}` が"):
            mbt_registry.load_quint(self.tree)

    def test_a_quint_file_must_be_named_after_its_spec(self):
        write(self.root, f"{mbt_registry.QUINT_DIR}/other.json", quint_entry("crates/c/specs/s.qnt"))
        with self.assertRaisesRegex(ValueError, "ファイル名"):
            mbt_registry.load_quint(self.tree)

    def test_a_replay_file_must_name_its_spec(self):
        write(self.root, f"{mbt_registry.REPLAYS_DIR}/r.json", {"test": "t"})
        with self.assertRaisesRegex(ValueError, "`spec` がない"):
            mbt_registry.load_replays(self.tree)

    def test_no_replay_registry_fails_the_selection_check(self):
        with self.assertRaisesRegex(ValueError, "登録も無い"):
            mbt_test_selection.load_replays(self.root)

    def test_no_quint_registry_fails_the_manifest(self):
        output = self.root / "manifest.json"
        self.assertEqual(mbt_registry.main(["--root", str(self.root), "quint-manifest", str(output)]), 1)
        write(self.root, mbt_registry.QUINT_FILE, {"specs": []})
        self.assertEqual(mbt_registry.main(["--root", str(self.root), "quint-manifest", str(output)]), 1)
        self.assertFalse(output.exists())

    def test_a_split_that_would_merge_two_entries_changes_nothing(self):
        specs = [quint_entry("crates/a/specs/switch.qnt"), quint_entry("crates/b/specs/switch.qnt")]
        write(self.root, mbt_registry.QUINT_FILE, {"specs": specs})
        with self.assertRaisesRegex(ValueError, "2件ある"):
            mbt_registry.split(self.root)
        self.assertEqual(json.loads((self.root / mbt_registry.QUINT_FILE).read_text())["specs"], specs)
        self.assertFalse((self.root / mbt_registry.QUINT_DIR).exists())

    def test_a_split_keeps_a_registry_that_has_no_entries(self):
        write(self.root, mbt_registry.REPLAYS_FILE, {})
        write(self.root, mbt_registry.TARGETS_FILE, {"targets": {}, "retired": {"bug-9": "#9 を外した"}})
        mbt_registry.split(self.root)
        self.assertEqual(mbt_test_selection.load_replays(self.root), [])
        self.assertTrue(mbt_registry.exists(self.tree, mbt_registry.TARGETS_FILE, mbt_registry.TARGETS_DIR, mbt_registry.RETIRED_DIR))
        self.assertFalse((self.root / mbt_registry.TARGETS_FILE).exists())

    def test_a_single_file_without_its_list_is_rejected(self):
        write(self.root, mbt_registry.TARGETS_FILE, {"target": {}})
        with self.assertRaisesRegex(ValueError, "`targets` がない"):
            mbt_registry.load_targets(self.tree)
        write(self.root, mbt_registry.QUINT_FILE, {"spec": []})
        with self.assertRaisesRegex(ValueError, "`specs` がない"):
            mbt_registry.load_quint(self.tree)

    def test_a_retired_target_is_read_from_its_own_file(self):
        write(self.root, f"{mbt_registry.RETIRED_DIR}/bug-9.json", "#9 の対象を別の run へ移管")
        self.assertEqual(mbt_registry.load_targets(self.tree)["retired"], {"bug-9": "#9 の対象を別の run へ移管"})


if __name__ == "__main__":
    unittest.main()
