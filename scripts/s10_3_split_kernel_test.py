#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Tests for s10_3_split_kernel.py."""

from __future__ import annotations

import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import tomllib
import unittest
from collections import Counter
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

import s10_3_split_kernel as split  # noqa: E402
from compare_test_runs import Mapping, Place, Ran, compare_runs, read_map  # noqa: E402

REPO = Path(__file__).resolve().parents[1]

# The tracked paths the script reads or writes, copied into a scratch repository.
SCRATCH_PATHS = (
    ".github/workflows/ci.yml",
    "AGENTS.md",
    "Cargo.lock",
    "Cargo.toml",
    "crates/fraktor-actor",
    "rustfmt.toml",
    "docs/design/issue-206-file-origin.tsv",
    "mbt-replays.json",
    "scripts/aislop-accepted.json",
    "scripts/check_crate_dependencies.py",
    "scripts/check_crate_dependencies_test.py",
    "scripts/check_kernel_source_tests_manifest.py",
    "scripts/check_kernel_source_tests_manifest_test.py",
    "scripts/compare_test_runs.py",
    "scripts/condition_one_coverage.py",
    "scripts/fsm_timer_scan_coverage.py",
    "scripts/issue-263/irq-model/irq_model_test.rs",
    "scripts/mbt_test_selection_test.py",
    "scripts/src-hygiene-allow-baseline.json",
    "tools/embedded-link-check",
    "tools/jdk-utf8-replacement/check_counts.py",
    "tools/kernel-source-tests",
    "tools/no-std-reentry-verify/Cargo.lock",
    "tools/no-test-support-verify/Cargo.lock",
    "tools/syn-check/src/rules/module_wiring/port_reexport.rs",
)


# Whether HEAD is already split. The copy then carries the kernel crate too,
# and only the checks that hold on a split tree run.
ALREADY_SPLIT = (REPO / split.KERNEL / "Cargo.toml").exists()
ARCHIVED = (*SCRATCH_PATHS, split.KERNEL) if ALREADY_SPLIT else SCRATCH_PATHS


def git(root: Path, *args: str) -> str:
    return subprocess.run(["git", "-C", str(root), *args], check=True, capture_output=True, text=True).stdout


class TextTransformsTest(unittest.TestCase):
    def test_the_blocking_cfg_becomes_the_feature_only_inside_a_cfg(self) -> None:
        text = (
            "#[cfg(fraktor_blocking_api)]\n"
            "  #[cfg(not(fraktor_blocking_api))]\n"
            "#[cfg(all(test, fraktor_blocking_api))]\n"
            "let fraktor_blocking_api_like = 1;\n"
        )
        self.assertEqual(
            split.replace_blocking_cfg(text),
            '#[cfg(feature = "blocking-api")]\n'
            '  #[cfg(not(feature = "blocking-api"))]\n'
            '#[cfg(all(test, feature = "blocking-api"))]\n'
            "let fraktor_blocking_api_like = 1;\n",
        )

    def test_doc_examples_name_the_kernel_crate_and_code_is_left_alone(self) -> None:
        text = (
            "/// use fraktor_actor::kernel::byte_string::ByteString;\n"
            "//! fraktor_actor::library_extension!(Id);\n"
            "/// use fraktor_actor_port::Clock;\n"
            "use fraktor_actor::kernel::x;\n"
        )
        self.assertEqual(
            split.rewrite_doc_examples(text),
            "/// use fraktor_actor_kernel::kernel::byte_string::ByteString;\n"
            "//! fraktor_actor_kernel::library_extension!(Id);\n"
            "/// use fraktor_actor_port::Clock;\n"
            "use fraktor_actor::kernel::x;\n",
        )

    def test_includes_keep_naming_the_same_file_after_the_move(self) -> None:
        old = f"{split.OLD_SOURCE}/executor/stage4a/a_test.rs"
        new = f"{split.NEW_SOURCE}/executor/stage4a/a_test.rs"
        text = (
            'const A: &str = include_str!("../../../../tests/x_traces.json");\n'
            'const B: &[u8] = include_bytes!("../sibling.bin");\n'
        )
        self.assertEqual(
            split.rewrite_includes(text, old, new),
            'const A: &str = include_str!("../../../../../fraktor-actor/tests/x_traces.json");\n'
            'const B: &[u8] = include_bytes!("../sibling.bin");\n',
        )

    def test_runs_of_one_line_uses_sort_as_rustfmt_does(self) -> None:
        text = (
            "use core::time::Duration;\n"
            "\n"
            "use fraktor_actor_kernel::kernel::sync::Arc;\n"
            "use fraktor_actor_adaptor_std::UnwindCatcher;\n"
            "use fraktor_actor_port::WakeSignal;\n"
            "use fraktor_actor_port::supervision::FailureCatcher;\n"
            "use crate::x::Y;\n"
            "\n"
            "fn f() {}\n"
        )
        self.assertEqual(
            split.sort_use_runs(text),
            "use core::time::Duration;\n"
            "\n"
            "use crate::x::Y;\n"
            "use fraktor_actor_adaptor_std::UnwindCatcher;\n"
            "use fraktor_actor_kernel::kernel::sync::Arc;\n"
            "use fraktor_actor_port::supervision::FailureCatcher;\n"
            "use fraktor_actor_port::WakeSignal;\n"
            "\n"
            "fn f() {}\n",
        )

    def test_the_lock_gains_the_kernel_and_the_bundle_loses_what_moved(self) -> None:
        lock = (
            "version = 4\n\n"
            '[[package]]\nname = "fraktor-actor"\nversion = "0.0.0"\ndependencies = [\n'
            ' "critical-section",\n "fraktor-actor-adaptor-std",\n "fraktor-actor-port",\n "itf",\n'
            ' "linkme",\n "portable-atomic",\n "portable-atomic-util",\n "spin",\n]\n\n'
            '[[package]]\nname = "fraktor-actor-port"\nversion = "0.0.0"\n\n'
            '[[package]]\nname = "zzz"\nversion = "1.0.0"\n'
        )
        once = split.edit_lock(lock, with_dev=True)
        self.assertEqual(split.edit_lock(once, with_dev=True), once)
        self.assertTrue(once.endswith('name = "zzz"\nversion = "1.0.0"\n'))
        self.assertIn(
            '[[package]]\nname = "fraktor-actor"\nversion = "0.0.0"\ndependencies = [\n'
            ' "critical-section",\n "fraktor-actor-adaptor-std",\n "fraktor-actor-kernel",\n'
            ' "fraktor-actor-port",\n "itf",\n "spin",\n]\n\n',
            once,
        )
        self.assertIn(
            '[[package]]\nname = "fraktor-actor-kernel"\nversion = "0.0.0"\ndependencies = [\n'
            ' "critical-section",\n "fraktor-actor-port",\n "itf",\n "linkme",\n "portable-atomic",\n'
            ' "portable-atomic-util",\n "spin",\n]\n\n[[package]]\nname = "fraktor-actor-port"',
            once,
        )
        without_dev = split.edit_lock(lock, with_dev=False)
        self.assertNotIn(' "itf",\n "linkme"', without_dev)

    def test_the_kernel_manifest_has_the_dependencies_of_the_kernel_source_tests(self) -> None:
        kernel = tomllib.loads(split.KERNEL_MANIFEST)
        copy = tomllib.loads((REPO / "tools/kernel-source-tests/Cargo.toml").read_text(encoding="utf-8"))

        def resolved(table: dict, base: Path) -> dict:
            return {
                name: {**spec, "path": str((base / spec["path"]).resolve())} if isinstance(spec, dict) and "path" in spec else spec
                for name, spec in table.items()
            }

        kernel_dir, copy_dir = REPO / split.KERNEL, REPO / "tools/kernel-source-tests"
        self.assertEqual(resolved(kernel["dependencies"], kernel_dir), resolved(copy["dependencies"], copy_dir))
        self.assertEqual(kernel["target"], copy["target"])
        self.assertEqual(sorted(kernel["features"]), ["blocking-api", "test-support"])
        self.assertEqual(kernel["dependencies"]["linkme"], "=0.3.38")
        self.assertEqual(
            {name: spec for name, spec in copy["dev-dependencies"].items() if name != "kernel-test-host"},
            kernel["dev-dependencies"],
        )

    def test_the_kernel_build_script_is_the_bundles_without_the_cfg(self) -> None:
        base = "e9e15c8e8"
        old = subprocess.run(
            ["git", "-C", str(REPO), "show", f"{base}:crates/fraktor-actor/build.rs"], capture_output=True, text=True
        )
        if old.returncode != 0:
            self.skipTest(f"{base} is not in this clone")
        code = old.stdout[old.stdout.index("use std::env;") :]
        for line in (
            "\n/// The cfg the kernel builds its blocking waits under.\n",
            'const BLOCKING_API_CFG: &str = "fraktor_blocking_api";\n\n',
            '  println!("cargo::rustc-check-cfg=cfg({BLOCKING_API_CFG})");\n',
            '  if env::var_os("CARGO_FEATURE_STD").is_some() {\n',
            '    println!("cargo::rustc-cfg={BLOCKING_API_CFG}");\n  }\n',
        ):
            self.assertIn(line, code)
            code = code.replace(line, "\n" if line.startswith("\n") else "", 1)
        self.assertTrue(split.KERNEL_BUILD.endswith(code), "the kernel's build script differs from the bundle's code")

    def test_the_type_prefixes_are_the_crate_names(self) -> None:
        self.assertEqual(split.OLD_TYPE_PREFIX, "fraktor_actor::kernel::")
        self.assertEqual(split.NEW_TYPE_PREFIX, "fraktor_actor_kernel::kernel::")

    def test_the_test_map_moves_the_kernel_tests_to_kernel_source_tests(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "map.tsv"
            path.write_text(split.TEST_MAP_TEXT, encoding="utf-8")
            maps = read_map(path)
        lib = "unittests src/lib.rs [fraktor_actor]"
        before = [
            Ran("check", "cargo test", lib, "kernel::a::tests::one", "ok"),
            Ran("quint (mbt)", "quint-connect MBT", lib, "kernel::b::b_mbt_test::replays", "ok"),
            Ran("kernel-no-std", "kernel unit tests without std (#964)", split.KERNEL_SOURCE_TESTS_LIB, "bundle_source::kernel::a::tests::one", "ok"),
        ]
        after = [
            Ran("kernel-no-std", split.KERNEL_SOURCE_TESTS_STEP, split.KERNEL_SOURCE_TESTS_LIB, "kernel_crate::kernel::a::tests::one", "ok"),
            Ran("quint (mbt)", "quint-connect MBT", split.KERNEL_SOURCE_TESTS_LIB, "kernel_crate::kernel::b::b_mbt_test::replays", "ok"),
            Ran("kernel-no-std", "kernel unit tests without std (#964)", split.KERNEL_SOURCE_TESTS_LIB, "kernel_crate::kernel::a::tests::one", "ok"),
        ]
        diff = compare_runs(before, after, maps["ran"], maps["place"])
        self.assertEqual((diff.missing, diff.added, diff.changed), (Counter(), Counter(), []))


class EditTest(unittest.TestCase):
    def setUp(self) -> None:
        self.root = Path(tempfile.mkdtemp())
        (self.root / "f.txt").write_text("alpha beta\n", encoding="utf-8")
        self.tree = split.Tree(self.root)

    def tearDown(self) -> None:
        shutil.rmtree(self.root)

    def test_a_removal_applies_once_and_then_does_nothing(self) -> None:
        split.replace_once(self.tree, "f.txt", " beta", "")
        split.replace_once(self.tree, "f.txt", " beta", "")
        self.assertEqual(self.tree.read("f.txt"), "alpha\n")

    def test_an_edit_applies_once_and_then_does_nothing(self) -> None:
        split.replace_once(self.tree, "f.txt", "beta", "gamma")
        split.replace_once(self.tree, "f.txt", "beta", "gamma")
        self.assertEqual(self.tree.read("f.txt"), "alpha gamma\n")
        self.assertEqual(self.tree.log, ["edit f.txt"])

    def test_text_in_neither_state_is_drift(self) -> None:
        with self.assertRaises(split.Drift):
            split.replace_once(self.tree, "f.txt", "delta", "epsilon")

    def test_a_created_file_with_other_content_is_drift(self) -> None:
        with self.assertRaises(split.Drift):
            split.write_new(self.tree, "f.txt", "other\n")

    def test_a_half_moved_kernel_is_drift(self) -> None:
        for path in (f"{split.BUNDLE}/src/kernel.rs", f"{split.KERNEL}/src/kernel.rs"):
            (self.root / path).parent.mkdir(parents=True, exist_ok=True)
            (self.root / path).write_text("", encoding="utf-8")
        with self.assertRaises(split.Drift):
            split.step_move_sources(self.tree)

    def test_moved_files_are_listed_and_read_under_their_new_path(self) -> None:
        (self.root / "a/src/kernel").mkdir(parents=True)
        (self.root / "a/src/kernel/x.rs").write_text("x\n", encoding="utf-8")
        self.tree.move("a/src/kernel", "b/src/kernel")
        self.assertEqual(self.tree.files("b/src", ".rs"), ["b/src/kernel/x.rs"])
        self.assertEqual(self.tree.read("b/src/kernel/x.rs"), "x\n")
        self.assertFalse(self.tree.exists("a/src/kernel/x.rs"))
        self.assertEqual(self.tree.files("a/src", ".rs"), [])


class ApplyTest(unittest.TestCase):
    """Applies the split to a copy of the tracked files of HEAD."""

    @classmethod
    def setUpClass(cls) -> None:
        cls.root = Path(tempfile.mkdtemp())
        archive = subprocess.run(
            ["git", "-C", str(REPO), "archive", "HEAD", "--", *ARCHIVED], check=True, capture_output=True
        ).stdout
        subprocess.run(["tar", "-x", "-C", str(cls.root)], input=archive, check=True)
        git(cls.root, "init", "-q")
        git(cls.root, "add", "-A")
        git(cls.root, "-c", "user.name=t", "-c", "user.email=t@example.invalid", "commit", "-q", "-m", "base")
        cls.dry = subprocess.run(
            [sys.executable, str(REPO / "scripts/s10_3_split_kernel.py"), "--dry-run", "--repo", str(cls.root)],
            capture_output=True,
            text=True,
        )
        cls.apply = subprocess.run(
            [sys.executable, str(REPO / "scripts/s10_3_split_kernel.py"), "--apply", "--repo", str(cls.root)],
            capture_output=True,
            text=True,
        )
        cls.again = subprocess.run(
            [sys.executable, str(REPO / "scripts/s10_3_split_kernel.py"), "--apply", "--repo", str(cls.root)],
            capture_output=True,
            text=True,
        )

    @classmethod
    def tearDownClass(cls) -> None:
        shutil.rmtree(cls.root)

    def test_the_dry_run_plans_what_the_apply_does(self) -> None:
        self.assertEqual(self.dry.returncode, 0, self.dry.stderr)
        self.assertEqual(self.apply.returncode, 0, self.apply.stderr)
        self.assertEqual(self.dry.stdout, self.apply.stdout)

    def test_a_second_run_changes_nothing(self) -> None:
        self.assertEqual(self.again.returncode, 0, self.again.stderr)
        steps = [line for line in self.again.stdout.splitlines() if line.startswith("[step_")]
        self.assertEqual(len(steps), len(split.STEPS))
        self.assertTrue(all(line.endswith("(nothing to do)") for line in steps), steps)

    def test_the_kernel_is_its_own_crate_and_the_bundle_reexports_it(self) -> None:
        self.assertFalse((self.root / split.OLD_SOURCE).exists())
        self.assertTrue((self.root / split.NEW_SOURCE / "extension/library_extension.rs").exists())
        self.assertEqual((self.root / split.KERNEL / "src/lib.rs").read_text(encoding="utf-8"), split.KERNEL_LIB)
        bundle_root = (self.root / split.BUNDLE / "src/lib.rs").read_text(encoding="utf-8")
        self.assertIn("pub use fraktor_actor_kernel::kernel;\n", bundle_root)
        self.assertNotIn("pub mod kernel;", bundle_root)

    @unittest.skipIf(ALREADY_SPLIT, "HEAD is already split")
    def test_the_sources_move_with_their_history(self) -> None:
        status = git(self.root, "status", "--porcelain")
        self.assertIn(f"R  {split.BUNDLE}/src/kernel.rs -> {split.KERNEL}/src/kernel.rs", status)

    def test_the_bundle_hands_the_kernels_dependencies_over(self) -> None:
        bundle = tomllib.loads((self.root / split.BUNDLE / "Cargo.toml").read_text(encoding="utf-8"))
        self.assertEqual(
            sorted(bundle["dependencies"]),
            ["fraktor-actor-adaptor-std", "fraktor-actor-kernel", "fraktor-actor-port", "spin"],
        )
        self.assertEqual(sorted(bundle["target"]), ['cfg(not(target_has_atomic = "64"))'])
        self.assertIn("fraktor-actor-kernel/blocking-api", bundle["features"]["std"])
        self.assertEqual(bundle["features"]["test-support"], ["fraktor-actor-kernel/test-support"])

    def test_every_include_of_the_kernel_names_an_existing_file(self) -> None:
        for path in (self.root / split.NEW_SOURCE).rglob("*.rs"):
            for match in split.INCLUDE.finditer(path.read_text(encoding="utf-8")):
                self.assertTrue((path.parent / match.group(2)).is_file(), f"{path}: {match.group(2)}")

    def test_every_spec_the_kernel_tests_open_exists_from_the_directory_they_run_in(self) -> None:
        opened = 0
        for path in (self.root / split.NEW_SOURCE).rglob("*.rs"):
            for literal in re.findall(r'"(\.\./\.\./crates/[^"{]+\.qnt)"', path.read_text(encoding="utf-8")):
                opened += 1
                self.assertTrue((self.root / split.KERNEL_TESTS_DIR / literal).is_file(), f"{path}: {literal}")
        self.assertGreater(opened, 0)
        self.assertNotIn('"specs/', "".join(p.read_text(encoding="utf-8") for p in (self.root / split.NEW_SOURCE).rglob("*.rs")))

    def test_kernel_source_tests_keeps_its_root_and_reaches_the_kernel_crate(self) -> None:
        root = (self.root / "tools/kernel-source-tests/src/lib.rs").read_text(encoding="utf-8")
        self.assertIn('#[path = "kernel_src"]\nmod kernel_crate {\n  pub mod kernel;\n}', root)
        self.assertIn("extern crate kernel_test_host as _;", root)
        manifest = tomllib.loads((self.root / "tools/kernel-source-tests/Cargo.toml").read_text(encoding="utf-8"))
        self.assertEqual(manifest["lib"]["path"], "src/lib.rs")
        kernel = tomllib.loads((self.root / split.KERNEL / "Cargo.toml").read_text(encoding="utf-8"))
        self.assertEqual(kernel["lib"], {"test": False})

    def test_the_kernel_source_link_is_a_relative_link_to_the_kernel_crates_source(self) -> None:
        link = self.root / "tools/kernel-source-tests/src/kernel_src"
        self.assertTrue(link.is_symlink())
        self.assertEqual(os.readlink(link), "../../../crates/fraktor-actor-kernel/src")
        self.assertEqual(link.resolve(), (self.root / split.KERNEL / "src").resolve())
        self.assertTrue((link / "kernel.rs").is_file())
        listed = git(self.root, "ls-files", "-s", "tools/kernel-source-tests/src/kernel_src")
        self.assertTrue(listed.startswith("120000 "), listed)

    def test_ci_runs_no_kernel_test_through_the_bundle(self) -> None:
        ci = (self.root / ".github/workflows/ci.yml").read_text(encoding="utf-8")
        self.assertNotIn('.target.name == "fraktor_actor"', ci)
        self.assertNotIn("--test-package fraktor-actor", ci)
        self.assertEqual(ci.count('.target.name == "kernel_source_tests"'), 2)
        self.assertIn(f"- name: {split.KERNEL_SOURCE_TESTS_STEP}\n", ci)
        coverage = (self.root / "scripts/condition_one_coverage.py").read_text(encoding="utf-8")
        self.assertIn('PREFIX = "kernel_crate::kernel::tests::ownership::"', coverage)
        scan = (self.root / "scripts/fsm_timer_scan_coverage.py").read_text(encoding="utf-8")
        self.assertIn('TEST_MODULE = "kernel_crate::kernel::executor::executor_value::tests::"', scan)

    def test_the_replays_of_the_kernel_name_the_kernel_source_tests_binary(self) -> None:
        rows = json.loads((self.root / split.MBT_REPLAYS).read_text(encoding="utf-8"))
        kernel = [row for entries in rows.values() for row in entries.values() if row["source"].startswith(split.NEW_SOURCE)]
        self.assertTrue(kernel)
        for row in kernel:
            self.assertNotIn("package", row)
            self.assertEqual(row["manifest"], split.KERNEL_SOURCE_TESTS_MANIFEST)
            self.assertEqual(row["target"], split.KERNEL_SOURCE_TESTS_TARGET)
            self.assertTrue(row["test"].startswith(f"{split.KERNEL_SOURCE_TESTS_MODULE}::kernel::"), row["test"])
        ci = (self.root / ".github/workflows/ci.yml").read_text(encoding="utf-8")
        self.assertIn(f"{split.QUINT_MBT_RUN} cargo test --locked --manifest-path {split.KERNEL_SOURCE_TESTS_MANIFEST} ", ci)

    def test_the_kernel_root_has_its_file_origin_row(self) -> None:
        rows = (self.root / "docs/design/issue-206-file-origin.tsv").read_text(encoding="utf-8").splitlines()
        bundle = next(row for row in rows if row.startswith(f"{split.BUNDLE}/src/lib.rs\t"))
        kernel = next(row for row in rows if row.startswith(f"{split.KERNEL}/src/lib.rs\t"))
        self.assertEqual(kernel.split("\t")[1:], bundle.split("\t")[1:])

    def test_no_cfg_of_the_blocking_api_is_left(self) -> None:
        self.assertEqual(
            subprocess.run(["git", "-C", str(self.root), "grep", "-l", split.BLOCKING_CFG], capture_output=True).stdout,
            b"",
        )

    @unittest.skipIf(ALREADY_SPLIT, "HEAD is already split")
    def test_the_bundle_adds_no_reexport_beyond_the_approved_one(self) -> None:
        diff = git(self.root, "diff", "--cached", "--", f"{split.BUNDLE}/src")
        added = [line for line in diff.splitlines() if line.startswith("+pub use") or line.startswith("+  pub use")]
        self.assertEqual(
            sorted(added),
            [
                "+pub use fraktor_actor_kernel::kernel::actor_system::TerminationWaitError;",
                "+pub use fraktor_actor_kernel::kernel;",
            ],
        )

    def test_only_the_listed_places_keep_the_old_source_path(self) -> None:
        self.assertEqual(split.residual_paths(self.root), [])

    def test_the_edited_checks_pass_their_own_tests_on_the_split_tree(self) -> None:
        for script in ("scripts/check_crate_dependencies_test.py", "scripts/check_kernel_source_tests_manifest_test.py"):
            run = subprocess.run([sys.executable, str(self.root / script)], capture_output=True, text=True, cwd=self.root / "scripts")
            self.assertEqual(run.returncode, 0, f"{script}\n{run.stdout}\n{run.stderr}")

    def test_the_type_name_expectations_take_the_new_prefix(self) -> None:
        names = (self.root / split.BUNDLE / "tests/kernel_type_names.rs").read_text(encoding="utf-8")
        self.assertIn(f'const KERNEL_PREFIX: &str = "{split.NEW_TYPE_PREFIX}";', names)
        util = (self.root / split.BUNDLE / "tests/kernel_util_compatibility.rs").read_text(encoding="utf-8")
        self.assertIn(f'format!("{split.NEW_TYPE_PREFIX}{{module}}::")', util)


if __name__ == "__main__":
    unittest.main()
