#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Tests for scripts/check_execution_host_definers.py (#999).

The controls copy the repository's crates and break the structure the check
keeps: the bundle without `links`, and a new crate that defines the host
without it. The repository as it is passes."""

from __future__ import annotations

import shutil
import sys
import tempfile
import textwrap
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

import check_execution_host_definers as check  # noqa: E402
from execution_host_source import SourceFile, definitions_in_package  # noqa: E402

LINKS_LINE = 'links = "fraktor_actor_execution_host"'


def definitions(source: str, test: bool = False) -> list[tuple[int, bool]]:
    return SourceFile(textwrap.dedent(source), test).definitions


class CopiedRepository(unittest.TestCase):
    """A copy of the root manifest, crates/ and the tools that define the host."""

    def setUp(self) -> None:
        self.directory = tempfile.TemporaryDirectory()
        self.root = Path(self.directory.name)
        def ignore(directory: str, names: list[str]) -> list[str]:
            kept = (".rs", ".toml")
            return [n for n in names if n == "target" or (Path(directory, n).is_file() and not n.endswith(kept))]

        shutil.copy(check.ROOT / "Cargo.toml", self.root / "Cargo.toml")
        shutil.copytree(check.ROOT / "crates", self.root / "crates", ignore=ignore)
        for tool in ("kernel-test-host", "kernel-source-tests"):
            shutil.copytree(check.ROOT / "tools" / tool, self.root / "tools" / tool, ignore=ignore)

    def tearDown(self) -> None:
        self.directory.cleanup()

    def write(self, relative: str, text: str) -> None:
        path = self.root / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(textwrap.dedent(text), encoding="utf-8")

    def test_the_repository_as_it_is_passes(self):
        checked, found = check.violations(check.ROOT)
        self.assertEqual(found, [])
        self.assertGreaterEqual(checked, 7)

    def test_the_copy_passes_before_it_is_broken(self):
        self.assertEqual(check.violations(self.root)[1], [])

    def test_the_bundle_without_links_fails(self):
        manifest = self.root / "crates/fraktor-actor/Cargo.toml"
        text = manifest.read_text(encoding="utf-8")
        self.assertIn(LINKS_LINE, text)
        manifest.write_text(text.replace(LINKS_LINE, ""), encoding="utf-8")
        found = check.violations(self.root)[1]
        self.assertEqual(len(found), 1)
        self.assertIn("crates/fraktor-actor (fraktor-actor) defines the execution host at src/lib.rs:", found[0])
        self.assertIn("without links", found[0])

    def test_the_test_host_without_links_fails(self):
        manifest = self.root / "tools/kernel-test-host/Cargo.toml"
        manifest.write_text(manifest.read_text(encoding="utf-8").replace(LINKS_LINE, ""), encoding="utf-8")
        found = check.violations(self.root)[1]
        self.assertEqual(len(found), 1)
        self.assertIn("tools/kernel-test-host (kernel-test-host)", found[0])

    def test_a_new_crate_that_defines_the_host_without_links_fails(self):
        self.write(
            "crates/fraktor-actor-adaptor-extra/Cargo.toml",
            """\
            [package]
            name = "fraktor-actor-adaptor-extra"
            version = "0.0.0"
            edition = "2021"

            [dependencies]
            fraktor-actor-port = { path = "../fraktor-actor-port" }
            """,
        )
        self.write(
            "crates/fraktor-actor-adaptor-extra/src/lib.rs",
            """\
            mod host;
            """,
        )
        self.write(
            "crates/fraktor-actor-adaptor-extra/src/host.rs",
            """\
            pub struct ExtraHost;
            fraktor_actor_port::define_execution_host!(ExtraHost);
            """,
        )
        found = check.violations(self.root)[1]
        self.assertEqual(
            found,
            [
                "crates/fraktor-actor-adaptor-extra (fraktor-actor-adaptor-extra) defines the execution host at"
                ' src/host.rs:2 without links = "fraktor_actor_execution_host" in its Cargo.toml'
            ],
        )

    def test_a_new_crate_that_exports_the_symbol_by_hand_fails(self):
        self.write(
            "crates/fraktor-actor-hand/Cargo.toml",
            '[package]\nname = "fraktor-actor-hand"\nversion = "0.0.0"\nedition = "2021"\n',
        )
        self.write(
            "crates/fraktor-actor-hand/src/lib.rs",
            """\
            #[export_name = "__fraktor_actor_port_deadline_timer_v0_1_0"]
            fn timer() {}
            """,
        )
        found = check.violations(self.root)[1]
        self.assertEqual(len(found), 1)
        self.assertIn("src/lib.rs:1", found[0])

    def test_a_test_host_next_to_the_bundle_fails(self):
        manifest = self.root / "crates/fraktor-testkit/Cargo.toml"
        self.write(
            "crates/fraktor-testkit/tests/own_host.rs",
            """\
            struct OwnHost;
            fraktor_actor_port::define_execution_host!(OwnHost);
            """,
        )
        self.assertIn("fraktor-actor", manifest.read_text(encoding="utf-8"))
        found = check.violations(self.root)[1]
        self.assertEqual(len(found), 1)
        self.assertIn("defines the execution host in a test at tests/own_host.rs:2", found[0])
        self.assertIn("fraktor-actor", found[0])

    def test_a_test_host_next_to_a_bundle_inherited_from_the_workspace_fails(self):
        root = self.root / "Cargo.toml"
        text = root.read_text(encoding="utf-8")
        root.write_text(
            text.replace("[workspace]\n", '[workspace.dependencies]\nfraktor-actor = { path = "crates/fraktor-actor" }\n\n[workspace]\n', 1),
            encoding="utf-8",
        )
        self.write(
            "crates/fraktor-actor-inherits/Cargo.toml",
            """\
            [package]
            name = "fraktor-actor-inherits"
            version = "0.0.0"
            edition = "2021"

            [dev-dependencies]
            fraktor-actor = { workspace = true }
            """,
        )
        self.write("crates/fraktor-actor-inherits/src/lib.rs", "")
        self.write("crates/fraktor-actor-inherits/tests/own_host.rs", "fraktor_actor_port::define_execution_host!(OwnHost);\n")
        found = check.violations(self.root)[1]
        self.assertEqual(len(found), 1)
        self.assertIn("fraktor-actor-inherits", found[0])
        self.assertIn("next to fraktor-actor ", found[0])

    def test_a_module_whose_path_climbs_out_of_the_package_is_followed(self):
        self.write(
            "crates/fraktor-actor-climb/Cargo.toml",
            '[package]\nname = "fraktor-actor-climb"\nversion = "0.0.0"\nedition = "2021"\n',
        )
        self.write("crates/fraktor-actor-climb/src/lib.rs", '#[path = "../../shared/host.rs"]\nmod host;\n')
        self.write("crates/shared/host.rs", "fraktor_actor_port::define_execution_host!(Shared);\n")
        found = check.violations(self.root)[1]
        self.assertEqual(len(found), 1)
        self.assertIn("defines the execution host at ../shared/host.rs:1 without links", found[0])

    def test_tests_cargo_does_not_find_are_not_read(self):
        self.write(
            "crates/fraktor-actor-quiet/Cargo.toml",
            """\
            [package]
            name = "fraktor-actor-quiet"
            version = "0.0.0"
            edition = "2021"
            autotests = false

            [dev-dependencies]
            fraktor-actor = { path = "../fraktor-actor" }
            """,
        )
        self.write("crates/fraktor-actor-quiet/src/lib.rs", "")
        self.write("crates/fraktor-actor-quiet/tests/unused.rs", "fraktor_actor_port::define_execution_host!(OwnHost);\n")
        self.assertEqual(check.violations(self.root)[1], [])
        manifest = self.root / "crates/fraktor-actor-quiet/Cargo.toml"
        manifest.write_text(
            manifest.read_text(encoding="utf-8") + '\n[[test]]\nname = "unused"\npath = "tests/unused.rs"\n', encoding="utf-8"
        )
        self.assertEqual(len(check.violations(self.root)[1]), 1)


class Sources(unittest.TestCase):
    def test_the_invocation_of_the_macro_is_a_definition(self):
        self.assertEqual(definitions("x::define_execution_host!(H, deadlines);\n"), [(1, False)])

    def test_the_body_of_macro_rules_is_not(self):
        source = """\
        macro_rules! define_execution_host {
          ($h:expr) => {
            #[export_name = "__fraktor_actor_port_execution_host_v0_1_0"]
            fn f() {}
            $crate::define_execution_host!(@provider $h, {});
          };
        }
        """
        self.assertEqual(definitions(source), [])

    def test_a_declaration_in_an_extern_block_is_not(self):
        source = """\
        extern "Rust" {
          #[link_name = "__fraktor_actor_port_execution_host_v0_1_0"]
          fn linked();
          fn __fraktor_actor_port_execution_host_v0_1_0();
        }
        """
        self.assertEqual(definitions(source), [])

    def test_comments_and_strings_are_not(self):
        source = """\
        // define_execution_host!(H);
        /* define_execution_host!(H); /* nested */ */
        const A: &str = "define_execution_host!(H)";
        const B: &str = r#"define_execution_host!(H)"#;
        """
        self.assertEqual(definitions(source), [])

    def test_a_function_named_after_the_symbol_with_a_body_is(self):
        source = "#[no_mangle]\nfn __fraktor_actor_port_execution_host_v0_1_0() -> (u8, u8) { (0, 0) }\n"
        self.assertEqual(definitions(source), [(2, False)])

    def test_a_raw_string_export_name_is_a_definition(self):
        source = '#[export_name = r#"__fraktor_actor_port_execution_host_v0_1_0"#]\nfn host() {}\n'
        self.assertEqual(definitions(source), [(1, False)])

    def test_cfg_test_after_export_name_makes_it_test_code(self):
        source = '#[export_name = "__fraktor_actor_port_execution_host_v0_1_0"]\n#[cfg(test)]\nfn host() {}\n'
        self.assertEqual(definitions(source), [(1, True)])

    def test_cfg_test_items_and_modules_are_test_code(self):
        source = """\
        #[cfg(test)]
        define_execution_host!(A);
        #[cfg(all(test, feature = "x"))]
        mod inline {
          define_execution_host!(B);
        }
        #[cfg(not(test))]
        define_execution_host!(C);
        #[cfg(any(test, feature = "x"))]
        define_execution_host!(D);
        """
        self.assertEqual(definitions(source), [(2, True), (5, True), (8, False), (10, False)])

    def test_an_inner_cfg_test_makes_the_file_test_code(self):
        self.assertEqual(definitions("#![cfg(test)]\ndefine_execution_host!(A);\n"), [(2, True)])

    def test_cfg_test_inside_a_function_body_makes_the_item_test_code(self):
        source = """\
        fn outer() {
          #[cfg(test)]
          #[export_name = "__fraktor_actor_port_execution_host_v0_1_0"]
          fn host() {}
          define_execution_host!(Product);
        }
        """
        self.assertEqual(definitions(source), [(3, True), (5, False)])

    def package_definitions(self, files: dict[str, str]) -> tuple[list[str], list[str]]:
        with tempfile.TemporaryDirectory() as directory:
            for relative, text in files.items():
                path = Path(directory, relative)
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_text(textwrap.dedent(text), encoding="utf-8")
            return definitions_in_package(Path(directory), {"package": {"name": "p"}})

    def test_a_path_a_cfg_attr_gives_is_followed(self):
        found = self.package_definitions(
            {
                "src/lib.rs": '#[cfg_attr(unix, path = "unix_host.rs")]\nmod host;\n',
                "src/host.rs": "",
                "src/unix_host.rs": "define_execution_host!(Unix);\n",
            }
        )
        self.assertEqual(found, (["src/unix_host.rs:1"], []))

    def test_the_path_of_an_inline_module_is_the_directory_of_its_children(self):
        found = self.package_definitions(
            {
                "src/lib.rs": '#[path = "hosts"]\nmod selected {\n  mod host;\n}\n',
                "src/hosts/host.rs": "define_execution_host!(Host);\n",
            }
        )
        self.assertEqual(found, (["src/hosts/host.rs:1"], []))

    def test_module_declarations_carry_the_path_and_the_cfg(self):
        source = SourceFile('#[cfg(test)]\n#[path = "x_test.rs"]\nmod tests;\npub(crate) mod host;\n', False)
        self.assertEqual([(m.name, m.path, m.test) for m in source.modules], [("tests", "x_test.rs", True), ("host", None, False)])


if __name__ == "__main__":
    unittest.main()
