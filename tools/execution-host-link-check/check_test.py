# SPDX-License-Identifier: Apache-2.0
"""Tests of check.py's reading of cargo's output and of the binaries' lines."""

import unittest

import check

SYMBOL = "__fraktor_actor_port_execution_host_v0_0_0"

LLD_MISSING = f"""   Compiling link-check-user v0.0.0
error: linking with `cc` failed: exit status: 1
  |
  = note: rust-lld: error: undefined symbol: {SYMBOL}
          >>> referenced by lib.rs:68
"""
BFD_MISSING = f"""error: linking with `cc` failed: exit status: 1
  = note: /usr/bin/ld: kernel.o: in function `with_permit':
          lib.rs:68: undefined reference to `{SYMBOL}'
          collect2: error: ld returned 1 exit status
"""
LD64_MISSING = f"""error: linking with `cc` failed: exit status: 1
  = note: Undefined symbols for architecture arm64:
            "_{SYMBOL}", referenced from:
          ld: symbol(s) not found for architecture arm64
"""
LLD_DUPLICATE = f"""error: linking with `rust-lld` failed: exit status: 1
  = note: rust-lld: error: duplicate symbol: {SYMBOL}
"""
BFD_DUPLICATE = f"""error: linking with `cc` failed: exit status: 1
  = note: /usr/bin/ld: b.o: multiple definition of `{SYMBOL}'; a.o: first defined here
"""
LD64_DUPLICATE = f"""error: linking with `cc` failed: exit status: 1
  = note: duplicate symbol '_{SYMBOL}' in:
              a.o
              b.o
          ld: 1 duplicate symbols
"""
LINKS_CONFLICT = """error: failed to select a version for `fraktor-actor`.
    ... required by package `link-check-two-bundles v0.0.0`
versions that meet the requirements `*` are: 0.1.0

package `fraktor-actor` links to the native library `fraktor_actor_execution_host`, but it conflicts with a previous package which links to `fraktor_actor_execution_host` as well:
package `fraktor-actor v0.0.0`
Only one package in the dependency graph may specify the same links value.
"""
COMPILE_ERROR = f"""error[E0425]: cannot find value `x` in this scope
 --> src/lib.rs:3:5
  | #[export_name = "{SYMBOL}"]
"""


class ReadBuildTest(unittest.TestCase):
    def test_a_build_that_exits_zero_linked(self):
        self.assertEqual(check.read_build(0, "    Finished `dev` profile", SYMBOL), check.LINKED)

    def test_each_linker_names_a_missing_symbol(self):
        for output in (LLD_MISSING, BFD_MISSING, LD64_MISSING):
            with self.subTest(output=output.splitlines()[2]):
                self.assertEqual(check.read_build(1, output, SYMBOL), check.MISSING)

    def test_each_linker_names_a_duplicate_symbol(self):
        for output in (LLD_DUPLICATE, BFD_DUPLICATE, LD64_DUPLICATE):
            with self.subTest(output=output.splitlines()[1]):
                self.assertEqual(check.read_build(1, output, SYMBOL), check.DUPLICATE)

    def test_a_link_error_that_does_not_name_the_symbol_is_not_the_diagnostic(self):
        output = LLD_MISSING.replace(SYMBOL, "some_other_symbol")
        self.assertEqual(check.read_build(1, output, SYMBOL), check.LINK_FAILED)

    def test_cargo_names_the_links_value_two_packages_declare(self):
        self.assertEqual(check.read_build(101, LINKS_CONFLICT, SYMBOL), check.LINKS_CONFLICT)

    def test_a_links_conflict_over_another_value_is_not_the_diagnostic(self):
        output = LINKS_CONFLICT.replace("fraktor_actor_execution_host", "z")
        self.assertEqual(check.read_build(101, output, SYMBOL), check.BUILD_FAILED)

    def test_a_compile_error_that_quotes_the_symbol_is_not_a_link_error(self):
        self.assertEqual(check.read_build(101, COMPILE_ERROR, SYMBOL), check.BUILD_FAILED)


class ReadObservationsTest(unittest.TestCase):
    def test_reads_the_lines_of_each_label(self):
        lines = "own.caught_panic=true\nown.reentry=Reused\nown.contexts=distinct\n"
        self.assertEqual(
            check.read_observations(lines),
            {"own": {"caught_panic": "true", "reentry": "Reused", "contexts": "distinct"}},
        )

    def test_a_host_is_named_by_what_it_did(self):
        self.assertEqual(check.host_of({"caught_panic": "true", "reentry": "Reused", "contexts": "distinct"}), "std")
        self.assertEqual(check.host_of({"caught_panic": "false", "reentry": "Refused", "contexts": "unnamed"}), "noop")
        self.assertEqual(check.host_of({"caught_panic": "false", "reentry": "Reused", "contexts": "same"}), "own_host.rs")
        self.assertIsNone(check.host_of({"caught_panic": "true", "reentry": "Refused", "contexts": "unnamed"}))


class VerdictTest(unittest.TestCase):
    def test_a_recorded_row_never_fails(self):
        scenario = check.Scenario("dup", (), ("example1",), check.DUPLICATE, recorded_only=True)
        self.assertEqual(check.verdict(scenario, "noop"), "recorded")
        self.assertEqual(check.verdict(scenario, check.DUPLICATE), "recorded")

    def test_an_asserted_row_fails_on_any_other_outcome(self):
        scenario = check.Scenario("std", (), ("example1",), "std")
        self.assertEqual(check.verdict(scenario, "std"), "ok")
        self.assertEqual(check.verdict(scenario, "noop"), "unexpected")


class CountDefinitionsTest(unittest.TestCase):
    def test_counts_the_defined_symbol_with_or_without_the_leading_underscore(self):
        listing = f"0000000000012340 T {SYMBOL}\n0000000100003f00 T _{SYMBOL}\n                 U {SYMBOL}\n0000000000012345 t other\n"
        self.assertEqual(check.count_definitions(listing, SYMBOL), 2)


class SymbolTest(unittest.TestCase):
    def test_the_symbol_carries_the_version_of_the_port(self):
        self.assertEqual(check.symbol_for('[package]\nname = "fraktor-actor-port"\nversion = "1.2.3"\n'), "__fraktor_actor_port_execution_host_v1_2_3")


if __name__ == "__main__":
    unittest.main()
