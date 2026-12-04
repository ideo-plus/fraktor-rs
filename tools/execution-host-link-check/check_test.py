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

    def test_the_deadline_and_provider_symbols_carry_the_version_of_the_port(self):
        manifest = '[package]\nname = "fraktor-actor-port"\nversion = "0.1.0"\n'
        self.assertEqual(check.deadline_symbol_for(manifest), "__fraktor_actor_port_deadline_timer_v0_1_0")
        self.assertEqual(check.record_symbol_for(manifest), "__fraktor_actor_port_execution_host_with_deadlines_v0_1_0")


DEADLINE = "__fraktor_actor_port_deadline_timer_v0_0_0"
MSVC_MISSING_DEADLINE = f"""error: linking with `link.exe` failed: exit code: 1120
  = note: deadline_kernel.rlib(k.o) : error LNK2019: unresolved external symbol {DEADLINE} referenced in function _ZN15deadline_kernel5start17h0E
          ask.exe : fatal error LNK1120: 1 unresolved externals
"""
MSVC_DUPLICATE = f"""error: linking with `link.exe` failed: exit code: 1169
  = note: b.rlib(b.o) : error LNK2005: {SYMBOL} already defined in a.rlib(a.o)
          ask.exe : fatal error LNK1169: one or more multiply defined symbols found
"""
LD64_MISSING_DEADLINE = f"""error: linking with `cc` failed: exit status: 1
  = note: Undefined symbols for architecture arm64:
            "_{DEADLINE}", referenced from:
          ld: symbol(s) not found for architecture arm64
"""
MISMATCH_STDERR = """
thread 'main' panicked at port/src/deadline.rs:91:3:
the execution host and the deadline timer come from different invocations of `define_execution_host!`: more than one crate of the binary defines the execution host
note: run with `RUST_BACKTRACE=1` environment variable to display a backtrace
"""


class DeadlineTest(unittest.TestCase):
    def test_a_missing_deadline_symbol_counts_only_when_the_scenario_names_it(self):
        self.assertEqual(check.read_build(1, LD64_MISSING_DEADLINE, (DEADLINE,)), check.MISSING)
        self.assertEqual(check.read_build(1, LD64_MISSING_DEADLINE, (SYMBOL,)), check.LINK_FAILED)

    def test_msvc_names_a_missing_and_a_duplicate_symbol(self):
        self.assertEqual(check.read_build(1, MSVC_MISSING_DEADLINE, (DEADLINE,)), check.MISSING)
        self.assertEqual(check.read_build(1, MSVC_DUPLICATE, (SYMBOL,)), check.DUPLICATE)

    def test_the_deadline_rows_cover_the_mechanisms_and_the_probe(self):
        names = [scenario.name for scenario in check.deadline_scenarios()]
        self.assertTrue(any("marker probe" in name for name in names))
        for mechanism in ("no reference at the start", "#[used] static", "black_box"):
            with self.subTest(mechanism=mechanism):
                self.assertTrue(any(name.startswith("deadline (a)") and mechanism in name for name in names))
        chosen = next(s for s in check.deadline_scenarios() if s.name == "deadline (a): control (iii) blocking-api on, ask never called")
        self.assertEqual((chosen.expect, chosen.recorded_only), (check.MISSING, False))

    def test_the_marker_probe_reads_the_markers_and_the_control(self):
        self.assertEqual(
            check.probe_outcome("probe.markers=distinct\nprobe.functions=folded\nprobe.twins=7\n"),
            "markers distinct, functions folded",
        )
        self.assertIsNone(check.probe_outcome("probe.markers=distinct\n"))

    def test_the_host_selected_and_the_deadline_that_fired(self):
        stdout = "ask.host=with_deadlines\nask.deadline=fired\n"
        self.assertEqual(check.deadline_outcome(0, stdout, ""), check.B_SELECTED_OK)

    def test_the_marker_panic_is_read_from_the_exit_and_the_message(self):
        self.assertEqual(check.deadline_outcome(101, "ask.host=host_only\n", MISMATCH_STDERR), check.A_SELECTED_PANIC)

    def test_another_panic_is_not_the_marker_panic(self):
        self.assertEqual(check.deadline_outcome(101, "ask.host=host_only\n", "panicked at other"), "host_only selected, exit 101")

    def test_host_a_selected_without_the_panic_is_a_silent_mix(self):
        stdout = "ask.host=host_only\nask.deadline=fired\n"
        outcome = check.deadline_outcome(0, stdout, "")
        self.assertEqual(outcome, "host_only selected, deadline fired")
        scenario = check.Scenario("ii", (), ("ask",), check.B_SELECTED_OK, allowed=(check.A_SELECTED_PANIC, check.DUPLICATE))
        self.assertEqual(check.verdict(scenario, outcome), "unexpected")

    def test_control_ii_accepts_each_of_its_three_outcomes(self):
        scenario = check.Scenario("ii", (), ("ask",), check.B_SELECTED_OK, allowed=(check.A_SELECTED_PANIC, check.DUPLICATE))
        for outcome in (check.B_SELECTED_OK, check.A_SELECTED_PANIC, check.DUPLICATE):
            with self.subTest(outcome=outcome):
                self.assertEqual(check.verdict(scenario, outcome), "ok")

    def test_a_binary_that_never_asks_names_its_host_alone(self):
        self.assertEqual(check.deadline_outcome(0, "ask.host=old\n", ""), "old selected")

    def test_the_rlibs_of_the_inspected_packages_by_name_and_version(self):
        messages = "\n".join(
            [
                '{"reason":"compiler-artifact","package_id":"path+file:///x/port-v0-1-0#fraktor-actor-port@0.1.0",'
                '"target":{"name":"fraktor_actor_port"},"filenames":["/b/libfraktor_actor_port-1.rlib","/b/libfraktor_actor_port-1.rmeta"]}',
                '{"reason":"compiler-artifact","package_id":"path+file:///x/kernel#deadline-kernel@0.0.0",'
                '"target":{"name":"deadline_kernel"},"filenames":["/b/libdeadline_kernel-2.rlib"]}',
                '{"reason":"compiler-artifact","package_id":"path+file:///x/user#0.0.0",'
                '"target":{"name":"ask"},"filenames":["/b/ask"]}',
                '{"reason":"build-finished","success":true}',
            ]
        )
        self.assertEqual(
            check.rlibs_of(messages),
            {"fraktor-actor-port 0.1.0": "/b/libfraktor_actor_port-1.rlib", "deadline-kernel 0.0.0": "/b/libdeadline_kernel-2.rlib"},
        )

    def test_an_undefined_reference_and_the_objects_of_an_archive(self):
        macos = (
            f"/b/k.rlib(k-cgu.0.o):                  U _{DEADLINE}\n"
            "/b/k.rlib(k-cgu.0.o): 0000000000000010 T __ZN15deadline_kernel17execution_context17h0E\n"
        )
        gnu = f"/b/k.rlib:k-cgu.1.o:                  U {DEADLINE}\n/b/k.rlib:k-cgu.1.o:0000000000000010 T {SYMBOL}\n"
        self.assertTrue(check.undefined_in(f"                 U _{DEADLINE}\n", DEADLINE))
        self.assertFalse(check.undefined_in(f"                 U _{SYMBOL}\n", DEADLINE))
        self.assertEqual(check.object_referring(macos, DEADLINE), "k-cgu.0.o")
        self.assertEqual(check.symbols_named(macos, "execution_context"), ["__ZN15deadline_kernel17execution_context17h0E"])
        self.assertEqual(check.object_defining(macos, "__ZN15deadline_kernel17execution_context17h0E"), "k-cgu.0.o")
        self.assertEqual(check.object_referring(gnu, DEADLINE), "k-cgu.1.o")
        self.assertEqual(check.object_defining(gnu, SYMBOL), "k-cgu.1.o")

    def test_every_deadline_scenario_runs_under_both_options(self):
        names = [scenario.name for scenario in check.deadline_scenarios()]
        for option in ("a", "c"):
            for control in ("control (i)", "control (ii)", "control (iii)", "old host", "port version mismatch"):
                with self.subTest(option=option, control=control):
                    self.assertTrue(any(name.startswith(f"deadline ({option})") and control in name for name in names))


if __name__ == "__main__":
    unittest.main()
