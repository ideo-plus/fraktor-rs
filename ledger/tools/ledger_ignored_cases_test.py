#!/usr/bin/env python3
"""Tests for the two-stage rule on #[ignore] (issue #1609).

Each check runs on a built ledger node twice: with one counted test under
#[ignore] it must fail, and with the same node without the attribute it must
pass. Before #1609 the ledger check and rollup.is_done passed both.

    uv run --with pyyaml python3 ledger/tools/ledger_ignored_cases_test.py
"""
import sys
import tempfile
import traceback
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

import mixed_completion  # noqa: E402
import rollup  # noqa: E402
from ledger_case_check import check_node  # noqa: E402
from ledger_ignored_cases import ignored_counted_tests  # noqa: E402
from ledger_rust_source import parse_rust_tests  # noqa: E402

MAIN = "crates/c/tests/s.rs"
OTHER = "crates/c/tests/other.rs"


def _write(root: Path, rel: str, text: str) -> None:
    path = root / rel
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")


def _main_file(ignored: bool) -> str:
    attribute = '#[ignore = "https://github.com/ideo-plus/fraktor-rs/issues/1"]\n' if ignored else ""
    return f"#[test]\nfn one() {{}}\n#[test]\n{attribute}fn two() {{}}\n"


def _green_node() -> dict:
    return {"id": "S.scala", "status": "green", "goal": "G",
            "rust": {"crate": "c", "test_file": MAIN},
            "cases": {"total": 2, "ported": 2, "passing": 2, "excluded": []}}


def test_parse_reads_ignore_forms_and_not_strings() -> None:
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        _write(root, MAIN, "\n".join([
            "#[test]", "#[ignore]", "fn bare() {}",
            "#[test]", '#[ignore = "reason"]', "fn reason() {}",
            "#[cfg_attr(miri, ignore)]", "#[test]", "fn cfg_attr_before() {}",
            "#[test]", "#[cfg_attr(not(feature = \"x\"), ignore = \"why\")]", "fn cfg_attr_reason() {}",
            "#[test]", 'fn mentions() { let _s = "#[ignore]"; }',
            "#[test]", '#[should_panic(expected = "ignore")]', "fn panics() {}",
            "#[test]", "fn plain() {}",
        ]) + "\n")
        flags = {t.name: t.ignored for t in parse_rust_tests(root / MAIN)}
        assert flags == {"bare": True, "reason": True, "cfg_attr_before": True,
                         "cfg_attr_reason": True, "mentions": False, "panics": False,
                         "plain": False}, flags


def test_ledger_check_rejects_a_green_node_with_an_ignored_counted_test() -> None:
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        pekko = root / "pekko"
        pekko.mkdir()
        _write(root, MAIN, _main_file(ignored=False))
        assert check_node(_green_node(), root, pekko, True) == [], "control: no ignore, no error"
        _write(root, MAIN, _main_file(ignored=True))
        errors = check_node(_green_node(), root, pekko, True)
        assert any("under #[ignore]" in e and f"{MAIN}::two" in e for e in errors), errors
        assert any("cases.ported is 2 but the ledger equation gives 1" in e for e in errors), errors


def test_an_ignored_test_listed_as_not_counted_is_not_reported() -> None:
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        _write(root, MAIN, _main_file(ignored=True))
        node = _green_node()
        node["rust"]["tests_not_counted"] = [{"test": "two", "kind": "auxiliary", "reason": "x"}]
        assert ignored_counted_tests(node, root) == []


def test_an_invalid_not_counted_entry_does_not_hide_an_ignored_test() -> None:
    """The equation deducts only the entries _check_not_counted accepts, so the ignore check does too."""
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        _write(root, MAIN, _main_file(ignored=True))
        node = _green_node()
        node["rust"]["tests_not_counted"] = [{"test": "two", "kind": "auxiliary", "reason": ""}]
        assert [t.label for t in ignored_counted_tests(node, root)] == [f"{MAIN}::two"]


def test_without_a_main_file_only_carried_ignores_are_subtracted() -> None:
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        pekko = root / "pekko"
        pekko.mkdir()
        _write(root, OTHER, '#[test]\nfn carried_case() {}\n#[test]\n#[ignore = "u"]\nfn outside_case() {}\n')
        node = {"id": "S.scala", "status": "red",
                "rust": {"crate": "c", "test_file": None,
                         "cases_outside_test_file": [{"file": OTHER, "test": "outside_case"}]},
                "cases": {"total": 1, "ported": 1, "passing": 0, "excluded": [],
                          "carried": [{"name": "carried_case", "rust_test": OTHER}]}}
        errors = check_node(node, root, pekko, True)
        assert not any("ledger equation" in e for e in errors), errors


def test_outside_and_carried_ignored_tests_are_counted_out() -> None:
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        _write(root, MAIN, _main_file(ignored=False))
        _write(root, OTHER, '#[test]\n#[ignore = "u"]\nfn carried_case() {}\n'
                            '#[test]\n#[ignore = "u"]\nfn outside_case() {}\n#[test]\nfn fine() {}\n')
        node = _green_node()
        node["rust"]["cases_outside_test_file"] = [{"file": OTHER, "test": "outside_case"},
                                                   {"file": OTHER, "test": "fine"}]
        node["cases"]["carried"] = [{"name": "carried_case", "rust_test": OTHER}]
        assert sorted(ignored_counted_tests(node, root)) == [("carried", f"{OTHER}::carried_case"),
                                                             ("outside", f"{OTHER}::outside_case")]


def test_the_ledger_equation_of_completion_drops_ignored_tests() -> None:
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        _write(root, MAIN, _main_file(ignored=False))
        assert mixed_completion.computed_ported(_green_node(), root) == 2, "control"
        _write(root, MAIN, _main_file(ignored=True))
        assert mixed_completion.computed_ported(_green_node(), root) == 1


def test_rollup_does_not_count_a_node_with_an_ignored_test_as_done() -> None:
    saved = rollup.REPO_ROOT
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        rollup.REPO_ROOT = root
        try:
            _write(root, MAIN, _main_file(ignored=False))
            assert rollup.is_done(_green_node()), "control: no ignore, done"
            _write(root, MAIN, _main_file(ignored=True))
            assert not rollup.is_done(_green_node())
            assert rollup.ignore_problems(_green_node()) == [f"#[ignore] の残る数える試験: {MAIN}::two"]
        finally:
            rollup.REPO_ROOT = saved


def main() -> int:
    tests = [
        test_parse_reads_ignore_forms_and_not_strings,
        test_ledger_check_rejects_a_green_node_with_an_ignored_counted_test,
        test_an_ignored_test_listed_as_not_counted_is_not_reported,
        test_an_invalid_not_counted_entry_does_not_hide_an_ignored_test,
        test_without_a_main_file_only_carried_ignores_are_subtracted,
        test_outside_and_carried_ignored_tests_are_counted_out,
        test_the_ledger_equation_of_completion_drops_ignored_tests,
        test_rollup_does_not_count_a_node_with_an_ignored_test_as_done,
    ]
    failures = 0
    for test in tests:
        try:
            test()
        except Exception:
            failures += 1
            print(f"FAIL {test.__name__}:")
            traceback.print_exc()
        else:
            print(f"ok   {test.__name__}")
    print(f"{len(tests) - failures} passed, {failures} failed")
    return 0 if failures == 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())
