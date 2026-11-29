#!/usr/bin/env python3
"""移植したケースと承認済みの区分が混ざる行の完了判定を、verify_green の CLI で確かめる（#271）。

使い方（verify_green_test.py からも呼ばれる）:
    cd ledger/tools && uv run --with pyyaml python3 mixed_completion_test_fixture.py -v

根拠は docs/design/issue-271-terminate-hooks.md の §4 と §5（行 8〜10）である。一時ディレクトリに
依存の無いクレート、基準の原典、台帳、port-test の応答を作り、実物の cargo でゲートと対象テストを
走らせる。syn_checker の `cargo run` だけはスタブにする。

完了した結果に添える欄の名前は、設計が決めていない。このテストは既存の JSON に合わせて
`node`・`source_tag`・`source_commit`・`total`・`ported`・`passing` に固定する。

原典のケース名の別表記の正規化と所属照合は #463 の範囲で、ここでは扱わない。
"""
import copy
import json
import os
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

import yaml

from verify_red_test import BASELINE_TAG, OLD_BASELINE_TAG, TOOLS, prepare_baseline_source, write

NODE = "S.scala"
JAVA_NODE = "S.java"
MAIN = "crates/c/tests/s.rs"
CARRIED_FILE = "crates/c/tests/carried.rs"
RESPONSE = ("--response", "response")


def rust_tests(*names, failing=(), ignored=()):
    """原典のケース名を直前の注記に持つ Rust のテスト関数を、rustfmt の形で並べる。"""
    functions = []
    for name in names:
        attributes = "#[test]\n#[ignore]\n" if name in ignored else "#[test]\n"
        body = '{\n    panic!("not yet");\n}' if name in failing else "{}"
        functions.append(f'// "{name}"\n{attributes}fn {name}() {body}\n')
    return "".join(functions)


# クレートのほかのテスト。クレート全体の合格本数は対象行の passing ではない。
UNRELATED = "".join(f"#[test]\nfn unrelated_{i}() {{}}\n" for i in range(3))


# 同じ名前のテストを 2 つのモジュールに置き、2 件目だけを ignored にする（rustfmt の形）。
SAME_NAME_IN_TWO_MODULES = """mod a {
    // "one"
    #[test]
    fn same() {}
}
mod b {
    // "two"
    #[test]
    #[ignore]
    fn same() {}
}
"""
# 引き継ぎの対象ではない、別ファイル側のテスト（項目 7）。
OTHER_TEST = "#[test]\nfn unrelated() {}\n"


def scala(*names):
    return "class S extends PekkoSpec {\n" + "".join(f'  "{name}" in {{ }}\n' for name in names) + "}\n"


def java(count):
    body = "".join(f"  @Test\n  public void case{i}() {{}}\n" for i in range(count))
    return "public class S {\n" + body + "}\n"


def excluded(name):
    return {"name": name, "reason": "fixture", "approved_by": "tester", "approved_at": "2026-11-20"}


def not_built(name):
    return {**excluded(name), "alternative": "type-level check"}


def counts(total, ported, passing):
    return {"total": total, "ported": ported, "passing": passing}


UNFILLED = counts(None, None, None)


def row(status, recorded, *, node_id=NODE, test_file=MAIN, **cases):
    node = {"id": node_id, "status": status, "rust": {"crate": "c", "test_file": test_file},
            "cases": {**recorded, "excluded": [], **cases}}
    if status == "green":
        node["verified_against"] = BASELINE_TAG
    return node


def carried(name, rust_test, origin="Old.scala"):
    return {"name": name, "from": origin, "source": "S.scala L2-2", "rust_test": rust_test,
            "verified_against": BASELINE_TAG, "evidence": "1 passed"}


def retired(origin="Old.scala", successor=NODE):
    return {"id": origin, "cases": {"ported": 1},
            "retired": {"at": "2026-11-20", "reason": "moved", "successor": successor}}


class Workspace:
    """一時のリポジトリ。ledger・原典・クレート・応答を持ち、台帳ツールを CLI で走らせる。"""

    def __init__(self, root, *, nodes, tests, originals, retired_rows=()):
        self.root = root
        write(root / "Cargo.toml", '[workspace]\nmembers = ["crates/c"]\nresolver = "2"\n')
        write(root / "crates/c/Cargo.toml", '[package]\nname = "c"\nversion = "0.1.0"\nedition = "2021"\n')
        write(root / "crates/c/src/lib.rs", "\n")
        write(root / "scripts/aislop-check-bootstrap.mjs", "process.exit(0);\n")
        for path, text in tests.items():
            write(root / path, text)
        (root / "pekko").mkdir()
        for name, text in originals.items():
            write(root / "pekko" / name, text)
        baseline = prepare_baseline_source(root)
        self.commit = dict(line.split("=", 1) for line in
                           baseline.read_text(encoding="utf-8").splitlines())["PEKKO_BASELINE_COMMIT"]
        ledger = {"nodes": nodes}
        if retired_rows:
            ledger["retired"] = list(retired_rows)
        self.ledger = root / "ledger/nodes.yaml"
        write(self.ledger, yaml.safe_dump(ledger, sort_keys=False))
        target = nodes[0]
        write(root / "response", f"node: {target['id']}\ncrate: c\ntest_file: {target['rust']['test_file']}\n")
        cargo = root / "bin/cargo"
        write(cargo, '#!/bin/sh\nif [ "$1" = run ]; then exit 0; fi\nexec "$FIXTURE_CARGO" "$@"\n')
        cargo.chmod(0o755)
        self.env = dict(os.environ, PATH=str(cargo.parent) + os.pathsep + os.environ["PATH"],
                        FIXTURE_CARGO=shutil.which("cargo"), PEKKO_BASELINE_FILE=str(baseline),
                        PEKKO_ORIGINAL_ROOT=str(root / "pekko"),
                        TAKT_PREVIOUS_RESPONSE_FILE=str(root / "response"))

    def run(self, tool, *args, env=None):
        proc = subprocess.run([sys.executable, str(TOOLS / f"{tool}.py"), *args], cwd=self.root,
                              env=env or self.env, capture_output=True, text=True)
        if proc.returncode != 0:
            raise AssertionError(f"{tool} exited {proc.returncode}: {proc.stdout}{proc.stderr}")
        return json.loads(proc.stdout)

    def verify_green(self, test, *args, env=None):
        """verify_green を走らせる。結果を返し、台帳を保存していないことを確かめる。"""
        before = self.ledger.read_bytes()
        result = self.run("verify_green", *args, env=env)
        test.assertEqual(self.ledger.read_bytes(), before, "verify_green must not write the ledger")
        return result


class CompletionTest(unittest.TestCase):

    def workspace(self, **spec):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        return Workspace(Path(temporary.name), **spec)

    def assert_completed(self, workspace, result, verified, node_id=NODE):
        self.assertIs(result["all_pass"], True, result)
        self.assertIs(result.get("ledger_rejected"), False, result)
        expected = {"node": node_id, "source_tag": BASELINE_TAG, "source_commit": workspace.commit,
                    **counts(*verified)}
        self.assertEqual({key: result.get(key) for key in expected}, expected, result)

    def assert_ordinary_failure(self, result):
        """テストの通過が足りない失敗は、台帳の拒否ではない（workflow は develop へ戻す）。"""
        self.assertIs(result["all_pass"], False, result)
        self.assertIs(result.get("ledger_rejected"), False, result)

    def assert_rejected(self, result, *needles, node_id=NODE):
        """静的な矛盾は ledger_rejected で、detail が対象の id と原因を示す。"""
        self.assertIs(result["all_pass"], False, result)
        self.assertIs(result.get("ledger_rejected"), True, result)
        for needle in (node_id, *needles):
            self.assertIn(needle, result["detail"], result)


class AlreadyGreenAndRedCandidates(CompletionTest):
    """§5 行 8。原典 3 件、主 2 件が成功、承認済みの not_built 1 件、保存した 3 件数は null。"""

    def row_eight(self, main):
        return self.workspace(
            nodes=[row("unported", UNFILLED, not_built=[not_built("three")])],
            tests={MAIN: main, "crates/c/tests/unrelated.rs": UNRELATED},
            originals={NODE: scala("one", "two", "three")})

    def already_green(self):
        workspace = self.row_eight(rust_tests("one", "two"))
        classified = workspace.run("verify_red")
        self.assertEqual(classified["classification"], "already_green", classified)
        return workspace

    def developed_red(self, developed):
        """verify_red が red にした行で、開発後のテストが developed になった状態を作る。"""
        workspace = self.row_eight(rust_tests("one", "two", failing=("one", "two")))
        classified = workspace.run("verify_red")
        self.assertEqual(classified["classification"], "expected_assertion", classified)
        self.assertEqual(yaml.safe_load(workspace.ledger.read_text())["nodes"][0]["status"], "red")
        write(workspace.root / MAIN, developed)
        return workspace

    def tamper(self, workspace, key, value):
        saved = workspace.root / ".takt/already-green-result.json"
        result = json.loads(saved.read_text(encoding="utf-8"))
        self.assertNotEqual(result[key], value)
        result[key] = value
        write(saved, json.dumps(result))

    def test_already_green_row_completes_with_the_verified_counts(self):
        workspace = self.already_green()
        self.assert_completed(workspace, workspace.verify_green(self, *RESPONSE), (3, 2, 2))
        self.assertEqual(yaml.safe_load(workspace.ledger.read_text())["nodes"][0]["cases"]["total"], None)

    def test_developed_red_row_completes_with_the_same_counts(self):
        workspace = self.developed_red(rust_tests("one", "two"))
        self.assert_completed(workspace, workspace.verify_green(self, *RESPONSE), (3, 2, 2))
        self.assertEqual(yaml.safe_load(workspace.ledger.read_text())["nodes"][0]["cases"]["total"], None)

    def test_already_green_result_of_another_row_is_rejected(self):
        workspace = self.already_green()
        self.tamper(workspace, "node", "Other.scala")
        self.assert_rejected(workspace.verify_green(self, *RESPONSE))

    def test_already_green_result_of_another_commit_is_rejected(self):
        workspace = self.already_green()
        self.tamper(workspace, "source_commit", "f" * 40)
        self.assert_rejected(workspace.verify_green(self, *RESPONSE))

    def test_already_green_result_of_another_tag_is_rejected(self):
        workspace = self.already_green()
        self.tamper(workspace, "source_tag", OLD_BASELINE_TAG)
        self.assert_rejected(workspace.verify_green(self, *RESPONSE))

    def test_already_green_with_a_modified_original_is_rejected(self):
        workspace = self.already_green()
        write(workspace.root / "pekko" / NODE, scala("one", "two", "three") + "// edited\n")
        self.assert_rejected(workspace.verify_green(self, *RESPONSE))

    def test_failing_target_test_is_an_ordinary_failure(self):
        workspace = self.developed_red(rust_tests("one", "two", failing=("two",)))
        self.assert_ordinary_failure(workspace.verify_green(self, *RESPONSE))

    def test_ignored_target_test_is_not_passing_evidence(self):
        workspace = self.developed_red(rust_tests("one", "two", ignored=("two",)))
        self.assert_ordinary_failure(workspace.verify_green(self, *RESPONSE))

    def test_saved_already_green_count_does_not_cover_a_test_ignored_since(self):
        """同じ行・同じ基準の保存結果が残っていても、今回の対象テストが通過の証拠になる。"""
        workspace = self.already_green()
        write(workspace.root / MAIN, rust_tests("one", "two", ignored=("two",)))
        result = workspace.verify_green(self, *RESPONSE)
        self.assertIs(result["all_pass"], False, result)

    def test_one_success_does_not_count_for_a_same_named_test_in_another_module(self):
        workspace = self.developed_red(SAME_NAME_IN_TWO_MODULES)
        # 成功する a::same が先に報告される順に固定する。
        env = dict(workspace.env, RUST_TEST_THREADS="1")
        self.assert_ordinary_failure(workspace.verify_green(self, *RESPONSE, env=env))


# §5 行 9 の正例。原典 4 件、主 2 件（うち carried 1 件）、excluded 1 件、not_built 1 件。
STORED = counts(4, 2, 2)
PARTIAL = counts(4, 1, 1)


class CarriedExcludedAndNotBuilt(CompletionTest):
    """§5 行 9。別ファイルのケースが無い混在の行。"""

    def row_nine(self, status, recorded, *, carried_file=MAIN, ignored=(), carried_names=("one",)):
        tests = {MAIN: rust_tests("one", "two")}
        if carried_file != MAIN:
            tests = {MAIN: rust_tests("two"), carried_file: rust_tests("one", ignored=ignored)}
        node = row(status, recorded, excluded=[excluded("three")], not_built=[not_built("four")],
                   carried=[carried(name, carried_file) for name in carried_names])
        return self.workspace(nodes=[node], tests=tests, retired_rows=[retired()],
                              originals={NODE: scala("one", "two", "three", "four")})

    def assert_green_passes(self, workspace):
        result = workspace.verify_green(self, *RESPONSE)
        self.assertIs(result["all_pass"], True, result)
        self.assertIs(result.get("ledger_rejected"), False, result)

    def test_green_row_passes(self):
        self.assert_green_passes(self.row_nine("green", STORED))

    def test_red_row_with_partial_counts_completes(self):
        workspace = self.row_nine("red", PARTIAL)
        self.assert_completed(workspace, workspace.verify_green(self, *RESPONSE), (4, 2, 2))

    def test_green_row_with_a_case_carried_in_another_file_passes(self):
        self.assert_green_passes(self.row_nine("green", STORED, carried_file=CARRIED_FILE))

    def test_red_row_with_a_case_carried_in_another_file_completes(self):
        workspace = self.row_nine("red", PARTIAL, carried_file=CARRIED_FILE)
        self.assert_completed(workspace, workspace.verify_green(self, *RESPONSE), (4, 2, 2))

    def test_green_row_with_an_ignored_carried_test_fails(self):
        workspace = self.row_nine("green", STORED, carried_file=CARRIED_FILE, ignored=("one",))
        result = workspace.verify_green(self, *RESPONSE)
        self.assertIs(result["all_pass"], False, result)

    def test_red_row_with_an_ignored_carried_test_fails(self):
        workspace = self.row_nine("red", PARTIAL, carried_file=CARRIED_FILE, ignored=("one",))
        self.assert_ordinary_failure(workspace.verify_green(self, *RESPONSE))

    def red_row_with_carried_file_text(self, text):
        workspace = self.row_nine("red", PARTIAL, carried_file=CARRIED_FILE)
        write(workspace.root / CARRIED_FILE, text)
        return workspace

    def test_another_success_does_not_stand_in_for_the_carried_test(self):
        """引き継いだテストがビルドから外れ、同じファイルの別のテストだけが成功する。"""
        absent = rust_tests("one").replace("#[test]\n", "#[cfg(any())]\n#[test]\n")
        workspace = self.red_row_with_carried_file_text(absent + OTHER_TEST)
        result = workspace.verify_green(self, *RESPONSE)
        self.assertIs(result["all_pass"], False, result)

    def test_another_success_in_the_carried_file_does_not_block_completion(self):
        """数えるのは引き継いだテストで、ファイル全体の合格本数ではない。"""
        workspace = self.red_row_with_carried_file_text(rust_tests("one") + OTHER_TEST)
        self.assert_completed(workspace, workspace.verify_green(self, *RESPONSE), (4, 2, 2))

    def test_red_row_carrying_the_same_case_twice_is_rejected(self):
        workspace = self.row_nine("red", PARTIAL, carried_names=("one", " one "))
        self.assert_rejected(workspace.verify_green(self, *RESPONSE), "carried")


def without(record, key):
    return {name: value for name, value in record.items() if name != key}


# §5 行 10。正例の入力を 1 つだけ崩す。値は (原典のケース, excluded, not_built, detail に出る原因)。
FOUR = ("one", "two", "three", "four")
EXCLUDED = [excluded("three")]
NOT_BUILT = [not_built("four")]
BROKEN_INPUTS = {
    "original_has_five_cases": ((*FOUR, "five"), EXCLUDED, NOT_BUILT, ("5",)),
    "excluded_unapproved": (FOUR, [without(excluded("three"), "approved_by")], NOT_BUILT, ("excluded",)),
    "not_built_unapproved": (FOUR, EXCLUDED, [without(not_built("four"), "approved_by")], ("not_built",)),
    "not_built_without_alternative": (
        FOUR, EXCLUDED, [without(not_built("four"), "alternative")], ("not_built",)),
    # 区分をまたぐ同じ名前。3 通りとも件数の合計は原典の 4 件に合う。
    "carried_also_excluded": (FOUR, [excluded("one")], NOT_BUILT, ("one", "excluded")),
    "carried_also_not_built": (FOUR, EXCLUDED, [not_built("one")], ("one", "not_built")),
    "excluded_also_not_built": (FOUR, EXCLUDED, [not_built("three")], ("three", "not_built")),
    "excluded_also_not_built_with_spaces": (FOUR, EXCLUDED, [not_built(" three ")], ("three", "not_built")),
}


class BrokenCompletion(CompletionTest):
    """§5 行 10。green の行（保存値 4,2,2）と、完了候補の red の行で拒む。

    red の行は、引き継いだケースの重複を試すときだけ引き継ぎと部分移植の値（4,1,1）を持つ。
    ほかは引き継ぎが無く、保存値が null の行である。
    """

    def reject(self, status, originals, excluded_rows, not_built_rows, needles):
        cross_carried = "one" in needles
        extra, retired_rows, recorded = {}, (), STORED
        if status == "green" or cross_carried:
            extra, retired_rows = {"carried": [carried("one", MAIN)]}, [retired()]
        if status == "red":
            recorded = PARTIAL if cross_carried else UNFILLED
        node = row(status, recorded, excluded=copy.deepcopy(excluded_rows),
                   not_built=copy.deepcopy(not_built_rows), **extra)
        workspace = self.workspace(nodes=[node], tests={MAIN: rust_tests("one", "two")},
                                   originals={NODE: scala(*originals)}, retired_rows=retired_rows)
        self.assert_rejected(workspace.verify_green(self, *RESPONSE), *needles)

    def test_green_row_with_passing_one_is_rejected(self):
        node = row("green", counts(4, 2, 1), excluded=EXCLUDED, not_built=NOT_BUILT,
                   carried=[carried("one", MAIN)])
        workspace = self.workspace(nodes=[node], tests={MAIN: rust_tests("one", "two")},
                                   originals={NODE: scala(*FOUR)}, retired_rows=[retired()])
        self.assert_rejected(workspace.verify_green(self, *RESPONSE), "passing")


def _add_broken_input_tests():
    for name, broken in BROKEN_INPUTS.items():
        for status in ("green", "red"):
            def test(self, status=status, broken=broken):
                self.reject(status, *broken)
            setattr(BrokenCompletion, f"test_{status}_row_{name}_is_rejected", test)


_add_broken_input_tests()


class OriginalAndScope(CompletionTest):
    """§4。原典を数えられない行は拒む。完了条件を課す行は呼び出しの範囲で決まる。"""

    def mixed(self, status, recorded, originals, **extra):
        node = row(status, recorded, not_built=[not_built("three")])
        return self.workspace(nodes=[node, *extra.pop("others", [])],
                              tests={MAIN: rust_tests("one", "two"), **extra.pop("tests", {})},
                              originals=originals, **extra)

    def test_green_row_without_the_original_is_rejected(self):
        workspace = self.mixed("green", counts(3, 2, 2), {})
        self.assert_rejected(workspace.verify_green(self, *RESPONSE))

    def test_red_row_without_the_original_is_rejected(self):
        workspace = self.mixed("red", UNFILLED, {})
        self.assert_rejected(workspace.verify_green(self, *RESPONSE))

    def unsupported(self):
        text = scala("one", "two", "three").replace("{\n", '{\n  "A" should {\n  }\n', 1)
        return {NODE: text}

    def test_green_row_with_an_unsupported_original_is_rejected(self):
        workspace = self.mixed("green", counts(3, 2, 2), self.unsupported())
        self.assert_rejected(workspace.verify_green(self, *RESPONSE))

    def test_red_row_with_an_unsupported_original_is_rejected(self):
        workspace = self.mixed("red", UNFILLED, self.unsupported())
        self.assert_rejected(workspace.verify_green(self, *RESPONSE))

    def java_row(self, original_count):
        node = row("red", UNFILLED, node_id=JAVA_NODE, not_built=[not_built("three")])
        return self.workspace(nodes=[node], tests={MAIN: rust_tests("one", "two")},
                              originals={JAVA_NODE: java(original_count)})

    def test_java_row_completes_with_the_annotated_count(self):
        workspace = self.java_row(3)
        result = workspace.verify_green(self, *RESPONSE)
        self.assert_completed(workspace, result, (3, 2, 2), node_id=JAVA_NODE)

    def test_java_row_with_an_unaccounted_case_is_rejected(self):
        result = self.java_row(4).verify_green(self, *RESPONSE)
        self.assert_rejected(result, "4", node_id=JAVA_NODE)

    def test_ledger_fallback_red_row_with_an_unaccounted_case_is_rejected(self):
        workspace = self.mixed("red", UNFILLED, {NODE: scala("one", "two", "three", "four")})
        env = {key: value for key, value in workspace.env.items() if key != "TAKT_PREVIOUS_RESPONSE_FILE"}
        result = workspace.verify_green(self, env=env)
        self.assertEqual(result.get("crate_source"), "ledger", result)
        self.assert_rejected(result, "4")

    def test_crate_scope_green_row_with_an_unaccounted_case_is_rejected(self):
        workspace = self.mixed("green", counts(3, 2, 2), {NODE: scala("one", "two", "three", "four")})
        self.assert_rejected(workspace.verify_green(self, "--crate", "c"), "4")

    def test_crate_scope_green_row_with_an_ignored_counted_test_fails(self):
        workspace = self.mixed("green", counts(3, 2, 2), {NODE: scala("one", "two", "three")},
                               tests={MAIN: rust_tests("one", "two", ignored=("two",))})
        result = workspace.verify_green(self, "--crate", "c")
        self.assertIs(result["all_pass"], False, result)

    def test_crate_scope_does_not_force_completion_on_a_partial_row(self):
        partial_file = "crates/c/tests/partial.rs"
        partial = row("unported", counts(3, 1, 1), node_id="P.scala", test_file=partial_file,
                      carried=[carried("p", partial_file, origin="OldP.scala")])
        workspace = self.mixed("green", counts(3, 2, 2), {NODE: scala("one", "two", "three")},
                               others=[partial], tests={partial_file: rust_tests("p")},
                               retired_rows=[retired("OldP.scala", "P.scala")])
        result = workspace.verify_green(self, "--crate", "c")
        self.assertIs(result["all_pass"], True, result)
        self.assertIs(result.get("ledger_rejected"), False, result)


def check_mixed_completion():
    suite = unittest.defaultTestLoader.loadTestsFromModule(sys.modules[__name__])
    result = unittest.TextTestRunner().run(suite)
    assert result.wasSuccessful(), "mixed completion contract failed"


if __name__ == "__main__":
    unittest.main()
