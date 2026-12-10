#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Check the report against Git snapshots and temporary deletions."""

import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

import mbt_registry  # noqa: E402
from mbt_registry_fixture import READERS, read_registry, write_registry  # noqa: E402

ROOT = Path(__file__).resolve().parents[1]
REPLAYS = mbt_registry.REPLAYS_FILE
TARGETS = mbt_registry.TARGETS_FILE
RECEIVE_SPEC = "crates/fraktor-actor/specs/terminate_from_receive.qnt"
SYSTEM_SPEC = "crates/fraktor-actor/specs/system_termination.qnt"
PERMIT_SPEC = "crates/fraktor-actor/specs/execution_permit.qnt"
REPORT_INTRO = "ff5bda26374dea67b5d92ba730678180b1776daf"
PR_820 = "bcf05a41edf04de4d6a4d07e76f105f3029a6b24"
PERMIT_SNAPSHOT = "7cd7b2d4ba12de1234ec4db174f1bc31dab84ae6"


def git(root, *args):
    return subprocess.check_output(["git", "-C", str(root), *args], text=True)


class ReportTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        (self.root / "ledger").mkdir()
        for path in (REPLAYS, TARGETS):
            self.copy_input(path, REPORT_INTRO)

    def report(self, *args):
        command = [sys.executable, str(ROOT / "scripts/report_qnt_gaps.py"), "--root", str(self.root), *args]
        return subprocess.check_output(command, text=True)

    def copy_input(self, path, ref):
        if path in READERS:
            write_registry(self.root, path, READERS[path](mbt_registry.GitTree(ROOT, ref)))
            return
        destination = self.root / path
        destination.parent.mkdir(parents=True, exist_ok=True)
        destination.write_text(git(ROOT, "show", f"{ref}:{path}"), encoding="utf-8")

    def copy_replay(self, spec, ref):
        replays = read_registry(self.root, REPLAYS)[spec]
        self.copy_input(spec, ref)
        for row in replays.values():
            self.copy_input(row["source"], ref)
            if "fixture" in row:
                self.copy_input(row["fixture"], ref)

    def edit_json(self, path, edit):
        value = read_registry(self.root, path)
        edit(value)
        write_registry(self.root, path, value)

    def test_before_and_after_pr_820(self):
        before = git(ROOT, "ls-tree", "--name-only", "-r", f"{PR_820}^", "--", RECEIVE_SPEC)
        self.assertEqual(before, "")
        self.copy_replay(SYSTEM_SPEC, f"{PR_820}^")
        self.edit_json(REPLAYS, lambda replays: replays.pop(RECEIVE_SPEC))
        report = self.report()
        self.assertIn(f"## 期待する .qnt の欠落 (1)\n\n- `bug-708` (#708) `{RECEIVE_SPEC}`", report)

        self.copy_input(REPLAYS, REPORT_INTRO)
        self.copy_replay(RECEIVE_SPEC, PR_820)
        self.edit_json(REPLAYS, lambda replays: replays.pop(RECEIVE_SPEC))
        report = self.report()
        self.assertIn(f"## 未登録の .qnt (1)\n\n- `{RECEIVE_SPEC}`", report)
        self.assertIn("対応表に仕様の登録がない", report)
        self.copy_input(REPLAYS, REPORT_INTRO)
        self.edit_json(REPLAYS, lambda replays: replays.update(
            {RECEIVE_SPEC: {"renamed": next(iter(replays[RECEIVE_SPEC].values()))}}))
        self.assertIn("対応表に再生 ID `terminate-from-receive` がない", self.report())
        self.copy_input(REPLAYS, REPORT_INTRO)
        report = self.report()
        self.assertIn("## 期待する .qnt の欠落 (0)", report)
        self.assertIn("## 照合済みの対象 (1)\n\n- `bug-708`", report)

    def test_removing_spec_and_its_replay_row_leaves_target_gap(self):
        self.copy_replay(SYSTEM_SPEC, "HEAD")
        report = self.report()
        self.assertIn("## 期待する run の欠落 (1)\n\n- `bug-634` (#634)", report)
        self.assertIn("追跡 [#882]", report)

        (self.root / SYSTEM_SPEC).unlink()
        self.edit_json(REPLAYS, lambda replays: replays.pop(SYSTEM_SPEC))
        report = self.report()
        self.assertIn("## 未登録の .qnt (0)", report)
        self.assertIn("## 期待する .qnt の欠落 (2)\n\n- `bug-634` (#634)", report)

    def test_removing_target_shows_previous_row_and_reason(self):
        git(self.root, "init", "-q")
        git(self.root, "add", mbt_registry.TARGETS_DIR)
        git(self.root, "-c", "user.name=Test", "-c", "user.email=test@example.invalid",
            "-c", "commit.gpgsign=false", "commit", "-qm", "baseline")
        self.edit_json(TARGETS, lambda doc: doc["targets"].pop("bug-708"))
        self.assertIn("理由未記載", self.report("--base", "HEAD"))

        self.edit_json(TARGETS, lambda doc: doc["retired"].update({"bug-708": "#708 の対象を別の run へ移管"}))
        report = self.report("--base", "HEAD")
        self.assertIn("## 対象行の削除 (1)\n\n- `bug-708` (#708)", report)
        self.assertIn(f"`{RECEIVE_SPEC}`", report)
        self.assertIn("#708 の対象を別の run へ移管", report)

    def test_comment_and_other_module_do_not_supply_a_run(self):
        self.copy_replay(SYSTEM_SPEC, "HEAD")
        source = self.root / SYSTEM_SPEC
        source.write_text('module system_termination {\n'
                          '  /*\n    run stopChildWhileWaitingForHooksTest = true\n  */\n'
                          '  val text = "} run stopChildWhileWaitingForHooksTest = true"\n'
                          '}\nmodule other {\n  run stopChildWhileWaitingForHooksTest = true\n}\n', encoding="utf-8")
        self.assertIn("## 期待する run の欠落 (1)\n\n- `bug-634`", self.report())

    def test_seeded_replay_needs_reach_evidence_and_bounds(self):
        replay = "execution-permit-publication-second-lend"
        row = mbt_registry.load_replays(mbt_registry.GitTree(ROOT, PERMIT_SNAPSHOT))[PERMIT_SPEC][replay]
        self.edit_json(REPLAYS, lambda rows: rows.update({PERMIT_SPEC: {replay: row}}))
        target = {
            "issue": 688, "behavior": "同じスレッドからの再入", "spec": PERMIT_SPEC,
            "module": "execution_permit", "replay": replay,
            "evidence": {
                "operation": "同じ系の許可を持つスレッドが call を行う",
                "observation": "REUSED が返る",
                "reach": {
                    "detail": "Rust の再生が REUSED の回数を数え、0 なら失敗する",
                    "url": "https://github.com/ideo-plus/fraktor-rs/actions/runs/47410438122/job/145312195323",
                    "seed": "0x2a06", "samples": 100, "steps": 30,
                },
            },
        }
        self.edit_json(TARGETS, lambda doc: doc.update(targets={"bug-688-lend": target}))
        self.copy_replay(PERMIT_SPEC, PERMIT_SNAPSHOT)
        self.assertIn("到達（記録あり）", self.report())

        self.edit_json(TARGETS, lambda doc: doc["targets"]["bug-688-lend"]["evidence"]["reach"].pop("steps"))
        self.assertIn("到達（未充足）乱択の seed、試行数、最大ステップ数か固定トレースがない", self.report())


class EvidencePolicyTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        snapshot = mbt_registry.GitTree(ROOT, PERMIT_SNAPSHOT)
        target = mbt_registry.load_targets(snapshot)["targets"]["bug-430"]
        entries = mbt_registry.load_replays(snapshot)[PERMIT_SPEC]
        replay_ids = (target["replay"], target["evidence"]["rust"]["replay"])
        self.replays = {PERMIT_SPEC: {replay_id: entries[replay_id] for replay_id in replay_ids}}
        self.targets = {"bug-688-c8": {
            "issue": 688, "tracking_issue": 1088, "behavior": "publication の二段目の try_lend を使い回す",
            "spec": PERMIT_SPEC, "module": "execution_permit", "run": "publicationReentryWhileHeldTest",
            "replay": "execution-permit-publication-reentry",
            "evidence": {"pending": {"reach": "#1091 の公開 API の試験は二段目に到達しなかった"}},
        }}
        self.write(REPLAYS, self.replays)
        self.write_targets()
        self.copy_file(PERMIT_SPEC)
        for entry in self.replays[PERMIT_SPEC].values():
            self.copy_file(entry["source"])
            self.copy_file(entry["fixture"])
        git(self.root, "init", "-q")
        self.base = self.snapshot()
        self.targets["bug-430"] = target

    def write(self, path, value):
        if path in READERS:
            write_registry(self.root, path, value)
            return
        destination = self.root / path
        destination.parent.mkdir(parents=True, exist_ok=True)
        destination.write_text(json.dumps(value), encoding="utf-8")

    def write_targets(self):
        self.write(TARGETS, {"targets": self.targets, "retired": {}})

    def copy_file(self, path):
        destination = self.root / path
        destination.parent.mkdir(parents=True, exist_ok=True)
        destination.write_text(git(ROOT, "show", f"{PERMIT_SNAPSHOT}:{path}"), encoding="utf-8")

    def snapshot(self):
        git(self.root, "add", ".")
        git(self.root, "-c", "user.name=Test", "-c", "user.email=test@example.invalid",
            "-c", "commit.gpgsign=false", "commit", "-qm", "baseline")
        return git(self.root, "rev-parse", "HEAD").strip()

    def report(self, *args):
        self.write_targets()
        command = [sys.executable, str(ROOT / "scripts/report_qnt_gaps.py"), "--root", str(self.root), "--base", self.base]
        return subprocess.run([*command, *args], capture_output=True, text=True)

    def test_new_evidence_passes_and_old_gap_is_reported(self):
        result = self.report("--enforce")
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIn("## 基点からある未充足 (1)\n\n- `bug-688-c8`", result.stdout)
        self.assertIn("二段目に到達しなかった", result.stdout)
        for label in ("到達", "Quint の変異検出", "Rust の変異拒否", "修正前の失敗"):
            self.assertIn(f"{label}（記録あり）", result.stdout)

    def test_reusing_a_control_from_another_target_fails(self):
        evidence = self.targets["bug-430"]["evidence"]
        evidence["rust"]["target"] = "bug-688-c8"
        self.targets["bug-430"]["tracking_issue"] = 1088
        result = self.report("--enforce")
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertIn("Rust の変異拒否（未充足）対象 `bug-688-c8` の証跡", result.stdout)
        self.assertEqual(self.report().returncode, 0)

    def test_missing_reach_or_seed_fails(self):
        target = self.targets["bug-430"]
        reach = target["evidence"].pop("reach")
        result = self.report("--enforce")
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertIn("経路に到達した記録がない", result.stdout)

        target.pop("run")
        target["evidence"]["reach"] = reach
        replay = self.replays[PERMIT_SPEC][target["replay"]]
        replay.pop("fixture")
        self.write(REPLAYS, self.replays)
        result = self.report("--enforce")
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertIn("乱択の seed、試行数、最大ステップ数か固定トレースがない", result.stdout)

    def test_loss_of_a_run_is_detected_against_the_base_files(self):
        self.write_targets()
        self.base = self.snapshot()
        spec = self.root / PERMIT_SPEC
        spec.write_text(spec.read_text().replace("run bugReadDeadLettersBorrowingTest", "run renamedMutantTest"))
        result = self.report("--enforce")
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertIn("## 必須化候補で未充足の証跡 (1)\n\n- `bug-430`", result.stdout)

    def test_explicit_fixture_key_can_differ_from_the_named_run(self):
        target = self.targets["bug-430"]
        replay = self.replays[PERMIT_SPEC][target["replay"]]
        fixture = json.loads((self.root / replay["fixture"]).read_text())
        fixture["scenarioTrace"] = fixture.pop(target["run"])
        self.write(replay["fixture"], fixture)
        target["evidence"]["reach"]["fixture_key"] = "scenarioTrace"
        result = self.report("--enforce")
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)

    def test_new_trace_key_makes_old_missing_evidence_required(self):
        target = self.targets["bug-430"]
        target["tracking_issue"] = 923
        evidence = target["evidence"]
        evidence.pop("quint")
        evidence.pop("rust")
        self.write_targets()
        self.base = self.snapshot()
        evidence["reach"]["fixture_key"] = target["run"]
        self.assertEqual(self.report("--enforce").returncode, 0)

        evidence["reach"]["fixture_key"] = "anotherThreadIsRefusedTest"
        result = self.report("--enforce")
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertIn("## 必須化候補で未充足の証跡 (1)\n\n- `bug-430`", result.stdout)

    def test_losing_the_spec_is_new_even_when_evidence_was_missing(self):
        self.targets.pop("bug-688-c8")
        target = self.targets["bug-430"]
        target.pop("evidence")
        target["tracking_issue"] = 923
        self.write_targets()
        self.base = self.snapshot()
        self.assertEqual(self.report("--enforce").returncode, 0)
        (self.root / PERMIT_SPEC).unlink()
        result = self.report("--enforce")
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertIn("## 必須化候補で未充足の証跡 (1)\n\n- `bug-430`", result.stdout)

    def test_before_fix_can_be_pending_with_a_reason_and_tracking_issue(self):
        target = self.targets["bug-430"]
        target["evidence"].pop("before_fix")
        result = self.report("--enforce")
        self.assertEqual(result.returncode, 1, result.stderr)
        target["tracking_issue"] = 923
        target["evidence"]["pending"] = {"before_fix": "修正前の実装の実測待ち"}
        result = self.report("--enforce")
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)

    def test_before_fix_can_be_a_negative_control_that_states_the_old_behavior(self):
        target = self.targets["bug-430"]
        mutant = target["evidence"]["rust"]
        before_fix = {"target": "bug-430", "replay": mutant["replay"], "fixture_key": mutant["fixture_key"],
                      "detail": "修正前の読み取りの拒否を表す変異を退けた", "url": mutant["url"]}
        target["evidence"]["before_fix"] = before_fix
        result = self.report("--enforce")
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIn(f"修正前の失敗（記録あり）負の対照 `{mutant['replay']}` で示す。", result.stdout)

        before_fix["fixture_key"] = "anotherFixtureKeyTest"
        result = self.report("--enforce")
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertIn("同じ対象の Rust の変異拒否に記録した負の対照でなければならない", result.stdout)

        positive = dict(self.replays[PERMIT_SPEC][target["replay"]])
        self.replays[PERMIT_SPEC]["execution-permit-another-positive"] = positive
        self.write(REPLAYS, self.replays)
        before_fix["fixture_key"] = target["run"]
        for replay in (target["replay"], "execution-permit-another-positive"):
            before_fix["replay"] = replay
            result = self.report("--enforce")
            self.assertEqual(result.returncode, 1, result.stderr)
            self.assertIn("同じ対象の Rust の変異拒否に記録した負の対照でなければならない", result.stdout)

        before_fix["commit"] = "0" * 40
        result = self.report("--enforce")
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertIn("同じ対象の Rust の変異拒否に記録した負の対照でなければならない", result.stdout)
        before_fix.pop("commit")
        before_fix.pop("fixture_key")

        before_fix.pop("replay")
        result = self.report("--enforce")
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertIn("負の対照の再生 ID が必要", result.stdout)

    def test_losing_the_pending_red_reason_or_tracking_issue_fails(self):
        target = self.targets["bug-430"]
        target["evidence"].pop("before_fix")
        target["tracking_issue"] = 923
        pending = {"before_fix": "修正前の実装の実測待ち"}
        target["evidence"]["pending"] = pending
        self.write_targets()
        self.base = self.snapshot()
        self.assertEqual(self.report("--enforce").returncode, 0)

        target["evidence"].pop("pending")
        self.assertEqual(self.report("--enforce").returncode, 1)
        target["evidence"]["pending"] = pending
        target.pop("tracking_issue")
        self.assertEqual(self.report("--enforce").returncode, 1)

    def test_positive_and_negative_replays_must_each_be_selected(self):
        selected = [row["test"] for row in self.replays[PERMIT_SPEC].values()]
        binary = {"target": "execution_permit_mbt", "manifest": "tools/no-std-reentry-verify/Cargo.toml", "listed": True,
                  "mode": "normal", "selected": selected, "compiled": selected, "ignored": []}
        record = {"job": "no-std-reentry", "step": "no-std reentry verify (#689)", "command": ["cargo", "test"],
                  "error": None, "binaries": [binary]}
        lists = str(self.root / "lists")
        args = ("--enforce", "--selection-job", "no-std-reentry", "--lists", lists)
        gate = [sys.executable, str(ROOT / "scripts/mbt_test_selection.py"), "--root", str(self.root),
                "--job", "no-std-reentry", "--lists", lists, "check"]
        self.write("lists/default.json", record)
        record["command"] = ["cargo", "test", "--features", "std"]
        for missing in [None, *selected]:
            with self.subTest(missing=missing):
                binary["selected"] = [test for test in selected if test != missing]
                self.write("lists/std.json", record)
                result = self.report(*args)
                self.assertEqual(result.returncode, int(missing is not None), result.stdout + result.stderr)
                gate_result = subprocess.run(gate, capture_output=True, text=True)
                self.assertEqual(gate_result.returncode, int(missing is not None), gate_result.stdout + gate_result.stderr)
                if missing is not None:
                    self.assertIn("libtest のフィルタで外れる", result.stdout)
                    self.assertIn(f"`{missing}`。`cargo test --features std`", gate_result.stderr)

    def test_pr_time_pending_evidence_passes_and_rejects_regression_or_missing_structure(self):
        target = self.targets["bug-430"]
        orig = json.loads(json.dumps(target["evidence"]))
        target["evidence"] = {
            "operation": target["evidence"]["operation"],
            "observation": target["evidence"]["observation"],
            "pending": {
                "reach": "CI URL はマージ後に埋める",
                "quint": "CI URL はマージ後に埋める",
                "rust": "CI URL はマージ後に埋める",
                "before_fix": "CI URL はマージ後に埋める",
            },
        }
        result = self.report("--enforce")
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)

        # Missing operation/observation still fails even with pending, and detail marks 未充足
        op = target["evidence"].pop("operation")
        missing_op = self.report("--enforce")
        self.assertEqual(missing_op.returncode, 1)
        self.assertNotIn("（未測）", missing_op.stdout)
        target["evidence"]["operation"] = op

        # Missing .qnt structure still fails even with pending, and detail marks 未充足
        saved_run = target["run"]
        target["run"] = "noSuchRunTest"
        missing_run = self.report("--enforce")
        self.assertEqual(missing_run.returncode, 1)
        self.assertNotIn("（未測）", missing_run.stdout)
        target["run"] = saved_run

        # Once required evidence URLs are filled without tracking_issue, pending before_fix must fail
        self.write_targets()
        self.base = self.snapshot()
        target["evidence"]["reach"] = orig["reach"]
        target["evidence"]["quint"] = orig["quint"]
        target["evidence"]["rust"] = orig["rust"]
        target["evidence"]["pending"] = {"before_fix": "まだ未測"}
        filled = self.report("--enforce")
        self.assertEqual(filled.returncode, 1, filled.stdout + filled.stderr)
        self.assertIn("修正前の失敗の証跡か、未測の理由と追跡先が必要", filled.stdout)

    def test_regressing_recorded_ci_url_to_pending_fails(self):
        self.write_targets()
        self.base = self.snapshot()
        target = self.targets["bug-430"]
        target["evidence"].pop("reach")
        target["evidence"]["pending"] = {"reach": "URL を消して pending に戻す後退"}
        result = self.report("--enforce")
        self.assertEqual(result.returncode, 1, result.stdout + result.stderr)

    def test_prefer_merge_parent_uses_first_parent_on_test_merge(self):
        # Simulate a stale event base SHA while main advanced with a tracked gap target
        stale_base = self.base
        target = self.targets["bug-430"]
        target["evidence"].pop("reach")
        target["tracking_issue"] = 923
        self.write_targets()
        main_with_gap = self.snapshot()
        git(self.root, "checkout", "-q", "-b", "topic", stale_base)
        self.write("README_TOPIC.txt", "topic change\n")
        topic_head = self.snapshot()
        git(self.root, "checkout", "-q", main_with_gap)
        git(self.root, "-c", "user.name=Test", "-c", "user.email=test@example.invalid",
            "-c", "commit.gpgsign=false", "merge", "--no-ff", "-qm", "test merge", topic_head)
        # Without --prefer-merge-parent against stale_base, bug-430 looks newly added and fails
        stale = subprocess.run(
            [sys.executable, str(ROOT / "scripts/report_qnt_gaps.py"),
             "--root", str(self.root), "--base", stale_base, "--enforce"],
            capture_output=True, text=True,
        )
        self.assertEqual(stale.returncode, 1, stale.stdout + stale.stderr)
        # With --prefer-merge-parent, HEAD^1 (main_with_gap) is used and tracked baseline gap passes
        merged = subprocess.run(
            [sys.executable, str(ROOT / "scripts/report_qnt_gaps.py"),
             "--root", str(self.root), "--base", stale_base, "--prefer-merge-parent", "--enforce"],
            capture_output=True, text=True,
        )
        self.assertEqual(merged.returncode, 0, merged.stdout + merged.stderr)
        self.assertIn(main_with_gap, merged.stdout)


if __name__ == "__main__":
    unittest.main()
