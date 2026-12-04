#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Check the report against Git snapshots and temporary deletions."""

import json
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
REPLAYS = "mbt-replays.json"
TARGETS = "ledger/mbt-targets.json"
RECEIVE_SPEC = "crates/fraktor-actor/specs/terminate_from_receive.qnt"
SYSTEM_SPEC = "crates/fraktor-actor/specs/system_termination.qnt"
PERMIT_SPEC = "crates/fraktor-actor/specs/execution_permit.qnt"
REPORT_INTRO = "ff5bda26374dea67b5d92ba730678180b1776daf"
PR_820 = "bcf05a41edf04de4d6a4d07e76f105f3029a6b24"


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
        destination = self.root / path
        destination.parent.mkdir(parents=True, exist_ok=True)
        destination.write_text(git(ROOT, "show", f"{ref}:{path}"), encoding="utf-8")

    def copy_replay(self, spec, ref):
        replays = json.loads((self.root / REPLAYS).read_text())[spec]
        self.copy_input(spec, ref)
        for row in replays.values():
            self.copy_input(row["source"], ref)
            if "fixture" in row:
                self.copy_input(row["fixture"], ref)

    def edit_json(self, path, edit):
        destination = self.root / path
        value = json.loads(destination.read_text())
        edit(value)
        destination.write_text(json.dumps(value), encoding="utf-8")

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
        self.edit_json(REPLAYS, lambda replays: replays.update({RECEIVE_SPEC: {}}))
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
        git(self.root, "add", TARGETS)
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

    def test_only_the_target_of_a_mutant_gets_credit(self):
        for path in (REPLAYS, TARGETS):
            shutil.copyfile(ROOT / path, self.root / path)
        self.copy_replay(PERMIT_SPEC, "HEAD")
        report = self.report()
        for label in ("到達", "Quint の変異検出", "Rust の変異拒否", "修正前の失敗"):
            self.assertIn(f"{label}（記録あり）", report)
        self.assertIn("二段目に到達しなかった", report)

        def reuse_wrong_control(doc):
            targets = doc["targets"]
            targets["bug-688-c8"]["evidence"]["rust"] = targets["bug-430"]["evidence"]["rust"]

        self.edit_json(TARGETS, reuse_wrong_control)
        self.assertIn("Rust の変異拒否（未充足）対象 `bug-430` の証跡", self.report())

    def test_seeded_replay_needs_reach_evidence_and_bounds(self):
        replay = "execution-permit-lend"
        self.edit_json(REPLAYS, lambda rows: rows.update({PERMIT_SPEC: {replay: {
            "source": "crates/fraktor-actor/src/kernel/executor/execution_permit_mbt_test.rs",
            "test": "execution_permit_mbt",
        }}}))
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
        self.copy_replay(PERMIT_SPEC, "HEAD")
        self.assertIn("到達（記録あり）", self.report())

        self.edit_json(TARGETS, lambda doc: doc["targets"]["bug-688-lend"]["evidence"]["reach"].pop("steps"))
        self.assertIn("到達（未充足）乱択の seed、試行数、最大ステップ数か固定トレースがない", self.report())


if __name__ == "__main__":
    unittest.main()
