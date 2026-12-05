#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Exercise the fast-gate CLI with real Git diffs and recorded gate commands."""

from __future__ import annotations

import os
import shutil
import subprocess
import tempfile
import unittest
from pathlib import Path

SCRIPTS = Path(__file__).resolve().parent
RECORDER = '#!/bin/sh\nprintf "%s %s\\n" "${0##*/}" "$*" >> "$GATE_LOG"\n'
GATE_COMMANDS = {
    "python": "uv run python3 scripts/local_rust_pause_guard_test.py",
    "ledger": "uv run --with pyyaml python3 scripts/check_pekko_differences.py",
    "license": "uv run python3 tools/license-headers/license_headers.py --check"
    " --manifest docs/design/issue-206-file-origin.tsv",
    "hygiene": "uv run python3 scripts/check_src_hygiene.py",
    "aislop": "npm run check:aislop",
}


class FastGatesTest(unittest.TestCase):
    def setUp(self) -> None:
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        workspace = Path(temporary.name)
        self.repo = workspace / "repo"
        self.repo.mkdir()
        self.log = workspace / "gates.log"
        self.pause_file = workspace / "pause.json"
        self.pause_file.write_text('{"active": false}', encoding="utf-8")
        self.env = {
            "PATH": f"{workspace / 'bin'}{os.pathsep}{os.environ['PATH']}",
            "HOME": str(workspace),
            "GATE_LOG": str(self.log),
            "FRAKTOR_LOCAL_RUST_PAUSE_FILE": str(self.pause_file),
        }
        for tool in ("uv", "npm", "cargo"):
            stub = workspace / "bin" / tool
            stub.parent.mkdir(exist_ok=True)
            stub.write_text(RECORDER, encoding="utf-8")
            stub.chmod(0o755)
        (self.repo / "node_modules").mkdir()
        self.write(".gitignore", "/node_modules/\n/pekko/\n")
        self.write("tools/pekko-source/prepare_pekko_source.sh", RECORDER)
        for name in ("check_fast_gates.sh", "local_rust_pause_guard.py", "select_fast_gates.py"):
            self.write(f"scripts/{name}", (SCRIPTS / name).read_text(encoding="utf-8"))
        self.write("crates/a/src/lib.rs")
        self.write("docs/pekko-differences.md")
        self.write("docs/licensed.md")
        self.write("docs/design/issue-206-file-origin.tsv", "path\t走査範囲\ndocs/licensed.md\tother\n")
        self.git("init", "-q", "-b", "main")
        self.commit()
        self.git("update-ref", "refs/remotes/origin/main", "HEAD")
        self.git("switch", "-qc", "topic")

    def write(self, name: str, contents: str = "test input\n") -> Path:
        path = self.repo / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(contents, encoding="utf-8")
        return path

    def git(self, *args: str) -> None:
        subprocess.run(
            ["git", "-c", "user.name=Test", "-c", "user.email=test@example.invalid", *args],
            cwd=self.repo, env=self.env, check=True, capture_output=True,
        )

    def commit(self) -> None:
        self.git("add", "-A")
        self.git("commit", "-qm", "fixture")

    def run_gates(self, *args: str, ci: bool = False) -> subprocess.CompletedProcess[str]:
        self.log.unlink(missing_ok=True)
        return subprocess.run(
            ["bash", "scripts/check_fast_gates.sh", *args], cwd=self.repo,
            env={**self.env, "GITHUB_ACTIONS": "true" if ci else ""},
            capture_output=True, text=True, timeout=30,
        )

    def assert_gates(self, *expected: str, args: tuple[str, ...] = (), ci: bool = False) -> None:
        result = self.run_gates(*args, ci=ci)
        self.assertEqual(result.returncode, 0, result.stderr)
        calls = self.log.read_text(encoding="utf-8").splitlines() if self.log.exists() else []
        actual = {gate for gate, command in GATE_COMMANDS.items() if command in calls}
        self.assertEqual(actual, set(expected), "\n".join(calls))
        needs_pekko = bool({"ledger", "license"} & set(expected)) and not (self.repo / "pekko/.git").exists()
        self.assertEqual("prepare_pekko_source.sh " in calls, needs_pekko)
        self.assertFalse(any(call.startswith("cargo ") for call in calls), calls)

    def test_paths_select_only_their_gates(self) -> None:
        cases = {
            "docs/notes.md": (),
            "crates/a/src/deep/new file.rs": ("license", "hygiene", "aislop"),
            "crates/a/specs/model.qnt": ("hygiene",),
            "tools/license-headers/header_check.py": ("python", "license", "aislop"),
            "docs/design/issue-206-known-exceptions.md": ("license",),
            "ledger/nodes.yaml": ("ledger", "license"),
            "docs/baseline/v2.0.0-port-targets.tsv": ("ledger", "license"),
            "tools/pekko-source/pekko-baseline.env": ("python", "ledger"),
            "tools/merge-gate/merge_queue_gate.py": ("python", "aislop"),
            "scripts/check_src_hygiene_test.py": ("python", "aislop"),
            "scripts/bug_pr_mbt.py": ("python", "aislop"),
            "scripts/src-hygiene-allow-baseline.json": ("hygiene",),
            "scripts/aislop-accepted.json": ("aislop",),
        }
        for path, gates in cases.items():
            with self.subTest(path=path):
                changed = self.write(path)
                self.assert_gates(*gates)
                changed.unlink()

    def test_merge_gate_change_runs_its_tests(self) -> None:
        self.write("tools/merge-gate/review_threads_gate.py")
        self.assert_gates("python", "aislop")
        calls = self.log.read_text(encoding="utf-8").splitlines()
        for test in ("review_threads_gate_test.py", "merge_queue_gate_test.py"):
            self.assertIn(f"uv run python3 tools/merge-gate/{test}", calls)

    def test_merge_base_ignores_upstream_only_changes(self) -> None:
        self.git("switch", "-q", "main")
        self.write("ledger/nodes.yaml")
        self.commit()
        self.git("update-ref", "refs/remotes/origin/main", "HEAD")
        self.git("switch", "-q", "topic")
        self.write("crates/a/src/lib.rs", "committed change\n")
        self.commit()
        self.assert_gates("license", "hygiene", "aislop")

    def test_staged_and_unstaged_paths(self) -> None:
        self.write("crates/a/src/lib.rs", "staged change\n")
        self.git("add", "crates/a/src/lib.rs")
        self.write("crates/a/src/lib.rs")
        self.write("docs/pekko-differences.md", "unstaged change\n")
        self.assert_gates("ledger", "license", "hygiene", "aislop")

    def test_differences_document_selects_ledger_gate(self) -> None:
        self.write("docs/pekko-differences.md", "new differences\n")
        self.assert_gates("ledger")

    def test_rename_checks_the_old_and_new_paths(self) -> None:
        self.git("mv", "crates/a/src/lib.rs", "docs/old.rs")
        self.assert_gates("license", "hygiene", "aislop")

    def test_deleted_manifest_entry_selects_license_gate(self) -> None:
        self.git("rm", "docs/licensed.md")
        self.assert_gates("license")

    def test_new_tracked_spdx_selects_license_gate(self) -> None:
        self.write("docs/new.md", "<!-- SPDX-License-Identifier: MIT -->\n")
        self.git("add", "docs/new.md")
        self.assert_gates("license")

    def test_existing_pekko_checkout_is_reused(self) -> None:
        self.write("ledger/nodes.yaml")
        self.write("pekko/.git")
        self.assert_gates("ledger", "license")

    def test_origin_evidence_selects_license_gate(self) -> None:
        for line in ("Mirrors Pekko's `Foo`.", "Ported from the original.", "SAME AS UPSTREAM."):
            with self.subTest(line=line):
                self.write("docs/notes.md", f"{line}\n")
                self.git("add", "docs/notes.md")
                self.assert_gates("license")
                self.git("rm", "-qf", "docs/notes.md")

    def test_license_gate_uses_pekko_repo_without_preparing(self) -> None:
        self.write("docs/design/issue-206-known-exceptions.md")
        self.env["PEKKO_REPO"] = str(self.repo / "elsewhere")
        result = self.run_gates()
        self.assertEqual(result.returncode, 0, result.stderr)
        calls = self.log.read_text(encoding="utf-8").splitlines()
        self.assertIn(GATE_COMMANDS["license"], calls)
        self.assertNotIn("prepare_pekko_source.sh ", calls)

    def test_license_gate_regenerates_the_origin_manifest(self) -> None:
        self.write("docs/design/issue-206-known-exceptions.md")
        self.assert_gates("license")
        calls = self.log.read_text(encoding="utf-8").splitlines()
        self.assertIn(
            "uv run --with pyyaml python3 tools/license-headers/classify_file_origin.py --check", calls,
        )

    def test_unselected_aislop_needs_no_node_modules(self) -> None:
        (self.repo / "node_modules").rmdir()
        self.assert_gates()
        self.write("scripts/aislop-accepted.json")
        self.assert_gates(args=("--skip-aislop",))

    def test_all_and_github_actions_run_every_gate(self) -> None:
        self.assert_gates(*GATE_COMMANDS, args=("--all",))
        for mode in ({"args": ("--all", "--skip-aislop")},
                     {"args": ("--skip-aislop",), "ci": True}):
            with self.subTest(mode=mode):
                self.assert_gates("python", "ledger", "license", "hygiene", **mode)

    def test_missing_base_runs_all_gates(self) -> None:
        self.git("update-ref", "-d", "refs/remotes/origin/main")
        self.assert_gates()
        self.git("branch", "-D", "main")
        self.assert_gates(*GATE_COMMANDS)

    def test_pause_blocks_all_gates_even_in_ci(self) -> None:
        self.pause_file.write_text('{"active": true}', encoding="utf-8")
        result = self.run_gates("--all", "--skip-aislop", ci=True)
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertIn("停止中", result.stderr)
        self.assertFalse(self.log.exists())


if __name__ == "__main__":
    unittest.main()
