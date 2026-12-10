#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Unit tests for scripts/select_pr_ci_jobs.py (#2281)."""

from __future__ import annotations

import io
import json
import subprocess
import sys
import tempfile
import unittest
from contextlib import redirect_stdout
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

import select_pr_ci_jobs as mod  # noqa: E402

ALL_TRUE = {job: True for job in mod.HEAVY_JOBS}
ALL_FALSE = {job: False for job in mod.HEAVY_JOBS}


def _only(*jobs: str) -> dict[str, bool]:
    selected = set(jobs)
    return {job: job in selected for job in mod.HEAVY_JOBS}


def _run_git(repo: Path, *args: str) -> str:
    return subprocess.run(
        ["git", "-C", str(repo), *args],
        check=True,
        capture_output=True,
        text=True,
    ).stdout.strip()


def _init_temp_repo(root: Path) -> str:
    _run_git(root, "init", "-q", "-b", "main")
    _run_git(root, "config", "user.email", "test@example.com")
    _run_git(root, "config", "user.name", "Test User")
    (root / "README.md").write_text("init\n", encoding="utf-8")
    _run_git(root, "add", "README.md")
    _run_git(root, "commit", "-q", "-m", "init")
    return _run_git(root, "rev-parse", "HEAD")


class SelectPrCiJobsSafeSkipTests(unittest.TestCase):
    def test_examples_only_skips_all_six(self) -> None:
        result = mod.select_pr_ci_jobs("pull_request", ["examples/examples/classic_timers.rs", "examples/README.md"])
        self.assertEqual(result, ALL_FALSE)

    def test_docs_and_specs_and_ledger_only_skips_all_six(self) -> None:
        files = [
            "docs/guides/testing-and-verification.md",
            "specs/requirements/substream_lifecycle/ears.yaml",
            "ledger/nodes.yaml",
            "quint-verify/substream_lifecycle.json",
            "README.md",
            "README.ja.md",
            "AGENTS.md",
        ]
        self.assertEqual(mod.select_pr_ci_jobs("pull_request", files), ALL_FALSE)

    def test_stream_crates_and_lean_only_skips_all_six(self) -> None:
        files = [
            "crates/fraktor-stream-kernel/src/lib.rs",
            "crates/fraktor-stream-kernel-domain/src/attributes.rs",
            "crates/fraktor-stream-testkit/src/lib.rs",
            "tools/lean/StreamDomain/Proofs.lean",
        ]
        self.assertEqual(mod.select_pr_ci_jobs("pull_request", files), ALL_FALSE)

    def test_testkit_typed_only_skips_all_six(self) -> None:
        files = ["crates/fraktor-testkit-typed/src/logging_test_kit/logging_event.rs"]
        self.assertEqual(mod.select_pr_ci_jobs("pull_request", files), ALL_FALSE)

    def test_actor_typed_only_runs_no_std_reentry_and_skips_other_five(self) -> None:
        # tools/no-std-reentry-verify/Cargo.toml directly depends on fraktor-actor-typed.
        files = ["crates/fraktor-actor-typed/src/behavior.rs"]
        self.assertEqual(mod.select_pr_ci_jobs("pull_request", files), _only("no-std-reentry"))

    def test_mbt_replay_for_quint_skips_all_six(self) -> None:
        reader = lambda _p: json.dumps({"job": "quint", "source": "crates/fraktor-stream-kernel/src/lib.rs"})
        result = mod.select_pr_ci_jobs(
            "pull_request",
            ["mbt-replays/stream-substream-lifecycle.json"],
            read_file=reader,
        )
        self.assertEqual(result, ALL_FALSE)

    def test_mbt_replay_for_kernel_no_std_runs_only_kernel_no_std(self) -> None:
        reader = lambda _p: json.dumps({"job": "kernel-no-std", "source": "crates/fraktor-actor-kernel/src/lib.rs"})
        result = mod.select_pr_ci_jobs(
            "pull_request",
            ["mbt-replays/child-order.json"],
            read_file=reader,
        )
        self.assertEqual(result, _only("kernel-no-std"))

    def test_adaptor_and_actor_scoped_jobs(self) -> None:
        self.assertEqual(
            mod.select_pr_ci_jobs("pull_request", ["crates/fraktor-actor-adaptor-std/src/lib.rs"]),
            _only("no-std-reentry", "embedded-link-check"),
        )
        self.assertEqual(
            mod.select_pr_ci_jobs("pull_request", ["crates/fraktor-actor-adaptor-tokio/src/boundary.rs"]),
            _only("embedded-link-check"),
        )
        self.assertEqual(
            mod.select_pr_ci_jobs("pull_request", ["crates/fraktor-actor/src/lib.rs"]),
            _only("embedded-link-check"),
        )
        self.assertEqual(
            mod.select_pr_ci_jobs("pull_request", ["crates/fraktor-actor/tests/death_watch_traces.json"]),
            _only("embedded-link-check", "kernel-no-std", "fsm-timer-scan-coverage", "condition-one-coverage"),
        )

    def test_tool_specific_paths_run_owning_jobs(self) -> None:
        self.assertEqual(
            mod.select_pr_ci_jobs("pull_request", ["tools/no-std-reentry-verify/src/lib.rs"]),
            _only("no-std-reentry"),
        )
        self.assertEqual(
            mod.select_pr_ci_jobs("pull_request", ["tools/kernel-source-tests/Cargo.toml"]),
            _only("kernel-no-std", "fsm-timer-scan-coverage", "condition-one-coverage"),
        )
        self.assertEqual(
            mod.select_pr_ci_jobs("pull_request", ["tools/embedded-link-check/check.py"]),
            _only("embedded-link-check"),
        )
        self.assertEqual(
            mod.select_pr_ci_jobs("pull_request", ["tools/execution-host-link-check/check.py"]),
            _only("execution-host-link-check"),
        )


class SelectPrCiJobsFailClosedTests(unittest.TestCase):
    def test_global_fail_closed_paths_enable_all_six(self) -> None:
        fail_closed_paths = [
            "Cargo.toml",
            "Cargo.lock",
            "rust-toolchain.toml",
            ".github/workflows/ci.yml",
            ".github/ISSUE_TEMPLATE/bug_report.md",
            "scripts/select_pr_ci_jobs.py",
            "tools/syn-check/src/main.rs",
            "crates/fraktor-actor-kernel/src/kernel/executor/actor_cell.rs",
            "crates/fraktor-actor-port/src/lib.rs",
            "crates/fraktor-actor-kernel-domain/src/lib.rs",
            "crates/fraktor-new-unknown-crate/src/lib.rs",
            "UNKNOWN_TOP_LEVEL_FILE",
            "../escape.rs",
            "/absolute/path.rs",
            "",
        ]
        for path in fail_closed_paths:
            with self.subTest(path=path):
                self.assertEqual(
                    mod.select_pr_ci_jobs("pull_request", ["docs/guide.md", path]),
                    ALL_TRUE,
                )

    def test_non_pull_request_events_enable_all_six(self) -> None:
        for event in ("merge_group", "push", "workflow_dispatch", ""):
            with self.subTest(event=event):
                self.assertEqual(mod.select_pr_ci_jobs(event, ["docs/guide.md"]), ALL_TRUE)

    def test_non_main_base_ref_enables_all_six(self) -> None:
        self.assertEqual(
            mod.select_pr_ci_jobs("pull_request", ["docs/guide.md"], base_ref="release/1.0"),
            ALL_TRUE,
        )

    def test_none_or_empty_paths_enable_all_six(self) -> None:
        self.assertEqual(mod.select_pr_ci_jobs("pull_request", None), ALL_TRUE)
        self.assertEqual(mod.select_pr_ci_jobs("pull_request", []), ALL_TRUE)

    def test_unreadable_or_invalid_mbt_replay_fails_closed_for_mbt_jobs(self) -> None:
        self.assertEqual(
            mod.select_pr_ci_jobs("pull_request", ["mbt-replays/missing.json"], read_file=lambda _p: None),
            _only("kernel-no-std", "no-std-reentry"),
        )
        self.assertEqual(
            mod.select_pr_ci_jobs("pull_request", ["mbt-replays/bad.json"], read_file=lambda _p: "{invalid"),
            _only("kernel-no-std", "no-std-reentry"),
        )


class SelectPrCiJobsCliTests(unittest.TestCase):
    def test_cli_outputs_json_and_github_output(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            output_file = Path(tmp) / "github_output.txt"
            buf = io.StringIO()
            with redirect_stdout(buf):
                rc = mod.main([
                    "--event", "pull_request",
                    "--base-ref", "main",
                    "--files", "docs/design/ci-pr-path-skip-design.md",
                    "--github-output", str(output_file),
                ])
            self.assertEqual(rc, 0)
            self.assertEqual(json.loads(buf.getvalue()), ALL_FALSE)
            lines = output_file.read_text(encoding="utf-8").splitlines()
            self.assertEqual(
                lines,
                [f"{job}=false" for job in mod.HEAVY_JOBS],
            )

    def test_cli_git_diff_and_empty_or_invalid_base_fail_closed(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            repo = Path(tmp)
            base_sha = _init_temp_repo(repo)
            (repo / "docs").mkdir()
            (repo / "docs" / "note.md").write_text("hello\n", encoding="utf-8")
            _run_git(repo, "add", "docs/note.md")
            _run_git(repo, "commit", "-q", "-m", "add doc")
            head_sha = _run_git(repo, "rev-parse", "HEAD")

            buf = io.StringIO()
            with redirect_stdout(buf):
                rc = mod.main([
                    "--event", "pull_request",
                    "--base-ref", "main",
                    "--base", base_sha,
                    "--head", head_sha,
                    "--repo-root", str(repo),
                ])
            self.assertEqual(rc, 0)
            self.assertEqual(json.loads(buf.getvalue()), ALL_FALSE)

            for bad_base in ("", mod.ZERO_SHA, "deadbeef" * 5):
                with self.subTest(bad_base=bad_base):
                    buf = io.StringIO()
                    with redirect_stdout(buf):
                        rc = mod.main([
                            "--event", "pull_request",
                            "--base-ref", "main",
                            "--base", bad_base,
                            "--head", head_sha,
                            "--repo-root", str(repo),
                        ])
                    self.assertEqual(rc, 0)
                    self.assertEqual(json.loads(buf.getvalue()), ALL_TRUE)

    def test_cli_git_diff_reads_mbt_replay_from_head_not_worktree(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            repo = Path(tmp)
            base_sha = _init_temp_repo(repo)
            replays_dir = repo / "mbt-replays"
            replays_dir.mkdir()
            replay_file = replays_dir / "sample.json"
            replay_file.write_text(json.dumps({"job": "kernel-no-std"}) + "\n", encoding="utf-8")
            _run_git(repo, "add", "mbt-replays/sample.json")
            _run_git(repo, "commit", "-q", "-m", "add kernel-no-std replay")
            target_head = _run_git(repo, "rev-parse", "HEAD")

            # Mutate working tree after target_head so a worktree read would misclassify.
            replay_file.write_text(json.dumps({"job": "quint"}) + "\n", encoding="utf-8")
            _run_git(repo, "add", "mbt-replays/sample.json")
            _run_git(repo, "commit", "-q", "-m", "switch replay to quint")

            buf = io.StringIO()
            with redirect_stdout(buf):
                rc = mod.main([
                    "--event", "pull_request",
                    "--base-ref", "main",
                    "--base", base_sha,
                    "--head", target_head,
                    "--repo-root", str(repo),
                ])
            self.assertEqual(rc, 0)
            self.assertEqual(json.loads(buf.getvalue()), _only("kernel-no-std"))


if __name__ == "__main__":
    unittest.main()
