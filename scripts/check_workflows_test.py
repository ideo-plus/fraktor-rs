#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Controls for check_workflows.py.

The negative controls are the definitions that broke CI, cut down from the
commit before each fix: main-pr-ci.yml before #694 (#697), bug-pr-mbt.yml
before #1157 (#1154), review-thread-resolution.yml before #1252 (#1249) and
ci.yml before #1040 (#1034).
"""

from __future__ import annotations

import io
import sys
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from unittest import mock

import yaml

sys.path.insert(0, str(Path(__file__).resolve().parent))
import check_workflows  # noqa: E402
import check_workflows_check_pr  # noqa: E402

MAIN_PR_CI_BEFORE_694 = """
on:
  pull_request:
    branches: [main]
    types: [opened, synchronize, reopened, edited]
jobs:
  ci:
    uses: ./.github/workflows/ci.yml
  gate:
    if: ${{ always() }}
    runs-on: ubuntu-latest
    steps:
      - run: echo gate
"""

BUG_PR_MBT_BEFORE_1157 = """
on:
  pull_request:
    branches: [main]
    types: [opened, reopened, synchronize, edited]
  merge_group:
    types: [checks_requested]
concurrency:
  group: bug-pr-mbt-${{ github.event.pull_request.number || github.event.merge_group.head_sha }}
  cancel-in-progress: ${{ github.event_name == 'pull_request' }}
jobs:
  evidence:
    runs-on: ubuntu-latest
    steps:
      - run: python3 scripts/bug_pr_mbt.py
"""

REVIEW_THREADS_BEFORE_1252 = """
on:
  pull_request:
    types: [opened, synchronize, reopened]
  pull_request_review:
    types: [submitted, edited, dismissed]
  pull_request_review_comment:
    types: [created, edited, deleted]
  issue_comment:
    types: [created, edited, deleted]
jobs:
  refresh:
    concurrency:
      group: review-thread-writer-pr-${{ github.event.pull_request.number || github.event.issue.number }}
    runs-on: ubuntu-latest
    steps:
      - run: echo refresh
"""

CI_BEFORE_1040 = """
on:
  pull_request:
jobs:
  windows:
    runs-on: windows-latest
    steps:
      - uses: actions/checkout@v6
      - name: cargo test (host DNS configuration)
        run: |
          cargo test -p fraktor-actor-adaptor-std --lib system_host_dns_configuration
          cargo test -p fraktor-actor-adaptor-std --lib windows_adapter
          cargo test -p fraktor-actor-adaptor-std --lib windows_ip_helper
      - name: cargo clippy
        run: cargo clippy -p fraktor-actor -p fraktor-actor-adaptor-std --all-targets -- -D warnings
"""


def rules(text: str) -> list[str]:
    return [violation.rule for violation in check_workflows.lint("w.yml", text)]


class WorkflowLintTests(unittest.TestCase):
    def test_the_workflows_on_this_branch_pass(self):
        output = io.StringIO()
        with redirect_stdout(output), redirect_stderr(output):
            code = check_workflows.main([])
        self.assertEqual(code, 0, output.getvalue())

    def test_main_pr_ci_before_694_runs_on_every_body_edit(self):
        self.assertEqual(rules(MAIN_PR_CI_BEFORE_694), ["edited", "edited"])

    def test_bug_pr_mbt_before_1157_runs_on_every_body_edit(self):
        self.assertEqual(rules(BUG_PR_MBT_BEFORE_1157), ["edited"])

    def test_a_base_change_gate_passes(self):
        fixed = MAIN_PR_CI_BEFORE_694.replace("if: ${{ always() }}", "if: ${{ github.event.changes.base }}")
        fixed = fixed.replace("    uses:", "    if: ${{ github.event.changes.base }}\n    uses:")
        self.assertEqual(rules(fixed), [])

    def test_review_threads_before_1252_take_a_run_per_bot_comment(self):
        self.assertEqual(rules(REVIEW_THREADS_BEFORE_1252), ["bot-events"] * 3)

    def test_a_pr_keyed_workflow_group_passes(self):
        fixed = REVIEW_THREADS_BEFORE_1252.replace("jobs:", "concurrency:\n  group: rt-${{ github.event.pull_request.number || github.event.issue.number }}\njobs:", 1)
        self.assertEqual(rules(fixed), [])

    def test_comments_need_the_issue_number_in_the_group(self):
        pr_only = REVIEW_THREADS_BEFORE_1252.replace("jobs:", "concurrency:\n  group: rt-${{ github.event.pull_request.number }}\njobs:", 1)
        violations = check_workflows.lint("w.yml", pr_only)
        self.assertEqual([v.rule for v in violations], ["bot-events"])
        self.assertIn("issue_comment", violations[0].message)

    def test_a_group_per_run_does_not_pass(self):
        unkeyed = REVIEW_THREADS_BEFORE_1252.replace("jobs:", "concurrency:\n  group: rt-${{ github.run_id }}\njobs:", 1)
        self.assertEqual(rules(unkeyed), ["bot-events"] * 3)

    def test_ci_before_1040_lets_pwsh_miss_a_failing_line(self):
        self.assertEqual(rules(CI_BEFORE_1040), ["windows-shell"])

    def test_bash_on_the_step_or_in_defaults_passes(self):
        on_step = CI_BEFORE_1040.replace("        run: |", "        shell: bash\n        run: |")
        in_job = CI_BEFORE_1040.replace("    runs-on: windows-latest", "    runs-on: windows-latest\n    defaults:\n      run:\n        shell: bash")
        in_workflow = "defaults:\n  run:\n    shell: bash\n" + CI_BEFORE_1040
        for text in (on_step, in_job, in_workflow):
            self.assertEqual(rules(text), [])

    def test_a_windows_runner_from_the_matrix_is_seen(self):
        matrix = CI_BEFORE_1040.replace("    runs-on: windows-latest", "    strategy:\n      matrix:\n        os: [ubuntu-latest, windows-latest]\n    runs-on: ${{ matrix.os }}")
        included = CI_BEFORE_1040.replace("    runs-on: windows-latest", "    strategy:\n      matrix:\n        include:\n          - os: windows-2022\n    runs-on: ${{ matrix.os }}")
        linux_only = CI_BEFORE_1040.replace("    runs-on: windows-latest", "    strategy:\n      matrix:\n        os: [ubuntu-latest, macos-15]\n    runs-on: ${{ matrix.os }}")
        self.assertEqual(rules(matrix), ["windows-shell"])
        self.assertEqual(rules(included), ["windows-shell"])
        self.assertEqual(rules(linux_only), [])

    def test_a_label_built_around_the_matrix_value_is_seen(self):
        built = CI_BEFORE_1040.replace("    runs-on: windows-latest", "    strategy:\n      matrix:\n        version: ['2022']\n    runs-on: windows-${{ matrix.version }}")
        self.assertEqual(rules(built), ["windows-shell"])

    def test_a_matrix_read_only_at_run_time_counts_as_windows(self):
        from_json = CI_BEFORE_1040.replace("    runs-on: windows-latest", "    strategy:\n      matrix:\n        os: ${{ fromJSON(needs.plan.outputs.os) }}\n    runs-on: ${{ matrix.os }}")
        whole = CI_BEFORE_1040.replace("    runs-on: windows-latest", "    strategy:\n      matrix: ${{ fromJSON(needs.plan.outputs.matrix) }}\n    runs-on: ${{ matrix.os }}")
        self.assertEqual(rules(from_json), ["windows-shell"])
        self.assertEqual(rules(whole), ["windows-shell"])

    def test_an_entry_an_include_completes_counts_as_windows(self):
        completed = CI_BEFORE_1040.replace("    runs-on: windows-latest", "    strategy:\n      matrix:\n        os: [windows]\n        include:\n          - version: '2022'\n          - os: ubuntu\n            version: latest\n    runs-on: ${{ matrix.os }}-${{ matrix.version }}")
        self.assertEqual(rules(completed), ["windows-shell"])

    def test_sh_does_not_pass(self):
        self.assertEqual(rules(CI_BEFORE_1040.replace("        run: |", "        shell: sh\n        run: |")), ["windows-shell"])

    def test_explicit_pwsh_does_not_pass(self):
        self.assertEqual(rules(CI_BEFORE_1040.replace("        run: |", "        shell: pwsh\n        run: |")), ["windows-shell"])


CHECK_PR = Path(check_workflows_check_pr.CHECK_PR)
CI_YML = Path(check_workflows.WORKFLOWS) / "ci.yml"
KERNEL_ALONE = (
    "cargo clippy -p fraktor-actor-kernel --all-targets -- -D warnings",
    "cargo clippy -p fraktor-actor-kernel --all-targets --features test-support -- -D warnings",
    "cargo clippy -p fraktor-actor-kernel --all-targets --features test-support,blocking-api -- -D warnings",
)


class CheckPrTest(unittest.TestCase):
    """check_pr.sh runs what ci.yml's check job runs (#1956).

    The negative control is check_pr.sh before #1956, cut down to the lines
    whose absence let #1920 reach merge_group: no clippy of the kernel alone.
    """

    def setUp(self) -> None:
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.dir = Path(temporary.name)
        self.ci = CI_YML.read_text(encoding="utf-8")

    def check_pr(self, text: str) -> Path:
        path = self.dir / "check_pr.sh"
        path.write_text(text, encoding="utf-8")
        return path

    def messages(self, check_pr: Path = CHECK_PR, ci: str | None = None) -> list[str]:
        workflow = yaml.safe_load(self.ci if ci is None else ci)
        return check_workflows_check_pr.check_pr_violations("ci.yml", workflow, lambda rule, message: message, check_pr)

    def test_check_pr_runs_every_command_of_the_check_job(self):
        self.assertEqual(self.messages(), [])

    def test_check_pr_without_the_kernel_alone_clippy_does_not_pass(self):
        text = CHECK_PR.read_text(encoding="utf-8")
        for command in KERNEL_ALONE:
            line = command.replace("cargo clippy", 'cargo clippy -j "$jobs"') + "\n"
            self.assertIn(line, text)
            text = text.replace(line, "")
        messages = self.messages(self.check_pr(text))
        self.assertEqual(len(messages), 3, messages)
        for command, message in zip(KERNEL_ALONE, messages):
            self.assertIn(f"`{command}`", message)

    def test_the_build_without_std_needs_the_flags_of_its_step(self):
        text = CHECK_PR.read_text(encoding="utf-8").replace(
            'RUSTFLAGS="-D warnings" cargo check -j "$jobs" -p fraktor-actor-typed', 'cargo check -j "$jobs" -p fraktor-actor-typed')
        messages = self.messages(self.check_pr(text))
        self.assertEqual(len(messages), 1, messages)
        self.assertIn("RUSTFLAGS='-D warnings' cargo check -p fraktor-actor-typed", messages[0])

    def test_a_cargo_command_added_to_the_job_alone_does_not_pass(self):
        ci = self.ci.replace("          cargo clippy -p fraktor-actor-kernel --all-targets -- -D warnings\n",
                             "          cargo clippy -p fraktor-actor-kernel --all-targets -- -D warnings\n"
                             "          cargo clippy -p fraktor-actor-kernel --lib --features blocking-api -- -D warnings\n")
        self.assertEqual(len(self.messages(ci=ci)), 1)
        listed = {"cargo clippy -p fraktor-actor-kernel --lib --features blocking-api -- -D warnings": "reason"}
        with mock.patch.dict(check_workflows_check_pr.MERGE_GROUP_ONLY, listed):
            self.assertEqual(self.messages(ci=ci), [])

    def test_a_command_split_over_lines_is_read_whole(self):
        ci = self.ci.replace("          cargo clippy -p fraktor-actor-kernel --all-targets -- -D warnings\n",
                             "          cargo clippy -p fraktor-actor-kernel \\\n            --all-targets --lib -- -D warnings\n")
        messages = self.messages(ci=ci)
        self.assertEqual(len(messages), 1, messages)
        self.assertIn("`cargo clippy -p fraktor-actor-kernel --all-targets --lib -- -D warnings`", messages[0])

    def test_rustflags_assigned_before_the_command_count_as_its_flags(self):
        ci = self.ci.replace("        env:\n          RUSTFLAGS: -D warnings\n", "").replace(
            "          cargo check -p fraktor-actor-typed --target", '          RUSTFLAGS="-D warnings" cargo check -p fraktor-actor-typed --target')
        messages = self.messages(ci=ci)
        self.assertEqual(len(messages), 4, messages)
        self.assertFalse([message for message in messages if "fraktor-actor-typed" in message], messages)

    def test_rustflags_of_the_job_and_the_workflow_count(self):
        job = self.ci.replace("      CHECK_TIMEOUT_MINUTES: 54\n", "      CHECK_TIMEOUT_MINUTES: 54\n      RUSTFLAGS: -D warnings\n", 1)
        workflow = self.ci.replace("\nenv:\n", "\nenv:\n  RUSTFLAGS: -D warnings\n", 1)
        self.assertNotEqual(job, self.ci)
        self.assertNotEqual(workflow, self.ci)
        for ci in (job, workflow):
            with self.subTest(ci=ci[:40]):
                messages = self.messages(ci=ci)
                self.assertTrue(messages)
                self.assertTrue(all("RUSTFLAGS='-D warnings'" in message for message in messages), messages)

    def test_a_step_added_to_the_job_without_an_entry_does_not_pass(self):
        ci = self.ci.replace("      - name: cargo fmt\n", "      - name: cargo doc\n        run: cargo doc --workspace\n      - name: cargo fmt\n")
        messages = self.messages(ci=ci)
        self.assertEqual(len(messages), 2, messages)
        self.assertIn("step `cargo doc` が", messages[0])
        self.assertIn("`cargo doc --workspace`", messages[1])

    def test_an_entry_left_after_its_step_is_gone_does_not_pass(self):
        ci = self.ci.replace("      - name: Run time against the limit\n", "      - name: Run time\n")
        messages = self.messages(ci=ci)
        self.assertEqual(len(messages), 2, messages)
        self.assertIn("`Run time` が", messages[0])
        self.assertIn("`Run time against the limit` に当たる step", messages[1])

    def test_the_kernel_alone_runs_when_the_kernel_is_in_the_scope(self):
        calls = [" ".join(command) for _, command in check_workflows_check_pr.check_pr_calls(
            CHECK_PR, scope="fraktor-actor fraktor-actor-kernel")]
        for command in KERNEL_ALONE:
            self.assertIn(command, calls)
        self.assertIn("cargo check -p fraktor-actor-kernel --features blocking-api --target thumbv7em-none-eabihf", calls)

    def test_a_scope_without_the_kernel_or_the_bundle_skips_their_checks(self):
        calls = [" ".join(command) for _, command in check_workflows_check_pr.check_pr_calls(
            CHECK_PR, scope="fraktor-actor-typed")]
        self.assertFalse([call for call in calls if "fraktor-actor-kernel " in call or "no-test-support" in call], calls)
        self.assertIn("cargo check -p fraktor-actor-typed --target thumbv7em-none-eabihf", calls)


if __name__ == "__main__":
    unittest.main()
