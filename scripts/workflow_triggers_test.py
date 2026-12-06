#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Replay PR events through the trigger and concurrency expressions of the PR workflows (#1251, #1411).

Review Thread Resolution must start runs only from PR events, evaluate every
push and every human review event, and skip the bot events that do not change
the verdict. A skipped run must take a group of its own, so that it never
replaces a pending run that would evaluate. The definition on main before
#1251 was reopened is replayed as the negative control.

No workflow starts a run on a PR title, body or base edit (#1411). A base
change is caught by the merge group run instead: every required check is
produced on `merge_group`, and ci.yml verifies that the group's base is on the
first-parent chain of the head it tests.
"""

from __future__ import annotations

import re
import sys
import unittest
from pathlib import Path

import yaml

sys.path.insert(0, str(Path(__file__).resolve().parent))
from gha_expr import evaluate  # noqa: E402

ROOT = Path(__file__).resolve().parent.parent
WORKFLOWS = ROOT / ".github" / "workflows"
SUMMARY_MARK = "<!-- This is an auto-generated comment: summarize by coderabbit.ai -->"
PR = 42
BOT_AND = re.compile(r"'Bot'\s*&&")
SKIP_NO_BODY = re.compile(r" \|\| github\.event\.action == 'submitted' && !github\.event\.review\.body")
PR_GROUP = f"review-thread-event-pr-{PR}"

# The definition on main before this change (#1351), kept as the negative
# control: it subscribed to `issue_comment`, which runs on the default branch.
BEFORE_GROUP = """${{ (github.event.pull_request.number || github.event.issue.pull_request)
  && !(github.event.sender.type == 'Bot'
    && (github.event_name == 'pull_request_review' && github.event.action == 'edited'
      || github.event_name == 'issue_comment' && github.event.comment.user.login == 'coderabbitai[bot]'
        && contains(github.event.comment.body, '<!-- This is an auto-generated comment: summarize by coderabbit.ai -->')))
  && format('review-thread-event-pr-{0}', github.event.pull_request.number || github.event.issue.number)
  || format('review-thread-run-{0}', github.run_id) }}"""
BEFORE_IF = """${{ github.event_name != 'merge_group' && github.event_name != 'schedule'
  && github.event_name != 'workflow_dispatch'
  && (github.event_name != 'issue_comment' || github.event.issue.pull_request)
  && !(github.event.sender.type == 'Bot'
    && (github.event_name == 'pull_request_review' && github.event.action == 'edited'
      || github.event_name == 'issue_comment' && github.event.comment.user.login == 'coderabbitai[bot]'
        && contains(github.event.comment.body, '<!-- This is an auto-generated comment: summarize by coderabbit.ai -->'))) }}"""
BEFORE_TRIGGERS = {"pull_request", "pull_request_review", "issue_comment"}


def parse(text: str) -> dict:
    workflow = yaml.safe_load(text)
    workflow["on"] = workflow.pop(True, workflow.get("on"))
    return workflow


def load(name: str) -> dict:
    return parse((WORKFLOWS / name).read_text(encoding="utf-8"))


def sender(login: str) -> dict:
    return {"login": login, "type": "Bot" if login.endswith("[bot]") else "User"}


def pr_event(action: str, login: str) -> tuple[str, dict]:
    return "pull_request", {"action": action, "sender": sender(login), "pull_request": {"number": PR}}


def review(action: str, login: str, body: str | None) -> tuple[str, dict]:
    payload = {"pull_request": {"number": PR}, "review": {"body": body}}
    return "pull_request_review", {"action": action, "sender": sender(login), **payload}


def comment(action: str, login: str, body: str, on_pr: bool = True) -> tuple[str, dict]:
    issue = {"number": PR, "pull_request": {"url": "u"} if on_pr else None}
    payload = {"issue": issue, "comment": {"user": {"login": login}, "body": body}}
    return "issue_comment", {"action": action, "sender": sender(login), **payload}


# (name, event, whether its run must evaluate the review state)
EVENTS = [
    ("push by a person", pr_event("synchronize", "j5ik2o"), True),
    ("push by Dependabot", pr_event("synchronize", "dependabot[bot]"), True),
    ("PR opened", pr_event("opened", "j5ik2o"), True),
    ("bot review with a body", review("submitted", "coderabbitai[bot]", "Actionable comments posted: 2"), True),
    ("Bugbot review with a body", review("submitted", "cursor[bot]", "Bugbot found 1 issue"), True),
    ("bot reply in a thread", review("submitted", "coderabbitai[bot]", None), False),
    ("bot reply in a thread with an empty body", review("submitted", "coderabbitai[bot]", ""), False),
    ("bot review edited", review("edited", "coderabbitai[bot]", "Actionable comments posted: 2"), False),
    ("bot review dismissed", review("dismissed", "cursor[bot]", "Bugbot found 1 issue"), True),
    ("bot review with no body dismissed", review("dismissed", "coderabbitai[bot]", None), True),
    ("person replies in a thread", review("submitted", "j5ik2o", None), True),
    ("person acknowledges a summary in a review", review("submitted", "j5ik2o", "対応済み：直した"), True),
    ("person dismisses a review", review("dismissed", "j5ik2o", "x"), True),
    ("person acknowledges in a top-level comment", comment("created", "j5ik2o", "対応済み：直した"), False),
    ("CodeRabbit summary edited", comment("edited", "coderabbitai[bot]", f"{SUMMARY_MARK}\nWalkthrough"), False),
    ("bot top-level comment", comment("created", "chatgpt-codex-connector[bot]", "Codex Review: 1 issue"), False),
    ("comment on an issue", comment("created", "j5ik2o", "x", on_pr=False), False),
]


def context(event_name: str, payload: dict, run_id: int) -> dict:
    github = {"event_name": event_name, "event": payload, "run_id": str(run_id), "run_attempt": "1"}
    return {"github": github, "inputs": {}}


def replay(group: str, job_if: str, triggers: set[str]) -> dict[str, tuple[bool, bool, bool]]:
    """Return, per event name, whether it starts a run, whether the run starts the job, and whether it joins the PR group."""
    outcome = {}
    for run_id, (name, (event_name, payload), _) in enumerate(EVENTS, start=1000):
        if event_name not in triggers:
            outcome[name] = (False, False, False)
            continue
        ctx = context(event_name, payload, run_id)
        outcome[name] = (True, bool(evaluate(job_if, ctx)), evaluate(group, ctx) == PR_GROUP)
    return outcome


def violations(outcome: dict[str, tuple[bool, bool, bool]]) -> list[str]:
    found = []
    for name, (event_name, _), must_evaluate in EVENTS:
        starts_run, runs_job, joins_pr_group = outcome[name]
        if event_name == "issue_comment" and starts_run:
            found.append(f"{name}: starts a run on the default branch")
        if runs_job != must_evaluate:
            found.append(f"{name}: job {'runs' if runs_job else 'skipped'}")
        if runs_job != joins_pr_group:
            found.append(f"{name}: group does not match the job")
    return found


def burst(group: str, job_if: str, triggers: set[str], events: list[tuple[str, dict]]) -> tuple[int, int]:
    """Runs and runner jobs of events that all arrive while the first run of the PR is still queued."""
    runs = 0
    lone_jobs = 0
    running = pending = None
    for run_id, (event_name, payload) in enumerate(events, start=2000):
        if event_name not in triggers:
            continue
        runs += 1
        ctx = context(event_name, payload, run_id)
        if evaluate(group, ctx) != PR_GROUP:
            lone_jobs += bool(evaluate(job_if, ctx))
        elif running is None:
            running = ctx
        else:
            pending = ctx
    jobs = sum(1 for ctx in (running, pending) if ctx is not None and evaluate(job_if, ctx))
    return runs, jobs + lone_jobs


BOT_BURST = [
    review("submitted", "coderabbitai[bot]", None),
    review("submitted", "coderabbitai[bot]", None),
    review("edited", "coderabbitai[bot]", "Actionable comments posted: 1"),
    comment("edited", "coderabbitai[bot]", f"{SUMMARY_MARK}\nWalkthrough"),
    comment("edited", "coderabbitai[bot]", f"{SUMMARY_MARK}\nWalkthrough"),
    comment("created", "chatgpt-codex-connector[bot]", "Codex Review: 1 issue"),
]


class ReviewThreadResolutionTriggers(unittest.TestCase):
    def setUp(self):
        workflow = load("review-thread-resolution.yml")
        self.group = workflow["concurrency"]["group"]
        self.job_if = workflow["jobs"]["refresh"]["if"]
        self.triggers = set(workflow["on"])

    def test_pushes_and_people_are_evaluated_and_quiet_bot_events_are_not(self):
        self.assertEqual(violations(replay(self.group, self.job_if, self.triggers)), [])

    def test_only_pr_events_start_runs(self):
        self.assertNotIn("issue_comment", self.triggers)
        self.assertNotIn("pull_request_review_comment", self.triggers)

    def test_before_bot_replies_took_a_runner_and_comments_ran_on_main(self):
        found = violations(replay(BEFORE_GROUP, BEFORE_IF, BEFORE_TRIGGERS))
        self.assertEqual(found, [
            "bot reply in a thread: job runs",
            "bot reply in a thread with an empty body: job runs",
            "person acknowledges in a top-level comment: starts a run on the default branch",
            "person acknowledges in a top-level comment: job runs",
            "CodeRabbit summary edited: starts a run on the default branch",
            "bot top-level comment: starts a run on the default branch",
            "bot top-level comment: job runs",
            "comment on an issue: starts a run on the default branch",
        ])

    def test_skipping_every_bot_review_loses_new_threads(self):
        broken_if, edits_if = BOT_AND.subn("'Bot' ||", self.job_if)
        broken_group, edits_group = BOT_AND.subn("'Bot' ||", self.group)
        self.assertEqual((edits_if, edits_group), (1, 1))
        found = violations(replay(broken_group, broken_if, self.triggers))
        self.assertIn("push by Dependabot: job skipped", found)
        self.assertIn("bot review with a body: job skipped", found)

    def test_keeping_bot_replies_is_caught(self):
        broken_if, edits_if = SKIP_NO_BODY.subn("", self.job_if)
        broken_group, edits_group = SKIP_NO_BODY.subn("", self.group)
        self.assertEqual((edits_if, edits_group), (1, 1))
        found = violations(replay(broken_group, broken_if, self.triggers))
        self.assertIn("bot reply in a thread: job runs", found)

    def test_a_skipped_bot_event_in_the_pr_group_is_caught(self):
        old_group = SKIP_NO_BODY.sub("", self.group)
        found = violations(replay(old_group, self.job_if, self.triggers))
        self.assertIn("bot reply in a thread: group does not match the job", found)

    def test_a_burst_of_bot_replies_and_comments(self):
        self.assertEqual(burst(BEFORE_GROUP, BEFORE_IF, BEFORE_TRIGGERS, BOT_BURST), (6, 2))
        self.assertEqual(burst(self.group, self.job_if, self.triggers, BOT_BURST), (3, 0))

    def test_a_bot_review_still_flips_the_status(self):
        events = [review("submitted", "cursor[bot]", "Bugbot found 1 issue"),
                  review("submitted", "coderabbitai[bot]", "Actionable comments posted: 1"),
                  review("submitted", "coderabbitai[bot]", None)]
        self.assertEqual(burst(self.group, self.job_if, self.triggers, events), (3, 2))

    def test_an_acknowledgement_in_a_review_reevaluates_the_status(self):
        events = [pr_event("synchronize", "j5ik2o"),
                  review("submitted", "j5ik2o", "対応済み：直した")]
        self.assertEqual(burst(self.group, self.job_if, self.triggers, events), (2, 2))


class BugPrMbtTriggers(unittest.TestCase):
    def setUp(self):
        self.workflow = load("bug-pr-mbt.yml")

    def group(self, event_name: str, payload: dict, attempt: str = "1") -> str:
        ctx = context(event_name, payload, 3000)
        ctx["github"]["run_attempt"] = attempt
        return evaluate(self.workflow["concurrency"]["group"], ctx)

    def test_body_edits_start_no_run(self):
        self.assertNotIn("edited", self.workflow["on"]["pull_request"]["types"])

    def test_pushes_share_the_pr_group_and_reruns_do_not(self):
        event_name, payload = pr_event("synchronize", "j5ik2o")
        self.assertEqual(self.group(event_name, payload), f"bug-pr-mbt-pr-{PR}")
        self.assertEqual(self.group(event_name, payload, attempt="2"), "bug-pr-mbt-rerun-3000")
        merge_group = {"merge_group": {"head_sha": "abc"}}
        self.assertEqual(self.group("merge_group", merge_group), "bug-pr-mbt-merge-group-abc")

    def test_every_run_starts_the_job(self):
        self.assertNotIn("if", self.workflow["jobs"]["evidence"])


DEFAULT_PR_TYPES = ["opened", "synchronize", "reopened"]
PR_TRIGGERS = ("pull_request", "pull_request_target")
# The workflow on main before #1411, kept as the negative control.
BEFORE_BASE_CHANGE = """
on:
  pull_request:
    branches: [main]
    types: [edited]
jobs:
  require-new-head:
    if: ${{ github.event.changes.base }}
    runs-on: ubuntu-latest
    steps: []
"""
# Required checks of main (branch protection) and where each is produced.
REQUIRED_CHECKS = {
    "Fraktor CI Gate": ("main-pr-ci.yml", "gate"),
    "Quint Verify Gate": ("quint-verify.yml", "gate"),
    "Check unresolved comments": ("review-thread-resolution.yml", "merge-group-status"),
}
MERGE_GROUP = {"github": {"event_name": "merge_group", "event": {"merge_group": {"head_sha": "abc"}}}, "inputs": {}}
STATUS_FUNCTIONS = (("cancelled()", "false"), ("always()", "true"), ("success()", "true"))


def edit_triggers(workflow: dict) -> list[str]:
    """The PR triggers of a workflow that start a run when a PR's title, body or base is edited."""
    found = []
    for trigger in PR_TRIGGERS:
        if trigger not in workflow["on"]:
            continue
        types = (workflow["on"][trigger] or {}).get("types", DEFAULT_PR_TYPES)
        if "edited" in types:
            found.append(trigger)
    return found


def runs_in_merge_group(condition) -> bool:
    if condition is None:
        return True
    text = str(condition)
    for call, value in STATUS_FUNCTIONS:
        text = text.replace(call, value)
    return bool(evaluate(text, MERGE_GROUP))


def merge_group_gaps(workflows: dict[str, dict]) -> list[str]:
    """Required checks that a merge group run would not produce on the group head."""
    gaps = []
    for check, (name, job_id) in REQUIRED_CHECKS.items():
        workflow = workflows[name]
        types = (workflow["on"].get("merge_group") or {}).get("types", ["checks_requested"])
        if "merge_group" not in workflow["on"] or "checks_requested" not in types:
            gaps.append(f"{check}: {name} does not run on merge_group")
            continue
        job = workflow["jobs"][job_id]
        if not runs_in_merge_group(job.get("if")):
            gaps.append(f"{check}: job {job_id} is skipped on merge_group")
        produced = job.get("name") == check or any(
            f"context='{check}'" in step.get("run", "") for step in job.get("steps", [])
        )
        if not produced:
            gaps.append(f"{check}: job {job_id} does not produce it")
    ci = workflows["ci.yml"]["jobs"]["check"]
    parents = [step for step in ci["steps"] if step.get("name") == "Verify merge group parents"]
    if not runs_in_merge_group(ci.get("if")) or not parents or not runs_in_merge_group(parents[0].get("if")):
        gaps.append("ci.yml: merge group parents are not verified")
    return gaps


def all_workflows() -> dict[str, dict]:
    return {path.name: load(path.name) for path in sorted(WORKFLOWS.glob("*.yml"))}


class PrEditTriggers(unittest.TestCase):
    def test_no_workflow_starts_a_run_on_a_title_body_or_base_edit(self):
        found = {name: edit_triggers(workflow) for name, workflow in all_workflows().items()}
        self.assertEqual({name: t for name, t in found.items() if t}, {})

    def test_the_base_change_workflow_before_started_a_run_on_every_edit(self):
        self.assertEqual(edit_triggers(parse(BEFORE_BASE_CHANGE)), ["pull_request"])

    def test_a_pr_trigger_without_types_takes_the_default_types(self):
        self.assertEqual(edit_triggers(parse("on:\n  pull_request:\njobs: {}\n")), [])


class BaseChangeIsCheckedInTheMergeGroup(unittest.TestCase):
    def setUp(self):
        self.workflows = all_workflows()

    def test_every_required_check_is_produced_on_the_merge_group_head(self):
        self.assertEqual(merge_group_gaps(self.workflows), [])

    def test_dropping_merge_group_from_main_pr_ci_is_caught(self):
        del self.workflows["main-pr-ci.yml"]["on"]["merge_group"]
        self.assertEqual(merge_group_gaps(self.workflows), ["Fraktor CI Gate: main-pr-ci.yml does not run on merge_group"])

    def test_skipping_the_gate_on_merge_group_is_caught(self):
        self.workflows["quint-verify.yml"]["jobs"]["gate"]["if"] = "${{ github.event_name == 'pull_request' }}"
        self.assertEqual(merge_group_gaps(self.workflows), ["Quint Verify Gate: job gate is skipped on merge_group"])

    def test_dropping_the_merge_group_parents_check_is_caught(self):
        steps = self.workflows["ci.yml"]["jobs"]["check"]["steps"]
        self.workflows["ci.yml"]["jobs"]["check"]["steps"] = [
            step for step in steps if step.get("name") != "Verify merge group parents"
        ]
        self.assertEqual(merge_group_gaps(self.workflows), ["ci.yml: merge group parents are not verified"])

    def test_a_status_under_another_name_is_caught(self):
        job = self.workflows["review-thread-resolution.yml"]["jobs"]["merge-group-status"]
        for step in job["steps"]:
            step["run"] = step.get("run", "").replace("context='Check unresolved comments'", "context='x'")
        self.assertEqual(merge_group_gaps(self.workflows),
                         ["Check unresolved comments: job merge-group-status does not produce it"])


if __name__ == "__main__":
    unittest.main()
