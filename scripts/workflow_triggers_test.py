#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Replay PR events through the trigger and concurrency expressions of the PR workflows (#1251).

Review Thread Resolution must start runs only from PR events, evaluate every
push and every human review event, and skip the bot events that do not change
the verdict. A skipped run must take a group of its own, so that it never
replaces a pending run that would evaluate. The definition on main before
#1251 was reopened is replayed as the negative control.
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


def load(name: str) -> dict:
    workflow = yaml.safe_load((WORKFLOWS / name).read_text(encoding="utf-8"))
    workflow["on"] = workflow.pop(True, workflow.get("on"))
    return workflow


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


if __name__ == "__main__":
    unittest.main()
