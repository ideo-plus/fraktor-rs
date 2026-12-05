#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Replay PR events through the trigger and concurrency expressions of the PR workflows (#1251).

Review Thread Resolution must evaluate every push and every human event, and
skip the bot events that seldom change the verdict. A skipped run must take a
group of its own, so that it never replaces a pending run that would evaluate.
The definition before #1251 is replayed as the negative control.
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
EDITED_ONLY = re.compile(r"github\.event\.action == 'edited'")
SKIP_NO_BODY = "(github.event.action == 'edited' || !github.event.review.body)"

# The definition on main before #1251, kept as the negative control.
BEFORE_GROUP = """${{ (github.event.pull_request.number || github.event.issue.pull_request)
  && !(github.event_name == 'issue_comment' && github.event.comment.user.login == 'coderabbitai[bot]'
    && contains(github.event.comment.body, '<!-- This is an auto-generated comment: summarize by coderabbit.ai -->'))
  && format('review-thread-event-pr-{0}', github.event.pull_request.number || github.event.issue.number)
  || format('review-thread-run-{0}', github.run_id) }}"""
BEFORE_IF = """${{ github.event_name != 'merge_group' && github.event_name != 'schedule'
  && github.event_name != 'workflow_dispatch'
  && (github.event_name != 'issue_comment' || github.event.issue.pull_request)
  && !(github.event_name == 'issue_comment' && github.event.comment.user.login == 'coderabbitai[bot]'
    && contains(github.event.comment.body, '<!-- This is an auto-generated comment: summarize by coderabbit.ai -->')) }}"""
BEFORE_TRIGGERS = {"pull_request", "pull_request_review", "pull_request_review_comment", "issue_comment"}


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
    ("bot reply in a thread", review("submitted", "coderabbitai[bot]", None), True),
    ("bot review with an empty body", review("submitted", "coderabbitai[bot]", ""), True),
    ("bot review edited", review("edited", "coderabbitai[bot]", "Actionable comments posted: 2"), False),
    ("bot review dismissed", review("dismissed", "cursor[bot]", "Bugbot found 1 issue"), True),
    ("bot review with no body dismissed", review("dismissed", "coderabbitai[bot]", None), True),
    ("person replies in a thread", review("submitted", "j5ik2o", None), True),
    ("person dismisses a review", review("dismissed", "j5ik2o", "x"), True),
    ("person acknowledges", comment("created", "j5ik2o", "対応済み：直した"), True),
    ("CodeRabbit summary edited", comment("edited", "coderabbitai[bot]", f"{SUMMARY_MARK}\nWalkthrough"), False),
    ("bot top-level comment", comment("created", "chatgpt-codex-connector[bot]", "Codex Review: 1 issue"), True),
    ("comment on an issue", comment("created", "j5ik2o", "x", on_pr=False), False),
]


def context(event_name: str, payload: dict, run_id: int) -> dict:
    github = {"event_name": event_name, "event": payload, "run_id": str(run_id), "run_attempt": "1"}
    return {"github": github, "inputs": {}}


def replay(group: str, job_if: str, triggers: set[str]) -> dict[str, tuple[bool, bool]]:
    """Return, per event name, whether its run starts the job and whether it joins the PR group."""
    outcome = {}
    for run_id, (name, (event_name, payload), _) in enumerate(EVENTS, start=1000):
        if event_name not in triggers:
            outcome[name] = (False, False)
            continue
        ctx = context(event_name, payload, run_id)
        joins_pr_group = evaluate(group, ctx) == f"review-thread-event-pr-{PR}"
        outcome[name] = (bool(evaluate(job_if, ctx)), joins_pr_group)
    return outcome


def violations(outcome: dict[str, tuple[bool, bool]]) -> list[str]:
    found = []
    for name, _, must_evaluate in EVENTS:
        runs_job, joins_pr_group = outcome[name]
        if runs_job != must_evaluate:
            found.append(f"{name}: job {'runs' if runs_job else 'skipped'}")
        if runs_job != joins_pr_group:
            found.append(f"{name}: group does not match the job")
    return found


def burst(group: str, job_if: str, events: list[tuple[str, dict]]) -> tuple[int, int]:
    """Runs and runner jobs of events that all arrive while the first run of the PR is still queued."""
    running = pending = None
    for run_id, (event_name, payload) in enumerate(events, start=2000):
        ctx = context(event_name, payload, run_id)
        if evaluate(group, ctx) != f"review-thread-event-pr-{PR}":
            continue
        if running is None:
            running = ctx
        else:
            pending = ctx
    jobs = sum(1 for ctx in (running, pending) if ctx is not None and evaluate(job_if, ctx))
    return len(events), jobs


class ReviewThreadResolutionTriggers(unittest.TestCase):
    def setUp(self):
        workflow = load("review-thread-resolution.yml")
        self.group = workflow["concurrency"]["group"]
        self.job_if = workflow["jobs"]["refresh"]["if"]
        self.triggers = set(workflow["on"])

    def test_pushes_and_people_are_evaluated_and_quiet_bot_events_are_not(self):
        self.assertEqual(violations(replay(self.group, self.job_if, self.triggers)), [])

    def test_review_comment_edits_start_no_run(self):
        self.assertNotIn("pull_request_review_comment", self.triggers)

    def test_before_1251_bot_review_edits_took_a_runner(self):
        found = violations(replay(BEFORE_GROUP, BEFORE_IF, BEFORE_TRIGGERS))
        self.assertEqual(found, ["bot review edited: job runs"])

    def test_skipping_reviews_with_no_body_misses_new_threads_and_dismissals(self):
        broken_if, edits_if = EDITED_ONLY.subn(SKIP_NO_BODY, self.job_if)
        broken_group, edits_group = EDITED_ONLY.subn(SKIP_NO_BODY, self.group)
        self.assertEqual((edits_if, edits_group), (1, 1))
        found = violations(replay(broken_group, broken_if, self.triggers))
        self.assertEqual(found, [
            "bot reply in a thread: job skipped",
            "bot review with an empty body: job skipped",
            "bot review with no body dismissed: job skipped",
        ])

    def test_a_skipped_bot_event_in_the_pr_group_is_caught(self):
        found = violations(replay(BEFORE_GROUP, self.job_if, self.triggers))
        self.assertIn("bot review edited: group does not match the job", found)

    def test_skipping_every_bot_event_loses_the_status_on_a_dependabot_push(self):
        broken_if, edits_if = BOT_AND.subn("'Bot' ||", self.job_if)
        broken_group, edits_group = BOT_AND.subn("'Bot' ||", self.group)
        self.assertEqual((edits_if, edits_group), (1, 1))
        found = violations(replay(broken_group, broken_if, self.triggers))
        self.assertIn("push by Dependabot: job skipped", found)

    def test_a_burst_of_bot_review_edits_takes_no_runner(self):
        edits = [review("edited", "coderabbitai[bot]", "Actionable comments posted: 1") for _ in range(4)]
        self.assertEqual(burst(BEFORE_GROUP, BEFORE_IF, edits), (4, 2))
        self.assertEqual(burst(self.group, self.job_if, edits), (4, 0))

    def test_a_bot_review_still_flips_the_status(self):
        events = [review("submitted", "cursor[bot]", "Bugbot found 1 issue"),
                  review("submitted", "coderabbitai[bot]", "Actionable comments posted: 1"),
                  review("submitted", "coderabbitai[bot]", None)]
        self.assertEqual(burst(self.group, self.job_if, events), (3, 2))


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
