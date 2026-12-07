#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Controls for review_bot_wait.py (#1958).

The times are the check runs of two heads of 2026-12-07 (UTC):
- #1937 head 788776567: the PR checks started 13:06:40, Cursor Bugbot ran
  13:06:40 to 13:15:57 (neutral), CodeRabbit 13:07:12 to 13:20:32. Check
  unresolved comments was success at 13:06:44, and auto-merge queued the PR at
  13:07; the bots' threads came at 13:15 and 13:20.
- #1926 head 06a3aabda: the PR checks started 13:18:30, CodeRabbit ran
  13:19:12 to 13:34:18, and Cursor Bugbot opened no check run.
- #1924 head 55c524ea8: pushed 13:01:14, queued 13:19:28; CodeRabbit opened
  no check run until 13:36:35 (35 minutes after the push), posted its threads
  at 13:53:21 and completed at 13:53:29 (52 minutes after the push).
"""

from __future__ import annotations

import io
import json
import subprocess
import sys
import tempfile
import unittest
from contextlib import redirect_stdout
from datetime import datetime, timedelta
from pathlib import Path
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parent))
import review_bot_wait  # noqa: E402
from review_bot_wait import CheckRun, held_too_long, verdict  # noqa: E402

ROOT = Path(__file__).resolve().parent.parent
LIMIT = timedelta(minutes=60)
BOTS = [review_bot_wait.Bot("coderabbitai", LIMIT), review_bot_wait.Bot("cursor", timedelta(minutes=5))]
BEFORE_LIMIT = timedelta(minutes=15)


def at(hms: str) -> datetime:
    return datetime.fromisoformat(f"2026-12-07T{hms}+00:00")


def run(app: str, started: str, completed: bool) -> CheckRun:
    return CheckRun(app, "completed" if completed else "in_progress", at(started))


def head_1937(now: str) -> list[CheckRun]:
    actions = run("github-actions", "13:06:40", True)
    return [actions, run("cursor", "13:06:40", now >= "13:15:57"), run("coderabbitai", "13:07:12", now >= "13:20:32")]


def head_1926(now: str) -> list[CheckRun]:
    return [run("github-actions", "13:18:30", True), run("coderabbitai", "13:19:12", now >= "13:34:18")]


def head_1924(now: str) -> list[CheckRun]:
    runs = [run("github-actions", "13:01:14", True)]
    if now >= "13:36:35":
        runs.append(run("coderabbitai", "13:36:35", now >= "13:53:29"))
    return runs


def waits(runs: list[CheckRun], now: str, limit: timedelta = LIMIT, declined: frozenset = frozenset()) -> bool:
    return verdict(runs, BOTS, limit, at(now), declined).wait


class Timelines(unittest.TestCase):
    def test_1937_waits_until_both_bots_completed(self):
        self.assertTrue(waits(head_1937("13:06:44"), "13:06:44"))
        self.assertTrue(waits(head_1937("13:15:58"), "13:15:58"))
        self.assertFalse(waits(head_1937("13:20:33"), "13:20:33"))

    def test_before_the_status_was_published_before_the_bots_posted(self):
        # The events of #1937 that start an evaluation: the push, Bugbot's
        # completed check run, CodeRabbit's completed check run (and review).
        events = ["13:06:44", "13:15:57", "13:20:32"]

        def published(evaluates):
            return [now for now in events if evaluates(now)]

        before = published(lambda now: True)
        after = published(lambda now: not waits(head_1937(now), now))
        self.assertEqual(before[0], "13:06:44")
        self.assertEqual(after, ["13:20:32"])

    def test_1924_waits_while_coderabbit_has_not_started_and_until_it_completes(self):
        for now in ("13:19:28", "13:36:34", "13:36:35", "13:53:28"):
            self.assertTrue(waits(head_1924(now), now), now)
        # Cursor Bugbot opened no check run within its 5 minutes, so CodeRabbit's completion ends the wait.
        self.assertFalse(waits(head_1924("13:53:29"), "13:53:29"))

    def test_before_a_15_minute_limit_evaluated_1924_before_coderabbit_started(self):
        self.assertFalse(waits(head_1924("13:16:14"), "13:16:14", BEFORE_LIMIT))
        self.assertTrue(waits(head_1924("13:16:14"), "13:16:14"))

    def test_bugbot_skipping_the_head_holds_the_status_for_its_start_window_only(self):
        self.assertTrue(waits([run("github-actions", "13:18:30", True), run("coderabbitai", "13:19:12", True)], "13:23:29"))
        self.assertFalse(waits([run("github-actions", "13:18:30", True), run("coderabbitai", "13:19:12", True)], "13:23:30"))
        self.assertFalse(waits(head_1926("13:34:18"), "13:34:18"))

    def test_coderabbit_without_a_check_run_holds_the_status_until_the_limit(self):
        only_bugbot = [run("github-actions", "13:18:30", True), run("cursor", "13:18:31", True)]
        self.assertTrue(waits(only_bugbot, "14:18:29"))
        self.assertFalse(waits(only_bugbot, "14:18:30"))

    def test_a_start_window_is_parsed_from_the_argument(self):
        self.assertEqual(review_bot_wait.Bot.parse("cursor=5", LIMIT), review_bot_wait.Bot("cursor", timedelta(minutes=5)))
        self.assertEqual(review_bot_wait.Bot.parse("coderabbitai", LIMIT), review_bot_wait.Bot("coderabbitai", LIMIT))

    def test_a_bot_that_never_completes_holds_the_status_until_the_limit(self):
        stuck = [run("github-actions", "13:06:40", True), run("cursor", "13:06:40", False),
                 run("coderabbitai", "13:07:12", True)]
        self.assertTrue(waits(stuck, "14:06:39"))
        self.assertFalse(waits(stuck, "14:06:40"))

    def test_a_bot_that_says_it_will_not_review_is_not_waited_for(self):
        marks = review_bot_wait.parse_marks("coderabbitai\tReview limit reached\ncursor\tBugbot couldn't run - usage limit reached\n")
        said = [{"user": {"login": "coderabbitai[bot]"}, "created_at": "2026-12-07T13:02:00Z",
                 "body": "> [!WARNING]\n> ## Review limit reached\n"}]
        declined = review_bot_wait.declined_bots(said, marks, at("13:01:14"))
        self.assertEqual(declined, frozenset({"coderabbitai"}))
        only_bugbot = [run("github-actions", "13:01:14", True), run("cursor", "13:01:20", True)]
        self.assertFalse(waits(only_bugbot, "13:03:00", declined=declined))
        self.assertTrue(waits(only_bugbot, "13:03:00"))

    def test_a_decline_from_before_the_push_does_not_count(self):
        marks = review_bot_wait.parse_marks("coderabbitai\tReview limit reached")
        old = [{"user": {"login": "coderabbitai[bot]"}, "created_at": "2026-12-07T12:00:00Z", "body": "Review limit reached"}]
        self.assertEqual(review_bot_wait.declined_bots(old, marks, at("13:01:14")), frozenset())

    def test_a_neutral_bot_counts_as_completed(self):
        # Bugbot over its usage limit completes its check run as neutral.
        self.assertFalse(waits(head_1937("13:21:00"), "13:21:00"))

    def test_the_wait_ends_at_the_limit_from_the_first_check_run(self):
        result = verdict(head_1937("13:06:44"), BOTS, LIMIT, at("13:06:44"))
        self.assertEqual(result.until, at("14:06:40"))


class NoCheckRunYet(unittest.TestCase):
    """Right after a push no check run may have started (Cursor Bugbot on #1965)."""

    def test_a_head_without_a_started_check_run_is_held(self):
        result = verdict([], BOTS, LIMIT, at("13:06:41"))
        self.assertTrue(result.wait)
        self.assertEqual(result.until, at("14:06:41"))

    def test_the_hold_dates_the_push_for_the_fallback(self):
        pending = [{"context": review_bot_wait.CONTEXT, "state": "pending", "created_at": "2026-12-07T13:06:41Z"}]
        self.assertFalse(held_too_long(pending, [], LIMIT, at("14:06:40")))
        self.assertTrue(held_too_long(pending, [], LIMIT, at("14:06:41")))


class RepostedHold(unittest.TestCase):
    """CodeRabbit on #1965: posting the hold again on the same head must not move the limit."""

    def test_the_first_of_the_pending_statuses_in_a_row_dates_the_hold(self):
        statuses = [{"context": review_bot_wait.CONTEXT, "state": "pending", "created_at": "2026-12-07T13:50:00Z"},
                    {"context": "other", "state": "success", "created_at": "2026-12-07T13:40:00Z"},
                    {"context": review_bot_wait.CONTEXT, "state": "pending", "created_at": "2026-12-07T13:00:00Z"},
                    {"context": review_bot_wait.CONTEXT, "state": "success", "created_at": "2026-12-07T12:00:00Z"}]
        self.assertTrue(held_too_long(statuses, [], LIMIT, at("14:10:00")))
        self.assertFalse(review_bot_wait.held_within_limit(statuses, [], LIMIT, at("14:10:00")))


class Select(unittest.TestCase):
    """CodeRabbit on #1965: every open PR is read, and the matrix limit counts the selected ones."""

    def run_select(self, count, held):
        def fake_gh(*args):
            path = args[-1]
            if "/pulls?" in path:
                prs = [{"number": n, "head": {"sha": f"{n:040x}"}} for n in range(1, count + 1)]
                return json.dumps([prs[i:i + 100] for i in range(0, len(prs), 100)])
            if "/statuses" in path:
                n = int(path.split("/commits/")[1].split("/")[0], 16)
                state = "pending" if n in held else "success"
                return json.dumps([{"context": review_bot_wait.CONTEXT, "state": state, "created_at": "2026-12-07T12:00:00Z"}])
            return json.dumps([{"check_runs": []}])

        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "out"
            with mock.patch.object(review_bot_wait, "gh", fake_gh), \
                    mock.patch.dict("os.environ", {"GITHUB_OUTPUT": str(output)}), redirect_stdout(io.StringIO()):
                args = review_bot_wait.main.__globals__["argparse"].Namespace(repo="o/r", limit_minutes=60, which="held")
                code = review_bot_wait.select(args, at("14:00:00"))
            return code, (output.read_text(encoding="utf-8") if output.exists() else "")

    def test_a_held_pr_past_the_257th_is_selected(self):
        code, written = self.run_select(300, {299})
        self.assertEqual(code, 0)
        self.assertIn('numbers=["299"]', written)


class Fallback(unittest.TestCase):
    pending = [{"context": review_bot_wait.CONTEXT, "state": "pending", "created_at": "2026-12-07T13:20:00Z"}]

    def test_refreshing_every_pr_leaves_out_the_ones_still_held(self):
        # Cursor Bugbot on #1965: the daily refresh published a verdict over a hold.
        self.assertTrue(review_bot_wait.held_within_limit(self.pending, head_1926("13:30:00"), LIMIT, at("13:30:00")))
        self.assertFalse(review_bot_wait.held_within_limit(self.pending, head_1926("13:30:00"), LIMIT, at("14:19:00")))
        settled = [{"context": review_bot_wait.CONTEXT, "state": "success", "created_at": "2026-12-07T13:34:00Z"}]
        self.assertFalse(review_bot_wait.held_within_limit(settled, head_1926("13:40:00"), LIMIT, at("13:40:00")))

    def test_a_pending_status_past_the_limit_is_selected(self):
        self.assertTrue(held_too_long(self.pending, head_1926("13:30:00"), LIMIT, at("14:19:00")))

    def test_a_pending_status_inside_the_limit_or_a_settled_one_is_not(self):
        self.assertFalse(held_too_long(self.pending, head_1926("13:30:00"), LIMIT, at("14:18:00")))
        settled = [{"context": review_bot_wait.CONTEXT, "state": "success"}] + self.pending
        self.assertFalse(held_too_long(settled, head_1926("13:40:00"), LIMIT, at("13:40:00")))


class Decide(unittest.TestCase):
    def run_decide(self, runs, head, post_fails=False, pr="42", sha="a" * 40, read_fails=False):
        calls = []

        def fake_gh(*args):
            calls.append(args)
            path = args[-1] if args[0] == "api" else ""
            if read_fails and "-X" not in args:
                raise subprocess.CalledProcessError(1, "gh", stderr="HTTP 502")
            if "-X" in args:
                if post_fails:
                    raise subprocess.CalledProcessError(1, "gh", stderr="Resource not accessible by integration")
                return "{}"
            pr = {"number": 42, "state": "open", "base": {"ref": "main"}, "head": {"sha": head}}
            if path.endswith("/pulls/42"):
                return json.dumps(pr)
            if path.endswith("/pulls"):
                return json.dumps([pr])
            return json.dumps([{"check_runs": [{"app": {"slug": r.app}, "status": r.status,
                                                "started_at": r.started_at.isoformat().replace("+00:00", "Z")}
                                               for r in runs]}])

        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "out"
            with mock.patch.object(review_bot_wait, "gh", fake_gh), \
                    mock.patch.dict("os.environ", {"GITHUB_OUTPUT": str(output)}), redirect_stdout(io.StringIO()):
                args = review_bot_wait.main.__globals__["argparse"].Namespace(
                    repo="o/r", bots=["coderabbitai=60", "cursor=5"], limit_minutes=60, pr=pr, sha=sha,
                    declined_marks="", wait_in_job_minutes=0)
                review_bot_wait.decide(args, at("13:10:00"))
            lines = output.read_text(encoding="utf-8").split()
            return next(line for line in lines if line.startswith("evaluate=")), calls

    def test_waiting_posts_pending_and_skips_the_evaluation(self):
        evaluate, calls = self.run_decide(head_1937("13:10:00"), "a" * 40)
        self.assertEqual(evaluate, "evaluate=false")
        posted = [call for call in calls if "-X" in call]
        self.assertEqual(len(posted), 1)
        self.assertIn("state=pending", posted[0])
        self.assertIn(f"context={review_bot_wait.CONTEXT}", posted[0])

    def test_a_check_run_without_a_pr_finds_the_pr_by_its_head(self):
        # Cursor Bugbot on #1965: a bot's check_run often lists no PR.
        evaluate, calls = self.run_decide(head_1937("13:10:00"), "a" * 40, pr="")
        self.assertEqual(evaluate, "evaluate=false")
        self.assertIn(("api", f"repos/o/r/commits/{'a' * 40}/pulls"), calls)
        self.assertEqual(len([call for call in calls if "-X" in call]), 1)

    def test_the_recheck_holds_the_current_head(self):
        # CodeRabbit on #1965: an evaluation let through for head A can publish on head B.
        evaluate, calls = self.run_decide(head_1937("13:10:00"), "b" * 40, sha="")
        self.assertEqual(evaluate, "evaluate=false")
        posted = [call for call in calls if "-X" in call]
        self.assertEqual([call[3] for call in posted], [f"repos/o/r/statuses/{'b' * 40}"])

    def test_a_failed_read_falls_back_to_evaluating_the_named_pr(self):
        # CodeRabbit on #1965: a failed read must not leave the head without the status.
        self.assertEqual(self.run_decide([], "a" * 40, read_fails=True)[0], "evaluate=true")
        self.assertEqual(self.run_decide([], "a" * 40, read_fails=True, pr="")[0], "evaluate=false")

    def test_an_old_head_is_left_to_its_own_events(self):
        evaluate, calls = self.run_decide(head_1937("13:10:00"), "b" * 40)
        self.assertEqual(evaluate, "evaluate=false")
        self.assertFalse([call for call in calls if "-X" in call])

    def test_a_pending_status_that_cannot_be_posted_falls_back_to_evaluating(self):
        evaluate, _ = self.run_decide(head_1937("13:10:00"), "a" * 40, post_fails=True)
        self.assertEqual(evaluate, "evaluate=true")


def head_1983(now: str) -> list[CheckRun]:
    """#1983 head 4e11160c4: CodeRabbit 17:32:44 to 17:35:42, no Cursor Bugbot check run."""
    return [run("github-actions", "17:32:44", True), run("coderabbitai", "17:32:44", now >= "17:35:42")]


class InJobClock(unittest.TestCase):
    """#2016: with no event after a bot's start window, the job itself waits it out."""

    def run_hold(self, start: str, wait_in_job: float, runs_at=head_1983):
        clock = [at(start)]
        posted = []

        def fake_gh(*args):
            path = args[-1] if args[0] == "api" else ""
            if "-X" in args:
                posted.append(args)
                return "{}"
            if path.endswith("/pulls/1983"):
                return json.dumps({"number": 1983, "state": "open", "base": {"ref": "main"}, "head": {"sha": "a" * 40}})
            if "/check-runs" in path:
                now = clock[0].strftime("%H:%M:%S")
                return json.dumps([{"check_runs": [{"app": {"slug": r.app}, "status": r.status,
                                                    "started_at": r.started_at.isoformat().replace("+00:00", "Z")}
                                                   for r in runs_at(now)]}])
            return "[]"

        def fake_sleep(seconds):
            clock[0] = clock[0] + timedelta(seconds=seconds)

        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "out"
            with mock.patch.object(review_bot_wait, "gh", fake_gh), \
                    mock.patch.dict("os.environ", {"GITHUB_OUTPUT": str(output)}), redirect_stdout(io.StringIO()):
                args = review_bot_wait.main.__globals__["argparse"].Namespace(
                    repo="o/r", bots=["coderabbitai=60", "cursor=5"], limit_minutes=60, pr="1983", sha="a" * 40,
                    declined_marks="", wait_in_job_minutes=wait_in_job)
                review_bot_wait.hold_or_evaluate(args, clock[0], clock=lambda: clock[0], sleep=fake_sleep)
            lines = output.read_text(encoding="utf-8").split()
            return next(line for line in lines if line.startswith("evaluate=")), clock[0], posted

    def test_1983_is_evaluated_when_cursors_window_ends(self):
        evaluate, ended, posted = self.run_hold("17:35:54", 6)
        self.assertEqual(evaluate, "evaluate=true")
        self.assertLess(ended, at("17:38:00"))
        self.assertEqual(len(posted), 1)

    def test_before_the_hold_stayed_until_a_schedule_that_did_not_run(self):
        evaluate, ended, _ = self.run_hold("17:35:54", 0)
        self.assertEqual(evaluate, "evaluate=false")
        self.assertEqual(ended, at("17:35:54"))

    def test_a_far_change_is_not_waited_out_in_the_job(self):
        evaluate, ended, _ = self.run_hold("17:33:00", 6, runs_at=lambda now: [run("github-actions", "17:32:44", True),
                                                                                run("cursor", "17:32:45", True)])
        self.assertEqual(evaluate, "evaluate=false")
        self.assertEqual(ended, at("17:33:00"))

    def test_the_next_change_is_the_nearest_start_window_or_the_limit(self):
        result = verdict(head_1983("17:35:54"), BOTS, LIMIT, at("17:35:54"))
        self.assertEqual(result.next_change, at("17:37:44"))
        running = verdict(head_1937("13:10:00"), BOTS, LIMIT, at("13:10:00"))
        self.assertEqual(running.next_change, at("14:06:40"))


class Workflow(unittest.TestCase):
    def test_the_bots_of_the_job_and_of_the_script_agree(self):
        text = (ROOT / ".github/workflows/review-thread-resolution.yml").read_text(encoding="utf-8")
        self.assertIn("""contains(fromJSON('["coderabbitai", "cursor"]'), github.event.check_run.app.slug)""", text)
        self.assertEqual(text.count("review_bot_wait.py --bots coderabbitai=60 cursor=5 --limit-minutes 60"), 4)
        self.assertIn("needs: [review-bots, refresh]", text)
        self.assertIn("select held", text)
        self.assertIn("select unheld", text)
        self.assertNotIn("check_run.pull_requests[0].base.ref", text)
        self.assertIn("pr_number: ${{ needs.review-bots.outputs.pr }}", text)
        self.assertIn("DECLINED_MARKS: &ignored_report_authors |", text)
        self.assertIn("extra_ignored_auto_report_author_patterns: *ignored_report_authors", text)
        self.assertIn("if: ${{ needs.review-bots.outputs.evaluate == 'true' }}", text)
        self.assertIn('- cron: "*/10 * * * *"', text)
        self.assertIn("[[ \"$SCHEDULE\" == '*/10 * * * *' || \"$HELD_ONLY\" == true ]]", text)
        self.assertIn("types: [opened, synchronize, reopened, ready_for_review]", text)
        self.assertIn("--limit-minutes 60 --wait-in-job-minutes 6 decide --pr \"$PR_NUMBER\" --sha \"$HEAD_SHA\"", text)
        self.assertIn("held_only:", text)


if __name__ == "__main__":
    unittest.main()
