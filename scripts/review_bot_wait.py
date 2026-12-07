#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Holds a PR's Check unresolved comments while its review bots still review the head (#1958).

The PR checks of a PR to main end in one to three minutes (#1778), and
auto-merge then puts the PR in the queue. CodeRabbit and Cursor Bugbot post
their threads 8 to 15 minutes after the push, so the merge group's evaluation
fails on them inside the queue (#1926, #1937, #1909, #1924 on 2026-12-07). A
bot opens a check run on the head when it starts and completes it after its
review, neutral when it is over its usage limit. It may start late: on #1924
CodeRabbit started 35 minutes after the push and completed after 52.

`decide` reads the head's check runs. A listed bot has come when its check run
is completed, or when it left a comment, after the push, that says it will not
review (the owner's patterns of 2026-12-06, e.g. "Review limit reached"); a
missing check run means it has not started yet, but only within the bot's
start window: CodeRabbit reviewed every head of 2026-12-07 and may start 35
minutes late, while Cursor Bugbot starts within seconds or skips a later push
of a PR (#1944, #1937). While a bot has not come and the push is younger than
the limit, it posts a pending Check unresolved
comments on the head and the review state is not evaluated. Otherwise the
caller evaluates it. The push time is the earliest start of the head's check
runs. The limit is the last way out, not the usual one: the bots' completion
(`check_run`) and their reviews start the next decision, and `select` lists
the PRs left pending past the limit, for the fallback schedule.
"""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone

CONTEXT = "Check unresolved comments"


@dataclass(frozen=True)
class CheckRun:
    app: str
    status: str
    started_at: datetime | None

    @staticmethod
    def parse(raw: dict) -> "CheckRun":
        started = raw.get("started_at")
        return CheckRun((raw.get("app") or {}).get("slug") or "", raw.get("status") or "",
                        datetime.fromisoformat(started.replace("Z", "+00:00")) if started else None)


@dataclass(frozen=True)
class Bot:
    slug: str
    start_window: timedelta

    @staticmethod
    def parse(text: str, limit: timedelta) -> "Bot":
        """`<app slug>` or `<app slug>=<minutes it may take to open its check run>` (default: the limit)."""
        slug, _, minutes = text.partition("=")
        return Bot(slug, timedelta(minutes=int(minutes)) if minutes else limit)


@dataclass(frozen=True)
class Verdict:
    wait: bool
    reason: str
    until: datetime | None = None


def has_not_come(bot: Bot, runs: list[CheckRun], pushed: datetime, now: datetime) -> bool:
    own = [run for run in runs if run.app == bot.slug]
    if own:
        return not any(run.status == "completed" for run in own)
    return now < pushed + bot.start_window


def verdict(runs: list[CheckRun], bots: list[Bot], limit: timedelta, now: datetime,
            declined: frozenset[str] = frozenset()) -> Verdict:
    started = [run.started_at for run in runs if run.started_at is not None]
    if not started:
        return Verdict(False, "the head has no started check run, so its push time is unknown")
    pushed = min(started)
    until = pushed + limit
    if now >= until:
        return Verdict(False, f"{limit.total_seconds() / 60:.0f} minutes have passed since the push")
    waiting = [bot.slug for bot in bots if bot.slug not in declined and has_not_come(bot, runs, pushed, now)]
    if waiting:
        return Verdict(True, "waiting for " + ", ".join(waiting), until)
    return Verdict(False, "every review bot has completed its check run")


def gh(*args: str) -> str:
    return subprocess.run(["gh", *args], check=True, capture_output=True, text=True).stdout


def check_runs(repo: str, sha: str) -> list[CheckRun]:
    pages = json.loads(gh("api", "--paginate", "--slurp", f"repos/{repo}/commits/{sha}/check-runs?per_page=100"))
    return [CheckRun.parse(raw) for page in pages for raw in page["check_runs"]]


def parse_marks(text: str) -> list[tuple[str, str]]:
    """The `<author>\t<text>` lines of the ignored report patterns, as (author, text)."""
    marks = []
    for line in text.splitlines():
        author, _, mark = line.strip().partition("\t")
        if author and mark:
            marks.append((author, mark))
    return marks


def declined_bots(comments: list[dict], marks: list[tuple[str, str]], since: datetime) -> frozenset[str]:
    """The bots that said, after `since`, that they will not review (e.g. over their limit)."""
    found = set()
    for comment in comments:
        login = ((comment.get("user") or {}).get("login") or "").removesuffix("[bot]")
        created = datetime.fromisoformat(comment["created_at"].replace("Z", "+00:00"))
        if created >= since and any(login == author and mark in (comment.get("body") or "") for author, mark in marks):
            found.add(login)
    return frozenset(found)


def comments(repo: str, pr: str) -> list[dict]:
    pages = json.loads(gh("api", "--paginate", "--slurp", f"repos/{repo}/issues/{pr}/comments?per_page=100"))
    return [comment for page in pages for comment in page]


def post_pending(repo: str, sha: str, result: Verdict) -> None:
    description = f"Waiting for the review bots until {result.until:%H:%M} UTC ({result.reason})"[:140]
    gh("api", "-X", "POST", f"repos/{repo}/statuses/{sha}", "-f", "state=pending",
       "-f", f"context={CONTEXT}", "-f", f"description={description}")


def write_output(name: str, value: str) -> None:
    output = os.environ.get("GITHUB_OUTPUT")
    if output:
        with open(output, "a", encoding="utf-8") as handle:
            handle.write(f"{name}={value}\n")


def decide(args: argparse.Namespace, now: datetime) -> int:
    pr = json.loads(gh("api", f"repos/{args.repo}/pulls/{args.pr}"))
    if pr["head"]["sha"] != args.sha:
        print(f"{args.sha[:9]} is no longer the head of #{args.pr}; its own events decide the new head.")
        write_output("evaluate", "false")
        return 0
    runs = check_runs(args.repo, args.sha)
    started = [run.started_at for run in runs if run.started_at is not None]
    declined = declined_bots(comments(args.repo, args.pr), parse_marks(args.declined_marks), min(started)) \
        if started and args.declined_marks else frozenset()
    limit = timedelta(minutes=args.limit_minutes)
    result = verdict(runs, [Bot.parse(text, limit) for text in args.bots], limit, now, declined)
    print(f"#{args.pr} {args.sha[:9]}: {'wait' if result.wait else 'evaluate'} ({result.reason})")
    if result.wait:
        try:
            post_pending(args.repo, args.sha, result)
        except subprocess.CalledProcessError as error:
            # Without the pending status the head would keep an old verdict; evaluate as before #1958.
            print(f"::warning::could not post the pending status, so the review state is evaluated now: {error.stderr}")
            result = Verdict(False, "the pending status could not be posted")
    write_output("evaluate", "false" if result.wait else "true")
    return 0


def held_too_long(statuses: list[dict], runs: list[CheckRun], limit: timedelta, now: datetime) -> bool:
    """Whether the head's latest Check unresolved comments is pending and its push is past the limit."""
    latest = next((status for status in statuses if status.get("context") == CONTEXT), None)
    started = [run.started_at for run in runs if run.started_at is not None]
    return bool(latest and latest.get("state") == "pending" and started and now >= min(started) + limit)


def select(args: argparse.Namespace, now: datetime) -> int:
    prs = json.loads(gh("pr", "list", "--repo", args.repo, "--base", "main", "--state", "open", "--limit", "256",
                        "--json", "number,headRefOid"))
    limit = timedelta(minutes=args.limit_minutes)
    numbers = []
    for pr in prs:
        sha = pr["headRefOid"]
        statuses = json.loads(gh("api", f"repos/{args.repo}/commits/{sha}/statuses?per_page=100"))
        if held_too_long(statuses, check_runs(args.repo, sha), limit, now):
            numbers.append(str(pr["number"]))
    print(f"PRs held past {args.limit_minutes} minutes: {', '.join(numbers) or 'none'}")
    write_output("numbers", json.dumps(numbers, separators=(",", ":")))
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--repo", default=os.environ.get("GITHUB_REPOSITORY"))
    parser.add_argument("--bots", nargs="+", required=True,
                        help="<app slug>[=<minutes it may take to open its check run>] of each review bot")
    parser.add_argument("--limit-minutes", type=int, required=True)
    parser.add_argument("--declined-marks", default=os.environ.get("DECLINED_MARKS", ""),
                        help="<bot>\\t<text> lines: a bot comment with the text means the bot will not review")
    commands = parser.add_subparsers(dest="command", required=True)
    decide_parser = commands.add_parser("decide")
    decide_parser.add_argument("--pr", required=True)
    decide_parser.add_argument("--sha", required=True)
    commands.add_parser("select")
    args = parser.parse_args(argv)
    now = datetime.now(timezone.utc)
    return decide(args, now) if args.command == "decide" else select(args, now)


if __name__ == "__main__":
    sys.exit(main())
