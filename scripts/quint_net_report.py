#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Reports Quint failures and job timeouts on a push to main (#1786).

A merge group whose change has no Quint input leaves those parts out
(scripts/ci_quint_parts.py), and the push to main runs them all again.
Failures in specs, fixtures or mutants can expose an input the merge group
missed. The issue names the commit, the PR in its squash title, the failed
jobs, and the one-line switch that turns the merge group
back to running every part. A push to main runs CI for its newest commit only
(#1839), so the issue lists every commit from the last green push run up to
the failed one. Run by .github/workflows/quint-net.yml with
RUN_ID, RUN_ATTEMPT, RUN_URL and HEAD_SHA.
"""

from __future__ import annotations

import json
import os
import re
import subprocess
import sys
from datetime import datetime, timedelta
from itertools import chain
from pathlib import Path
from urllib.parse import quote

ROOT = Path(__file__).resolve().parent.parent
SWITCH_FILE = "scripts/ci_quint_parts.py"
SWITCH = re.compile(r"^MERGE_GROUP_SELECTIVE = (True|False)$")
NET_PARTS = ("quint (specs)", "quint (fixtures)", "quint (mutants)")
LABELS = ("bug", "severity:major", "ci")
MILESTONE = "基盤：crate 構造・CI・検証の仕組み"
QUINT_PARTS = (*NET_PARTS, "quint (mbt)")
TIMEOUT_ANNOTATION = re.compile(r"The job has exceeded the maximum execution time of (?:(\d+)h)?(\d+)m(\d+)s")
ANNOTATION_TIMEOUT_SECONDS = 15
GITHUB_ACTIONS_USER_ID = 41898282


def failed_parts(jobs: list[dict]) -> list[str]:
    """The failed jobs covered by the push net, matched by name suffix."""
    return sorted(job["name"] for job in jobs
                  if job.get("conclusion") == "failure" and job["name"].endswith(NET_PARTS))


def timed_out(repo: str, job: dict) -> bool:
    """Check a cancelled job against the limit GitHub recorded for that job."""
    started, completed = job.get("started_at"), job.get("completed_at")
    if not job.get("runner_id") or not started or not completed:
        return False
    elapsed = datetime.fromisoformat(completed) - datetime.fromisoformat(started)
    pages = json.loads(gh("api", "--paginate", "--slurp",
                          f"repos/{repo}/check-runs/{job['id']}/annotations?per_page=100",
                          timeout=ANNOTATION_TIMEOUT_SECONDS))
    for annotation in chain.from_iterable(pages):
        if annotation["path"] != ".github" or annotation["annotation_level"] != "failure":
            continue
        match = TIMEOUT_ANNOTATION.fullmatch(annotation["message"])
        if not match:
            continue
        hours, minutes, seconds = (int(value or 0) for value in match.groups())
        if elapsed >= timedelta(hours=hours, minutes=minutes, seconds=seconds):
            return True
    return False


def timeout_results(repo: str, jobs: list[dict]) -> tuple[set[tuple[str, str]], bool]:
    results = set()
    complete = True
    for job in jobs:
        if job.get("conclusion") != "cancelled" or not job["name"].endswith(QUINT_PARTS):
            continue
        try:
            if timed_out(repo, job):
                results.add((job["name"], "timeout"))
        except (subprocess.SubprocessError, json.JSONDecodeError):
            print(f"Cannot read timeout annotations for {job['name']} (job {job['id']}).", file=sys.stderr)
            complete = False
    return results, complete


def pr_number(message: str) -> str | None:
    """The PR of a squash merge: the last (#N) of the commit's first line."""
    found = re.findall(r"\(#(\d+)\)", message.splitlines()[0] if message else "")
    return found[-1] if found else None


def switch_line(text: str) -> int | None:
    for number, line in enumerate(text.splitlines(), start=1):
        if SWITCH.match(line.strip()):
            return number
    return None


def commit_range(last_green: str | None, commits: list[tuple[str, str]] | None) -> str:
    """The commits from the last green push run of main (exclusive) to the failed one."""
    if not last_green:
        return "最後に緑だった main の push の run を読めなかったので、範囲は分からない。落ちたコミットの前のコミットも疑う。"
    if commits is None:
        return f"最後に緑だった main は {last_green[:9]}。そこからのコミットの一覧は読めなかったので、範囲は分からない。"
    lines = "\n".join(f"- {sha[:9]} {subject}" for sha, subject in commits)
    return f"最後に緑だった main は {last_green[:9]}。そこから落ちたコミットまでの {len(commits)} 本：\n{lines}"


def title(sha: str) -> str:
    return f"ci：main への push で Quint の specs・fixtures・mutants が落ちた（{sha[:9]}、#1786 の網）"


def job_line(name: str, result: str) -> str:
    return f"- {name}（時間切れ）" if result == "timeout" else f"- {name}"


def recovery_steps(line: int | None, *, failures: bool, timeouts: bool) -> str:
    actions = []
    if failures:
        where = f"`{SWITCH_FILE}` の {line} 行目" if line else f"`{SWITCH_FILE}` の `MERGE_GROUP_SELECTIVE` の行"
        actions += [
            f"- まず B を止める：{where} を `MERGE_GROUP_SELECTIVE = False` にする PR を出す。この1行だけで、merge group は #1786 の前と同じく毎回全部を流す。",
            "- 落ちた原因を直す。",
            "- 漏れた入力のパスを `SPEC_INPUTS` に足し、`scripts/workflow_triggers_test.py` に試験を足す。そのうえで B を戻すかを決める。",
        ]
    if timeouts:
        actions.append("- 時間切れになったジョブのログと実行上限を確認し、main への push の CI で完走するようにする。")
    return "\n".join(actions)


def body(sha: str, run_url: str, parts: list[str], pr: str | None, line: int | None, commits: str,
         *, timeouts: tuple[str, ...] = ()) -> str:
    origin = f"#{pr}" if pr else "（コミットの題から PR を読めなかった）"
    jobs = "\n".join(chain((job_line(name, "failure") for name in parts),
                           (job_line(name, "timeout") for name in timeouts)))
    acceptance = recovery_steps(line, failures=bool(parts), timeouts=bool(timeouts))
    return f"""# 起票のきっかけ
main への push の CI（{run_url}）で、次のジョブが落ちた。#1786 の網（merge group で Quint の入力が変わらないときに specs・fixtures・mutants を流さない代わりに、main への push で全部流す）が拾った。
{jobs}

# 再現手順
1. コミット {sha} を取り出す。
2. CI run で上に挙げたジョブを開き、落ちたステップのコマンドを流す。

# 期待される動作
main の CI で Quint の各ジョブが通る。

# 実際の動作
上のジョブが落ちた。該当コミット {sha[:9]} の PR は {origin}。main への push の CI は、待機中に新しい push が来ると最新のコミットを検査する（#1839）。
{commits}

# 影響範囲
merge group は今、Quint の入力が変わらないときに specs・fixtures・mutants を流さない。入力の範囲に漏れがあると、同じ形の壊れが merge group を素通りする。

# 受け入れ条件
{acceptance}

# やらないこと
（なし）

# 検証方法・完了の証拠
main への push の CI で、上に挙げたジョブが通る。

# 制約
必須の検査の名前は変えない。
"""


def gh(*args: str, timeout: int | None = None) -> str:
    return subprocess.run(["gh", *args], check=True, capture_output=True, text=True, timeout=timeout).stdout


def last_green_sha(repo: str, sha: str) -> str | None:
    """The newest commit before `sha` whose push run of ci.yml on main passed."""
    try:
        runs = json.loads(gh("api", f"repos/{repo}/actions/workflows/ci.yml/runs"
                                    "?branch=main&event=push&status=success&per_page=50"))["workflow_runs"]
        for green in dict.fromkeys(run["head_sha"] for run in runs if run["head_sha"] != sha):
            if gh("api", f"repos/{repo}/compare/{green}...{sha}", "--jq", ".status").strip() == "ahead":
                return green
    except (subprocess.CalledProcessError, json.JSONDecodeError, KeyError):
        return None
    return None


def commits_between(repo: str, base: str, sha: str) -> list[tuple[str, str]] | None:
    """The commits after `base` up to `sha`, oldest first, or None when they cannot be read.

    Without a page the compare API returns at most 250 commits and drops the
    newest; the pages are read until one comes back short.
    """
    commits: list[tuple[str, str]] = []
    page = 1
    try:
        while True:
            listed = json.loads(gh("api", f"repos/{repo}/compare/{base}...{sha}?per_page=100&page={page}"))["commits"]
            commits += [(c["sha"], c["commit"]["message"].splitlines()[0]) for c in listed]
            if len(listed) < 100:
                return commits
            page += 1
    except (subprocess.CalledProcessError, json.JSONDecodeError, KeyError, IndexError):
        return None


def actions_authored(item: dict) -> bool:
    return (item.get("user") or {}).get("id") == GITHUB_ACTIONS_USER_ID


def existing_issue(repo: str, sha: str) -> dict | None:
    candidates = json.loads(gh("issue", "list", "--repo", repo, "--state", "all", "--search",
                                f"{sha[:9]} in:title", "--json", "number,title"))
    for candidate in candidates:
        if not candidate["title"].endswith(f"（{sha[:9]}、#1786 の網）"):
            continue
        issue = json.loads(gh("api", f"repos/{repo}/issues/{candidate['number']}"))
        if actions_authored(issue) and f"1. コミット {sha} を取り出す。" in issue["body"].splitlines():
            return issue
    return None


def receipt(run_url: str, name: str, result: str) -> str:
    return f"<!-- quint-net {run_url} {result} {quote(name, safe='')} -->"


def unreported(repo: str, issue: dict, run_url: str, results: set[tuple[str, str]]) -> set[tuple[str, str]]:
    pages = json.loads(gh("api", "--paginate", "--slurp",
                          f"repos/{repo}/issues/{issue['number']}/comments?per_page=100"))
    text = issue["body"]
    recorded = set(text.splitlines())
    for comment in chain.from_iterable(pages):
        if actions_authored(comment):
            recorded.update(comment["body"].splitlines())
    # Older issue bodies linked to the run without an explicit first attempt.
    base_url = run_url.removesuffix("/attempts/1")
    legacy = set(text.splitlines()) if base_url != run_url and f"CI（{base_url}）で" in text else set()
    return {(name, result) for name, result in results
            if receipt(run_url, name, result) not in recorded and job_line(name, result) not in legacy}


def publish_results(repo: str, sha: str, run_url: str, results: set[tuple[str, str]]) -> None:
    issue = existing_issue(repo, sha)
    if issue:
        results = unreported(repo, issue, run_url, results)
        if not results:
            print(f"Issue #{issue['number']} already reports the results of {run_url}.")
            return
    parts = sorted(name for name, result in results if result == "failure")
    timeouts = tuple(sorted(name for name, result in results if result == "timeout"))
    receipts = "\n".join(receipt(run_url, name, result) for name, result in sorted(results))
    line = switch_line((ROOT / SWITCH_FILE).read_text(encoding="utf-8"))
    if issue:
        jobs = "\n".join(job_line(name, result) for name, result in sorted(results))
        steps = recovery_steps(line, failures=bool(parts), timeouts=bool(timeouts))
        comment = f"[main への push の CI の試行]({run_url}) で、次のジョブが落ちた。\n\n{jobs}\n\n{steps}\n\n{receipts}"
        print(gh("issue", "comment", str(issue["number"]), "--repo", repo, "--body", comment).strip())
        return
    issue_title = (f"ci：main への push で Quint のジョブが時間切れになった（{sha[:9]}、#1786 の網）"
                   if timeouts else title(sha))
    message = gh("api", f"repos/{repo}/commits/{sha}", "--jq", ".commit.message")
    last_green = last_green_sha(repo, sha)
    commits = commit_range(last_green, commits_between(repo, last_green, sha) if last_green else None)
    report = body(sha, run_url, parts, pr_number(message), line, commits, timeouts=timeouts)
    args = ["issue", "create", "--repo", repo, "--title", issue_title, "--body", f"{report}\n{receipts}",
            "--milestone", MILESTONE]
    for label in LABELS:
        args += ["--label", label]
    print(gh(*args).strip())


def main() -> int:
    repo = os.environ["GITHUB_REPOSITORY"]
    run_id, run_url, sha = os.environ["RUN_ID"], os.environ["RUN_URL"], os.environ["HEAD_SHA"]
    # The attempt of the event: a re-run must not hide the failure it reports.
    attempt = os.environ.get("RUN_ATTEMPT", "1")
    pages = json.loads(gh("api", "--paginate", "--slurp",
                         f"repos/{repo}/actions/runs/{run_id}/attempts/{attempt}/jobs?per_page=100"))
    jobs = [job for page in pages for job in page["jobs"]]
    timeouts, complete = timeout_results(repo, jobs)
    results = {(name, "failure") for name in failed_parts(jobs)} | timeouts
    if results:
        attempt_url = f"{run_url.split('/attempts/', 1)[0].rstrip('/')}/attempts/{attempt}"
        publish_results(repo, sha, attempt_url, results)
    elif complete:
        print("No Quint failure or timeout to report.")
    return 0 if complete else 1


if __name__ == "__main__":
    sys.exit(main())
