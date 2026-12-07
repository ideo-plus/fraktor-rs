#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Cancel the merge group runs whose group no longer exists (#1815).

GitHub deletes a merge group's `gh-readonly-queue/...` branch when the queue
regroups or when the group merges, but the group's runs keep going and hold
the self-hosted runners. Started by every new merge group, this cancels the
unfinished merge group runs, of every workflow, whose branch is gone and that
were created before this run. A run created later may belong to a branch the
API does not show yet, so it is left alone.

When the branches cannot be read, or the list is empty or misses this run's
own branch, nothing is cancelled and the job succeeds. Each branch is read
again just before its run is cancelled. Every cancelled run is written to the
job summary with whether its group was dropped or merged.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
from dataclasses import dataclass

QUEUE_PREFIX = "gh-readonly-queue/"
UNFINISHED = ("queued", "in_progress", "waiting", "pending", "requested")


@dataclass(frozen=True)
class Run:
    id: int
    name: str
    event: str
    status: str
    head_branch: str
    head_sha: str
    created_at: str

    @staticmethod
    def parse(raw: dict) -> "Run":
        return Run(
            id=raw["id"],
            name=raw.get("name") or "",
            event=raw["event"],
            status=raw["status"],
            head_branch=raw.get("head_branch") or "",
            head_sha=raw["head_sha"],
            created_at=raw["created_at"],
        )

    def is_stale(self, live_branches: set[str], own: "Run") -> bool:
        return (
            self.event == "merge_group"
            and self.status in UNFINISHED
            and self.id != own.id
            and self.created_at < own.created_at
            and self.head_branch.startswith(QUEUE_PREFIX)
            and self.head_branch not in live_branches
        )


def runs_to_cancel(runs: list[Run], live_branches: set[str], own: Run) -> list[Run]:
    if own.head_branch not in live_branches:
        return []
    return [run for run in runs if run.is_stale(live_branches, own)]


class GitHub:
    def __init__(self, repo: str):
        self.repo = repo

    def api(self, path: str, *args: str) -> object:
        out = subprocess.run(
            ["gh", "api", f"repos/{self.repo}/{path}", *args], capture_output=True, text=True, check=True
        ).stdout
        return json.loads(out) if out.strip() else None

    def pages(self, path: str) -> list:
        return self.api(path, "--paginate", "--slurp")

    def run(self, run_id: str) -> Run:
        return Run.parse(self.api(f"actions/runs/{run_id}"))

    def queue_branches(self, prefix: str = QUEUE_PREFIX) -> set[str]:
        refs = [ref for page in self.pages(f"git/matching-refs/heads/{prefix}") for ref in page]
        return {ref["ref"].removeprefix("refs/heads/") for ref in refs}

    def unfinished_merge_group_runs(self) -> list[Run]:
        runs = {}
        for status in UNFINISHED:
            for page in self.pages(f"actions/runs?event=merge_group&status={status}&per_page=100"):
                for raw in page["workflow_runs"]:
                    runs[raw["id"]] = Run.parse(raw)
        return list(runs.values())

    def branch_exists(self, branch: str) -> bool:
        return branch in self.queue_branches(branch)

    def merged(self, sha: str, default_branch: str) -> bool:
        status = self.api(f"compare/{sha}...{default_branch}")["status"]
        return status in ("ahead", "identical")

    def cancel(self, run_id: int) -> None:
        self.api(f"actions/runs/{run_id}/cancel", "-X", "POST")


def sweep(github: GitHub, own_id: str, default_branch: str) -> list[str]:
    try:
        own = github.run(own_id)
        live = github.queue_branches()
        runs = github.unfinished_merge_group_runs()
    except (subprocess.CalledProcessError, json.JSONDecodeError, KeyError, TypeError) as error:
        return [f"GitHub を読めなかったので、何も止めない（{type(error).__name__}）。"]
    if own.head_branch not in live:
        return [f"ref の一覧（{len(live)} 本）にこの run の `{own.head_branch}` が無いので、何も止めない。"]
    lines = ["| run | workflow | head_branch | 判定 | 結果 |", "|---|---|---|---|---|"]
    for run in runs_to_cancel(runs, live, own):
        try:
            if github.branch_exists(run.head_branch):
                lines.append(f"| {run.id} | {run.name} | `{run.head_branch}` | ref を取り直すとあった | 止めない |")
                continue
        except subprocess.CalledProcessError:
            lines.append(f"| {run.id} | {run.name} | `{run.head_branch}` | ref を取り直せなかった | 止めない |")
            continue
        try:
            reason = "マージ済みのグループ" if github.merged(run.head_sha, default_branch) else "消えたグループ"
        except (subprocess.CalledProcessError, KeyError, TypeError):
            reason = "ref が無い（マージ済みかは読めなかった）"
        try:
            github.cancel(run.id)
            result = "止めた"
        except subprocess.CalledProcessError as error:
            result = f"止められなかった（{error.stderr.strip()[:80]}）"
        lines.append(f"| {run.id} | {run.name} | `{run.head_branch}` | {reason} | {result} |")
    if len(lines) == 2:
        return [f"止める run は無い（ref {len(live)} 本、まだ終わっていない merge_group の run {len(runs)} 本）。"]
    return lines


def main() -> int:
    lines = sweep(GitHub(os.environ["GITHUB_REPOSITORY"]), os.environ["GITHUB_RUN_ID"], os.environ["DEFAULT_BRANCH"])
    text = "## 消えた merge group の run の取り消し（#1815）\n\n" + "\n".join(lines) + "\n"
    sys.stdout.write(text)
    summary = os.environ.get("GITHUB_STEP_SUMMARY")
    if summary:
        with open(summary, "a", encoding="utf-8") as handle:
            handle.write(text)
    return 0


if __name__ == "__main__":
    sys.exit(main())
