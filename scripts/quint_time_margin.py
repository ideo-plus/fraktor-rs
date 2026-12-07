#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Warn about the Quint specs that took more than half their time limit (#1593).

#1569 entered main with execution_permit.qnt at 59 of its 90 seconds, and a
slower runner later timed it out in the required Quint Verify Gate (#1577);
listeners_order.qnt timed out the same way in the full budget (#1602). This
script reads the logs of the finished Quint Verify jobs of a run, pairs each
spec's limit (`==> Verifying <spec> (..., timeout=<n>s, ...)`) with its time
in the summary table of the quint-verify action (j5ik2o/ci
actions/quint-verify/run_verify.py), and writes a `::warning::` and a row of
the run summary for each spec past half its limit. It only warns: it exits 0
even when it cannot read the logs.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import sys
import time
import urllib.error
import urllib.request
from dataclasses import dataclass
from pathlib import Path
from typing import Callable

API = "https://api.github.com"
JOB_PREFIX = "Quint Verify ("
GATE = "Quint Verify Gate"
VERIFYING = re.compile(r"==> Verifying (\S+\.qnt) \(.*?\btimeout=(\d+)s\b")
ROW = re.compile(r"^\|\s*(\S+\.qnt)\s*\|[^|]*\|\s*(\d+)\s*\|\s*(\d+(?:\.\d+)?)\s*\|\s*(-?\d+)\s*\|\s*([A-Z]+)\s*\|")
TIMESTAMP = re.compile(r"^\d{4}-\d{2}-\d{2}T\S+Z ")


@dataclass(frozen=True)
class Timing:
    spec: str
    steps: int
    elapsed_sec: float
    timeout_sec: int
    status: str

    @property
    def share(self) -> float:
        return self.elapsed_sec / self.timeout_sec

    def past_half(self) -> bool:
        return self.elapsed_sec * 2 > self.timeout_sec


def timings(log: str) -> list[Timing]:
    """The specs a job log verified, with the limit each ran under."""
    limits: dict[str, int] = {}
    found = []
    for line in log.splitlines():
        line = TIMESTAMP.sub("", line.strip())
        if match := VERIFYING.search(line):
            limits[match[1]] = int(match[2])
        elif (match := ROW.match(line)) and match[1] in limits:
            found.append(Timing(match[1], int(match[2]), float(match[3]), limits[match[1]], match[5]))
    return found


def report(job: str, found: list[Timing]) -> list[str]:
    """The `::warning::` lines for the specs of `job` past half their limit."""
    return [
        f"::warning title=Quint の時間が上限の半分を超えた::{job}：{t.spec} は {t.steps} 段で {t.elapsed_sec:.2f} 秒"
        f"（上限 {t.timeout_sec} 秒の {t.share:.0%}、{t.status}）。遅い runner で打ち切られうる（#1593）"
        for t in found if t.past_half()
    ]


def summary(rows: list[tuple[str, Timing]], unread: list[str]) -> str:
    """The run summary; a job whose log was not read or parsed is listed, not counted as within half."""
    lines = []
    if unread:
        lines += ["### Quint の時間を判定できなかったジョブ（#1593）", "", *[f"- {name}" for name in unread], ""]
    if rows:
        lines += ["### Quint の時間が上限の半分を超えた本（#1593）", "", "| ジョブ | 仕様 | 段 | 秒 | 上限（秒） | 割合 | 結果 |",
                  "|---|---|---|---|---|---|---|"]
        lines += [f"| {job} | `{t.spec}` | {t.steps} | {t.elapsed_sec:.2f} | {t.timeout_sec} | {t.share:.0%} | {t.status} |"
                  for job, t in rows]
    elif not unread:
        lines.append("Quint の各本の時間は、どれも上限の半分以内（#1593）。")
    return "\n".join(lines) + "\n"


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        return None


def _get(url: str, token: str) -> tuple[int, bytes, str]:
    request = urllib.request.Request(url, headers={"Authorization": f"Bearer {token}",
                                                   "Accept": "application/vnd.github+json"})
    try:
        with urllib.request.build_opener(_NoRedirect).open(request, timeout=60) as response:
            return response.status, response.read(), ""
    except urllib.error.HTTPError as error:
        return error.code, b"", error.headers.get("Location", "")


def jobs(repository: str, run_id: str, attempt: str, token: str) -> list[dict]:
    found, page = [], 1
    while True:
        status, body, _ = _get(f"{API}/repos/{repository}/actions/runs/{run_id}/attempts/{attempt}/jobs"
                               f"?per_page=100&page={page}", token)
        if status != 200:
            raise RuntimeError(f"jobs: HTTP {status}")
        listed = json.loads(body)["jobs"]
        found += listed
        if len(listed) < 100:
            return found
        page += 1


def job_log(repository: str, job_id: int, token: str) -> str:
    """The log of a finished job; the API answers with a redirect to it, which takes no token."""
    for _ in range(6):
        status, body, location = _get(f"{API}/repos/{repository}/actions/jobs/{job_id}/logs", token)
        if status == 200:
            return body.decode("utf-8", "replace")
        if location:
            with urllib.request.urlopen(location, timeout=60) as response:
                return response.read().decode("utf-8", "replace")
        time.sleep(10)
    raise RuntimeError(f"log of job {job_id}: HTTP {status}")


def unreadable(name: str, reason: object) -> None:
    print(f"::warning title=Quint の時間を読めなかった::{name}：{reason}（#1593）")


def sources(args: argparse.Namespace) -> list[tuple[str, Callable[[], str]]]:
    """Each job log to read, by name, with a loader; reading one job's log fails for that job only."""
    if args.log:
        return [(path.name, lambda path=path: path.read_text(encoding="utf-8", errors="replace")) for path in args.log]
    env = os.environ
    token, repository = env["GITHUB_TOKEN"], env["GITHUB_REPOSITORY"]
    finished = [job for job in jobs(repository, env["GITHUB_RUN_ID"], env.get("GITHUB_RUN_ATTEMPT", "1"), token)
                if job["name"].startswith(JOB_PREFIX) and job["name"] != GATE
                and job.get("conclusion") in ("success", "failure")]
    return [(job["name"], lambda job_id=job["id"]: job_log(repository, job_id, token)) for job in finished]


def check(name: str, load: Callable[[], str], rows: list[tuple[str, Timing]], unread: list[str]) -> None:
    try:
        log = load()
        found = timings(log)
    except Exception as error:  # noqa: BLE001 - a warning must never fail the run
        unreadable(name, error)
        unread.append(name)
        return
    started = {match[1] for match in VERIFYING.finditer(log)}
    if unpaired := sorted(started - {t.spec for t in found}):
        unreadable(name, "要約の表の行が上限と対にならない仕様: " + ", ".join(unpaired))
        unread.append(name)
    for line in report(name, found):
        print(line)
    rows += [(name, t) for t in found if t.past_half()]


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--log", type=Path, action="append", default=[], help="a job log to read instead of the run's")
    parser.add_argument("--summary", type=Path, default=os.environ.get("GITHUB_STEP_SUMMARY") or None)
    args = parser.parse_args(argv)
    rows: list[tuple[str, Timing]] = []
    unread: list[str] = []
    try:
        listed = sources(args)
    except Exception as error:  # noqa: BLE001 - a warning must never fail the run
        unreadable("ジョブの一覧", error)
        listed, unread = [], ["ジョブの一覧"]
    for name, load in listed:
        check(name, load, rows, unread)
    print(f"上限の半分を超えた本: {len(rows)}、判定できなかったジョブ: {len(unread)}")
    if args.summary:
        with args.summary.open("a", encoding="utf-8") as output:
            output.write(summary(rows, unread))
    return 0


if __name__ == "__main__":
    sys.exit(main())
