#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Classify failed GitHub Actions runs/logs into formal-verification catch candidates."""

from __future__ import annotations

import json
import re
import subprocess
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any

EVENT_STAGE = {
    "pull_request": "ci-pr",
    "merge_group": "ci-merge-group",
    "schedule": "post-merge",
    "push": "post-merge",
}

EXCLUSION_PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = (
    ("timeout", re.compile(r"\bTIMEOUT\b|timed out after|exit code 124|Exit Code.*\b124\b", re.IGNORECASE)),
    (
        "runner-outage",
        re.compile(
            r"runner has received a shutdown signal|lost communication with the server"
            r"|The hosted runner|No space left on device|Cannot allocate memory",
            re.IGNORECASE,
        ),
    ),
    (
        "negative-control",
        re.compile(r"negative[-_ ]control|mutant.*killed|intentionally broken", re.IGNORECASE),
    ),
)

METHOD_PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = (
    ("quint-verify", re.compile(r"quint\s+verify|apalache|quint[- ]verify", re.IGNORECASE)),
    ("mbt", re.compile(r"quint\s*\(mbt\)|_mbt_test|Specification and implementation states diverge", re.IGNORECASE)),
    ("quint-test", re.compile(r"\bquint\s+test\b", re.IGNORECASE)),
    ("quint-run", re.compile(r"\bquint\s+run\b", re.IGNORECASE)),
    ("lean", re.compile(r"lean\s+verify|lean\s+proofs|\bcharon\b|\baeneas\b|\blake\s+build\b", re.IGNORECASE)),
)


@dataclass(frozen=True)
class Candidate:
    """One failed CI run classified as a formal-verification candidate or excluded failure."""

    run_id: int | None
    workflow: str
    event: str
    detection_stage: str
    detection_method: str
    detected_at: str
    url: str
    head_branch: str
    head_sha: str
    failed_jobs: tuple[str, ...]
    excluded: bool
    exclusion_reason: str | None


def detect_method(haystack: str) -> str | None:
    for method, pattern in METHOD_PATTERNS:
        if pattern.search(haystack):
            return method
    return None


def detect_exclusion(haystack: str) -> str | None:
    for reason, pattern in EXCLUSION_PATTERNS:
        if pattern.search(haystack):
            return reason
    return None


def failed_job_names(run: dict[str, Any]) -> tuple[str, ...]:
    jobs = run.get("jobs")
    if not isinstance(jobs, list):
        return ()
    names = [
        str(job["name"])
        for job in jobs
        if isinstance(job, dict) and job.get("conclusion") == "failure" and job.get("name")
    ]
    return tuple(names)


def classify_ci_failure(run: dict[str, Any], log_text: str = "") -> Candidate | None:
    """Return a Candidate if `run` is a formal-verification failure, else None."""
    workflow = str(run.get("workflowName") or run.get("name") or "")
    jobs = failed_job_names(run)
    haystack = "\n".join([workflow, str(run.get("name") or ""), *jobs, log_text])
    method = detect_method(haystack)
    if method is None:
        return None
    event = str(run.get("event") or "unknown")
    stage = EVENT_STAGE.get(event, "ci-pr")
    created_at = str(run.get("createdAt") or "")
    detected_at = created_at[:10] if len(created_at) >= 10 else ""
    exclusion = detect_exclusion(haystack)
    raw_id = run.get("databaseId")
    run_id = raw_id if isinstance(raw_id, int) else None
    return Candidate(
        run_id=run_id,
        workflow=workflow,
        event=event,
        detection_stage=stage,
        detection_method=method,
        detected_at=detected_at,
        url=str(run.get("url") or ""),
        head_branch=str(run.get("headBranch") or ""),
        head_sha=str(run.get("headSha") or ""),
        failed_jobs=jobs,
        excluded=exclusion is not None,
        exclusion_reason=exclusion,
    )


def extract_from_runs(runs: list[dict[str, Any]]) -> dict[str, Any]:
    """Classify a list of run payloads (each optionally carrying `log_text`)."""
    candidates: list[dict[str, Any]] = []
    excluded: list[dict[str, Any]] = []
    ignored_non_formal = 0
    for run in runs:
        log_text = str(run.get("log_text") or "")
        item = classify_ci_failure(run, log_text)
        if item is None:
            ignored_non_formal += 1
            continue
        payload = asdict(item)
        payload["failed_jobs"] = list(item.failed_jobs)
        if item.excluded:
            excluded.append(payload)
        else:
            candidates.append(payload)
    return {
        "scanned_runs": len(runs),
        "candidates_count": len(candidates),
        "excluded_count": len(excluded),
        "ignored_non_formal_count": ignored_non_formal,
        "candidates": candidates,
        "excluded": excluded,
    }


def load_runs_from_file(path: Path) -> list[dict[str, Any]]:
    data = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(data, list):
        raise ValueError(f"`{path}` must contain a JSON array of workflow run objects")
    return [item for item in data if isinstance(item, dict)]


def fetch_failed_runs(repo: str, limit: int, include_logs: bool) -> list[dict[str, Any]]:
    cmd = [
        "gh", "run", "list", "-R", repo, "--status", "failure", "--limit", str(limit),
        "--json", "databaseId,name,workflowName,event,headBranch,headSha,createdAt,url",
    ]
    raw = subprocess.check_output(cmd, text=True)
    runs = json.loads(raw)
    if not include_logs:
        return runs
    enriched: list[dict[str, Any]] = []
    for run in runs:
        run_copy = dict(run)
        run_id = run.get("databaseId")
        if isinstance(run_id, int) and detect_method(f"{run.get('workflowName', '')}\n{run.get('name', '')}"):
            result = subprocess.run(
                ["gh", "run", "view", str(run_id), "-R", repo, "--log-failed"],
                capture_output=True, text=True, check=False,
            )
            if result.returncode == 0:
                run_copy["log_text"] = result.stdout[-20000:]
        enriched.append(run_copy)
    return enriched


def render_candidates_markdown(report: dict[str, Any]) -> str:
    lines = [
        "## 形式検証 CI 失敗候補抽出結果",
        "",
        f"- 走査した失敗 run: `{report['scanned_runs']}` 件",
        f"- 登録候補: `{report['candidates_count']}/{report['scanned_runs']}` 件",
        f"- 除外（タイムアウト・ランナー障害・負の対照）: `{report['excluded_count']}/{report['scanned_runs']}` 件",
        f"- 形式検証以外の失敗: `{report['ignored_non_formal_count']}/{report['scanned_runs']}` 件",
        "",
        "### 登録候補",
        "",
        "| 日付 | 段階 | 手段 | ワークフロー | ブランチ | URL |",
        "|---|---|---|---|---|---|",
    ]
    for item in report["candidates"]:
        lines.append(
            f"| {item['detected_at']} | `{item['detection_stage']}` | `{item['detection_method']}` "
            f"| {item['workflow']} | `{item['head_branch']}` | {item['url']} |"
        )
    if not report["candidates"]:
        lines.append("| - | - | - | 候補なし | - | - |")
    if report["excluded"]:
        lines.extend([
            "",
            "### 除外された失敗（参考）",
            "",
            "| 日付 | 段階 | 手段 | 除外理由 | URL |",
            "|---|---|---|---|---|",
        ])
        for item in report["excluded"]:
            lines.append(
                f"| {item['detected_at']} | `{item['detection_stage']}` | `{item['detection_method']}` "
                f"| `{item['exclusion_reason']}` | {item['url']} |"
            )
    return "\n".join(lines) + "\n"
