#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Opens an issue when the push to main fails quint (specs) or (fixtures) (#1786).

A merge group whose change has no Quint input leaves those parts out
(scripts/ci_quint_parts.py), and the push to main runs them all again. A
failure there means a merged change broke a spec or a fixture without the
merge group seeing it. The issue names the commit, the PR in its squash
title, the failed jobs, and the one-line switch that turns the merge group
back to running every part. Run by .github/workflows/quint-net.yml with
RUN_ID, RUN_ATTEMPT, RUN_URL and HEAD_SHA.
"""

from __future__ import annotations

import json
import os
import re
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
SWITCH_FILE = "scripts/ci_quint_parts.py"
SWITCH = re.compile(r"^MERGE_GROUP_SELECTIVE = (True|False)$")
NET_PARTS = ("quint (specs)", "quint (fixtures)")
LABELS = ("bug", "severity:major", "ci")
MILESTONE = "基盤：crate 構造・CI・検証の仕組み"


def failed_parts(jobs: list[dict]) -> list[str]:
    """The names of the failed spec and fixture jobs (a called job's name ends with the part)."""
    return sorted(job["name"] for job in jobs
                  if job.get("conclusion") == "failure" and job["name"].endswith(NET_PARTS))


def pr_number(message: str) -> str | None:
    """The PR of a squash merge: the last (#N) of the commit's first line."""
    found = re.findall(r"\(#(\d+)\)", message.splitlines()[0] if message else "")
    return found[-1] if found else None


def switch_line(text: str) -> int | None:
    for number, line in enumerate(text.splitlines(), start=1):
        if SWITCH.match(line.strip()):
            return number
    return None


def title(sha: str) -> str:
    return f"ci：main への push で Quint の specs・fixtures が落ちた（{sha[:9]}、#1786 の網）"


def body(sha: str, run_url: str, parts: list[str], pr: str | None, line: int | None) -> str:
    where = f"`{SWITCH_FILE}` の {line} 行目" if line else f"`{SWITCH_FILE}` の `MERGE_GROUP_SELECTIVE` の行"
    origin = f"#{pr}" if pr else "（コミットの題から PR を読めなかった）"
    jobs = "\n".join(f"- {name}" for name in parts)
    return f"""# 起票のきっかけ
main への push の CI（{run_url}）で、次のジョブが落ちた。#1786 の網（merge group で Quint の入力が変わらないときに specs・fixtures を流さない代わりに、main への push で全部流す）が拾った。
{jobs}

# 再現手順
1. コミット {sha} を取り出す。
2. `bash scripts/quint-check-specs.sh`（specs）か、ci.yml の quint (fixtures) の各 `--check` を流す。

# 期待される動作
main の quint (specs)・(fixtures) が通る。

# 実際の動作
上のジョブが落ちた。元の PR は {origin}（コミット {sha[:9]}）。

# 影響範囲
merge group は今、Quint の入力が変わらないときに specs・fixtures を流さない。入力の範囲に漏れがあると、同じ形の壊れが merge group を素通りする。

# 受け入れ条件
- まず B を止める：{where} を `MERGE_GROUP_SELECTIVE = False` にする PR を出す。この1行だけで、merge group は #1786 の前と同じく毎回全部を流す。
- 落ちた原因を直す。
- 漏れた入力のパスを `SPEC_INPUTS` に足し、`scripts/workflow_triggers_test.py` に試験を足す。そのうえで B を戻すかを決める。

# やらないこと
（なし）

# 検証方法・完了の証拠
main の push の CI で、quint (specs)・(fixtures) が通る。

# 制約
必須の検査の名前は変えない。
"""


def gh(*args: str) -> str:
    return subprocess.run(["gh", *args], check=True, capture_output=True, text=True).stdout


def main() -> int:
    repo = os.environ["GITHUB_REPOSITORY"]
    run_id, run_url, sha = os.environ["RUN_ID"], os.environ["RUN_URL"], os.environ["HEAD_SHA"]
    # The attempt of the event: a re-run must not hide the failure it reports.
    attempt = os.environ.get("RUN_ATTEMPT", "1")
    jobs = json.loads(gh("api", "--paginate", "--slurp",
                         f"repos/{repo}/actions/runs/{run_id}/attempts/{attempt}/jobs?per_page=100"))
    parts = failed_parts([job for page in jobs for job in page["jobs"]])
    if not parts:
        print("No spec or fixture part failed; nothing to report.")
        return 0
    issue_title = title(sha)
    existing = gh("issue", "list", "--repo", repo, "--state", "all", "--search", f"{sha[:9]} in:title",
                  "--json", "number", "--jq", ".[].number").split()
    if existing:
        print(f"Issue #{existing[0]} already reports {sha[:9]}.")
        return 0
    message = gh("api", f"repos/{repo}/commits/{sha}", "--jq", ".commit.message")
    line = switch_line((ROOT / SWITCH_FILE).read_text(encoding="utf-8"))
    args = ["issue", "create", "--repo", repo, "--title", issue_title,
            "--body", body(sha, run_url, parts, pr_number(message), line), "--milestone", MILESTONE]
    for label in LABELS:
        args += ["--label", label]
    print(gh(*args).strip())
    return 0


if __name__ == "__main__":
    sys.exit(main())
