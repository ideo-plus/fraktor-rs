#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""原典の Spec の移植の不足の一覧（docs/baseline/v2.0.0-spec-port-gaps.md）を、作り直しの PR だけが変える（#1416）。

一覧は台帳と原典から生成する。ノードを動かす PR がそれぞれ作り直すと、並行の PR が同じ集計の表を書き換えて
毎回競合する。そこで作り直しは定時の workflow（.github/workflows/spec-port-gaps.yml）だけが行い、ブランチ
REFRESH_BRANCH に push して、その PR（題は REFRESH_TITLE で始める）が入れる。ほかの PR が一覧を変えたら落とす。

- pull_request の CI：一覧が base から変わっていれば、PR の head のブランチが REFRESH_BRANCH であること
  （CI の checkout は浅く、PR のコミットを読めないため、ブランチで見分ける）
- merge group の CI と手元：base から HEAD までに一覧を変えたコミットの題が、どれも REFRESH_TITLE で
  始まること（merge group では PR ごとに squash したコミットの題が PR の題になる）。手元のまだコミット
  していない変更も落とす

使い方（リポジトリのルートで）:
    python3 ledger/tools/spec_port_gaps_guard.py [--base <commit>]

base は、--base、環境変数 MBT_BASE_SHA（CI の PR と merge group の base）、origin/main との merge-base の順で決める。
"""
from __future__ import annotations

import argparse
import os
import subprocess
import sys
from pathlib import Path

GAPS = "docs/baseline/v2.0.0-spec-port-gaps.md"
REFRESH_BRANCH = "chore/spec-port-gaps-refresh"
REFRESH_TITLE = "chore(ledger): 原典の Spec の移植の不足の一覧を作り直す"
ZERO_SHA = "0" * 40
REPO = Path(__file__).resolve().parents[2]


def git(repo: Path, *args: str, check: bool = True) -> subprocess.CompletedProcess:
    return subprocess.run(["git", "-C", str(repo), *args], check=check, capture_output=True, text=True)


def resolve_base(repo: Path, explicit: str | None) -> str:
    for sha in (explicit, os.environ.get("MBT_BASE_SHA")):
        if sha and sha != ZERO_SHA:
            return sha
    for ref in ("refs/remotes/origin/main", "refs/heads/main"):
        found = git(repo, "merge-base", "HEAD", ref, check=False)
        if found.returncode == 0:
            return found.stdout.strip()
    raise SystemExit("base を決められない（--base を渡す）")


def errors(repo: Path, base: str, event: str | None, head_ref: str | None) -> list[str]:
    if git(repo, "diff", "--quiet", base, "--", GAPS, check=False).returncode == 0:
        return []
    fix = f"一覧は定時の作り直しの PR だけが変える。{GAPS} を base の版に戻す（git checkout {base[:12]} -- {GAPS}）"
    if event == "pull_request":
        if head_ref == REFRESH_BRANCH:
            return []
        return [f"{GAPS} を変えた PR の head が {REFRESH_BRANCH} でない（{head_ref}）。{fix}"]
    found = []
    if git(repo, "diff", "--quiet", "HEAD", "--", GAPS, check=False).returncode != 0:
        found.append(f"{GAPS} にコミットしていない変更がある。{fix}")
    log = git(repo, "log", "--format=%h%x09%s", f"{base}..HEAD", "--", GAPS, check=False)
    if log.returncode != 0:
        return found + [f"{base[:12]}..HEAD の履歴を読めない: {log.stderr.strip()}"]
    for line in log.stdout.splitlines():
        commit, subject = line.split("\t", 1)
        if not subject.startswith(REFRESH_TITLE):
            found.append(f"{commit}「{subject}」が {GAPS} を変えた（題が「{REFRESH_TITLE}」で始まらない）。{fix}")
    return found


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--repo", type=Path, default=REPO)
    parser.add_argument("--base", default=None)
    args = parser.parse_args(argv)
    repo = args.repo.resolve()
    base = resolve_base(repo, args.base)
    found = errors(repo, base, os.environ.get("GITHUB_EVENT_NAME"), os.environ.get("GITHUB_HEAD_REF"))
    if found:
        print("\n".join(found), file=sys.stderr)
        return 1
    print(f"{GAPS}：base {base[:12]} から作り直しの PR のほかに変えたものは無い")
    return 0


if __name__ == "__main__":
    sys.exit(main())
