#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Quint→Lean 対応表（docs/design/quint-lean-coverage.md）を、定時の作り直し PR だけが変える。

#1416（ledger/tools/spec_port_gaps_guard.py）と同じ仕組みで、通常の PR が対応表を直接書き換えて
並行 PR 間で競合・merge_group 巻き込みを起こすのを防ぐ。

- base にまだ対応表が無い場合（初回の導入 PR #1710）は通す。
- pull_request の CI：対応表が base から変わっていれば、PR の head がこのリポジトリのブランチで
  名前が REFRESH_BRANCH_PREFIX で始まること（fork の同名ブランチは通さない）。
- merge_group の CI と手元：base から HEAD までに対応表を変えたコミットの題が、どれも
  REFRESH_TITLE で始まること。手元の未コミット変更も落とす。
"""
from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
from pathlib import Path

COVERAGE_DOC = "docs/design/quint-lean-coverage.md"
REFRESH_BRANCH_PREFIX = "chore/quint-lean-coverage-refresh-"
REFRESH_TITLE = "chore(lean): Quint→Lean 対応表を作り直す"
ZERO_SHA = "0" * 40
REPO = Path(__file__).resolve().parents[1]


def git(repo: Path, *args: str, check: bool = True) -> subprocess.CompletedProcess:
    return subprocess.run(["git", "-C", str(repo), *args], check=check, capture_output=True, text=True)


def first_parent(repo: Path) -> str | None:
    """HEAD のコミットの第1親。浅い checkout でもコミットの見出しから読める。"""
    header = git(repo, "cat-file", "commit", "HEAD", check=False).stdout
    parents = [line.split()[1] for line in header.split("\n\n", 1)[0].splitlines() if line.startswith("parent ")]
    return parents[0] if parents else None


def ensure_commit(repo: Path, sha: str) -> str:
    """浅い checkout に base のコミットが無ければ取ってくる。"""
    if git(repo, "cat-file", "-e", f"{sha}^{{commit}}", check=False).returncode != 0:
        git(repo, "fetch", "--no-tags", "--depth=1", "origin", sha, check=False)
    return sha


def resolve_base(repo: Path, explicit: str | None, event: str | None) -> str:
    candidates = [explicit, first_parent(repo) if event == "pull_request" else None, os.environ.get("MBT_BASE_SHA")]
    for sha in candidates:
        if sha and sha != ZERO_SHA:
            return ensure_commit(repo, sha)
    for ref in ("refs/remotes/origin/main", "refs/heads/main"):
        found = git(repo, "merge-base", "HEAD", ref, check=False)
        if found.returncode == 0:
            return found.stdout.strip()
    raise SystemExit("base を決められない（--base を渡す）")


def file_exists_at(repo: Path, rev: str, rel: str) -> bool:
    return git(repo, "cat-file", "-e", f"{rev}:{rel}", check=False).returncode == 0


def differs(repo: Path, against: str, rel: str = COVERAGE_DOC) -> bool:
    """作業ツリーか index の対象ファイルが `against` と違うか。"""
    found = False
    for cached in ((), ("--cached",)):
        result = git(repo, "diff", "--quiet", *cached, against, "--", rel, check=False)
        if result.returncode not in (0, 1):
            raise SystemExit(f"{against[:12]} と比べられない: {result.stderr.strip()}")
        found = found or result.returncode == 1
    return found


def pull_request_context(event_path: str | None) -> tuple[str | None, bool, int | None, str]:
    """pull_request の event から (head_ref, same_repo, pr_number, title+body) を読む。"""
    if not event_path or not Path(event_path).is_file():
        return None, False, None, ""
    pull = json.loads(Path(event_path).read_text(encoding="utf-8")).get("pull_request") or {}
    head, base = pull.get("head") or {}, pull.get("base") or {}
    head_repo = (head.get("repo") or {}).get("full_name")
    same_repo = head_repo is not None and head_repo == (base.get("repo") or {}).get("full_name")
    number = pull.get("number")
    pr_num = int(number) if isinstance(number, int) else None
    text = f"{pull.get('title') or ''}\n{pull.get('body') or ''}"
    return head.get("ref"), same_repo, pr_num, text


def is_refresh_pr(
    repo: Path, base: str, event: str | None, head_ref: str | None, same_repo: bool
) -> bool:
    """現在の実行が定時の対応表作り直し PR かどうか。"""
    if event == "pull_request":
        return same_repo and head_ref is not None and head_ref.startswith(REFRESH_BRANCH_PREFIX)
    if not file_exists_at(repo, base, COVERAGE_DOC) or not differs(repo, base):
        return False
    log = git(repo, "log", "--format=%s", f"{base}..HEAD", "--", COVERAGE_DOC, check=False)
    subjects = [s for s in log.stdout.splitlines() if s.strip()]
    return bool(subjects) and all(s.startswith(REFRESH_TITLE) for s in subjects)


def guard_errors(
    repo: Path, base: str, event: str | None, head_ref: str | None, same_repo: bool
) -> list[str]:
    if not file_exists_at(repo, base, COVERAGE_DOC):
        return []
    if not differs(repo, base):
        return []
    fix = f"対応表は定時の作り直しの PR だけが変える。{COVERAGE_DOC} を base の版に戻す（git checkout {base[:12]} -- {COVERAGE_DOC}）"
    if event == "pull_request":
        if same_repo and head_ref is not None and head_ref.startswith(REFRESH_BRANCH_PREFIX):
            return []
        where = head_ref if same_repo else f"{head_ref}（fork）"
        return [f"{COVERAGE_DOC} を変えた PR の head が、このリポジトリの {REFRESH_BRANCH_PREFIX}* でない（{where}）。{fix}"]
    found: list[str] = []
    if differs(repo, "HEAD"):
        found.append(f"{COVERAGE_DOC} にコミットしていない変更がある。{fix}")
    log = git(repo, "log", "--format=%h%x09%s", f"{base}..HEAD", "--", COVERAGE_DOC, check=False)
    if log.returncode != 0:
        return found + [f"{base[:12]}..HEAD の履歴を読めない: {log.stderr.strip()}"]
    for line in log.stdout.splitlines():
        commit, subject = line.split("\t", 1)
        if not subject.startswith(REFRESH_TITLE):
            found.append(f"{commit}「{subject}」が {COVERAGE_DOC} を変えた（題が「{REFRESH_TITLE}」で始まらない）。{fix}")
    return found


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--repo", type=Path, default=REPO)
    parser.add_argument("--base", default=None)
    args = parser.parse_args(argv)
    repo = args.repo.resolve()
    event = os.environ.get("GITHUB_EVENT_NAME")
    base = resolve_base(repo, args.base, event)
    head_ref, same_repo, _pr_num, _pr_text = pull_request_context(os.environ.get("GITHUB_EVENT_PATH"))
    found = guard_errors(repo, base, event, head_ref, same_repo)
    if found:
        print("\n".join(found), file=sys.stderr)
        return 1
    print(f"{COVERAGE_DOC}：base {base[:12]} から作り直しの PR のほかに変えたものは無い")
    return 0


if __name__ == "__main__":
    sys.exit(main())
