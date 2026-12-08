#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""原典 Pekko のスナップショット（領域ごとの pekko-snapshot.json）を作る・確かめる（#1826）。

スナップショットは、領域が参照する原典のファイルの行数と、Spec のケース（`"..." in {` の行と名前）。
PR ごとの検査はこれと突き合わせるので、ネットワークも原典の checkout も要らない。作るのは領域を
変える PR（手元で原典を読む）、実物と同じかを確かめるのは毎日の定時の検査。
"""
from __future__ import annotations

import json
import re
import subprocess
from pathlib import Path

from trace_refs import _pekko_refs, source_case_files
from trace_rules import PEKKO_REF, Context
from trace_model import REQUIREMENTS

CASE = re.compile(r'^\s*"((?:[^"\\]|\\.)*)"\s+(?:taggedAs\b[^{]*?)?in(?:\s+new\b[^{]*)?\s*(\{)?\s*$')


def spec_cases(text: str) -> list[dict]:
    """ScalaTest の `"name" in {` や `"name" in new Fixture {` のケースを行番号つきで拾う。"""
    lines = text.splitlines()
    found = []
    for index, line in enumerate(lines):
        m = CASE.match(line)
        if not m:
            continue
        if m.group(2) == "{":
            found.append({"line": index + 1, "name": m.group(1)})
            continue
        next_line = next((l.strip() for l in lines[index + 1:] if l.strip()), "")
        if next_line.startswith(("{", "new ")):
            found.append({"line": index + 1, "name": m.group(1)})
    return found


def read_pekko(pekko: Path, commit: str, path: str) -> str | None:
    shown = subprocess.run(["git", "-C", str(pekko), "show", f"{commit}:{path}"], capture_output=True, text=True,
                           encoding="utf-8")
    return shown.stdout if shown.returncode == 0 else None


def build(ctx: Context, pekko: Path) -> tuple[dict, list[str]]:
    """領域の参照から作ったスナップショットと、原典に無いファイルの一覧。"""
    links = ctx.domain.links.get("pekko") or {}
    commit, ref = links.get("commit"), links.get("ref")
    paths = {PEKKO_REF.match(r)["path"] for _, r in _pekko_refs(ctx) if PEKKO_REF.match(r)}
    paths |= source_case_files(ctx)
    files, missing = {}, []
    for path in sorted(paths):
        text = read_pekko(pekko, commit, path)
        if text is None:
            missing.append(path)
            continue
        entry = {"lines": len(text.splitlines())}
        if path.endswith(("Spec.scala", "Test.scala")):
            entry["cases"] = spec_cases(text)
        files[path] = entry
    return {"ref": ref, "commit": commit, "files": files}, missing


def snapshot_path(repo: Path, ctx: Context) -> Path:
    return repo / REQUIREMENTS / ctx.domain.name / "pekko-snapshot.json"


def dump(snapshot: dict) -> str:
    return json.dumps(snapshot, ensure_ascii=False, indent=2, sort_keys=True) + "\n"


def write(repo: Path, targets: list[Context], pekko: Path, out) -> int:
    status = 0
    for ctx in targets:
        snapshot, missing = build(ctx, pekko)
        for path in missing:
            out.write(f"{ctx.domain.name}: 原典に {path} が無い。pekko-snapshot.json を書き換えない\n")
            status = 1
        if not missing:
            snapshot_path(repo, ctx).write_text(dump(snapshot), encoding="utf-8")
    return status


def verify(repo: Path, targets: list[Context], pekko: Path, out) -> int:
    """コミットしたスナップショットが原典の実物から作ったものと同じか。"""
    status = 0
    for ctx in targets:
        snapshot, missing = build(ctx, pekko)
        committed = snapshot_path(repo, ctx)
        current = committed.read_text(encoding="utf-8") if committed.is_file() else ""
        if missing or dump(snapshot) != current:
            out.write(f"{ctx.domain.name}: pekko-snapshot.json が原典 {snapshot['commit']} と違う"
                      f"（原典に無いファイル: {missing or 'なし'}）\n")
            status = 1
    return status
