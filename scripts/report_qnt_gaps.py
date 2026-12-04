#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Report missing Quint specs and MBT links without running the test suites."""

import argparse
import json
import re
import subprocess
import sys
from dataclasses import dataclass
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "ledger/tools"))

from ledger_rust_source import parse_rust_tests  # noqa: E402

REPLAYS = "mbt-replays.json"
TARGETS = "ledger/mbt-targets.json"
ISSUES = "https://github.com/ideo-plus/fraktor-rs/issues"
TOKENS = re.compile(r'//[^\n]*|/\*[\s\S]*?\*/|"(?:\\.|[^"\\])*"|[A-Za-z_][A-Za-z_0-9]*|\S')


@dataclass(frozen=True)
class Target:
    issue: int
    behavior: str
    spec: str
    module: str
    run: str
    replay: str
    tracking_issue: int | None = None

    def describe(self, name):
        detail = f"`{name}` (#{self.issue}) `{self.spec}` / `{self.module}::{self.run}`。{self.behavior}"
        if self.tracking_issue is not None:
            detail += f"。追跡 [#{self.tracking_issue}]({ISSUES}/{self.tracking_issue})"
        return detail


def module_runs(source, module):
    """Find run declarations in the named module's body, ignoring comments and strings."""
    tokens = [token for token in TOKENS.findall(source) if not token.startswith(("//", "/*", '"'))]
    depth = 0
    module_name = None
    runs = set()
    for token, following, after in zip(tokens, tokens[1:], tokens[2:]):
        if token == "{":
            depth += 1
        elif token == "}":
            depth -= 1
        elif depth == 0 and token == "module" and after == "{":
            module_name = following
        elif depth == 1 and module_name == module and token == "run" and after in ("=", ":"):
            runs.add(following)
    return runs


def json_object(source):
    value = json.loads(source)
    if not isinstance(value, dict):
        raise ValueError("Expected a JSON object")
    return value


def read_json(path):
    return json_object(path.read_text(encoding="utf-8"))


def git(root, *args):
    return subprocess.check_output(["git", "-C", str(root), *args], text=True)


def base_targets(root, ref):
    commit = git(root, "rev-parse", "--verify", "--end-of-options", f"{ref}^{{commit}}").strip()
    if not git(root, "ls-tree", commit, "--", TARGETS):
        return {}
    return json_object(git(root, "show", f"{commit}:{TARGETS}"))["targets"]


def replay_gap(root, replays, target):
    if target.spec not in replays:
        return "対応表に仕様の登録がない"
    replay = replays[target.spec].get(target.replay)
    if replay is None:
        return f"対応表に再生 ID `{target.replay}` がない"
    tests = parse_rust_tests(root / replay["source"])
    if tests is None or not any(replay["test"] == name or replay["test"].endswith(f"::{name}") for name in (test.name for test in tests)):
        return f"`{replay['source']}` の `#[test]` に `{replay['test']}` が見つからない"
    fixture = root / replay["fixture"]
    if not fixture.is_file() or target.run not in read_json(fixture):
        return f"`{replay['fixture']}` に `{target.run}` の fixture がない"
    return None


def target_sections(root, specs, replays, targets):
    sections = {"期待する .qnt の欠落": [], "期待する run の欠落": [], "再生の欠け": [], "照合済みの対象": []}
    for name, value in sorted(targets.items()):
        target = Target(**value)
        detail = target.describe(name)
        if target.spec not in specs:
            sections["期待する .qnt の欠落"].append(detail)
        elif target.run not in module_runs(specs[target.spec].read_text(encoding="utf-8"), target.module):
            sections["期待する run の欠落"].append(detail)
        else:
            gap = replay_gap(root, replays, target)
            if gap is None:
                sections["照合済みの対象"].append(detail)
            else:
                sections["再生の欠け"].append(f"{detail}。{gap}")
    return sections


def removed_rows(targets, baseline, retired):
    items = []
    for name in sorted(baseline.keys() - targets.keys()):
        reason = " ".join(retired.get(name, "").split()) or "理由未記載"
        items.append(f"{Target(**baseline[name]).describe(name)}。削除理由 {reason}")
    return items


def collect_sections(root, base):
    missing = [path for path in (REPLAYS, TARGETS) if not (root / path).is_file()]
    replays = {} if REPLAYS in missing else read_json(root / REPLAYS)
    catalog = {"targets": {}, "retired": {}} if TARGETS in missing else read_json(root / TARGETS)
    specs = {path.relative_to(root).as_posix(): path for path in root.glob("crates/*/specs/*.qnt") if path.is_file()}
    sections = {
        "入力ファイルの欠落": [f"`{path}`" for path in missing],
        "未登録の .qnt": [f"`{path}`" for path in sorted(specs.keys() - replays.keys())],
        "対応表に登録された .qnt の欠落": [f"`{path}`" for path in sorted(replays.keys() - specs.keys())],
    }
    sections.update(target_sections(root, specs, replays, catalog["targets"]))
    if base is not None:
        sections["対象行の削除"] = removed_rows(catalog["targets"], base_targets(root, base), catalog["retired"])
    return sections


def render_report(sections, base):
    lines = ["# Quint 仕様と Rust MBT の照合", ""]
    if base is not None:
        lines.extend((f"対象一覧の比較基線 `{base}`", ""))
    for title, items in sections.items():
        lines.extend((f"## {title} ({len(items)})", ""))
        lines.extend(f"- {item}" for item in items)
        if items:
            lines.append("")
    return "\n".join(lines) + "\n"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=Path(__file__).resolve().parents[1])
    parser.add_argument("--base", help="Git ref used to report removed targets")
    args = parser.parse_args()
    try:
        report = render_report(collect_sections(args.root, args.base), args.base)
    except (OSError, ValueError, TypeError, KeyError, subprocess.CalledProcessError) as error:
        sys.stderr.write(f"Quint MBT report: {error}\n")
        return 2
    sys.stdout.write(report)
    return 0


if __name__ == "__main__":
    sys.exit(main())
