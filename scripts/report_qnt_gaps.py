#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Report missing Quint specs and MBT links without running the test suites."""

import argparse
import json
import re
import subprocess
import sys
from dataclasses import dataclass, field
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "ledger/tools"))

from ledger_rust_source import parse_rust_tests  # noqa: E402

REPLAYS = "mbt-replays.json"
TARGETS = "ledger/mbt-targets.json"
ISSUES = "https://github.com/ideo-plus/fraktor-rs/issues"
TOKENS = re.compile(r'//[^\n]*|/\*[\s\S]*?\*/|"(?:\\.|[^"\\])*"|[A-Za-z_][A-Za-z_0-9]*|\S')
EVIDENCE_LABELS = {
    "reach": "到達",
    "quint": "Quint の変異検出",
    "rust": "Rust の変異拒否",
    "before_fix": "修正前の失敗",
}


@dataclass(frozen=True)
class Target:
    issue: int
    behavior: str
    spec: str
    module: str
    replay: str
    run: str | None = None
    tracking_issue: int | None = None
    evidence: dict = field(default_factory=dict)

    def describe(self, name):
        entry = self.module if self.run is None else f"{self.module}::{self.run}"
        detail = f"`{name}` (#{self.issue}) `{self.spec}` / `{entry}`。{self.behavior}"
        if self.tracking_issue is not None:
            detail += f"。追跡 [#{self.tracking_issue}]({ISSUES}/{self.tracking_issue})"
        return detail


def module_runs(source, module):
    """Find run declarations in the named module's body, ignoring comments and strings."""
    tokens = [token for token in TOKENS.findall(source) if not token.startswith(("//", "/*", '"'))]
    depth = 0
    module_name = None
    runs = None
    for token, following, after in zip(tokens, tokens[1:], tokens[2:]):
        if token == "{":
            depth += 1
        elif token == "}":
            depth -= 1
        elif depth == 0 and token == "module" and after == "{":
            module_name = following
            if module_name == module:
                runs = set()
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


def replay_gap(root, replays, spec, replay_id, fixture_key):
    if spec not in replays:
        return "対応表に仕様の登録がない"
    replay = replays[spec].get(replay_id)
    if replay is None:
        return f"対応表に再生 ID `{replay_id}` がない"
    tests = parse_rust_tests(root / replay["source"])
    if tests is None or not any(replay["test"] == test.name or replay["test"].endswith(f"::{test.name}") for test in tests):
        return f"`{replay['source']}` の `#[test]` に `{replay['test']}` が見つからない"
    if "fixture" in replay:
        fixture = root / replay["fixture"]
        if not fixture_key:
            return f"`{replay['fixture']}` の fixture キーがない"
        if not fixture.is_file() or fixture_key not in read_json(fixture):
            return f"`{replay['fixture']}` に `{fixture_key}` の fixture がない"
    return None


def has_text(row, *keys):
    return all(isinstance(row.get(key), str) and row[key].strip() for key in keys)


def seed_recorded(record):
    return has_text(record, "seed") and all(type(record.get(key)) is int and record[key] > 0 for key in ("samples", "steps"))


def reach_gap(target, record, replay):
    if not has_text(target.evidence, "operation", "observation"):
        return "操作か照合する状態・出力が未記録"
    if not has_text(record, "detail", "url"):
        return "経路に到達した記録がない"
    if target.run is None and not (seed_recorded(record) or (replay.get("fixture") and has_text(record, "fixture_key"))):
        return "乱択の seed、試行数、最大ステップ数か固定トレースがない"
    return None


def proof_gap(name, runs, kind, record):
    if not has_text(record, "target", "detail", "url"):
        return "対象 ID、観測した差、記録へのリンクが必要"
    if record["target"] != name:
        return f"対象 `{record['target']}` の証跡"
    if kind == "quint":
        if not has_text(record, "invariant") or not (record.get("run") in runs or seed_recorded(record)):
            return "破れた不変条件と、検出した run か乱択の再現条件が必要"
    elif kind == "rust":
        if not has_text(record, "replay"):
            return "変異を退ける Rust の再生 ID がない"
    elif not has_text(record, "commit") or not re.fullmatch(r"[0-9a-f]{40}", record["commit"]):
        return "修正前の実装を実行したコミットが必要"
    return None


def mutant_replay_gap(root, replays, spec, record):
    replay_id, key = record["replay"], record.get("fixture_key")
    replay = replays.get(spec, {}).get(replay_id, {})
    if key and not replay.get("fixture"):
        return "変異トレースの fixture が対応表にない"
    return replay_gap(root, replays, spec, replay_id, key)


def evidence_rows(target, record_gaps):
    evidence = target.evidence
    lines = [f"{label} `{evidence[key]}`" for key, label in (("operation", "操作"), ("observation", "観測結果"))
             if has_text(evidence, key)]
    for kind, label in EVIDENCE_LABELS.items():
        record = evidence.get(kind, {})
        gap = record_gaps[kind]
        pending = evidence.get("pending", {}).get(kind)
        if gap is not None:
            state = "未測" if kind == "before_fix" and not record and pending else "未充足"
            lines.append(f"{label}（{state}）{gap}" + (f"。{pending}" if pending else ""))
        else:
            lines.append(f"{label}（記録あり）{record['detail']}。 [証跡]({record['url']})")
    return "\n".join(f"  - {line}" for line in lines)


def target_gap(root, specs, replays, target):
    if target.spec not in specs:
        return "期待する .qnt の欠落", "仕様がない", set()
    runs = module_runs(specs[target.spec].read_text(encoding="utf-8"), target.module)
    if runs is None or (target.run is not None and target.run not in runs):
        return "期待する run の欠落", "対象のモジュールか run がない", runs or set()
    key = target.run or target.evidence.get("reach", {}).get("fixture_key")
    gap = replay_gap(root, replays, target.spec, target.replay, key)
    return "再生の欠け", gap, runs


def target_sections(root, specs, replays, targets):
    sections = {"期待する .qnt の欠落": [], "期待する run の欠落": [], "再生の欠け": [], "照合済みの対象": []}
    sections["対象ごとの到達と負の対照"] = []
    for name, value in sorted(targets.items()):
        target = Target(**value)
        detail = target.describe(name)
        section, gap, runs = target_gap(root, specs, replays, target)
        sections[section if gap else "照合済みの対象"].append(f"{detail}。{gap}" if gap else detail)
        reach = target.evidence.get("reach", {})
        replay = replays.get(target.spec, {}).get(target.replay, {})
        gaps = {"reach": gap or reach_gap(target, reach, replay)}
        for kind in ("quint", "rust", "before_fix"):
            record = target.evidence.get(kind, {})
            gaps[kind] = proof_gap(name, runs, kind, record) if record else "記録がない"
        if gaps["rust"] is None:
            gaps["rust"] = mutant_replay_gap(root, replays, target.spec, target.evidence["rust"])
        sections["対象ごとの到達と負の対照"].append(f"{detail}\n{evidence_rows(target, gaps)}")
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
