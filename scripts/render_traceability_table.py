#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Prototype generator for bidirectional SRS/EARS/Gherkin/Quint/MBT/Pekko traceability tables.

This script only renders Markdown tables from `specs/requirements/<domain>/`.
It is not the CI verifier (which is owned separately).
"""

from __future__ import annotations

import argparse
import re
import sys
from collections import defaultdict
from pathlib import Path
from typing import Any

import yaml

REPO_ROOT = Path(__file__).resolve().parents[1]
SCENARIO_TAG_RE = re.compile(r"@(SCN-[A-Z0-9]+-\d+)")
EARS_TAG_RE = re.compile(r"@(EARS-[A-Z0-9]+-\d+)")
STATUS_TAG_RE = re.compile(r"@status:([a-z-]+)")


def load_yaml(path: Path) -> dict[str, Any]:
    with path.open("r", encoding="utf-8") as fh:
        data = yaml.safe_load(fh)
    if not isinstance(data, dict):
        raise ValueError(f"Expected mapping in {path}")
    return data


def parse_feature_scenarios(feature_path: Path) -> dict[str, dict[str, Any]]:
    scenarios: dict[str, dict[str, Any]] = {}
    pending_tags: list[str] = []
    for raw_line in feature_path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#"):
            continue
        if line.startswith("@"):
            pending_tags.extend(line.split())
            continue
        if line.startswith("シナリオ:") or line.startswith("Scenario:"):
            title = line.split(":", 1)[1].strip()
            tag_blob = " ".join(pending_tags)
            scn_match = SCENARIO_TAG_RE.search(tag_blob)
            if scn_match:
                scn_id = scn_match.group(1)
                status_match = STATUS_TAG_RE.search(tag_blob)
                scenarios[scn_id] = {
                    "title": title,
                    "ears_tags": EARS_TAG_RE.findall(tag_blob),
                    "status": status_match.group(1) if status_match else "unknown",
                    "negative_control": "@negative-control" in pending_tags,
                }
            pending_tags = []
    return scenarios


def parse_quint_symbols(qnt_path: Path) -> dict[str, list[str]]:
    text = qnt_path.read_text(encoding="utf-8")
    actions = re.findall(r"^\s*action\s+([A-Za-z_][A-Za-z0-9_]*)\b", text, re.MULTILINE)
    runs = re.findall(r"^\s*run\s+([A-Za-z_][A-Za-z0-9_]*)\s*=", text, re.MULTILINE)
    inv_block = re.search(r"val\s+invariant\s*=\s*and\s*\{([^}]*)\}", text, re.DOTALL)
    invariants: list[str] = []
    if inv_block:
        invariants = [
            item.strip()
            for item in inv_block.group(1).replace("\n", ",").split(",")
            if item.strip() and not item.strip().startswith("//")
        ]
    return {"actions": actions, "invariants": invariants, "runs": runs}


def fmt_code_list(items: list[str]) -> str:
    if not items:
        return "—"
    return "<br>".join(f"`{item}`" for item in items)


def build_reverse_maps(
    scenario_links: list[dict[str, Any]],
    ears_by_id: dict[str, dict[str, Any]],
) -> tuple[dict[str, list[str]], dict[str, list[str]], dict[str, list[str]], dict[str, list[str]]]:
    run_to_scns: dict[str, list[str]] = defaultdict(list)
    inv_to_scns: dict[str, list[str]] = defaultdict(list)
    act_to_scns: dict[str, list[str]] = defaultdict(list)
    pekko_to_refs: dict[str, list[str]] = defaultdict(list)

    for link in scenario_links:
        scn_id = link["scenario_id"]
        for run_name in link.get("quint_runs", []):
            run_to_scns[run_name].append(scn_id)
        for inv_name in link.get("quint_invariants", []):
            inv_to_scns[inv_name].append(scn_id)
        for act_name in link.get("quint_actions", []):
            act_to_scns[act_name].append(scn_id)
        for src in link.get("pekko_sources", []):
            if scn_id not in pekko_to_refs[src]:
                pekko_to_refs[src].append(scn_id)

    for ears_id, item in ears_by_id.items():
        for src in item.get("sources", []):
            if ears_id not in pekko_to_refs[src]:
                pekko_to_refs[src].append(ears_id)

    return run_to_scns, inv_to_scns, act_to_scns, pekko_to_refs


def render_forward_section(
    srs_by_id: dict[str, dict[str, Any]],
    ears_by_id: dict[str, dict[str, Any]],
    feature_scns: dict[str, dict[str, Any]],
    scenario_links: list[dict[str, Any]],
) -> list[str]:
    lines = [
        "## 1. 正方向トレーサビリティ（SRS → EARS → Gherkin → Quint → MBT / Rust 試験 → 原典）",
        "",
        "| SRS | EARS | Gherkin シナリオ | Quint（run / invariant / action） | MBT / Rust 試験 | 原典 Pekko v2.0.0 |",
        "|---|---|---|---|---|---|",
    ]
    for link in scenario_links:
        scn_id = link["scenario_id"]
        scn_meta = feature_scns.get(scn_id, {})
        ears_ids = link.get("ears_ids", [])
        srs_ids = sorted({ears_by_id[eid]["parent"] for eid in ears_ids if eid in ears_by_id})
        srs_col = "<br>".join(f"`{sid}` {srs_by_id[sid]['title']}" for sid in srs_ids if sid in srs_by_id)
        ears_col = fmt_code_list(ears_ids)
        scn_title = scn_meta.get("title", "")
        scn_col = f"`{scn_id}` {scn_title}" if scn_title else f"`{scn_id}`"
        qnt_parts = [
            f"run: {', '.join(f'`{r}`' for r in link.get('quint_runs', [])) or '—'}",
            f"inv: {', '.join(f'`{i}`' for i in link.get('quint_invariants', [])) or '—'}",
            f"act: {', '.join(f'`{a}`' for a in link.get('quint_actions', [])) or '—'}",
        ]
        mbt_items = [entry["file"] for entry in link.get("mbt_replays", [])]
        rust_items = link.get("rust_tests", [])
        test_parts: list[str] = []
        if mbt_items:
            test_parts.append("MBT: " + ", ".join(f"`{m}`" for m in mbt_items))
        elif link.get("mbt_excluded_reason"):
            test_parts.append(f"MBT 対象外: {link['mbt_excluded_reason']}")
        if rust_items:
            test_parts.append("Rust: " + ", ".join(f"`{t}`" for t in rust_items))
        test_col = "<br>".join(test_parts) if test_parts else "—"
        pekko_col = fmt_code_list(link.get("pekko_sources", []))
        lines.append(f"| {srs_col} | {ears_col} | {scn_col} | {'<br>'.join(qnt_parts)} | {test_col} | {pekko_col} |")
    return lines


def render_reverse_quint_section(
    qnt_symbols: dict[str, list[str]],
    internal_actions: set[str],
    run_to_scns: dict[str, list[str]],
    inv_to_scns: dict[str, list[str]],
    act_to_scns: dict[str, list[str]],
    scn_to_link: dict[str, dict[str, Any]],
    ears_by_id: dict[str, dict[str, Any]],
) -> tuple[list[str], list[str]]:
    lines = [
        "",
        "## 2. 逆方向トレーサビリティ（Quint → Gherkin → EARS → SRS）",
        "",
        "| 種別 | Quint シンボル | Gherkin シナリオ | EARS | SRS |",
        "|---|---|---|---|---|",
    ]
    unlinked: list[str] = []

    def append_rows(kind: str, names: list[str], mapping: dict[str, list[str]]) -> None:
        for name in names:
            scns = mapping.get(name, [])
            if not scns:
                unlinked.append(f"{kind}:{name}")
                lines.append(f"| {kind} | `{name}` | **未接続** | — | — |")
                continue
            ears_ids = sorted({eid for s in scns for eid in scn_to_link[s].get("ears_ids", [])})
            srs_ids = sorted({ears_by_id[eid]["parent"] for eid in ears_ids if eid in ears_by_id})
            lines.append(
                f"| {kind} | `{name}` | {fmt_code_list(scns)} | {fmt_code_list(ears_ids)} | {fmt_code_list(srs_ids)} |"
            )

    domain_actions = [a for a in qnt_symbols["actions"] if a not in internal_actions]
    append_rows("invariant", qnt_symbols["invariants"], inv_to_scns)
    append_rows("action", domain_actions, act_to_scns)
    append_rows("run", qnt_symbols["runs"], run_to_scns)
    return lines, unlinked


def render_reverse_pekko_section(
    pekko_to_refs: dict[str, list[str]],
    gaps: list[dict[str, Any]],
) -> list[str]:
    gap_by_src: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for gap in gaps:
        gap_by_src[gap["pekko_source"]].append(gap)

    all_sources = sorted(set(pekko_to_refs.keys()) | set(gap_by_src.keys()))
    lines = [
        "",
        "## 3. 逆方向トレーサビリティ（原典 Pekko v2.0.0 → 要求・シナリオ・ギャップ）",
        "",
        "| 原典 Pekko v2.0.0 (`file:line`) | 紐づく EARS / シナリオ | ギャップ記録 |",
        "|---|---|---|",
    ]
    for src in all_sources:
        refs = fmt_code_list(sorted(pekko_to_refs.get(src, [])))
        gap_entries = gap_by_src.get(src, [])
        gap_col = (
            "<br>".join(
                f"`{g['id']}` ({g['gap_kind']}" + (f", {g['issue']}" if g.get("issue") else "") + ")"
                for g in gap_entries
            )
            if gap_entries
            else "—"
        )
        lines.append(f"| `{src}` | {refs} | {gap_col} |")
    return lines


def render_gaps_section(gaps: list[dict[str, Any]]) -> list[str]:
    lines = [
        "",
        "## 4. 原典 Spec ギャップ一覧（Quint に無い・不変条件に漏れがある候補）",
        "",
        "| GAP ID | 親 SRS | 種別 | 原典 Pekko v2.0.0 | Rust 試験 | 別仕様 / issue | 要点 |",
        "|---|---|---|---|---|---|---|",
    ]
    for gap in gaps:
        ref_parts = [p for p in [gap.get("other_spec"), gap.get("issue")] if p]
        ref_col = "<br>".join(f"`{p}`" for p in ref_parts) if ref_parts else "—"
        lines.append(
            f"| `{gap['id']}` | `{gap['parent_srs']}` | `{gap['gap_kind']}` | `{gap['pekko_source']}` "
            f"| `{gap['rust_test']}` | {ref_col} | {gap['note']} |"
        )
    return lines


def render_domain(domain_dir: Path) -> str:
    srs_doc = load_yaml(domain_dir / "srs.yaml")
    ears_doc = load_yaml(domain_dir / "ears.yaml")
    links_doc = load_yaml(domain_dir / "links.yaml")
    feature_scns = parse_feature_scenarios(domain_dir / "scenarios.feature")

    qnt_path = REPO_ROOT / links_doc["quint_spec"]["path"]
    qnt_symbols = parse_quint_symbols(qnt_path)
    internal_actions = set(links_doc["quint_spec"].get("model_internal_actions", []))

    srs_by_id = {item["id"]: item for item in srs_doc["requirements"]}
    ears_by_id = {item["id"]: item for item in ears_doc["requirements"]}
    scenario_links = links_doc["scenario_links"]
    scn_to_link = {item["scenario_id"]: item for item in scenario_links}
    gaps = links_doc.get("pekko_spec_gaps", [])

    run_to_scns, inv_to_scns, act_to_scns, pekko_to_refs = build_reverse_maps(scenario_links, ears_by_id)

    forward_lines = render_forward_section(srs_by_id, ears_by_id, feature_scns, scenario_links)
    rev_qnt_lines, unlinked_qnt = render_reverse_quint_section(
        qnt_symbols,
        internal_actions,
        run_to_scns,
        inv_to_scns,
        act_to_scns,
        scn_to_link,
        ears_by_id,
    )
    rev_pekko_lines = render_reverse_pekko_section(pekko_to_refs, gaps)
    gap_lines = render_gaps_section(gaps)

    domain_actions_count = len([a for a in qnt_symbols["actions"] if a not in internal_actions])
    header = [
        f"# トレーサビリティ表（生成物：{links_doc['domain']}）",
        "",
        f"- 対象仕様: `{links_doc['quint_spec']['path']}`（原典 Pekko `{links_doc['pekko_ref']}` / `{links_doc['pekko_commit']}`）",
        "- 生成コマンド: `uv run --with pyyaml python3 scripts/render_traceability_table.py --domain "
        f"{links_doc['domain']}`",
        "",
        "## サマリ",
        "",
        "| 項目 | 件数 |",
        "|---|---:|",
        f"| SRS | {len(srs_by_id)} |",
        f"| EARS | {len(ears_by_id)} |",
        f"| Gherkin シナリオ | {len(feature_scns)} |",
        f"| Quint 不変条件（`invariant` 構成要素） | {len(qnt_symbols['invariants'])} |",
        f"| Quint ドメイン action（内部補助除く） | {domain_actions_count} |",
        f"| Quint run（正の証人＋負の対照） | {len(qnt_symbols['runs'])} |",
        f"| 要求へさかのぼれない Quint 定義 | {len(unlinked_qnt)} |",
        f"| 原典 Spec ギャップ（`pekko_spec_gaps`） | {len(gaps)} |",
        "",
    ]
    return "\n".join(header + forward_lines + rev_qnt_lines + rev_pekko_lines + gap_lines) + "\n"


def main() -> int:
    parser = argparse.ArgumentParser(description="Render bidirectional traceability Markdown tables.")
    parser.add_argument("--domain", default="death_watch", help="Domain directory under specs/requirements/")
    parser.add_argument("--output", type=Path, default=None, help="Optional output Markdown file path")
    args = parser.parse_args()

    domain_dir = REPO_ROOT / "specs" / "requirements" / args.domain
    rendered = render_domain(domain_dir)
    if args.output is not None:
        args.output.write_text(rendered, encoding="utf-8")
    else:
        sys.stdout.write(rendered)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
