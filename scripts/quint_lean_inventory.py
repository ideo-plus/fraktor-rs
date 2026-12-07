#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Inventory of Quint (.qnt) invariants/actions and Lean (tools/lean/) theorems.

Parses every git-tracked ``*.qnt`` file and ``tools/lean/**/*.lean`` file,
joins them with ``quint-verify/*.json``, and outputs JSON or Markdown.
With ``--check``, runs PR-scoped checking by default (or full-repo + ratchet
checking under ``--full`` or on scheduled refresh PRs).
"""

from __future__ import annotations

import argparse
import json
import os
import re
import subprocess
import sys
from dataclasses import asdict, dataclass
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from bug_pr_mbt_github import Indeterminate  # noqa: E402
from check_ignored_tests import DEFAULT_REPOSITORY  # noqa: E402
from quint_lean_coverage_check import check_coverage_doc, strip_lean_comments  # noqa: E402
from quint_lean_coverage_guard import is_refresh_pr, pull_request_context, resolve_base  # noqa: E402
from quint_lean_pr_scope import PrScopeOptions, check_pr_scope  # noqa: E402
from quint_qnt_parser import (  # noqa: E402
    ActionItem,
    InvariantItem,
    classify_actions,
    extract_module_invariants,
    parse_qnt_file,
)

ROOT = Path(__file__).resolve().parents[1]
LEAN_PREFIX = r"(?:@\[[^\]]*\]\s*)*(?:(?:private|protected|noncomputable|partial|unsafe|scoped|local)\s+)*"
LEAN_THM_RE = re.compile(rf"^\s*{LEAN_PREFIX}(theorem|lemma)\s+([A-Za-z_][\w'.]*)")


@dataclass(frozen=True)
class SpecInventory:
    path: str
    scope: str
    quint_verify: bool
    quint_verify_main: str | None
    quint_verify_invariant: str | None
    modules: tuple[str, ...]
    invariants: tuple[InvariantItem, ...]
    temporals: tuple[InvariantItem, ...]
    actions: tuple[ActionItem, ...]


@dataclass(frozen=True)
class LeanTheorem:
    path: str
    line: int
    kind: str
    name: str
    suite: str


def load_quint_verify(root: Path) -> dict[str, dict[str, object]]:
    """Load all quint-verify/*.json registrations keyed by spec path."""
    qv_dir = root / "quint-verify"
    if not qv_dir.is_dir():
        return {}
    return {
        str(data["spec"]): data
        for cfg in sorted(qv_dir.glob("*.json"))
        for data in [json.loads(cfg.read_text(encoding="utf-8"))]
    }


def git_ls_files(root: Path, pattern: str) -> list[str]:
    out = subprocess.check_output(["git", "-C", str(root), "ls-files", pattern], text=True)
    return [line for line in out.splitlines() if line]


def scan_lean_theorems(root: Path) -> list[LeanTheorem]:
    """Scan all theorem and lemma declarations under tools/lean/."""
    theorems: list[LeanTheorem] = []
    for rel in sorted(git_ls_files(root, "tools/lean/*.lean")):
        parts = Path(rel).parts
        suite = parts[2] if len(parts) > 3 else Path(rel).stem
        cleaned = strip_lean_comments((root / rel).read_text(encoding="utf-8"))
        for idx, line in enumerate(cleaned.splitlines(), 1):
            match = LEAN_THM_RE.match(line)
            if match:
                theorems.append(LeanTheorem(rel, idx, match.group(1), match.group(2), suite))
    return theorems


def build_inventory(root: Path) -> dict[str, object]:
    """Build the complete Quint + Lean inventory."""
    qv_map = load_quint_verify(root)
    specs: list[SpecInventory] = []
    for rel in sorted(git_ls_files(root, "*.qnt")):
        mods = parse_qnt_file(root / rel)
        cfg = qv_map.get(rel)
        qv_main = str(cfg["main"]) if cfg else None
        qv_inv = str(cfg["invariant"]) if cfg else None
        target_mods = [m for m in mods if m.name == qv_main] if qv_main else mods
        invs, temps, acts = [], [], []
        for mod in target_mods:
            m_invs, m_temps = extract_module_invariants(mod, qv_inv)
            invs.extend(m_invs)
            temps.extend(m_temps)
            acts.extend(classify_actions(mod))
        scope = "crates-spec" if rel.startswith("crates/") else "design-spec"
        specs.append(
            SpecInventory(
                rel,
                scope,
                cfg is not None,
                qv_main,
                qv_inv,
                tuple(m.name for m in mods),
                tuple(invs),
                tuple(temps),
                tuple(acts),
            )
        )

    lean_theorems = scan_lean_theorems(root)
    qv_specs = [s for s in specs if s.quint_verify]
    non_qv = [s for s in specs if not s.quint_verify]
    return {
        "summary": {
            "total_qnt_files": len(specs),
            "quint_verify_specs": len(qv_specs),
            "non_quint_verify_crates_specs": sum(s.scope == "crates-spec" for s in non_qv),
            "design_specs": sum(s.scope == "design-spec" for s in non_qv),
            "qv_invariants": sum(len(s.invariants) for s in qv_specs),
            "qv_temporals": sum(len(s.temporals) for s in qv_specs),
            "qv_actions_total": sum(len(s.actions) for s in qv_specs),
            "qv_actions_transition": sum(
                a.role == "transition" for s in qv_specs for a in s.actions
            ),
            "all_invariants": sum(len(s.invariants) for s in specs),
            "all_temporals": sum(len(s.temporals) for s in specs),
            "all_actions_total": sum(len(s.actions) for s in specs),
            "lean_theorems_total": len(lean_theorems),
        },
        "specs": [asdict(s) for s in specs],
        "lean_theorems": [asdict(t) for t in lean_theorems],
    }


def format_markdown(inv: dict[str, object]) -> str:
    """Render a concise Markdown inventory table from the computed data."""
    summary = inv["summary"]
    lines = [
        "# Quint / Lean Inventory (script output)",
        "",
        f"- Total `.qnt` files: {summary['total_qnt_files']} "
        f"(Quint Verify: {summary['quint_verify_specs']}, "
        f"non-QV crates: {summary['non_quint_verify_crates_specs']}, "
        f"design: {summary['design_specs']})",
        f"- Quint Verify leaf invariants: {summary['qv_invariants']} (temporals: {summary['qv_temporals']})",
        f"- Quint Verify actions: {summary['qv_actions_total']} (domain transitions: {summary['qv_actions_transition']})",
        f"- `tools/lean/` theorems & lemmas: {summary['lean_theorems_total']}",
        "",
        "| Spec | Quint Verify | Root Inv | Leaf Invs | Transitions / All Actions |",
        "|---|---|---|---:|---:|",
    ]
    for s in inv["specs"]:
        qv_str = "yes" if s["quint_verify"] else "no"
        root_inv = s["quint_verify_invariant"] or ("invariant" if s["invariants"] else "-")
        trans = sum(a["role"] == "transition" for a in s["actions"])
        lines.append(
            f"| `{s['path']}` | {qv_str} | `{root_inv}` | {len(s['invariants'])} | {trans} / {len(s['actions'])} |"
        )
    return "\n".join(lines) + "\n"


def _run_check(args: argparse.Namespace) -> int:
    event = os.environ.get("GITHUB_EVENT_NAME")
    head_ref, same_repo, pr_num, pr_text = pull_request_context(os.environ.get("GITHUB_EVENT_PATH"))
    base = resolve_base(ROOT, args.base, event) if not args.full else None
    run_full = args.full or (base is not None and is_refresh_pr(ROOT, base, event, head_ref, same_repo))
    if run_full:
        inv = build_inventory(ROOT)
        errors, warnings = check_coverage_doc(ROOT, inv, args.check, check_closed=args.check_closed)
        for warn in warnings:
            sys.stderr.write(f"WARNING: {warn}\n")
        if errors:
            for err in errors:
                sys.stderr.write(f"ERROR: {err}\n")
            return 1
        s = inv["summary"]
        sys.stdout.write(
            f"OK: {args.check} covers all {s['total_qnt_files']} .qnt files, "
            f"{s['qv_invariants']} QV invariants, {s['qv_actions_transition']} QV transitions, "
            f"and {s['lean_theorems_total']} Lean theorems.\n"
        )
        return 0
    assert base is not None
    repository = os.environ.get("GITHUB_REPOSITORY", DEFAULT_REPOSITORY)
    try:
        opts = PrScopeOptions(
            event=event,
            pr_number=pr_num,
            pr_text=pr_text,
            check_closed=args.check_closed,
            repository=repository,
        )
        errors, checked = check_pr_scope(ROOT, base, args.check, opts)
    except Indeterminate as error:
        sys.stderr.write(f"GitHub を読めない: {error}\n")
        return 2
    if errors:
        for err in errors:
            sys.stderr.write(f"ERROR: {err}\n")
        return 1
    sys.stdout.write(
        f"OK (PR scope {base[:12]}..HEAD): {checked} newly added Quint/Lean item(s) covered by table, explicit directive, or exemption.\n"
    )
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--format", choices=("json", "md"), default="md", help="Output format")
    parser.add_argument("--check", type=Path, default=None, help="Verify coverage Markdown file")
    parser.add_argument(
        "--full",
        action="store_true",
        help="Run whole-repo inventory and P-baseline ratchet check (used by scheduled refresh PRs)",
    )
    parser.add_argument("--base", default=None, help="Base commit for PR-scoped diff check")
    parser.add_argument(
        "--check-closed",
        action="store_true",
        help="Also query GitHub via gh api to fail on closed issues in P/? rows (full check)",
    )
    args = parser.parse_args(argv)
    if args.check is not None:
        return _run_check(args)
    inv = build_inventory(ROOT)
    out = json.dumps(inv, indent=2, ensure_ascii=False) + "\n" if args.format == "json" else format_markdown(inv)
    sys.stdout.write(out)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
