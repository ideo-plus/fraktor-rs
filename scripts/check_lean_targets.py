#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Check consistency between tools/lean/targets.json, tools/lean/lakefile.lean, and lean-verify.yml (#2142)."""

from __future__ import annotations

import argparse
from fnmatch import fnmatchcase
import re
import sys
from pathlib import Path

import yaml

sys.path.insert(0, str(Path(__file__).resolve().parent))
import lean_verify_ci  # noqa: E402

ROOT = Path(__file__).resolve().parent.parent
LAKEFILE_PATH = Path("tools/lean/lakefile.lean")
WORKFLOW_PATH = Path(".github/workflows/lean-verify.yml")
SHARED_LAKE_LIBS = frozenset({"HeavyQueueGuard", "CoreTime"})
FORBIDDEN_WORKFLOW_ENV = ("CHILD_SELECTION_START", "BITS_START", "LEDGER_START")
LEAN_LIB_RE = re.compile(r"\blean_lib\s+(?:«([^»]+)»|([A-Za-z_][A-Za-z0-9_]*))")
LEAN_IMPORT_RE = re.compile(r"^\s*import\s+([A-Za-z_][A-Za-z0-9_]*)", re.MULTILINE)
REQUIRED_EXTRACT_KEYS = (
    "crate_dir",
    "start_from",
    "rustc_cap_lints",
    "cargo_args",
    "llbc_name",
    "aeneas_flags",
    "generated_files",
)


def parse_lake_libs(text: str) -> set[str]:
    return {m.group(1) or m.group(2) for m in LEAN_LIB_RE.finditer(text)}


def check_manifest_paths(root: Path, manifest: dict) -> list[str]:
    errors: list[str] = []
    for path in manifest["shared_lean_paths"]:
        if "*" not in path and not (root / path).exists():
            errors.append(f"targets.json: missing shared_lean_paths entry {path!r}")
    for target in manifest["targets"]:
        name = target["name"]
        if not target["lean_paths"]:
            errors.append(f"targets.json: target {name!r} has empty lean_paths")
        for key in ("rust_paths", "lean_paths"):
            for pattern in target[key]:
                if "*" not in pattern and not (root / pattern).exists():
                    errors.append(f"targets.json: target {name!r} missing {key} path {pattern!r}")
        axioms_file = target.get("axioms_file")
        if axioms_file is not None:
            if not isinstance(axioms_file, str) or not (root / "tools/lean" / axioms_file).is_file():
                errors.append(f"targets.json: target {name!r} missing axioms_file {axioms_file!r}")
        ext = target.get("extract")
        if ext is None:
            continue
        if not isinstance(ext, dict):
            errors.append(f"targets.json: target {name!r} extract must be an object or null")
            continue
        for key in REQUIRED_EXTRACT_KEYS:
            if key not in ext:
                errors.append(f"targets.json: target {name!r} extract missing key {key!r}")
        crate_dir = ext.get("crate_dir")
        if isinstance(crate_dir, str) and not (root / crate_dir).is_dir():
            errors.append(f"targets.json: target {name!r} missing crate_dir {crate_dir!r}")
        gen_files = ext.get("generated_files")
        if not isinstance(gen_files, list) or not gen_files:
            errors.append(f"targets.json: target {name!r} extract.generated_files must be a non-empty list")
        else:
            for entry in gen_files:
                committed = entry.get("committed") if isinstance(entry, dict) else None
                if not isinstance(committed, str) or not (root / committed).is_file():
                    errors.append(f"targets.json: target {name!r} missing committed file {committed!r}")
    return errors


def check_lakefile_sync(root: Path, manifest: dict) -> list[str]:
    lakefile = root / LAKEFILE_PATH
    if not lakefile.is_file():
        return [f"missing {LAKEFILE_PATH}"]
    lake_libs = parse_lake_libs(lakefile.read_text(encoding="utf-8")) - SHARED_LAKE_LIBS
    target_libs = {target["lake_target"] for target in manifest["targets"]}
    errors: list[str] = []
    for missing in sorted(lake_libs - target_libs):
        errors.append(f"lakefile.lean defines lean_lib {missing!r} not registered in tools/lean/targets.json")
    for extra in sorted(target_libs - lake_libs):
        errors.append(f"tools/lean/targets.json registers lake_target {extra!r} not found in lakefile.lean")
    return errors


def check_workflow_ssot(root: Path) -> list[str]:
    wf_path = root / WORKFLOW_PATH
    if not wf_path.is_file():
        return [f"missing {WORKFLOW_PATH}"]
    wf = yaml.safe_load(wf_path.read_text(encoding="utf-8")) or {}
    errors: list[str] = []
    on = wf.get(True, wf.get("on")) or {}
    if "pull_request" not in on:
        errors.append("lean-verify.yml: missing pull_request trigger")
    elif isinstance(on["pull_request"], dict) and ("paths" in on["pull_request"] or "paths-ignore" in on["pull_request"]):
        errors.append("lean-verify.yml: on.pull_request must not use paths/paths-ignore (causes required check hang)")
    if "merge_group" not in on:
        errors.append("lean-verify.yml: missing merge_group trigger")

    wf_env = wf.get("env") or {}
    for key in FORBIDDEN_WORKFLOW_ENV:
        if key in wf_env:
            errors.append(f"lean-verify.yml: hardcoded env {key!r} must live in tools/lean/targets.json only")

    jobs = wf.get("jobs") or {}
    for job_id in ("changes", "verify", "gate"):
        if job_id not in jobs:
            errors.append(f"lean-verify.yml: missing job {job_id!r}")
    if "gate" in jobs:
        gate = jobs["gate"] or {}
        if gate.get("name") != "Lean Verify Gate":
            errors.append(f"lean-verify.yml: jobs.gate.name must be 'Lean Verify Gate', got {gate.get('name')!r}")
        needs = gate.get("needs") or []
        if isinstance(needs, str):
            needs = [needs]
        if not {"changes", "verify"} <= set(needs):
            errors.append("lean-verify.yml: jobs.gate.needs must include 'changes' and 'verify'")
        if "always()" not in str(gate.get("if", "")):
            errors.append("lean-verify.yml: jobs.gate.if must include always()")
    if "changes" in jobs:
        changes_runs = "\n".join(str(s.get("run", "")) for s in (jobs["changes"] or {}).get("steps") or [])
        if "scripts/lean_verify_ci.py changes" not in changes_runs:
            errors.append("lean-verify.yml: jobs.changes must invoke scripts/lean_verify_ci.py changes")
    if "verify" in jobs:
        verify_runs = "\n".join(str(s.get("run", "")) for s in (jobs["verify"] or {}).get("steps") or [])
        for subcmd in ("extract", "diff", "sync-generated", "verify-proofs"):
            if f"scripts/lean_verify_ci.py {subcmd}" not in verify_runs:
                errors.append(f"lean-verify.yml: jobs.verify must invoke scripts/lean_verify_ci.py {subcmd}")
    return errors


def check_lean_import_dependencies(root: Path, manifest: dict) -> list[str]:
    lib_to_name = {target["lake_target"]: target["name"] for target in manifest["targets"]}
    lean_root = root / "tools/lean"
    all_lean_files = [
        (path.relative_to(root).as_posix(), path)
        for path in lean_root.rglob("*.lean")
        if path.is_file() and ".lake" not in path.parts and ".aeneas" not in path.parts
    ] if lean_root.is_dir() else []
    errors: list[str] = []
    for target in manifest["targets"]:
        name = target["name"]
        declared = set(target.get("depends_on", []))
        own_patterns = [
            pattern for pattern in target["lean_paths"]
            if pattern.startswith(f"tools/lean/{target['lake_target']}")
            or pattern.startswith("tools/lean/syn-check")
            or pattern.startswith("tools/lean/ledger-domain")
        ]
        imported_targets: set[str] = set()
        for rel, path in all_lean_files:
            if not any(fnmatchcase(rel, pattern) for pattern in own_patterns):
                continue
            for match in LEAN_IMPORT_RE.finditer(path.read_text(encoding="utf-8")):
                dep_name = lib_to_name.get(match.group(1))
                if dep_name and dep_name != name:
                    imported_targets.add(dep_name)
        for missing in sorted(imported_targets - declared):
            errors.append(f"targets.json: target {name!r} imports {missing!r} without declaring depends_on")
    return errors


def check_all(root: Path) -> list[str]:
    try:
        manifest = lean_verify_ci.load_manifest(root)
    except ValueError as exc:
        return [str(exc)]
    return [
        *check_manifest_paths(root, manifest),
        *check_lakefile_sync(root, manifest),
        *check_lean_import_dependencies(root, manifest),
        *check_workflow_ssot(root),
    ]


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python3 scripts/check_lean_targets.py", allow_abbrev=False)
    parser.add_argument("--root", type=Path, default=ROOT)
    args = parser.parse_args(argv)
    errors = check_all(args.root.resolve())
    for error in errors:
        print(error, file=sys.stderr)
    print(f"lean targets check: {len(errors)} violations")
    return 1 if errors else 0


if __name__ == "__main__":
    sys.exit(main())
