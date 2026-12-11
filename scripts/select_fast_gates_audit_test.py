#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Verify GATE_INPUTS covers every file the fast-gate commands open (#2428).

select_fast_gates_closure_test.py checks that a change to code this test reads selects it.
"""

from __future__ import annotations

import importlib.util
import os
import subprocess
import sys
import tempfile
import unittest
from collections.abc import Callable
from fnmatch import fnmatchcase
from pathlib import Path

SCRIPTS = Path(__file__).resolve().parent
REPO = SCRIPTS.parent
sys.path.insert(0, str(SCRIPTS))

from select_fast_gates import (  # noqa: E402
    GATE_INPUTS,
    LEDGER_NODES,
    ledger_path_matcher,
    ledger_registered_inputs,
)

AUDIT_HOOK_SOURCE = """import os, sys
from pathlib import Path

log_path = os.environ.get("FAST_GATE_AUDIT_LOG")
repo = Path(os.environ.get("FAST_GATE_AUDIT_REPO", ".")).resolve()
if log_path:
    seen = set()
    def _hook(event, args):
        if event == "open" and isinstance(args[0], (str, bytes, os.PathLike)):
            try:
                rel = Path(os.fsdecode(args[0])).resolve().relative_to(repo).as_posix()
            except Exception:
                return
            if rel not in seen:
                seen.add(rel)
                with open(log_path, "a", encoding="utf-8") as handle:
                    handle.write(rel + "\\n")
    sys.addaudithook(_hook)
"""

GATE_AUDIT_COMMANDS = (
    ("python", False, ("scripts/mbt_registry.py", "check")),
    ("python", False, ("scripts/quint_lean_inventory.py", "--check", "docs/design/quint-lean-coverage.md", "--max-p", "9")),
    ("ledger", True, ("ledger/tools/pekko_baseline.py", "check-ledger", "--ledger", "ledger/nodes.yaml")),
    ("ledger", False, ("ledger/tools/pekko_baseline.py", "check-refs")),
    ("ledger", True, ("ledger/tools/relocate_nodes.py", "check")),
    ("ledger", True, ("ledger/tools/report_ledger_1to1.py", "check")),
    ("ledger", False, ("ledger/tools/spec_port_gaps_guard.py",)),
    ("ledger", True, ("scripts/check_pekko_differences.py",)),
    ("hygiene", False, ("scripts/check_src_hygiene.py",)),
    ("hygiene", False, ("scripts/check_ignored_tests.py",)),
    ("hygiene", False, ("scripts/check_typed_actor_context_tests.py",)),
    ("hygiene", False, ("scripts/check_direct_spin_mutex.py",)),
)


def uncovered_paths(
    gate: str,
    opened: list[str],
    gate_inputs: dict[str, tuple[str, ...]] = GATE_INPUTS,
    ledger_matcher: Callable[[str], bool] | None = None,
) -> list[str]:
    """Return opened repo paths that neither GATE_INPUTS[gate] nor dynamic ledger matching covers."""
    return sorted({
        path for path in opened
        if not path.startswith((".git/", "pekko/"))
        and "/__pycache__/" not in f"/{path}"
        and not any(fnmatchcase(path, pattern) for pattern in gate_inputs[gate])
        and not (gate == "ledger" and ledger_matcher is not None and ledger_matcher(path))
    })


class FastGateInputsAuditTest(unittest.TestCase):
    def test_gate_commands_opened_files_are_covered_by_gate_inputs(self) -> None:
        has_yaml = importlib.util.find_spec("yaml") is not None
        ledger_matcher = ledger_path_matcher(REPO / LEDGER_NODES)
        with tempfile.TemporaryDirectory() as tmp:
            hook_dir = Path(tmp)
            (hook_dir / "sitecustomize.py").write_text(AUDIT_HOOK_SOURCE, encoding="utf-8")
            base_pypath = os.environ.get("PYTHONPATH", "")
            pypath = f"{hook_dir}{os.pathsep}{base_pypath}" if base_pypath else str(hook_dir)
            for gate, needs_yaml, argv in GATE_AUDIT_COMMANDS:
                with self.subTest(gate=gate, command=" ".join(argv)):
                    log_file = hook_dir / "opened.log"
                    log_file.unlink(missing_ok=True)
                    cmd = (
                        ["uv", "run", "--with", "pyyaml", "python3", *argv]
                        if needs_yaml and not has_yaml
                        else [sys.executable, *argv]
                    )
                    env = {
                        **os.environ,
                        "PYTHONPATH": pypath,
                        "FAST_GATE_AUDIT_LOG": str(log_file),
                        "FAST_GATE_AUDIT_REPO": str(REPO),
                    }
                    result = subprocess.run(cmd, cwd=REPO, env=env, capture_output=True, text=True, timeout=60)
                    self.assertEqual(result.returncode, 0, result.stderr)
                    opened = log_file.read_text(encoding="utf-8").splitlines() if log_file.exists() else []
                    uncovered = uncovered_paths(gate, opened, ledger_matcher=ledger_matcher)
                    self.assertEqual(
                        uncovered, [],
                        f"{' '.join(argv)} opened files missing from GATE_INPUTS[{gate!r}]: {uncovered[:10]}",
                    )

    def test_ledger_registered_inputs_matches_pyyaml(self) -> None:
        import yaml

        doc = yaml.safe_load((REPO / LEDGER_NODES).read_text(encoding="utf-8"))
        yaml_exact: set[str] = set()
        yaml_src_globs: set[str] = set()
        for node in doc["nodes"]:
            rust = node.get("rust") or {}
            if isinstance(rust, dict):
                test_file = rust.get("test_file")
                if isinstance(test_file, str) and test_file:
                    yaml_exact.add(test_file)
                for entry in rust.get("cases_outside_test_file") or []:
                    if isinstance(entry, dict) and isinstance(entry.get("file"), str) and entry["file"]:
                        yaml_exact.add(entry["file"])
                        if "/src/" in entry["file"]:
                            yaml_src_globs.add(f"{entry['file'].split('/src/', 1)[0]}/src/*.rs")
            cases = node.get("cases") or {}
            if isinstance(cases, dict):
                for entry in cases.get("carried") or []:
                    if isinstance(entry, dict) and isinstance(entry.get("rust_test"), str) and entry["rust_test"]:
                        yaml_exact.add(entry["rust_test"])
        exact, src_globs = ledger_registered_inputs(REPO / LEDGER_NODES)
        self.assertEqual(exact, yaml_exact)
        self.assertEqual(src_globs, tuple(sorted(yaml_src_globs)))

    def test_negative_control_rejects_missing_dynamic_ledger_matcher(self) -> None:
        exact, _ = ledger_registered_inputs(REPO / LEDGER_NODES)
        sample = min(exact)
        self.assertEqual(
            uncovered_paths("ledger", [sample], ledger_matcher=None),
            [sample],
            "broken configuration without dynamic ledger_matcher must report registered crate files as uncovered",
        )
        self.assertEqual(
            uncovered_paths("ledger", [sample], ledger_matcher=ledger_path_matcher(REPO / LEDGER_NODES)),
            [],
        )


if __name__ == "__main__":
    unittest.main()
