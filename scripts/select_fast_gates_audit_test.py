#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Verify GATE_INPUTS covers every module and file fast-gate commands read (#2428)."""

from __future__ import annotations

import ast
import importlib.util
import os
import subprocess
import sys
import tempfile
import unittest
from fnmatch import fnmatchcase
from pathlib import Path

SCRIPTS = Path(__file__).resolve().parent
REPO = SCRIPTS.parent
sys.path.insert(0, str(SCRIPTS))

from select_fast_gates import GATE_INPUTS, PYTHON_TESTS  # noqa: E402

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
    ("ledger", False, ("ledger/tools/pekko_baseline.py", "check-refs")),
    ("ledger", True, ("ledger/tools/relocate_nodes.py", "check")),
    ("ledger", True, ("ledger/tools/report_ledger_1to1.py", "check")),
    ("ledger", True, ("scripts/check_pekko_differences.py",)),
    ("hygiene", False, ("scripts/check_src_hygiene.py",)),
    ("hygiene", False, ("scripts/check_ignored_tests.py",)),
    ("hygiene", False, ("scripts/check_typed_actor_context_tests.py",)),
    ("hygiene", False, ("scripts/check_direct_spin_mutex.py",)),
)

GATE_DIRECT_SCRIPTS = {
    "python": ("scripts/mbt_registry.py", "scripts/quint_lean_inventory.py"),
    "ledger": (
        "ledger/tools/pekko_baseline.py", "ledger/tools/relocate_nodes.py",
        "ledger/tools/report_ledger_1to1.py", "ledger/tools/spec_port_gaps_guard.py",
        "scripts/check_pekko_differences.py",
    ),
    "license": (
        "tools/license-headers/license_headers.py", "tools/license-headers/check_changed_origins.py",
    ),
    "hygiene": (
        "scripts/check_src_hygiene.py", "scripts/check_ignored_tests.py",
        "scripts/check_typed_actor_context_tests.py", "scripts/check_direct_spin_mutex.py",
    ),
}


def local_import_closure(start: Path) -> set[str]:
    """Return repo files imported, directly or transitively, from start's dir or scripts/."""
    seen: set[Path] = set()
    pending = [start]
    while pending:
        path = pending.pop()
        if path in seen:
            continue
        seen.add(path)
        for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
            names = [alias.name for alias in node.names] if isinstance(node, ast.Import) else (
                [node.module] if isinstance(node, ast.ImportFrom) and node.module and not node.level else []
            )
            for name in names:
                for directory in (path.parent, SCRIPTS):
                    candidate = directory / f"{name.split('.')[0]}.py"
                    if candidate.is_file():
                        pending.append(candidate)
                        break
    return {path.relative_to(REPO).as_posix() for path in seen}


class FastGateInputsAuditTest(unittest.TestCase):
    def test_gate_inputs_cover_imported_modules(self) -> None:
        for test in PYTHON_TESTS:
            with self.subTest(gate="python", script=test.path):
                for module in local_import_closure(REPO / test.path):
                    self.assertTrue(
                        any(fnmatchcase(module, pattern) for pattern in GATE_INPUTS["python"]),
                        f"{test.path} imports {module}, which GATE_INPUTS['python'] misses",
                    )
        for gate, scripts in GATE_DIRECT_SCRIPTS.items():
            for script in scripts:
                with self.subTest(gate=gate, script=script):
                    for module in local_import_closure(REPO / script):
                        self.assertTrue(
                            any(fnmatchcase(module, pattern) for pattern in GATE_INPUTS[gate]),
                            f"{script} imports {module}, which GATE_INPUTS[{gate!r}] misses",
                        )

    def test_gate_commands_opened_files_are_covered_by_gate_inputs(self) -> None:
        has_yaml = importlib.util.find_spec("yaml") is not None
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
                    uncovered = sorted({
                        path for path in opened
                        if not path.startswith((".git/", "pekko/"))
                        and "/__pycache__/" not in f"/{path}"
                        and not any(fnmatchcase(path, pattern) for pattern in GATE_INPUTS[gate])
                    })
                    self.assertEqual(
                        uncovered, [],
                        f"{' '.join(argv)} opened files missing from GATE_INPUTS[{gate!r}]: {uncovered[:10]}",
                    )


if __name__ == "__main__":
    unittest.main()
