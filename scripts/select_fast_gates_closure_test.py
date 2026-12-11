#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Verify the fast-gate tables cover the code each gate and slow test imports (#2428).

This file has no inputs, so it runs whenever the python gate runs.
"""

from __future__ import annotations

import ast
import sys
import unittest
from fnmatch import fnmatchcase
from pathlib import Path

SCRIPTS = Path(__file__).resolve().parent
REPO = SCRIPTS.parent
sys.path.insert(0, str(SCRIPTS))

from select_fast_gates import GATE_INPUTS, PYTHON_TESTS, python_tests_for  # noqa: E402
from select_fast_gates_audit_test import GATE_AUDIT_COMMANDS  # noqa: E402

AUDIT_TEST = "scripts/select_fast_gates_audit_test.py"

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


def code_read_by(test: str) -> set[str]:
    """Python files whose change can alter the slow test's result."""
    code = local_import_closure(REPO / test)
    if test == AUDIT_TEST:
        for _, _, argv in GATE_AUDIT_COMMANDS:
            code |= local_import_closure(REPO / argv[0])
    return code


class FastGateImportClosureTest(unittest.TestCase):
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

    def test_a_change_to_code_a_slow_test_reads_runs_it(self) -> None:
        for test in PYTHON_TESTS:
            if test.inputs is None:
                continue
            with self.subTest(test=test.path):
                missed = sorted(
                    path for path in code_read_by(test.path)
                    if not any(fnmatchcase(path, pattern) for pattern in GATE_INPUTS["python"])
                    or test not in python_tests_for({path})
                )
                self.assertEqual(missed, [], f"a change to these does not run {test.path}; add them to its inputs")


if __name__ == "__main__":
    unittest.main()
