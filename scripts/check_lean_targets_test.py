#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Unit tests and negative controls for scripts/check_lean_targets.py (#2142)."""

from __future__ import annotations

import json
import shutil
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import check_lean_targets  # noqa: E402

ROOT = Path(__file__).resolve().parent.parent


def copy_minimal_repo(dst: Path) -> None:
    for rel in (
        "tools/lean/targets.json",
        "tools/lean/lakefile.lean",
        ".github/workflows/lean-verify.yml",
    ):
        src = ROOT / rel
        target = dst / rel
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(src, target)


class CheckLeanTargetsTests(unittest.TestCase):
    def test_real_repository_passes(self) -> None:
        self.assertEqual(check_lean_targets.check_all(ROOT), [])

    def test_unregistered_lake_lib_is_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            copy_minimal_repo(root)
            lakefile = root / "tools/lean/lakefile.lean"
            lakefile.write_text(lakefile.read_text(encoding="utf-8") + "\nlean_lib «UnregisteredLib» {}\n", encoding="utf-8")
            manifest = json.loads((root / "tools/lean/targets.json").read_text(encoding="utf-8"))
            errors = check_lean_targets.check_lakefile_sync(root, manifest)
            self.assertTrue(any("UnregisteredLib" in e for e in errors), errors)

    def test_pull_request_paths_filter_is_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            copy_minimal_repo(root)
            wf = root / ".github/workflows/lean-verify.yml"
            wf.write_text(
                wf.read_text(encoding="utf-8").replace(
                    "  pull_request:\n",
                    "  pull_request:\n    paths:\n      - tools/lean/**\n",
                    1,
                ),
                encoding="utf-8",
            )
            errors = check_lean_targets.check_workflow_ssot(root)
            self.assertTrue(any("paths/paths-ignore" in e for e in errors), errors)

    def test_hardcoded_start_env_is_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            copy_minimal_repo(root)
            wf = root / ".github/workflows/lean-verify.yml"
            wf.write_text(
                wf.read_text(encoding="utf-8").replace(
                    "  LEAN_DIR: tools/lean\n",
                    "  LEAN_DIR: tools/lean\n  BITS_START: crate::bits\n",
                    1,
                ),
                encoding="utf-8",
            )
            errors = check_lean_targets.check_workflow_ssot(root)
            self.assertTrue(any("BITS_START" in e for e in errors), errors)

    def test_missing_depends_on_for_cross_target_import_is_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            copy_minimal_repo(root)
            proof = root / "tools/lean/PermitAcquire/Proofs.lean"
            proof.parent.mkdir(parents=True, exist_ok=True)
            proof.write_text("import RestartHistory.Funs\n", encoding="utf-8")
            manifest = json.loads((root / "tools/lean/targets.json").read_text(encoding="utf-8"))
            for target in manifest["targets"]:
                if target["name"] == "PermitAcquire":
                    target["depends_on"] = []
            errors = check_lean_targets.check_lean_import_dependencies(root, manifest)
            self.assertTrue(any("PermitAcquire" in e and "RestartHistory" in e for e in errors), errors)

    def test_nested_lean_file_cross_target_import_is_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            copy_minimal_repo(root)
            nested = root / "tools/lean/syn-check/SynCheck/Spec.lean"
            nested.parent.mkdir(parents=True, exist_ok=True)
            nested.write_text("import RestartHistory.Funs\n", encoding="utf-8")
            manifest = json.loads((root / "tools/lean/targets.json").read_text(encoding="utf-8"))
            errors = check_lean_targets.check_lean_import_dependencies(root, manifest)
            self.assertTrue(any("SynCheck" in e and "RestartHistory" in e for e in errors), errors)

    def test_invalid_targets_json_fails(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            copy_minimal_repo(root)
            (root / "tools/lean/targets.json").write_text("{broken", encoding="utf-8")
            errors = check_lean_targets.check_all(root)
            self.assertTrue(errors)


if __name__ == "__main__":
    unittest.main()
