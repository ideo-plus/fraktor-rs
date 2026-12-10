#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Check which queue scripts/check_pr.sh waits through (#1601).

check_pr.sh runs in a copy of the scripts directory, with stand-ins on PATH for
cargo, rustup and heavy-queue and in the copy for the pause guard. Each
stand-in writes its arguments to a log, so the test sees which queue the entry
hands itself to, without running any gate.
"""

from __future__ import annotations

import os
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

SCRIPTS = Path(__file__).resolve().parent
RECORD = '#!/bin/sh\nprintf "%s %s\\n" "$(basename "$0")" "$*" >> "$CHECK_PR_ENTRY_LOG"\n'
RECORD_PY = (
    "import os, sys\n"
    "with open(os.environ['CHECK_PR_ENTRY_LOG'], 'a') as log:\n"
    "    log.write(os.path.basename(sys.argv[0]) + ' ' + ' '.join(sys.argv[1:]) + '\\n')\n"
)


class CheckPrEntryTest(unittest.TestCase):
    def setUp(self) -> None:
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.repo = self.root / "repo"
        (self.repo / "scripts").mkdir(parents=True)
        shutil.copy(SCRIPTS / "check_pr.sh", self.repo / "scripts" / "check_pr.sh")
        self.write(self.repo / "scripts" / "local_rust_pause_guard.py", RECORD_PY)
        self.write(
            self.repo / "scripts" / "select_formal_targets.py",
            'import json; print(json.dumps({"kind": "none", "targets": []}))\n',
        )
        self.bin = self.root / "bin"
        self.bin.mkdir()
        self.write(self.bin / "cargo", RECORD)
        self.write(self.bin / "rustup", "#!/bin/sh\necho thumbv7em-none-eabihf\n")
        os.symlink(sys.executable, self.bin / "python3")
        self.log = self.root / "calls.log"

    @staticmethod
    def write(path: Path, text: str) -> None:
        path.write_text(text, encoding="utf-8")
        path.chmod(0o755)

    def run_entry(self, *args: str, code: int = 0, **extra: str) -> list[str]:
        env = {
            "PATH": f"{self.bin}:/usr/bin:/bin", "HOME": str(self.root),
            "CHECK_PR_ENTRY_LOG": str(self.log), **extra,
        }
        result = subprocess.run(
            ["bash", str(self.repo / "scripts" / "check_pr.sh"), *args], cwd=self.root, env=env,
            capture_output=True, text=True, timeout=30,
        )
        self.assertEqual(result.returncode, code, result.stderr)
        self.stderr = result.stderr
        return self.log.read_text(encoding="utf-8").splitlines()

    def test_the_machine_heavy_queue_runs_the_check_when_it_is_on_path(self) -> None:
        self.write(self.bin / "heavy-queue", RECORD)
        calls = self.run_entry()
        self.assertEqual(
            calls[-1],
            f"heavy-queue run -- env FRAKTOR_CHECK_PR_QUEUED=1 bash {self.repo.resolve()}/scripts/check_pr.sh --core-only",
        )

    def test_without_heavy_queue_the_check_stops_and_says_where_to_get_it(self) -> None:
        calls = self.run_entry(code=2)
        self.assertEqual([call.split(" ", 1)[0] for call in calls], ["local_rust_pause_guard.py"])
        self.assertIn("heavy-queue is not on PATH", self.stderr)
        self.assertIn("j5ik2o/heavy-queue", self.stderr)

    def test_the_remote_check_takes_the_run_when_it_is_on_path(self) -> None:
        self.write(self.bin / "heavy-queue", RECORD)
        self.write(self.bin / "heavy-queue-remote-check", RECORD)
        calls = self.run_entry("--all")
        self.assertEqual(calls[-1], f"heavy-queue-remote-check --repo {self.repo.resolve()} --core-only --all")
        self.assertNotIn("heavy-queue run", "\n".join(calls))
        self.assertNotIn("cargo", "\n".join(calls))

    def test_the_remote_check_falls_back_to_the_machine_queue_with_local_set(self) -> None:
        self.write(self.bin / "heavy-queue", RECORD)
        self.write(self.bin / "heavy-queue-remote-check", RECORD)
        calls = self.run_entry(FRAKTOR_CHECK_PR_LOCAL="1")
        self.assertEqual(
            calls[-1],
            f"heavy-queue run -- env FRAKTOR_CHECK_PR_QUEUED=1 bash {self.repo.resolve()}/scripts/check_pr.sh --core-only",
        )
        self.assertNotIn("heavy-queue-remote-check", "\n".join(calls))


class CheckPrKacheTest(unittest.TestCase):
    def setUp(self) -> None:
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.repo = self.root / "repo"
        (self.repo / "scripts").mkdir(parents=True)
        shutil.copy(SCRIPTS / "check_pr.sh", self.repo / "scripts" / "check_pr.sh")
        self.write(self.repo / "scripts" / "local_rust_pause_guard.py", "pass\n")
        self.write(self.repo / "scripts" / "select_rust_scope.py", "print('')\n")
        self.write(self.repo / "scripts" / "select_check_pr_jobs.py", "print('')\n")
        self.env_dump = self.root / "fast_gates_env.txt"
        self.write(
            self.repo / "scripts" / "check_fast_gates.sh",
            "#!/usr/bin/env bash\n"
            "printf 'RUSTC_WRAPPER=%s\\nKACHE_CONFIG=%s\\nKACHE_CACHE_DIR=%s\\n"
            "KACHE_SOCKET_PATH=%s\\nKACHE_MAX_SIZE=%s\\nKACHE_DISABLED=%s\\n' "
            '"${RUSTC_WRAPPER:-}" "${KACHE_CONFIG:-}" "${KACHE_CACHE_DIR:-}" '
            '"${KACHE_SOCKET_PATH:-}" "${KACHE_MAX_SIZE:-}" "${KACHE_DISABLED:-}" '
            f'> "{self.env_dump}"\n',
        )
        self.bin = self.root / "bin"
        self.bin.mkdir()
        self.write(self.bin / "git", "#!/bin/sh\necho deadbeef\n")
        os.symlink(sys.executable, self.bin / "python3")

    @staticmethod
    def write(path: Path, text: str) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text, encoding="utf-8")
        path.chmod(0o755)

    def install_fake_kache(self) -> Path:
        kache_dir = self.root / ".local" / "lib" / "fraktor-kache" / "v2.5.1"
        kache_bin = kache_dir / "kache"
        self.write(kache_bin, "#!/bin/sh\nexit 0\n")
        self.write(kache_dir / "kache-engine", "#!/bin/sh\nexit 0\n")
        kache_base = self.root / ".cache" / "fraktor-rs" / "kache"
        kache_base.mkdir(parents=True, exist_ok=True)
        (kache_base / "config.toml").write_text(
            f'[cache]\nlocal_store = "{kache_base / "store"}"\nlocal_max_size = "30GiB"\n',
            encoding="utf-8",
        )
        return kache_bin

    def run_core(self, **extra: str) -> dict[str, str]:
        env = {
            "PATH": f"{self.bin}:/usr/bin:/bin",
            "HOME": str(self.root),
            "FRAKTOR_CHECK_PR_QUEUED": "1",
            "FRAKTOR_CHECK_PR_LOG_DIR": str(self.root / "logs"),
            **extra,
        }
        result = subprocess.run(
            ["bash", str(self.repo / "scripts" / "check_pr.sh"), "--core-only"],
            cwd=self.repo,
            env=env,
            capture_output=True,
            text=True,
            timeout=30,
        )
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        parsed: dict[str, str] = {}
        for line in self.env_dump.read_text(encoding="utf-8").splitlines():
            key, _, value = line.partition("=")
            parsed[key] = value
        return parsed

    def test_auto_enables_local_kache_when_installed(self) -> None:
        kache_bin = self.install_fake_kache()
        observed = self.run_core()
        kache_base = self.root / ".cache" / "fraktor-rs" / "kache"
        self.assertEqual(observed["RUSTC_WRAPPER"], str(kache_bin))
        self.assertEqual(observed["KACHE_CONFIG"], str(kache_base / "config.toml"))
        self.assertEqual(observed["KACHE_CACHE_DIR"], str(kache_base / "store"))
        self.assertEqual(observed["KACHE_SOCKET_PATH"], str(kache_base / "kache.sock"))
        self.assertEqual(observed["KACHE_MAX_SIZE"], "30GiB")
        self.assertFalse((self.root / ".cargo" / "config.toml").exists())

    def test_noop_when_kache_is_not_installed(self) -> None:
        observed = self.run_core()
        self.assertEqual(observed["RUSTC_WRAPPER"], "")
        self.assertEqual(observed["KACHE_CONFIG"], "")

    def test_kache_disabled_env_unsets_rustc_wrapper(self) -> None:
        self.install_fake_kache()
        observed = self.run_core(KACHE_DISABLED="1", RUSTC_WRAPPER="/tmp/stale-wrapper")
        self.assertEqual(observed["KACHE_DISABLED"], "1")
        self.assertEqual(observed["RUSTC_WRAPPER"], "")

    def test_disable_flag_file_unsets_rustc_wrapper(self) -> None:
        self.install_fake_kache()
        flag = self.root / ".orca" / "bots" / "fraktor-ng-rs" / "state" / "kache-disabled"
        flag.parent.mkdir(parents=True, exist_ok=True)
        flag.write_text("", encoding="utf-8")
        observed = self.run_core(RUSTC_WRAPPER="/tmp/stale-wrapper")
        self.assertEqual(observed["KACHE_DISABLED"], "1")
        self.assertEqual(observed["RUSTC_WRAPPER"], "")

    def test_ci_environment_skips_local_kache_auto_enable(self) -> None:
        self.install_fake_kache()
        observed = self.run_core(CI="true")
        self.assertEqual(observed["RUSTC_WRAPPER"], "")
        observed_gha = self.run_core(GITHUB_ACTIONS="true")
        self.assertEqual(observed_gha["RUSTC_WRAPPER"], "")

    def test_preserves_existing_rustc_wrapper(self) -> None:
        self.install_fake_kache()
        observed = self.run_core(RUSTC_WRAPPER="/usr/local/bin/custom-wrapper")
        self.assertEqual(observed["RUSTC_WRAPPER"], "/usr/local/bin/custom-wrapper")

    def test_coverage_build_bypasses_kache_while_other_steps_keep_it(self) -> None:
        kache_bin = self.install_fake_kache()
        self.write(
            self.repo / "scripts" / "select_check_pr_jobs.py",
            "print('condition-one-coverage')\n",
        )
        self.write(self.repo / "scripts" / "condition_one_coverage.py", "pass\n")
        fake_binary = self.root / "fake_kernel_source_tests"
        self.write(fake_binary, "#!/bin/sh\nexit 0\n")
        coverage_env = self.root / "coverage_cargo_env.txt"
        self.write(self.bin / "rustup", "#!/bin/sh\nexit 0\n")
        self.write(self.bin / "jq", f"#!/bin/sh\nprintf '%s\\n' '{fake_binary}'\n")
        self.write(
            self.bin / "cargo",
            "#!/usr/bin/env bash\n"
            "printf 'RUSTFLAGS=%s\\nRUSTC_WRAPPER=%s\\nCARGO_BUILD_RUSTC_WRAPPER=%s\\nKACHE_DISABLED=%s\\n' "
            '"${RUSTFLAGS:-}" "${RUSTC_WRAPPER:-}" "${CARGO_BUILD_RUSTC_WRAPPER:-}" "${KACHE_DISABLED:-}" '
            f'> "{coverage_env}"\n',
        )
        observed_fast_gates = self.run_core(CARGO_BUILD_RUSTC_WRAPPER=str(kache_bin))
        self.assertEqual(observed_fast_gates["RUSTC_WRAPPER"], str(kache_bin))
        self.assertEqual(observed_fast_gates["KACHE_DISABLED"], "")
        observed_coverage: dict[str, str] = {}
        for line in coverage_env.read_text(encoding="utf-8").splitlines():
            key, _, value = line.partition("=")
            observed_coverage[key] = value
        self.assertEqual(observed_coverage["RUSTFLAGS"], "-C instrument-coverage")
        self.assertEqual(observed_coverage["RUSTC_WRAPPER"], "")
        self.assertEqual(observed_coverage["CARGO_BUILD_RUSTC_WRAPPER"], "")
        self.assertEqual(observed_coverage["KACHE_DISABLED"], "1")


if __name__ == "__main__":
    unittest.main()
