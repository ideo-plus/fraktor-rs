#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Controls for ci_apt_install.sh (#2011).

A fake apt-get stands in for `sudo apt-get`. On 2026-12-07 the step hung until
the job's limit (run 47879457358): a hang on the first `update` must end in a
bounded retry, and a single attempt (the step before #2011) must not recover.
"""

from __future__ import annotations

import os
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path

SCRIPT = Path(__file__).resolve().parent / "ci_apt_install.sh"
FAKE = """\
import sys, time
from pathlib import Path
log = Path(sys.argv[1])
args = [a for a in sys.argv[2:] if not a.startswith("-o") and "::" not in a]
calls = log.read_text().splitlines() if log.exists() else []
log.write_text("\\n".join(calls + [" ".join(args)]) + "\\n")
if args and args[0] == "update" and not any(c.startswith("update") for c in calls):
    time.sleep(30)
if "fail" in str(log):
    sys.exit(100)
"""


def run(attempts: str, seconds: str, name: str = "calls") -> tuple[int, float, list[str]]:
    with tempfile.TemporaryDirectory() as directory:
        fake = Path(directory) / "fake_apt.py"
        fake.write_text(FAKE, encoding="utf-8")
        log = Path(directory) / name
        env = {**os.environ, "APT_GET": f"{sys.executable} {fake} {log}", "APT_ATTEMPTS": attempts,
               "APT_ATTEMPT_SECONDS": seconds}
        start = time.monotonic()
        done = subprocess.run(["bash", str(SCRIPT), "qemu-user", "gcc-arm-linux-gnueabi"], env=env,
                              capture_output=True, text=True, timeout=60)
        took = time.monotonic() - start
        calls = log.read_text().splitlines() if log.exists() else []
        return done.returncode, took, calls


class BoundedRetry(unittest.TestCase):
    def test_a_hung_update_is_stopped_and_tried_again(self):
        code, took, calls = run("3", "2")
        self.assertEqual(code, 0)
        self.assertLess(took, 20)
        self.assertEqual(calls, ["update", "update", "install -y --no-install-recommends qemu-user gcc-arm-linux-gnueabi"])

    def test_before_one_unbounded_try_did_not_recover(self):
        code, _, calls = run("1", "2")
        self.assertNotEqual(code, 0)
        self.assertEqual(calls, ["update"])

    def test_a_call_that_keeps_failing_ends_after_its_attempts(self):
        code, _, calls = run("2", "5", name="fail")
        self.assertNotEqual(code, 0)
        self.assertEqual(calls[:1], ["update"])
        self.assertLessEqual(len(calls), 2)

    def test_the_workflow_installs_through_the_script(self):
        workflow = (SCRIPT.parent.parent / ".github/workflows/ci.yml").read_text(encoding="utf-8")
        job = workflow[workflow.index("  id-allocator:"):workflow.index("  execution-host-link-check:")]
        self.assertIn("bash scripts/ci_apt_install.sh gcc-arm-linux-gnueabi libc6-dev-armel-cross qemu-user", job)
        self.assertNotIn("sudo apt-get", job)


if __name__ == "__main__":
    unittest.main()
