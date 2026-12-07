"""Tests of tools/lean/scripts/build.sh and check_guard_imports.py (#1697).

build.sh runs from a copy in a scratch tools/lean, with fake `lake`, `heavy-queue` and `sysctl`
first on PATH, so no test builds Lean or reads the machine's load.
"""
import fcntl
import json
import os
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

SCRIPTS = Path(__file__).resolve().parent
sys.path.insert(0, str(SCRIPTS))
import check_guard_imports  # noqa: E402

RECORDER = """#!/bin/sh
{{ echo "{name} $*"; echo "single=${{FRAKTOR_LEAN_SINGLE_FILE:-}}"; }} >> "{log}"
"""


class BuildScriptTest(unittest.TestCase):
    def setUp(self):
        self.root = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.root)
        self.lean = self.root / "lean"
        (self.lean / "scripts").mkdir(parents=True)
        shutil.copy(SCRIPTS / "build.sh", self.lean / "scripts" / "build.sh")
        (self.lean / "Proof.lean").write_text("theorem t : True := trivial\n")
        self.bin = self.root / "bin"
        self.bin.mkdir()
        self.log = self.root / "calls.log"
        for name in ("lake", "heavy-queue"):
            self.fake(name, RECORDER.format(name=name, log=self.log))
        self.load(1.0)
        self.queue = self.root / "queue"
        self.queue.mkdir()

    def fake(self, name, body):
        path = self.bin / name
        path.write_text(body)
        path.chmod(0o755)

    def load(self, five_minutes):
        self.fake("sysctl", f'#!/bin/sh\necho "{{ 1.00 {five_minutes} 3.00 }}"\n')

    def build(self, *args, env=None):
        environ = {k: v for k, v in os.environ.items()
                   if k not in ("HEAVY_QUEUE_HELD", "GITHUB_ACTIONS", "FRAKTOR_LEAN_SINGLE_FILE")}
        environ["PATH"] = f"{self.bin}:{environ['PATH']}"
        environ["HEAVY_QUEUE_DIR"] = str(self.queue)
        environ.update(env or {})
        return subprocess.run(["bash", str(self.lean / "scripts" / "build.sh"), *args],
                              env=environ, capture_output=True, text=True)

    def calls(self):
        return self.log.read_text().splitlines() if self.log.exists() else []

    def ticket(self, started=True):
        ticket = self.root / "1-1.ticket"
        ticket.write_text("{}")
        if started:
            Path(f"{ticket}.started").write_text("")
        return str(ticket)

    def test_lake_outside_a_ticket_goes_through_heavy_queue(self):
        self.assertEqual(self.build("lake", "build", "RoundUp").returncode, 0)
        self.assertEqual(self.calls()[0], "heavy-queue run -- lake build RoundUp")

    def test_lake_inside_a_ticket_runs_as_it_is(self):
        self.assertEqual(self.build("lake", "build", env={"HEAVY_QUEUE_HELD": self.ticket()}).returncode, 0)
        self.assertEqual(self.calls()[0], "lake build")

    def test_a_ticket_not_started_does_not_count(self):
        self.build("lake", "build", env={"HEAVY_QUEUE_HELD": self.ticket(started=False)})
        self.assertTrue(self.calls()[0].startswith("heavy-queue run --"))

    def test_a_named_ticket_that_does_not_exist_does_not_count(self):
        self.build("lake", "build", env={"HEAVY_QUEUE_HELD": str(self.root / "gone.ticket")})
        self.assertTrue(self.calls()[0].startswith("heavy-queue run --"))

    def test_github_actions_runs_as_it_is(self):
        self.build("lake", "build", env={"GITHUB_ACTIONS": "true"})
        self.assertEqual(self.calls()[0], "lake build")

    def test_single_file_stops_at_a_load_of_35_or_more(self):
        for load in ("35.00", "54.12"):
            self.load(load)
            result = self.build("single-file", str(self.lean / "Proof.lean"))
            self.assertEqual(result.returncode, 1)
            self.assertIn(f"load average が {load}", result.stderr)
            self.assertEqual(self.calls(), [])

    def test_single_file_runs_below_35_without_the_queue(self):
        self.load("34.99")
        result = self.build("single-file", str(self.lean / "Proof.lean"))
        self.assertEqual(result.returncode, 0, result.stderr)
        lake, single = self.calls()[:2]
        self.assertEqual(lake, f"lake env lean {self.lean.resolve() / 'Proof.lean'}")
        self.assertEqual(single, f"single={self.lean.resolve() / '.lake' / 'single-file.lock'}")

    def test_single_file_returns_the_exit_of_lean(self):
        self.fake("lake", "#!/bin/sh\nexit 3\n")
        self.assertEqual(self.build("single-file", str(self.lean / "Proof.lean")).returncode, 3)

    def queued_ticket(self, exclusive, started):
        ticket = self.queue / f"{len(list(self.queue.iterdir())) + 1:020d}-7.ticket"
        ticket.write_text(json.dumps({"pid": 7, "exclusive": exclusive}))
        if started:
            Path(f"{ticket}.started").write_text("")

    def test_single_file_stops_while_an_exclusive_ticket_runs(self):
        self.queued_ticket(exclusive=True, started=True)
        result = self.build("single-file", str(self.lean / "Proof.lean"))
        self.assertEqual(result.returncode, 1)
        self.assertIn("--exclusive の札（pid 7", result.stderr)
        self.assertEqual(self.calls(), [])

    def test_single_file_runs_beside_a_waiting_exclusive_or_a_running_shared_ticket(self):
        self.queued_ticket(exclusive=True, started=False)
        self.queued_ticket(exclusive=False, started=True)
        self.assertEqual(self.build("single-file", str(self.lean / "Proof.lean")).returncode, 0)

    def test_single_file_takes_one_file(self):
        result = self.build("single-file", str(self.lean / "Proof.lean"), str(self.lean / "Proof.lean"))
        self.assertEqual(result.returncode, 2)
        self.assertEqual(self.calls(), [])

    def test_single_file_runs_one_at_a_time(self):
        lock = self.lean / ".lake" / "single-file.lock"
        lock.parent.mkdir(parents=True)
        with lock.open("w") as held:
            fcntl.flock(held, fcntl.LOCK_EX)
            held.write("4242")
            held.flush()
            result = self.build("single-file", str(self.lean / "Proof.lean"))
        self.assertEqual(result.returncode, 1)
        self.assertIn("pid 4242", result.stderr)
        self.assertEqual(self.calls(), [])

    def test_a_lock_left_by_a_stopped_run_does_not_block(self):
        lock = self.lean / ".lake" / "single-file.lock"
        lock.parent.mkdir(parents=True)
        lock.write_text("4242")
        self.assertEqual(self.build("single-file", str(self.lean / "Proof.lean")).returncode, 0)

    def test_in_ticket(self):
        self.assertEqual(self.build("in-ticket").returncode, 1)
        self.assertEqual(self.build("in-ticket", env={"HEAVY_QUEUE_HELD": self.ticket()}).returncode, 0)


class GuardImportsTest(unittest.TestCase):
    def test_required_import(self):
        self.assertEqual(check_guard_imports.required_import("module\npublic import Aeneas\n"),
                         "public meta import HeavyQueueGuard")
        self.assertEqual(check_guard_imports.required_import("import Aeneas\n"), "import HeavyQueueGuard")
        self.assertIsNone(check_guard_imports.required_import(check_guard_imports.GENERATED + "\nmodule\n"))

    def check(self, text):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "Proofs.lean"
            path.write_text(text)
            return check_guard_imports.missing(path)

    def test_a_public_import_of_the_guard_is_not_enough_in_a_module(self):
        self.assertEqual(self.check("module\npublic import HeavyQueueGuard\n"), "public meta import HeavyQueueGuard")

    def test_comments_are_not_code(self):
        self.assertIsNone(self.check("import HeavyQueueGuard -- guard\n"))
        self.assertIsNone(self.check("module -- x\npublic meta import HeavyQueueGuard -- x\n"))
        self.assertEqual(self.check("/- import HeavyQueueGuard -/\nimport Aeneas\n"), "import HeavyQueueGuard")
        self.assertEqual(self.check("/-\nmodule\n-/\nimport Aeneas\n"), "import HeavyQueueGuard")
        self.assertIsNone(self.check("/- a /- b -/ c -/\nimport HeavyQueueGuard\n"))
        self.assertEqual(self.check("/- a /- b -/\nimport HeavyQueueGuard\n-/\n"), "import HeavyQueueGuard")

    def test_every_hand_written_file_imports_the_guard(self):
        self.assertEqual(check_guard_imports.main(), 0)


if __name__ == "__main__":
    unittest.main()
