#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Exercise the Quint check script with a deterministic stand-in for Quint."""

import fcntl
import json
import os
import resource
import signal
import stat
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path

SCRIPT = Path(__file__).with_name("quint-check-specs.sh").resolve()
RUN_OPTIONS = ["--invariant=invariant", "--max-steps=20", "--max-samples=10000", "--verbosity=2", "--n-threads=1"]
MODEL = """module shared {
  var value: int
  action init = value' = 0
  action step = value' = value + 1
  val invariant = value >= 0
  run initialTest = init.expect(value == 0)
}
"""
LOG_LIMIT = 64 * 1024
MUTANTS = {
    "type error": MODEL.replace("value' = 0", "value' = true"),
    "broken invariant": MODEL.replace("value >= 0", "value == 0"),
    "bad name": MODEL.replace("initialTest", "initial"),
    "no step": MODEL.replace("value' = value + 1", "all { false, value' = value }"),
}


def fake_quint(command, *args):
    *options, spec = args
    marker = Path(spec).read_text().splitlines()[0]
    if command == "test" and marker == "module evaluator { run readyTest = true }":
        return 0
    # uutils tee splice(2)s into a non-append file at a stale offset, over a line quint wrote.
    if stat.S_ISREG(os.fstat(2).st_mode) and not fcntl.fcntl(2, fcntl.F_GETFL) & os.O_APPEND:
        sys.exit("the log that quint's stderr shares with its stdout is not opened for append")
    mode = marker.removeprefix("// ")
    print(f"stdout {command} {spec}", flush=True)
    # Node writes to a pipe without blocking, and quint's process.exit drops what the pipe has not taken yet.
    if stat.S_ISFIFO(os.fstat(1).st_mode):
        sys.stdout = open(os.devnull, "w")
    print(f"stderr {command} {spec}", file=sys.stderr, flush=True)
    if command == "typecheck":
        if mode == "barrier":
            Path(f"{Path(spec).parts[1]}.ready").touch()
            deadline = time.monotonic() + 10
            while len(list(Path.cwd().glob("*.ready"))) < 4:
                if time.monotonic() >= deadline:
                    sys.exit("four typechecks did not overlap")
                time.sleep(0.01)
        if mode == "wait for signal":
            signal.signal(signal.SIGTERM, finish_on_term)
            Path("ready").write_text(str(os.getpid()))
            signal.pause()
        if mode == "type error":
            sys.stderr.write("type error without a trailing newline")
            return 1
        return 0
    if command == "parse":
        name = "example" if mode == "bad name" else "exampleTest"
        modules = [{"name": Path(spec).stem, "declarations": [{"qualifier": "run", "name": name}]}]
        # A second parse writing the same path is a collision even if it wins the race.
        with Path(options[0].removeprefix("--out=")).open("x") as ir:
            json.dump({"modules": modules}, ir)
        return 0
    if command == "test":
        print("  1 passing")
        return 0
    if command == "run" and options == RUN_OPTIONS:
        if mode == "broken invariant":
            sys.exit("Invariant violated")
        if mode == "full log":
            # Only quint may grow the log past the limit, so the copy of its stdout is what fails.
            resource.setrlimit(resource.RLIMIT_FSIZE, (resource.RLIM_INFINITY, resource.RLIM_INFINITY))
            sys.stderr.write("x" * (2 * LOG_LIMIT))
        if mode == "truncated":
            print("[State 17]\n{\n  mode: 0,\n}", end="")
            return 0
        print(f"Trace length statistics: max={1 if mode == 'no step' else 21}, min=21")
        return 0
    sys.exit(f"unexpected Quint invocation: {command} {options}")


def full_log():
    # Writes past the limit fail with EFBIG, as on a full disk, instead of killing the writer.
    signal.signal(signal.SIGXFSZ, signal.SIG_IGN)
    resource.setrlimit(resource.RLIMIT_FSIZE, (LOG_LIMIT, resource.RLIM_INFINITY))


def finish_on_term(_signum, _frame):
    Path("terminated").touch()
    sys.exit(143)


class QuintCheckSpecsTest(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.scratch = self.root / "tmp"
        self.scratch.mkdir()
        quint = self.root / "node_modules" / ".bin" / "quint"
        quint.parent.mkdir(parents=True)
        quint.write_text(f"#!{sys.executable}\n" + Path(__file__).read_text())
        quint.chmod(0o755)
        nproc = quint.with_name("nproc")
        nproc.write_text("#!/bin/sh\necho 8\n")
        nproc.chmod(0o755)
        self.env = {
            **os.environ,
            "PATH": f"{quint.parent}{os.pathsep}{os.environ['PATH']}",
            "TMPDIR": str(self.scratch),
        }

    def spec(self, crate, mode="ok", name="shared"):
        path = Path("crates", crate, "specs", f"{name}.qnt")
        fixture = self.root / path
        fixture.parent.mkdir(parents=True)
        fixture.write_text(f"// {mode}\n{MUTANTS.get(mode, MODEL)}")
        return str(path)

    def check(self, jobs="4", preexec_fn=None):
        result = subprocess.run(
            ["bash", str(SCRIPT)], cwd=self.root, capture_output=True, text=True, timeout=45,
            env={**self.env, "QUINT_CHECK_JOBS": jobs}, preexec_fn=preexec_fn,
        )
        self.assertEqual(list(self.scratch.iterdir()), [])
        return result

    def groups(self, output):
        groups = {}
        current = None
        for line in output.splitlines():
            if line.startswith("::group::"):
                self.assertIsNone(current, line)
                current = line.removeprefix("::group::")
                self.assertNotIn(current, groups)
                groups[current] = []
            elif line == "::endgroup::":
                self.assertIsNotNone(current)
                current = None
            elif current is not None:
                groups[current].append(line)
            else:
                self.assertTrue(line.startswith("::error file="), line)
        self.assertIsNone(current)
        return groups

    def test_four_same_basename_specs_run_concurrently_with_separate_logs(self):
        specs = [self.spec(f"crate-{i}", "barrier") for i in range(4)]
        result = self.check()
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertEqual(result.stderr, "")
        groups = self.groups(result.stdout)
        self.assertEqual(list(groups), specs)
        for spec in specs:
            messages = [line for line in groups[spec] if line.startswith(("stdout ", "stderr "))]
            self.assertCountEqual(messages, [
                f"stdout typecheck {spec}", f"stderr typecheck {spec}", f"stderr parse {spec}",
                f"stdout test {spec}", f"stderr test {spec}", f"stdout run {spec}", f"stderr run {spec}",
            ])

    def test_every_failure_is_reported_and_the_remaining_spec_finishes(self):
        failures = [
            self.spec("a", "type error", "bad_type"), self.spec("b", "broken invariant", "bad_invariant"),
            self.spec("c", "bad name", "bad_run"), self.spec("d", "no step", "disabled_step"),
            self.spec("e", "truncated", "truncated_run"),
        ]
        good = self.spec("z")
        result = self.check()
        self.assertEqual(result.returncode, 1, result.stdout)
        self.assertEqual(result.stderr, "")
        groups = self.groups(result.stdout)
        self.assertEqual(list(groups), [*failures, good])
        self.assertIn("type error without a trailing newline", groups[failures[0]])
        self.assertIn("Invariant violated", groups[failures[1]])
        self.assertTrue(any("names do not end in Test" in line for line in groups[failures[2]]))
        self.assertTrue(any("no trace took a step" in line for line in groups[failures[3]]))
        self.assertTrue(groups[failures[4]][-2].endswith(
            f"}}::error file={failures[4]}::quint run printed no trace length statistics"), groups[failures[4]])
        self.assertIn("Trace length statistics: max=21, min=21", groups[good])
        self.assertEqual(result.stdout.split("::endgroup::\n")[-1].splitlines(), [
            f"::error file={spec}::quint check failed (see the group for {spec} above)" for spec in failures
        ])

    def test_a_log_that_cannot_take_the_copy_of_quint_output_fails_the_spec(self):
        spec = self.spec("a", "full log")
        result = self.check(preexec_fn=full_log)
        self.assertEqual(result.returncode, 1, result.stdout[-2000:] + result.stderr)
        groups = self.groups(result.stdout)
        self.assertNotIn(f"stdout run {spec}", groups[spec])
        self.assertEqual(result.stdout.split("::endgroup::\n")[-1].splitlines(), [
            f"::error file={spec}::quint check failed (see the group for {spec} above)"
        ])

    def test_term_stops_the_running_check_and_removes_its_work_directory(self):
        self.spec("a", "wait for signal")
        with subprocess.Popen(["bash", str(SCRIPT)], cwd=self.root, env=self.env) as script:
            worker = self.root / "ready"
            try:
                self.wait_for(worker)
                script.terminate()
                self.assertEqual(script.wait(timeout=10), 143)
                self.wait_for(self.root / "terminated")
                self.assertEqual(list(self.scratch.iterdir()), [])
            finally:
                if script.poll() is None:
                    script.kill()
                if worker.is_file() and not (self.root / "terminated").exists():
                    try:
                        os.kill(int(worker.read_text()), signal.SIGKILL)
                    except ProcessLookupError:
                        pass

    def wait_for(self, path):
        deadline = time.monotonic() + 10
        while not path.exists():
            if time.monotonic() >= deadline:
                self.fail(f"timed out waiting for {path.name}")
            time.sleep(0.01)


if __name__ == "__main__":
    if Path(sys.argv[0]).name == "quint":
        sys.exit(fake_quint(*sys.argv[1:]))
    unittest.main()
