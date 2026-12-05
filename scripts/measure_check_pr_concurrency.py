#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Start N scripts/check_pr.sh runs at once and time them until the last ends (#1317).

Each run gets its own detached worktree of REF and its own cold target/ (one
shared target/ would measure cargo's build-directory lock instead of the
machine), with the same one-line change appended to --touch so that the
scoped check_pr.sh has something to check. node_modules/ and pekko/ are linked
from this checkout and kept out of the change. Prints one JSON object: every run's
end time and exit status, the time until the last run ended, and the
1-minute load average sampled every 10 seconds. The worktrees are removed at the
end, after every process of a run still going (when the measurement is
interrupted by SIGINT or SIGTERM, which are then ignored until the teardown,
at most 60 seconds per run, is done) has ended; the process group of a run already
reaped is never signalled, since its ID may have been reused. The logs stay.
The JSON names the --env keys, not their values.

Usage:
    python3 scripts/measure_check_pr_concurrency.py --runs 10 --ref origin/main \\
        --touch crates/fraktor-actor-typed/src/lib.rs [--env FRAKTOR_CHECK_PR_SLOTS=3]
"""

from __future__ import annotations

import argparse
import json
import os
import signal
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path, PurePosixPath

REPO = Path(__file__).resolve().parent.parent
# Prepared once per checkout and only read by the gates, so every run links them.
SHARED = ("node_modules", "pekko")


def git(*args: str) -> str:
    return subprocess.run(["git", "-C", str(REPO), *args], check=True, capture_output=True, text=True).stdout


def sample_load(samples: list[tuple[float, float]], started: float, stop: threading.Event) -> None:
    while not stop.is_set():
        samples.append((round(time.monotonic() - started, 1), os.getloadavg()[0]))
        stop.wait(10)


def signal_group(process: subprocess.Popen, signum: int) -> bool:
    """Send signum to the run's process group; False once the group is gone."""
    process.poll()
    try:
        os.killpg(process.pid, signum)
    except ProcessLookupError:
        return False
    return True


def stop_group(process: subprocess.Popen) -> None:
    """End a run's whole process group: SIGTERM, then SIGKILL after 60 seconds."""
    deadline = time.monotonic() + 60
    alive = signal_group(process, signal.SIGTERM)
    while alive:
        time.sleep(0.5)
        alive = signal_group(process, signal.SIGKILL if time.monotonic() > deadline else 0)
    process.wait()


def main() -> int:
    parser = argparse.ArgumentParser(prog="python3 scripts/measure_check_pr_concurrency.py")
    parser.add_argument("--runs", type=int, required=True)
    parser.add_argument("--ref", required=True)
    parser.add_argument("--touch", required=True, help=".rs file each run appends one // comment line to")
    parser.add_argument("--env", action="append", default=[], help="KEY=VALUE for every run")
    parser.add_argument("--dir", default=tempfile.gettempdir(), help="where the worktrees go")
    parser.add_argument("--logs", help="directory for each run's output (default: logs/ beside the worktrees)")
    args = parser.parse_args()

    touch = PurePosixPath(args.touch)
    if touch.is_absolute() or ".." in touch.parts or touch.suffix != ".rs":
        parser.error("--touch は作業ツリーの中の .rs ファイルの相対パスにしてください")
    commit = git("rev-parse", "--verify", f"{args.ref}^{{commit}}").strip()
    base = Path(tempfile.mkdtemp(prefix="check-pr-measure-", dir=args.dir)).resolve()
    logs = Path(args.logs).resolve() if args.logs else base / "logs"
    logs.mkdir(parents=True, exist_ok=True)
    env = {key: value for key, value in os.environ.items() if key != "CARGO_TARGET_DIR"}
    env.update(item.split("=", 1) for item in args.env)
    excludes = base / "excludes"
    excludes.write_text("".join(f"/{shared}\n" for shared in SHARED), encoding="utf-8")
    env.update(GIT_CONFIG_COUNT="1", GIT_CONFIG_KEY_0="core.excludesFile", GIT_CONFIG_VALUE_0=str(excludes))
    worktrees = [base / f"run-{index}" for index in range(args.runs)]
    processes: list[tuple[subprocess.Popen, object]] = []
    signal.signal(signal.SIGTERM, lambda signum, _frame: sys.exit(128 + signum))
    try:
        for worktree in worktrees:
            git("worktree", "add", "--detach", "-q", str(worktree), commit)
            target = (worktree / touch).resolve()
            if not target.is_file() or not target.is_relative_to(worktree.resolve()):
                raise SystemExit(f"error: --touch {touch} は作業ツリーの中のファイルではありません")
            with target.open("a", encoding="utf-8") as touched:
                touched.write("// check_pr concurrency measurement\n")
            for shared in SHARED:
                if (REPO / shared).exists():
                    (worktree / shared).symlink_to(REPO / shared)
        samples: list[tuple[float, float]] = []
        stop = threading.Event()
        started = time.monotonic()
        sampler = threading.Thread(target=sample_load, args=(samples, started, stop), daemon=True)
        sampler.start()
        for index, worktree in enumerate(worktrees):
            output = (logs / f"run-{index}.log").open("w", encoding="utf-8")
            processes.append((subprocess.Popen(
                ["bash", "scripts/check_pr.sh"], cwd=worktree, env=env,
                stdout=output, stderr=subprocess.STDOUT, start_new_session=True,
            ), output))
        runs = [None] * len(processes)
        while None in runs:
            for index, (process, output) in enumerate(processes):
                if runs[index] is None and process.poll() is not None:
                    runs[index] = {
                        "pid": process.pid, "exit": process.returncode,
                        "ended_s": round(time.monotonic() - started, 1),
                    }
            time.sleep(1)
        stop.set()
        sampler.join()
        print(json.dumps({
            "ref": args.ref, "commit": commit, "runs": args.runs, "env": [item.split("=", 1)[0] for item in args.env], "touch": args.touch,
            "total_s": max(run["ended_s"] for run in runs), "per_run": runs,
            "load_1m": samples, "logs": str(logs),
        }, ensure_ascii=False, indent=1))
        return 0 if all(run["exit"] == 0 for run in runs) else 1
    finally:
        signal.signal(signal.SIGINT, signal.SIG_IGN)
        signal.signal(signal.SIGTERM, signal.SIG_IGN)
        for process, output in processes:
            if process.returncode is None:
                stop_group(process)
            output.close()
        for worktree in worktrees:
            if worktree.exists():
                subprocess.run(["git", "-C", str(REPO), "worktree", "remove", "--force", str(worktree)], check=False)


if __name__ == "__main__":
    sys.exit(main())
