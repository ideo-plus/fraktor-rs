#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Run the same Rust MBT tests in both orders with a new frontend cache per arm."""

import hashlib
import json
import os
from pathlib import Path
import resource
import subprocess
import sys
import time

HERE = Path(__file__).resolve().parent
RUST_CASES = (
    "clock_rebase_mbt",
    "reply_death_watch_mbt",
    "no_routee_mbt",
    "scatter_gather_first_completed_race_mbt",
    "temporary_reply_rejects_each_mutant",
)
LIST_CASE = "double_linked_list_matches_quint_spec"
ORDER = ("regular", "reuse", "reuse", "regular")
OLD_HANDLE = b"nondet h = Set({ list: 1, n: 0 }).oneOf()"
BAD_HANDLE = b"nondet h = Set({ list: 1, n: 1 }).oneOf()"


def digest(data):
    return hashlib.sha256(data).hexdigest()


def cpu():
    own = resource.getrusage(resource.RUSAGE_SELF)
    children = resource.getrusage(resource.RUSAGE_CHILDREN)
    return {
        "self_user": own.ru_utime,
        "self_system": own.ru_stime,
        "children_user": children.ru_utime,
        "children_system": children.ru_stime,
    }


def test_name(listing, module, short):
    suffix = f"::{module}::{short}: test"
    names = [line.removesuffix(": test") for line in listing.splitlines() if line.endswith(suffix)]
    name, = names
    return name


def wave(binary, folder, name, tests, environment):
    logs = folder / name
    logs.mkdir()
    print(f"REPRESENTATIVE_BEGIN {folder.name}/{name}", flush=True)
    command = [str(binary), "--ignored", "--exact", "--test-threads=4", "--nocapture", *tests]
    with (logs / "rust-stdout.log").open("w") as stream:
        timed_at = time.monotonic_ns()
        before = cpu()
        result = subprocess.run(command, stdout=stream, stderr=subprocess.STDOUT,
                                env={**environment, "FRAKTOR_PHASE_LOG": str(logs)})
        duration = (time.monotonic_ns() - timed_at) / 1e9
        after = cpu()
    metrics = {"argv": command, "exit": result.returncode, "wall_s": duration,
               "cpu_s": {key: after[key] - before[key] for key in before}}
    (logs / "wave.json").write_text(json.dumps(metrics, indent=2) + "\n")
    print(f"REPRESENTATIVE_END {folder.name}/{name} exit={result.returncode} "
          f"wall={duration:.3f} cpu={sum(metrics['cpu_s'].values()):.3f}", flush=True)
    return result.returncode


def trial(binary, folder, regular_tests, list_test, mode):
    print(f"ARM_BEGIN {folder.name}", flush=True)
    timed_at = time.monotonic_ns()
    before = cpu()
    cache = folder / "stage-cache"
    cache.mkdir()
    env = {**os.environ, "NODE_OPTIONS": f"--require={HERE / 'frontend.cjs'}",
           "FRAKTOR_FRONTEND_CACHE": str(cache) if mode == "reuse" else "",
           "FRAKTOR_FRONTEND_CAPTURE": "1"}
    spec_dir = Path("../../crates/fraktor-actor/specs").resolve()
    imported = spec_dir / "double_linked_list.qnt"
    entry = spec_dir / "double_linked_list_test.qnt"
    original, entry_bytes = imported.read_bytes(), entry.read_bytes()
    assert original.count(OLD_HANDLE) == 1
    mutant = original.replace(OLD_HANDLE, BAD_HANDLE, 1)
    fixture = {"entry": str(entry), "entry_sha256": digest(entry_bytes),
               "import": str(imported), "original": digest(original), "mutated": digest(mutant)}
    (folder / "fixture.json").write_text(json.dumps(fixture, indent=2) + "\n")
    results = {}
    results["named"] = wave(binary, folder, "named", regular_tests, env)
    results["import-original"] = wave(binary, folder, "import-original", [list_test], env)
    try:
        imported.write_bytes(mutant)
        assert entry.read_bytes() == entry_bytes and imported.read_bytes() == mutant
        results["import-mutant"] = wave(binary, folder, "import-mutant", [list_test], env)
    finally:
        imported.write_bytes(original)
    assert imported.read_bytes() == original and entry.read_bytes() == entry_bytes
    results["import-restored"] = wave(binary, folder, "import-restored", [list_test], env)
    duration = (time.monotonic_ns() - timed_at) / 1e9
    after = cpu()
    metrics = {"mode": mode, "wall_s": duration,
               "cpu_s": {key: after[key] - before[key] for key in before},
               "outputs": results, "initial_snapshot_count": 0,
               "final_snapshot_count": len(list(cache.glob("*.stage")))}
    (folder / "trial.json").write_text(json.dumps(metrics, indent=2) + "\n")
    print(f"ARM_END {folder.name} wall={duration:.3f} cpu={sum(metrics['cpu_s'].values()):.3f}", flush=True)
    collection = folder.parent.parent / "retained-caches"
    collection.mkdir(exist_ok=True)
    cache.rename(collection / folder.name)


def main():
    binary, evidence = (Path(p).resolve() for p in sys.argv[1:])
    assert sorted(os.sched_getaffinity(0)) == [0, 1, 2, 3]
    names = subprocess.check_output([binary, "--list", "--ignored"], text=True)
    regular_tests = [test_name(names, "temporary_reply_mbt_test", case) for case in RUST_CASES]
    list_test = test_name(names, "double_linked_list_mbt_test", LIST_CASE)
    for count, mode in enumerate(ORDER, start=1):
        folder = evidence / f"{count:02d}-{mode}"
        folder.mkdir()
        trial(binary, folder, regular_tests, list_test, mode)


if __name__ == "__main__":
    main()
