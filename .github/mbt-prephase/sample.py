#!/usr/bin/env python3
"""Replay the six recorded CLI inputs on four CPUs with paired probes."""

from concurrent.futures import ThreadPoolExecutor
import json
import os
from pathlib import Path
import shutil
import subprocess

WORKSPACE = Path.cwd()
HARNESS = Path(__file__).resolve().parent
MEASURE = HARNESS.parent / "measure"
CAPTURE = HARNESS.parent / "capture"
CASES = json.loads((HARNESS / "cases.json").read_text())
ROUNDS = 5
WORKERS = 4


def records(path):
    return [json.loads(line) for line in path.read_text().splitlines()]


def input_args(name, reference, work):
    args = reference["argv"].copy()
    if name.endswith("-mutant"):
        args[1] = str(HARNESS / "mutants" / name / reference["model"])
    elif Path(args[1]).is_absolute():
        main, = (alias for alias, digest in reference["sources"]
                 if digest == reference["entry_sha256"] and alias.startswith("checkout/"))
        args[1] = str(WORKSPACE / main.removeprefix("checkout/"))
    if "--out-itf" in args:
        slot = args.index("--out-itf") + 1
        args[slot] = str(work / Path(args[slot]).name)
    return args


def run_case(name, trial, mode, profile, cache):
    reference = CASES[name]
    work = trial / name
    work.mkdir()
    args = input_args(name, reference, work)
    env = os.environ.copy()
    env.pop("NODE_OPTIONS", None)
    env.update(
        FRAKTOR_PHASE_LOG=str(work),
        FRAKTOR_PHASE_CASE=name,
        FRAKTOR_MBT_CACHE_MODE=mode,
        FRAKTOR_MBT_CACHE_DIR=str(cache),
    )
    if profile == "detail":
        env["NODE_OPTIONS"] = f"--require={HARNESS / 'detail.cjs'}"
    with (work / "stdout.log").open("w") as stdout, (work / "stderr.log").open("w") as stderr:
        run = subprocess.run(
            [str(MEASURE / "bin" / "quint"), *args],
            cwd=WORKSPACE / "tools/kernel-source-tests",
            env=env, stdout=stdout, stderr=stderr, timeout=45,
        )
    node, = records(work / "node.jsonl")
    proc = records(work / "process.jsonl")
    cli, = [row for row in proc if (row["kind"], row["event"]) == ("quint", "end")]
    evaluator, = [row for row in proc if (row["kind"], row["event"]) == ("quint_evaluator", "end")]
    checks = {
        "exit": run.returncode == cli["exit"] == node["code"] == reference["cli_exit"],
        "evaluator": evaluator["exit"] == reference["evaluator_exit"] and evaluator["args"] == reference["evaluator_args"],
        "sources": node["qntSources"] == reference["sources"],
        "traces": (node["itfByFilename"], node["files"], node["states"]) ==
                  (reference["itf"], reference["files"], reference["states"]),
        "mode": bool(node["compileCacheDir"]) == (mode == "on"),
        "request": node.get("firstEvaluator") is not None,
    }
    if name.startswith("history"):
        output = (work / "stdout.log").read_text() + (work / "stderr.log").read_text()
        checks["expected_invariant"] = ("Invariant violated" in output) == name.endswith("-mutant")
    if profile == "detail":
        measured = json.loads((work / "detail.json").read_text())
        events = measured["events"]
        checks["detail"] = (
            measured["call"] == node["call"] and events[-1]["kind"] == "firstEvaluator"
            and [e["kind"] for e in events if e["edge"] == "begin" and e["kind"] in {"load", "parse", "typecheck"}]
                == ["load", "parse", "typecheck"]
            and sum(e["edge"] == "begin" and e["kind"] == "read" for e in events) == len(reference["sources"])
            and any(e["kind"] == "module" and e["edge"] == "begin" for e in events)
        )
    (work / "checks.json").write_text(json.dumps(checks, indent=2) + "\n")
    if not all(checks.values()):
        raise RuntimeError(f"{trial.name}/{name}: {checks}")
    return cli["cache_present_at_start"]


def run_batch(trial, mode, profile, cache, expect_warm=False):
    trial.mkdir()
    with ThreadPoolExecutor(max_workers=WORKERS) as pool:
        futures = [pool.submit(run_case, name, trial, mode, profile, cache) for name in CASES]
        starts = [future.result() for future in futures]
    if expect_warm and not all(value is True for value in starts):
        raise RuntimeError(f"Unpopulated module cache in {trial.name}: {starts}")
    print(f"MEASURED {trial.name}: {len(starts)} cases, cache at start {starts}", flush=True)


def main():
    affinity = sorted(os.sched_getaffinity(0))
    if len(affinity) != WORKERS:
        raise RuntimeError(f"Expected exactly four CPUs, got {affinity}")
    print(f"Trial CPU affinity: {affinity}", flush=True)
    cache_root = CAPTURE.parent / "caches"
    cache_root.mkdir()
    seed = cache_root / "prime"
    seed.mkdir()
    run_batch(CAPTURE / "prime-base", "on", "base", seed)
    run_batch(CAPTURE / "prime-detail", "on", "detail", seed)
    snapshot_files = sorted(p for p in seed.rglob("*") if p.is_file())
    print(f"Warm cache seed: {len(snapshot_files)} files; {sum(p.stat().st_size for p in snapshot_files)} bytes", flush=True)
    for round_no in range(ROUNDS):
        modes = ("off", "on") if round_no % 2 == 0 else ("on", "off")
        for mode in modes:
            profiles = ("base", "detail") if round_no % 2 == 0 else ("detail", "base")
            for profile in profiles:
                name = f"r{round_no + 1:02d}-{mode}-{profile}"
                cache = cache_root / name
                if mode == "on":
                    shutil.copytree(seed, cache)
                else:
                    cache.mkdir()
                run_batch(CAPTURE / name, mode, profile, cache, expect_warm=(mode == "on"))


if __name__ == "__main__":
    main()
