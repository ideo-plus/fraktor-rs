#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Match one Rust replay and its frontend, evaluator and ITF log by invocation."""

from collections import Counter
import json
from pathlib import Path
import sys

WAVES = ("named", "import-original", "import-mutant", "import-restored")
SPAN_PRIORITY = (
    "qnt-read", "cache-load", "verify-inputs", "cache-decode", "cache-store",
    "module", "parse", "typecheck", "load", "cache-lookup",
)


def rows(path):
    return [json.loads(line) for line in path.read_text().splitlines()]


def read(path):
    return json.loads(path.read_text())


def normalized_argv(args):
    argv = args.copy()
    argv[1] = Path(argv[1]).name
    for index, value in enumerate(argv):
        if value == "--out-itf":
            argv[index + 1] = Path(argv[index + 1]).name
        elif value.startswith("--out-itf="):
            argv[index] = "--out-itf=" + Path(value.split("=", 1)[1]).name
    return argv


def stages(frontend, cli):
    elapsed_offset = frontend["epochMs"] * 1_000_000 - cli["start_ns"]
    assert elapsed_offset >= 0
    cpu, wall = Counter(), Counter(remaining=elapsed_offset)
    active = set()
    old_ns = old_us = 0
    for event in frontend["events"]:
        kind = next((label for label in SPAN_PRIORITY if label in active), "remaining")
        current_ns, current_us = event["timeNs"], event["cpuUs"]
        assert current_ns >= old_ns and current_us >= old_us
        wall[kind] += current_ns - old_ns
        cpu[kind] += current_us - old_us
        old_ns, old_us = current_ns, current_us
        if event["edge"] == "begin":
            assert event["kind"] not in active
            active.add(event["kind"])
        elif event["edge"] == "end":
            active.remove(event["kind"])
    assert not active and frontend["events"][-1]["kind"] == "firstEvaluator"
    assert sum(cpu.values()) == old_us and sum(wall.values()) == elapsed_offset + old_ns
    assert ("parse" in cpu) == ("typecheck" in cpu) == (frontend["decision"] != "hit")
    return {"cpu_s": {key: cpu[key] / 1e6 for key in SPAN_PRIORITY + ("remaining",)},
            "sum_wall_s": {key: wall[key] / 1e9 for key in SPAN_PRIORITY + ("remaining",)}}


def wave(folder):
    ends = [row for row in rows(folder / "process.jsonl") if row["event"] == "end"]
    rust = [row for row in rows(folder / "rust.jsonl") if row["event"] == "end"]
    awaited = {str(row["case"]): row for row in rust if row["kind"] == "await_cli"}
    replays = {str(row["case"]): row for row in rust if row["kind"] == "replay"}
    evaluators = {row["call"]: row for row in ends if row["kind"] == "quint_evaluator"}
    nodes = {row["call"]: row for row in rows(folder / "node.jsonl")}
    frontends = {row["call"]: row for row in rows(folder / "frontend.jsonl")}
    clis = [row for row in ends if row["kind"] == "quint"]
    assert len(clis) == len(awaited) == len(replays) == len(nodes) == len(frontends) == len(evaluators), folder
    result = {}
    for cli in clis:
        key, call = cli["case"], cli["call"]
        await_cli, replay = awaited[key], replays[key]
        node, frontend, evaluator = nodes[call], frontends[call], evaluators[call]
        assert cli["exit"] == node["code"] == evaluator["exit"] == 0, (folder, cli, evaluator)
        files = sorted(p.name for p in (folder / "itf" / call).glob("*.itf.json"))
        assert node["firstEvaluator"] and len(node["windows"]) == 1
        assert node["files"] == len(files) and node["files"] > 0, (folder, cli, node, files)
        name = replay["name"]
        assert name == await_cli["name"] and name not in result, (folder, name)
        result[name] = {
            "args": normalized_argv(cli["args"]), "sources": node["qntSources"],
            "itf_sha256": node["itfByFilename"], "files": files, "states": node["states"],
            "cli_exit": cli["exit"], "evaluator_exit": evaluator["exit"],
            "evaluator_args": evaluator["args"],
            "rust_ok": replay["ok"], "visited_traces": replay["traces"], "visited_states": replay["states"],
            "decision": frontend["decision"], "snapshot_bytes": frontend["snapshotBytes"],
            "phase": stages(frontend, cli),
            "evaluator_cpu_s": evaluator["user_s"] + evaluator["system_s"],
            "evaluator_wall_s": evaluator["wall_ns"] / 1e9,
            "rust_cpu_s": replay["cpu_ns"] / 1e9, "rust_wall_s": replay["wall_ns"] / 1e9,
            "await_cli_wall_s": await_cli["wall_ns"] / 1e9, "call": call,
        }
    return result


def verdict_fields(values):
    selected = ("args", "sources", "itf_sha256", "files", "states", "cli_exit", "evaluator_exit",
                "evaluator_args", "rust_ok", "visited_traces", "visited_states")
    return {name: {key: row[key] for key in selected} for name, row in values.items()}


def sum_stages(calls):
    return {unit: {phase: sum(c["phase"][unit][phase] for c in calls)
                   for phase in SPAN_PRIORITY + ("remaining",)}
            for unit in ("cpu_s", "sum_wall_s")}


def arm(path):
    metrics = read(path / "trial.json")
    assert metrics["outputs"] == dict(named=0, **{"import-original": 0, "import-mutant": 101, "import-restored": 0}), path
    assert "never issued handle" in (path / "import-mutant" / "rust-stdout.log").read_text(), path
    evidence = {name: wave(path / name) for name in WAVES}
    named = evidence["named"]
    assert len(named) == 34, (path, len(named))
    original_watch = named["watchReplyTest"]
    mutant_watch = named["watchReplyTest watch-after-end-silent"]
    assert original_watch["rust_ok"] is True and mutant_watch["rust_ok"] is False
    assert original_watch["args"] == mutant_watch["args"]
    assert original_watch["sources"] != mutant_watch["sources"]
    assert original_watch["itf_sha256"] != mutant_watch["itf_sha256"]
    original = verdict_fields(evidence["import-original"])
    mutated = verdict_fields(evidence["import-mutant"])
    assert original == verdict_fields(evidence["import-restored"])
    assert original.keys() == mutated.keys() and len(original) == 2
    probe = "double_linked_list_foreign_handle_fixed"
    assert original[probe]["rust_ok"] and not mutated[probe]["rust_ok"]
    assert original[probe]["args"] == mutated[probe]["args"]
    assert original[probe]["itf_sha256"] != mutated[probe]["itf_sha256"]
    fixture = read(path / "fixture.json")
    original_sources = dict(original[probe]["sources"])
    mutated_sources = dict(mutated[probe]["sources"])
    entry = "checkout/crates/fraktor-actor/specs/double_linked_list_test.qnt"
    imported = "checkout/crates/fraktor-actor/specs/double_linked_list.qnt"
    assert original_sources[entry] == mutated_sources[entry] == fixture["entry_sha256"]
    assert original_sources[imported] == fixture["original"] and mutated_sources[imported] == fixture["mutated"]
    assert original_sources.keys() == mutated_sources.keys() == {entry, imported}
    flat = [value for records in evidence.values() for value in records.values()]
    counts = Counter(row["decision"] for row in flat)
    assert len(flat) == 40
    if metrics["mode"] == "reuse":
        general = "double_linked_list_matches_quint_spec"
        assert evidence["import-original"][general]["decision"] == "miss"
        assert evidence["import-mutant"][general]["decision"] == "dependency-changed"
        assert evidence["import-restored"][general]["decision"] == "dependency-changed"
        assert all(evidence[wave_name][probe]["decision"] == "hit" for wave_name in WAVES[1:])
        assert counts["hit"] > 3 and mutant_watch["decision"] == "miss"
        distinct_run_hits = {name for name, row in named.items() if row["decision"] == "hit"}
        assert len(distinct_run_hits) > 1
    else:
        assert counts == {"regular": len(flat)}
    metrics["decisions"] = counts
    metrics["frontend"] = sum_stages(flat)
    metrics["total_cpu_s"] = sum(metrics["cpu_s"].values())
    for field in ("evaluator_cpu_s", "evaluator_wall_s", "rust_cpu_s", "rust_wall_s", "await_cli_wall_s"):
        metrics[field] = sum(row[field] for row in flat)
    metrics["generated_files"] = sum(len(row["files"]) for row in flat)
    metrics["generated_states"] = sum(row["states"] for row in flat)
    metrics["visited_traces"] = sum(row["visited_traces"] for row in flat)
    metrics["visited_states"] = sum(row["visited_states"] for row in flat)
    (path / "calls.json").write_text(json.dumps(evidence, indent=2) + "\n")
    return metrics, {name: verdict_fields(records) for name, records in evidence.items()}


def main():
    folder = Path(sys.argv[1])
    results = {}
    reference = None
    for path in sorted(folder.glob("[0-9][0-9]-*")):
        result, verdicts = arm(path)
        if reference is None:
            reference = verdicts
        assert verdicts == reference, path
        results[path.name] = result
    assert len(results) == 4
    pairs = []
    for baseline, candidate in (("01-regular", "02-reuse"), ("04-regular", "03-reuse")):
        pairs.append({field: results[candidate][field] - results[baseline][field]
                      for field in ("total_cpu_s", "wall_s")})
    eligible = all(delta["total_cpu_s"] < 0 and delta["wall_s"] < 0 for delta in pairs)
    compact = {"trials": results, "pairs_reuse_minus_regular": pairs,
               "gate_full": eligible, "all_verdicts_match": True}
    (folder / "representative.json").write_text(json.dumps(compact, indent=2) + "\n")
    for key, row in results.items():
        print(f"{key} wall={row['wall_s']:.3f} CPU={row['total_cpu_s']:.3f} {dict(row['decisions'])}")
    print(json.dumps({"pairs": pairs, "gate_full": eligible}))


if __name__ == "__main__":
    main()
