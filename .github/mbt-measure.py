#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Stream timings for the build and replay stages of the Ubuntu MBT measurement."""

import json
import os
from pathlib import Path
import resource
import subprocess
import sys
import time


def read_proc(path):
    try:
        return path.read_text(encoding="utf-8", errors="replace")
    except (FileNotFoundError, ProcessLookupError, PermissionError):
        return None


def cgroup_dir():
    data = read_proc(Path("/proc/self/cgroup")) or ""
    for line in data.splitlines():
        if line.startswith("0::"):
            return Path("/sys/fs/cgroup") / line[3:].lstrip("/")
    return None


def counters(cgroup):
    paths = [Path("/proc/pressure/cpu"), Path("/proc/pressure/io")]
    if cgroup is not None:
        paths.extend(cgroup / name for name in ("cpu.max", "cpu.stat", "cpu.pressure"))
    values = {str(path): read_proc(path) for path in paths}
    cpu_rows = (read_proc(Path("/proc/stat")) or "").splitlines()
    values["/proc/stat cpu"] = cpu_rows[0] if cpu_rows else None
    return values


def live_processes(root_pid):
    descendants = {}
    for entry in Path("/proc").iterdir():
        if not entry.name.isdecimal() or not (stat := read_proc(entry / "stat")):
            continue
        command, fields = stat.rsplit(")", 1)
        name = command.split("(", 1)[1]
        values = fields.split()
        state, parent = values[:2]
        # The fields after comm start at state (field 3 in proc_pid_stat).
        user, system, children_user, children_system = map(int, values[11:15])
        threads = int(values[17])
        descendants.setdefault(int(parent), []).append(
            (int(entry.name), name, state, user + system + children_user + children_system, threads)
        )

    pending = [task for children in descendants.values() for task in children if task[0] == root_pid]
    ticks = 0
    states = {}
    evaluator_processes = 0
    evaluator_threads = 0
    while pending:
        pid, name, state, cpu_ticks, threads = pending.pop()
        ticks += cpu_ticks
        states[state] = states.get(state, 0) + 1
        if name == "quint_evaluator":
            evaluator_processes += 1
            evaluator_threads += threads
        pending.extend(descendants.get(pid, []))
    return {
        "approx_tree_cpu_s": ticks / os.sysconf("SC_CLK_TCK"),
        "process_states": states,
        "evaluator_processes": evaluator_processes,
        "evaluator_threads": evaluator_threads,
    }


def emit(event, stage, **fields):
    print("MBT_TIME " + json.dumps({"event": event, "stage": stage, **fields}), file=sys.stderr, flush=True)


class PhaseLog:
    def __init__(self, stage):
        self.stage = stage
        self.directory = Path(os.environ["RUNNER_TEMP"]) / "mbt-measure" / stage.replace(":", "-")
        self.directory.mkdir()
        self.offsets = dict.fromkeys(("process", "node", "rust"), 0)

    def forward(self):
        for source, offset in self.offsets.items():
            path = self.directory / f"{source}.jsonl"
            if not path.exists():
                continue
            with path.open("rb") as feed:
                feed.seek(offset)
                for line in feed:
                    if not line.endswith(b"\n"):
                        break
                    record = json.loads(line)
                    print("MBT_PHASE " + json.dumps({"stage": self.stage, "source": source, **record},
                                                    separators=(",", ":")), file=sys.stderr)
                    self.offsets[source] += len(line)
        sys.stderr.flush()


def checkpoint(kind, **data):
    print("MBT_CHECKPOINT " + json.dumps({"kind": kind, **data, "counters": counters(cgroup_dir())}),
          file=sys.stderr, flush=True)


def pre_replay(group):
    raw = read_proc(Path("/proc") / str(os.getppid()) / "stat")
    started = os.environ.get("FRAKTOR_MBT_CARGO_MONO_NS")
    if raw and started:
        command, fields = raw.rsplit(")", 1)
        values = fields.split()
        cpu_s = sum(map(int, values[11:15])) / os.sysconf("SC_CLK_TCK")
        checkpoint("pre-replay", group=group, cargo_task=command.split("(", 1)[1],
                   wall_s=(time.monotonic_ns()-int(started))/1e9, approximate_cargo_cpu_s=cpu_s)


def cache_snapshot(group):
    if base := os.environ.get("FRAKTOR_MBT_CACHE_DIR"):
        files = [p for p in Path(base).rglob("*") if p.is_file()]
        print("MBT_CHECKPOINT " + json.dumps({"kind": "compile-cache", "group": group,
              "mode": os.environ["FRAKTOR_MBT_CACHE_MODE"], "files": len(files),
              "bytes": sum(p.stat().st_size for p in files)}), file=sys.stderr, flush=True)


def measure(stage, command, profile=False, cargo_test=False):
    cgroup = cgroup_dir()
    emit("begin", stage, counters=counters(cgroup))
    usage_before = resource.getrusage(resource.RUSAGE_CHILDREN)
    started = time.monotonic()
    phase = PhaseLog(stage) if profile else None
    if phase:
        env = dict(os.environ, FRAKTOR_PHASE_LOG=str(phase.directory))
    elif cargo_test:
        env = dict(os.environ, FRAKTOR_MBT_CARGO_MONO_NS=str(time.monotonic_ns()))
    else:
        env = None
    process = subprocess.Popen(command, env=env)
    while True:
        try:
            status = process.wait(timeout=15)
            break
        except subprocess.TimeoutExpired:
            emit("sample", stage, wall_s=time.monotonic() - started,
                 **live_processes(process.pid), counters=counters(cgroup))
            if phase:
                phase.forward()
    wall = time.monotonic() - started
    usage = resource.getrusage(resource.RUSAGE_CHILDREN)
    user = usage.ru_utime - usage_before.ru_utime
    system = usage.ru_stime - usage_before.ru_stime
    emit("end", stage, wall_s=wall, user_s=user, system_s=system,
         cpu_s=user + system, exit_code=status, counters=counters(cgroup))
    if phase:
        phase.forward()
        cache_snapshot(stage)
    return status if status >= 0 else 128 - status


def main():
    tool = Path(sys.argv[0]).name
    args = sys.argv[1:]
    if tool == "measure" and args[:1] == ["snapshot"]:
        checkpoint(args[1])
        return 0
    group = os.environ["MBT_MEASURE_GROUP"]
    if tool == "cargo":
        command = [os.environ["MBT_MEASURE_REAL_CARGO"], *args]
        if args[:1] == ["test"]:
            if "--no-run" in args:
                return measure(f"{group}:build", command)
            return measure(f"{group}:cargo-test", command, cargo_test=True)
        os.execv(command[0], command)
    if tool == "replay":
        pre_replay(group)
    stage = f"{group}:replay" if tool == "replay" else group
    return measure(stage, args, profile=tool == "replay")


if __name__ == "__main__":
    sys.exit(main())
