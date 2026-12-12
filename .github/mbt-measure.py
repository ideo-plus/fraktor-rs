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


def measure(stage, command):
    cgroup = cgroup_dir()
    emit("begin", stage, counters=counters(cgroup))
    usage_before = resource.getrusage(resource.RUSAGE_CHILDREN)
    started = time.monotonic()
    process = subprocess.Popen(command)
    while True:
        try:
            status = process.wait(timeout=15)
            break
        except subprocess.TimeoutExpired:
            emit("sample", stage, wall_s=time.monotonic() - started,
                 **live_processes(process.pid), counters=counters(cgroup))
    wall = time.monotonic() - started
    usage = resource.getrusage(resource.RUSAGE_CHILDREN)
    user = usage.ru_utime - usage_before.ru_utime
    system = usage.ru_stime - usage_before.ru_stime
    emit("end", stage, wall_s=wall, user_s=user, system_s=system,
         cpu_s=user + system, exit_code=status, counters=counters(cgroup))
    return status if status >= 0 else 128 - status


def main():
    tool = Path(sys.argv[0]).name
    args = sys.argv[1:]
    group = os.environ["MBT_MEASURE_GROUP"]
    if tool == "cargo":
        command = [os.environ["MBT_MEASURE_REAL_CARGO"], *args]
        if args[:1] == ["test"] and "--no-run" in args:
            return measure(f"{group}:build", command)
        os.execv(command[0], command)
    stage = f"{group}:replay" if tool == "replay" else group
    return measure(stage, args)


if __name__ == "__main__":
    sys.exit(main())
