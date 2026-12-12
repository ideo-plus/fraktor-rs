#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Measure reaped CPU in the evaluator and libtest without changing their streams."""

import json
import os
from pathlib import Path
import signal
import sys
import time


def write_event(folder, record):
    data = (json.dumps(record, separators=(",", ":")) + "\n").encode()
    descriptor = os.open(folder / "process.jsonl", os.O_WRONLY | os.O_APPEND | os.O_CREAT, 0o600)
    try:
        os.write(descriptor, data)
    finally:
        os.close(descriptor)


def flag(args, name):
    for slot, arg in enumerate(args):
        if arg == name and slot + 1 < len(args):
            return args[slot + 1]
        if arg.startswith(name + "="):
            return arg.split("=", 1)[1]
    return None


def cache_entries_exist(base):
    for root_entry in base.iterdir():
        if root_entry.is_dir() and any(root_entry.iterdir()):
            return True
    return False


def count_itf(template):
    if template is None:
        return None, None
    directory = Path(template).parent
    sizes = [entry.stat().st_size for entry in directory.glob("*.itf.json")]
    return len(sizes), sum(sizes)


def main():
    kind = Path(sys.argv[0]).name
    args = sys.argv[1:]
    folder = Path(os.environ["FRAKTOR_PHASE_LOG"])
    env = os.environ.copy()
    case = env.get("FRAKTOR_PHASE_CASE")
    own_start = time.process_time_ns()
    call = env.get("FRAKTOR_PHASE_CALL")
    if kind == "quint":
        call = f"{os.getpid()}-{time.time_ns()}"
        env["FRAKTOR_PHASE_CALL"] = call
        env.pop("NODE_COMPILE_CACHE", None)
        env.pop("NODE_DISABLE_COMPILE_CACHE", None)
        mode = env["FRAKTOR_MBT_CACHE_MODE"]
        cache_dir = Path(env["FRAKTOR_MBT_CACHE_DIR"])
        if mode == "on":
            env["NODE_COMPILE_CACHE"] = str(cache_dir)
            cache_present = cache_entries_exist(cache_dir)
        else:
            env["NODE_DISABLE_COMPILE_CACHE"] = "1"
            cache_present = None
        command = [env["FRAKTOR_PHASE_NODE"], "--require", str(Path(env["FRAKTOR_PHASE_DIR"]) / "node.cjs"),
                   env["FRAKTOR_PHASE_QUINT"], *args]
    elif kind == "quint_evaluator":
        command = [env["FRAKTOR_PHASE_EVAL"], *args]
    else:
        raise ValueError(kind)

    started_epoch = time.time_ns()
    started_mono = time.monotonic_ns()
    pid = os.posix_spawn(command[0], command, env)
    common = {
        "kind": kind, "pid": pid, "case": case, "call": call,
        "start_ns": started_epoch, "args": args,
    }
    if kind == "quint":
        common.update(compile_cache=mode, cache_present_at_start=cache_present)
    write_event(folder, {**common, "event": "begin"})

    def forward(signum, _):
        try:
            os.kill(pid, signum)
        except ProcessLookupError:
            pass

    signal.signal(signal.SIGTERM, forward)
    signal.signal(signal.SIGINT, forward)
    _, status, usage = os.wait4(pid, 0)
    duration = time.monotonic_ns() - started_mono
    code = os.waitstatus_to_exitcode(status)
    record = {
        **common, "event": "end", "wall_ns": duration,
        "voluntary_switches": usage.ru_nvcsw, "involuntary_switches": usage.ru_nivcsw,
        "user_s": usage.ru_utime, "system_s": usage.ru_stime, "exit": code,
    }
    if kind == "quint":
        volume_start = time.monotonic_ns()
        files, size = count_itf(flag(args, "--out-itf"))
        record.update(trace_files=files, trace_bytes=size,
                      volume_probe_wall_ns=time.monotonic_ns() - volume_start)
    record["wrapper_cpu_ns"] = time.process_time_ns() - own_start
    write_event(folder, record)
    sys.exit(code if code >= 0 else 128 - code)


if __name__ == "__main__":
    main()
