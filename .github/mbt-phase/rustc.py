#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Compile the instrumented copy of quint-connect in the measurement job."""

import fcntl
import os
from pathlib import Path
import shutil
import sys


def edit(base, file, edits):
    path = base / file
    text = path.read_text()
    for old, new in edits:
        if text.count(old) != 1:
            raise ValueError(f"{file}: expected one occurrence of {old!r}")
        text = text.replace(old, new, 1)
    path.write_text(text)


def overlay(source):
    base = Path(os.environ["FRAKTOR_PHASE_DIR"])
    target = base / "quint-connect-0.1.2"
    with (base / "copy.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        if (target / ".ready").exists():
            return target / "src/lib.rs"
        shutil.copytree(source / "src", target / "src")
        shutil.copyfile(source / "README.md", target / "README.md")
        edit(target, "src/runner/mod.rs", [
            ("mod seed;", "mod seed;\npub(crate) mod profile;"),
            ("    let traces = generate_traces(&config.gen_config)?;\n    let result = replay_traces(driver, traces);",
             "    let case = profile::next_case();\n"
             "    let traces = generate_traces(&config.gen_config, case, &config.test_name)?;\n"
             "    let result = profile::replay(case, &config.test_name, |work| replay_traces(driver, traces, work));"),
            ("fn replay_traces<D: Driver>(mut driver: D, traces: Traces) -> Result<()> {",
             "fn replay_traces<D: Driver>(mut driver: D, traces: Traces, work: &mut profile::Work) -> Result<()> {"),
            ("        for (s, state) in trace?.states.into_iter().enumerate() {",
             "        let trace = trace?;\n        work.traces += 1;\n"
             "        for (s, state) in trace.states.into_iter().enumerate() {\n            work.states += 1;"),
        ])
        edit(target, "src/trace/generator/mod.rs", [
            ("(config: &C) -> Result<Traces>", "(config: &C, case: u64, name: &str) -> Result<Traces>"),
            ('    let output = cmd.output().context("Failed to execute Quint command")?;',
             '    cmd.env("FRAKTOR_PHASE_CASE", case.to_string());\n'
             '    let span = crate::runner::profile::Span::start(case, name, "await_cli");\n'
             '    let output = cmd.output();\n'
             '    span.end(Default::default(), output.is_ok());\n'
             '    let output = output.context("Failed to execute Quint command")?;'),
        ])
        edit(target, "src/trace/iter.rs", [
            ("            Some(Ok(entry)) => Some(trace_from_file(&entry.path())),",
             "            Some(Ok(entry)) => {\n"
             "                crate::runner::profile::note_trace(&entry.file_name());\n"
             "                Some(trace_from_file(&entry.path()))\n"
             "            },"),
        ])
        shutil.copyfile(base / "replay.rs", target / "src/runner/profile.rs")
        (target / ".ready").touch()
    return target / "src/lib.rs"


def main():
    rustc, *args = sys.argv[1:]
    index = args.index("--crate-name") if "--crate-name" in args else -1
    if index >= 0 and args[index + 1] == "quint_connect":
        source_index, = [i for i, arg in enumerate(args) if arg.endswith("/quint-connect-0.1.2/src/lib.rs")]
        source = Path(args[source_index]).resolve().parent.parent
        args[source_index] = str(overlay(source))
        print("Profiling overlay for quint-connect 0.1.2", file=sys.stderr, flush=True)
    elif wrapper := os.environ.get("FRAKTOR_PHASE_ORIGINAL_WRAPPER"):
        os.execvp(wrapper, [wrapper, rustc, *args])
    os.execvp(rustc, [rustc, *args])


if __name__ == "__main__":
    main()
