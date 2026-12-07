#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Match the cargo commands of ci.yml's check job against scripts/check_pr.sh (#1956).

A PR to main runs only light checks; the check job's cargo commands run in
merge_group (#1778). A combination that scripts/check_pr.sh never builds is
first seen there, and its failure takes the PR out of the queue. #1920 failed
on `cargo clippy -p fraktor-actor-kernel --all-targets`: check_pr.sh built the
kernel only together with the bundle, whose feature unification turns on
`blocking-api`.

check_pr.sh runs under a stand-in cargo that records each call and the
RUSTFLAGS it got. Every cargo command of the check job, with the RUSTFLAGS of
its step, has to be among the calls `check_pr.sh --all` makes. `-j`,
`--locked` and `--quiet` do not change what is built, and a `$` word of
ci.yml matches any word. A command only merge_group runs is listed in
MERGE_GROUP_ONLY with the reason, which a human approves.

Every step of the check job that runs a script is in STEPS, as one
check_pr.sh runs too or as one only CI runs, with the reason. A step added to
the job without an entry fails, and so does an entry left after its step is
gone.
"""

from __future__ import annotations

import os
import shlex
import shutil
import subprocess
import sys
import tempfile
from collections.abc import Callable, Iterable
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
CHECK_PR = ROOT / "scripts" / "check_pr.sh"
CHECK_JOB = "check"
# Commands of the check job check_pr.sh does not run, with the reason. A human approves each entry.
MERGE_GROUP_ONLY: dict[str, str] = {}
LOCAL = "local"
CI_ONLY = "ci-only"
# Each step of the check job that has a `run`, by the name YAML reads (a ` #` starts a comment).
STEPS = {
    "Record the job's start": (CI_ONLY, "records the start for `Run time against the limit`; it checks nothing"),
    "Verify PR test merge parents": (CI_ONLY, "the parents of the PR's test merge exist only in a pull_request run"),
    "Verify merge group parents": (CI_ONLY, "the group's base and head exist only in a merge_group run"),
    "Ignored tests name no issue this PR closes (#1557)": (CI_ONLY, "reads the issues the PR or the group closes from GitHub; the PR's run checks it too"),
    "Report Quint and MBT gaps": (CI_ONLY, "the report fails nothing; its test report_qnt_gaps_test.py fetches commits of main's history and runs here in the PR's run too"),
    "Light static checks (PR to main)": (LOCAL, "fast gates and the crate dependency, host definer, kernel manifest and suppression checks"),
    "npm ci": (LOCAL, "check_fast_gates.sh requires node_modules/"),
    "Pekko source": (LOCAL, "check_fast_gates.sh fetches pekko/ when it is missing"),
    "Fast gates (python, ledger, license, hygiene)": (LOCAL, "check_fast_gates.sh"),
    "check:aislop": (LOCAL, "check_fast_gates.sh"),
    "actor Cargo dependency directions (#930)": (LOCAL, "[rust 3/7] crate dependencies and tools tests"),
    "actor source dependency directions (#930)": (LOCAL, "[rust 3/7] crate dependencies and tools tests"),
    "execution host definers carry links (#999)": (LOCAL, "[rust 3/7] crate dependencies and tools tests"),
    "kernel source tests manifest (#1021)": (LOCAL, "[rust 3/7] crate dependencies and tools tests"),
    "cargo test": (LOCAL, "[rust 3/7] cargo test"),
    "cargo test (port contracts with tokio)": (LOCAL, "[rust 3/7] cargo test"),
    "cargo test (tracing logger)": (LOCAL, "[rust 3/7] cargo test"),
    "cargo clippy": (LOCAL, "[rust 2/7] cargo clippy"),
    "cargo clippy (kernel crate alone,": (LOCAL, "[rust 2/7] cargo clippy (kernel crate alone, #950)"),
    "cargo fmt": (LOCAL, "[rust 1/7] cargo fmt --check"),
    "cargo check (no_std, thumbv7em)": (LOCAL, "[rust 4/7] cargo check (no_std, thumbv7em)"),
    "cargo check (no_std, thumbv7em, blocking waits)": (LOCAL, "[rust 4/7] cargo check (no_std, thumbv7em)"),
    "no-test-support verify (#440)": (LOCAL, "[rust 4/7] no-test-support verify (#440)"),
    "lock discipline trial (#1286,": (LOCAL, "[rust 3/7] crate dependencies and tools tests"),
    "syn-check tests": (LOCAL, "[rust 6/7] syn-check tests"),
    "No syn-check suppression comments": (LOCAL, "[rust 3/7] crate dependencies and tools tests"),
    "syn checker at the base": (LOCAL, "[rust 6/7] syn checker at the base"),
    "syn checker": (LOCAL, "[rust 7/7] syn checker"),
    "PR public API additions": (CI_ONLY, "a report for PRs to a base other than main; it fails nothing"),
    "MBT replays are selected": (CI_ONLY, "reads the lists of selected tests that mbt_test_selection.py leaves around the job's cargo test; check_pr.sh runs cargo test without it, and fast gates check the registrations (mbt_registry.py check)"),
    "Report candidate MBT replay selection": (CI_ONLY, "a report with continue-on-error; it fails nothing"),
    "Run time against the limit": (CI_ONLY, "a warning about the job's own run time; it fails nothing"),
}
# Commands check_pr.sh runs in a form that covers the check job's one.
EQUIVALENT = {"cargo fmt --check": "cargo fmt --all -- --check"}
IGNORED_FLAGS = {"--locked", "--quiet"}
# Scripts check_pr.sh calls that the stand-in replaces; each succeeds and records nothing.
STUBBED_SCRIPTS = (
    "local_rust_pause_guard.py", "select_rust_scope.py", "select_fast_gates.py", "check_fast_gates.sh",
    "check_crate_dependencies_test.py", "check_crate_dependencies.py", "syn_check_at_base.sh",
    "check_execution_host_definers_test.py", "check_execution_host_definers.py",
    "check_kernel_source_tests_manifest_test.py", "check_kernel_source_tests_manifest.py",
)
# git grep finds no suppression comment; every other call answers a commit.
GIT = '#!/bin/sh\n[ "$1" = grep ] && exit 1\necho 0000000000000000000000000000000000000000\n'
CARGO = """#!/bin/sh
printf '%s\\t%s\\n' "${RUSTFLAGS:-}" "$*" >> "$CHECK_PR_CARGO_LOG"
# no-test-support verify: only the default build of the verify crate has adaptor-std.
if [ "$1" = tree ]; then
  case " $* " in
    *" --no-default-features "*|*" -i "*) ;;
    *) echo fraktor-actor-adaptor-std ;;
  esac
fi
"""
SCOPE = "#!/usr/bin/env python3\nimport os\nprint(os.environ.get('CHECK_PR_SCOPE', ''))\n"

Command = tuple[str, tuple[str, ...]]


def normalize(words: Iterable[str]) -> tuple[str, ...]:
    out: list[str] = []
    skip_next = False
    for word in words:
        if skip_next:
            skip_next = False
        elif word == "-j":
            skip_next = True
        elif not (word.startswith("-j") and word[2:].isdigit()) and word not in IGNORED_FLAGS:
            out.append(word)
    return tuple(out)


def cargo_commands(script: str) -> list[tuple[str | None, tuple[str, ...]]]:
    """The cargo commands of a `run` script, each cut at the first shell operator.

    Each comes with the RUSTFLAGS assigned right before it, or None.
    """
    found = []
    for line in script.replace("\\\n", " ").splitlines():
        lexer = shlex.shlex(line, posix=True, punctuation_chars=True)
        lexer.whitespace_split = True
        lexer.commenters = "#"
        try:
            words = list(lexer)
        except ValueError:
            continue
        for start, word in enumerate(words):
            if word != "cargo":
                continue
            end = next((i for i in range(start, len(words)) if set(words[i]) <= set("();<>|&")), len(words))
            found.append((assigned_rustflags(words[:start]), normalize(words[start:end])))
    return found


def assigned_rustflags(before: list[str]) -> str | None:
    """The value of a `RUSTFLAGS=...` among the assignments that directly precede a command."""
    rustflags = None
    for word in reversed(before):
        name, equals, value = word.partition("=")
        if not equals or not name.isidentifier():
            break
        if name == "RUSTFLAGS" and rustflags is None:
            rustflags = value
    return rustflags


def run_steps(workflow: dict) -> list[dict]:
    job = ((workflow.get("jobs") or {}).get(CHECK_JOB)) or {}
    return [step for step in job.get("steps") or [] if isinstance(step.get("run"), str)]


def env_rustflags(scopes: Iterable[dict]) -> str:
    """RUSTFLAGS as the workflow, the job and the step set it, the later one winning (an empty value too)."""
    rustflags = ""
    for scope in scopes:
        env = scope.get("env") or {}
        if "RUSTFLAGS" in env:
            rustflags = str(env["RUSTFLAGS"] if env["RUSTFLAGS"] is not None else "")
    return rustflags


def ci_commands(workflow: dict) -> list[Command]:
    job = ((workflow.get("jobs") or {}).get(CHECK_JOB)) or {}
    return [
        (env_rustflags((workflow, job, step)) if rustflags is None else rustflags, command)
        for step in run_steps(workflow)
        for rustflags, command in cargo_commands(step["run"])
    ]


def step_messages(workflow: dict) -> list[str]:
    names = [str(step.get("name")) for step in run_steps(workflow)]
    unlisted = [
        f"job `{CHECK_JOB}` の step `{name}` が scripts/check_workflows_check_pr.py の STEPS に無い。"
        "check_pr.sh でも流すか（LOCAL）、CI だけで流す理由（CI_ONLY、人の承認が要る）を書く"
        for name in names if name not in STEPS
    ]
    stale = [
        f"STEPS の `{name}` に当たる step が job `{CHECK_JOB}` に無い。消すか名前を合わせる"
        for name in STEPS if name not in names
    ]
    return unlisted + stale


def check_pr_calls(check_pr: Path, *args: str, scope: str = "") -> list[Command]:
    """Run check_pr.sh with a stand-in cargo and return the cargo calls it makes."""
    with tempfile.TemporaryDirectory() as temporary:
        root = Path(temporary)
        scripts = root / "repo" / "scripts"
        scripts.mkdir(parents=True)
        shutil.copy(check_pr, scripts / "check_pr.sh")
        for name in STUBBED_SCRIPTS:
            write(scripts / name, SCOPE if name == "select_rust_scope.py" else "")
        for crate in scope.split() or ["fraktor-actor"]:
            (root / "repo" / "crates" / crate).mkdir(parents=True, exist_ok=True)
        bin_dir = root / "bin"
        bin_dir.mkdir()
        write(bin_dir / "cargo", CARGO)
        write(bin_dir / "git", GIT)
        os.symlink(sys.executable, bin_dir / "python3")
        log = root / "cargo.log"
        log.touch()
        env = {
            "PATH": f"{bin_dir}:/usr/bin:/bin", "HOME": temporary, "FRAKTOR_CHECK_PR_QUEUED": "1",
            "FRAKTOR_CHECK_PR_LOG_DIR": str(root / "logs"), "CHECK_PR_CARGO_LOG": str(log), "CHECK_PR_SCOPE": scope,
        }
        result = subprocess.run(
            ["bash", str(scripts / "check_pr.sh"), *args], cwd=root / "repo", env=env,
            capture_output=True, text=True, timeout=60, check=False,
        )
        if result.returncode != 0:
            raise RuntimeError(f"check_pr.sh under the stand-in cargo exited {result.returncode}:\n{result.stdout}{result.stderr}")
        calls = []
        for line in log.read_text(encoding="utf-8").splitlines():
            rustflags, _, argv = line.partition("\t")
            calls.append((rustflags, normalize(["cargo", *argv.split()])))
        return calls


def write(path: Path, text: str) -> None:
    path.write_text(text, encoding="utf-8")
    path.chmod(0o755)


def matches(expected: tuple[str, ...], call: tuple[str, ...]) -> bool:
    return len(expected) == len(call) and all("$" in want or want == got for want, got in zip(expected, call))


def missing_commands(workflow: dict, calls: list[Command]) -> list[Command]:
    missing = []
    for rustflags, command in ci_commands(workflow):
        text = " ".join(command)
        if text in MERGE_GROUP_ONLY:
            continue
        wanted = tuple(EQUIVALENT[text].split()) if text in EQUIVALENT else command
        if not any(flags == rustflags and matches(wanted, call) for flags, call in calls):
            missing.append((rustflags, command))
    return missing


def check_pr_violations(path: str, workflow: dict, make: Callable[[str, str], object],
                        check_pr: Path | None = None) -> list:
    """Violations (built by `make(rule, message)`) for each check-job command check_pr.sh --all does not run."""
    if Path(path).name != "ci.yml" or CHECK_JOB not in (workflow.get("jobs") or {}):
        return []
    calls = check_pr_calls(check_pr or CHECK_PR, "--all")
    return [make("check-pr", message) for message in step_messages(workflow)] + [
        make("check-pr", (
            f"job `{CHECK_JOB}` の `{'RUSTFLAGS=' + repr(flags) + ' ' if flags else ''}{' '.join(command)}` を "
            "scripts/check_pr.sh が --all で流さない。merge group で初めて落ちる。check_pr.sh に同じコマンドを足す"
            "（merge group だけで流すなら、理由を付けて scripts/check_workflows_check_pr.py の MERGE_GROUP_ONLY に載せ、人の承認を取る）"
        ))
        for flags, command in missing_commands(workflow, calls)
    ]
