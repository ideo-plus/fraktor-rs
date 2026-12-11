#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Match ci.yml's jobs against scripts/check_pr.sh (#1956, #1960, #2043).

Since #2043 a PR to main runs the full workspace check and secondary matrix
(heavy Linux jobs on self-hosted `fraktor-pr`, OS-specific jobs on GitHub
runners), while merge_group runs only the core jobs (`check`, `quint-parts`,
`quint`, `Fraktor CI Gate`) on self-hosted `fraktor` runners. Keeping
check_pr.sh aligned with ci.yml still catches failures before the push.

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

Every job of ci.yml, each row of a fixed `os` matrix on its own, is in JOBS,
which says where it runs before merge_group (#1960): in check_pr.sh, or only
in merge_group or on a manual run, with the reason. A job added to ci.yml
without an entry fails, and so does an entry left after its job is gone. The
cargo commands of the other jobs check_pr.sh runs are matched as the check
job's are, and each script such a job runs with python3 has to be in
check_pr.sh.

`python3 scripts/check_workflows_check_pr.py --merge-group-only '<command>'`
exits 0 when the command is in MERGE_GROUP_ONLY; check_pr.sh emits a
`::warning::` when a machine runs such a command, so its entry can be removed
once a machine can run it without failing unrelated PRs.
"""

from __future__ import annotations

import argparse
import os
import re
import shlex
import shutil
import subprocess
import sys
import tempfile
from collections.abc import Callable, Iterable
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

import select_check_pr_jobs  # noqa: E402

ROOT = Path(__file__).resolve().parent.parent
CHECK_PR = ROOT / "scripts" / "check_pr.sh"
CHECK_JOB = "check"
# Commands of the jobs check_pr.sh runs that it does not run itself, with the reason. A human approves each entry.
MERGE_GROUP_ONLY: dict[str, str] = {
    "cargo test --manifest-path scripts/issue-263/irq-model/Cargo.toml --target armv5te-unknown-linux-gnueabi": (
        "Spark の image に qemu-user と armv5te のリンカが無い（j5ik2o/heavy-queue#15、中将の承認 2026-12-08）。"
        "host の試験は 64 bit の atomic がある target で組むので、armv5te だけが組む critical-section の版の"
        "カウンタ（割り込みが区間の中で起きても次の値を区間の後で返すこと）は host では確かめられない。"
        "image に道具が入ると check_pr.sh が流し、この行が残っていると ::warning:: を出す"
    ),
}
LOCAL = "local"
CI_ONLY = "ci-only"
MERGE_GROUP = "merge-group"
DISPATCH = "dispatch"
# Where each job of ci.yml runs before merge_group (#1960). LOCAL: check_pr.sh
# runs it (its cargo commands are matched); MERGE_GROUP: only merge_group runs
# it, with the reason; DISPATCH: only a manual run that names it; CI_ONLY: it
# checks nothing. A row of a fixed `os` matrix is `job (os)`. A human approves
# each entry that is not LOCAL.
JOBS = {
    "check": (LOCAL, "check_pr.sh。step ごとの対応は STEPS"),
    "quint-parts": (CI_ONLY, "quint の part を選ぶだけで、何も検査しない"),
    "pr-ci-jobs": (CI_ONLY, "PR の段で重いジョブ 6 本のどれを流すかを選ぶだけで、何も検査しない（#2281）"),
    "docs-check": (LOCAL, "check_pr.sh の fast gates。md だけの PR で check の代わりに流す（元帥承認 msg_f6aaa0e1b015）"),
    "quint": (MERGE_GROUP, (
        "specs・fixtures・mbt の3つ。PR の段で自前 fraktor-pr、merge_group で自前 fraktor が流す（#2043）。"
        "手元の check_pr.sh には未組み込み（予定：#2009）"
    )),
    "no-std-reentry": (LOCAL, "check_pr.sh の [rust 5/7] no-std reentry verify (#689)"),
    "kernel-no-std": (LOCAL, "check_pr.sh の [jobs] kernel-no-std"),
    "id-allocator": (LOCAL, "check_pr.sh の [jobs] id-allocator。armv5te の行は PR の段の ubuntu-latest で流す"),
    "execution-host-link-check (ubuntu-latest)": (LOCAL, "check_pr.sh の [jobs] execution-host-link-check（Spark は linux の ARM64）"),
    "execution-host-link-check (macos-15-intel)": (MERGE_GROUP, (
        "Apple の ld64 の行。Spark では流せないため PR の段と push: main の macos-15-intel で流す（#2043）"
    )),
    "embedded-link-check": (LOCAL, "check_pr.sh の [jobs] embedded-link-check"),
    "fsm-timer-scan-coverage": (LOCAL, "check_pr.sh の [jobs] fsm-timer-scan-coverage"),
    "condition-one-coverage": (LOCAL, "check_pr.sh の [jobs] condition-one-coverage"),
    "windows": (MERGE_GROUP, "Spark では流せない（Windows）ため PR の段と push: main の windows-latest で流す（#2043）"),
    "cargo-mutants": (DISPATCH, "workflow_dispatch の jobs=cargo-mutants だけ。merge group でも流れない"),
    "bug-pr-mbt": (DISPATCH, "workflow_dispatch の jobs=bug-pr-mbt だけ。PR の段の判定は bug-pr-mbt.yml"),
    "ignored-tests": (DISPATCH, "workflow_dispatch の jobs=ignored-tests だけ。毎晩の分は ignored-tests.yml"),
}
# Each step of the check job that has a `run`, by the name YAML reads (a ` #` starts a comment).
STEPS = {
    "Record the job's start": (CI_ONLY, "records the start for `Run time against the limit`; it checks nothing"),
    "Verify PR test merge parents": (CI_ONLY, "the parents of the PR's test merge exist only in a pull_request run"),
    "Verify merge group parents": (CI_ONLY, "the group's base and head exist only in a merge_group run"),
    "Ignored tests name no issue this PR closes (#1557)": (CI_ONLY, "reads the issues the PR or the group closes from GitHub; the PR's run checks it too"),
    "Report Quint and MBT gaps": (CI_ONLY, "the report fails nothing; its test report_qnt_gaps_test.py fetches commits of main's history and runs here in the PR's run too"),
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
    "MBT replays are selected": (LOCAL, "MBT replays are selected (check), after check_pr.sh's cargo test wrapped in mbt_test_selection.py; a scoped run checks the replays of its packages (#1960)"),
    "Report candidate MBT replay selection": (CI_ONLY, "a report with continue-on-error; it fails nothing"),
    "Run time against the limit": (CI_ONLY, "a warning about the job's own run time; it fails nothing"),
}
# Commands check_pr.sh runs in a form that covers the check job's one.
EQUIVALENT = {"cargo fmt --check": "cargo fmt --all -- --check"}
IGNORED_FLAGS = {"--locked", "--quiet"}
# Scripts check_pr.sh calls that the stand-in replaces; each succeeds, and a python one records its path.
STUBBED_SCRIPTS = (
    "scripts/local_rust_pause_guard.py", "scripts/select_fast_gates.py", "scripts/check_fast_gates.sh",
    "scripts/check_crate_dependencies_test.py", "scripts/check_crate_dependencies.py", "scripts/syn_check_at_base.sh",
    "scripts/check_execution_host_definers_test.py", "scripts/check_execution_host_definers.py",
    "scripts/check_kernel_source_tests_manifest_test.py", "scripts/check_kernel_source_tests_manifest.py",
    "scripts/condition_one_coverage.py", "scripts/fsm_timer_scan_coverage.py",
    "tools/execution-host-link-check/check_test.py", "tools/execution-host-link-check/check.py",
    "tools/embedded-link-check/check_test.py", "tools/embedded-link-check/check.py",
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
JOB_SELECTION = (
    "#!/usr/bin/env python3\nimport os, sys\n"
    "print(os.environ['CHECK_PR_ALL_JOBS'] if sys.argv[-1] == 'all' else os.environ.get('CHECK_PR_JOBS', ''))\n"
)
# `run ... -- <command>` runs the command; `check` passes.
MBT_SELECTION = (
    "#!/usr/bin/env python3\nimport os, subprocess, sys\n"
    "open(os.environ['CHECK_PR_SCRIPT_LOG'], 'a').write(os.path.relpath(sys.argv[0]) + '\\n')\n"
    "if '--' in sys.argv:\n    sys.exit(subprocess.run(sys.argv[sys.argv.index('--') + 1:]).returncode)\n"
)
RECORD = (
    "#!/usr/bin/env python3\nimport os, sys\n"
    "open(os.environ['CHECK_PR_SCRIPT_LOG'], 'a').write(os.path.relpath(sys.argv[0]) + '\\n')\n"
)
# A stubbed shell script records its path and its arguments.
RECORD_SHELL = '#!/bin/sh\necho "${0#./} $*" >> "$CHECK_PR_SCRIPT_LOG"\n'
# `--merge-group-only` answers "not listed", so the run goes on as on a machine whose entry is gone.
NOT_LISTED = "#!/usr/bin/env python3\nimport sys\nsys.exit(1)\n"
# The machine has the armv5te linker and qemu-user, so check_pr.sh takes the same path on every
# machine the lint runs on; rustc prints no 64-bit atomics for armv5te.
TOOLS = ("qemu-arm", "arm-linux-gnueabi-gcc", "rustc", "rustup")
# The coverage stage pipes cargo into jq and needs an executable back.
JQ = "#!/bin/sh\ncat > /dev/null\necho /bin/sh\n"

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


def run_steps(workflow: dict, job_id: str = CHECK_JOB) -> list[dict]:
    job = ((workflow.get("jobs") or {}).get(job_id)) or {}
    return [step for step in job.get("steps") or [] if isinstance(step.get("run"), str)]


def job_rows(workflow: dict) -> dict[str, str]:
    """Each job of the workflow by its row in JOBS (`job (os)` for a fixed `os` matrix), mapped to its job id."""
    rows = {}
    for job_id, job in (workflow.get("jobs") or {}).items():
        oses = (((job or {}).get("strategy") or {}).get("matrix") or {}).get("os")
        if isinstance(oses, list):
            rows.update({f"{job_id} ({os_name})": job_id for os_name in oses})
        else:
            rows[job_id] = job_id
    return rows


def local_jobs(workflow: dict) -> list[str]:
    """The ids of the jobs check_pr.sh runs, a job with a matrix counting when one of its rows does."""
    return list(dict.fromkeys(job_id for row, job_id in job_rows(workflow).items() if JOBS.get(row, ("",))[0] == LOCAL))


def env_rustflags(scopes: Iterable[dict]) -> str:
    """RUSTFLAGS as the workflow, the job and the step set it, the later one winning (an empty value too)."""
    rustflags = ""
    for scope in scopes:
        env = scope.get("env") or {}
        if "RUSTFLAGS" in env:
            rustflags = str(env["RUSTFLAGS"] if env["RUSTFLAGS"] is not None else "")
    return rustflags


def ci_commands(workflow: dict, job_id: str = CHECK_JOB) -> list[Command]:
    job = ((workflow.get("jobs") or {}).get(job_id)) or {}
    return [
        (env_rustflags((workflow, job, step)) if rustflags is None else rustflags, command)
        for step in run_steps(workflow, job_id)
        for rustflags, command in cargo_commands(step["run"])
    ]


def job_messages(workflow: dict) -> list[str]:
    rows = job_rows(workflow)
    unlisted = [
        f"ci.yml の job `{row}` が scripts/check_workflows_check_pr.py の JOBS に無い。PR を出す前にどこで流れるかを書く"
        "（check_pr.sh に足すか、merge group だけ・手動だけの理由を書いて人の承認を取る）"
        for row in rows if row not in JOBS
    ]
    stale = [f"JOBS の `{row}` に当たる job が ci.yml に無い。消すか名前を合わせる" for row in JOBS if row not in rows]
    return unlisted + stale


PYTHON_SCRIPT = re.compile(r"python3\s+((?:scripts|tools)/\S+\.py)")
# Scripts of those jobs check_pr.sh does not run, with the reason.
REPORT_ONLY = {
    "scripts/report_qnt_gaps.py": "the step `Report candidate MBT replay selection` reports with continue-on-error and fails nothing",
}


def script_messages(workflow: dict, ran: list[str]) -> list[str]:
    """Each python3 script a job other than check runs, when check_pr.sh runs the job, has to run in check_pr.sh --all."""
    return [
        f"job `{job_id}` の `{script}` を scripts/check_pr.sh が流さない。JOBS では check_pr.sh で流すことになっている"
        for job_id in local_jobs(workflow) if job_id != CHECK_JOB
        for step in run_steps(workflow, job_id)
        for script in dict.fromkeys(PYTHON_SCRIPT.findall(step["run"]))
        if script not in REPORT_ONLY and script not in ran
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


def check_pr_calls(check_pr: Path, *args: str, scope: str = "", jobs: str = "") -> list[Command]:
    """Run check_pr.sh with a stand-in cargo and return the cargo calls it makes."""
    return check_pr_run(check_pr, *args, scope=scope, jobs=jobs)[0]


def check_pr_run(check_pr: Path, *args: str, scope: str = "", jobs: str = "") -> tuple[list[Command], list[str]]:
    """Run check_pr.sh with a stand-in cargo; return the cargo calls and the stubbed python scripts it runs."""
    with tempfile.TemporaryDirectory() as temporary:
        root = Path(temporary)
        repo = root / "repo"
        scripts = repo / "scripts"
        scripts.mkdir(parents=True)
        shutil.copy(check_pr, scripts / "check_pr.sh")
        stubs = {
            **{name: RECORD if name.endswith(".py") else RECORD_SHELL for name in STUBBED_SCRIPTS},
            "scripts/select_rust_scope.py": SCOPE,
            "scripts/select_check_pr_jobs.py": JOB_SELECTION, "scripts/mbt_test_selection.py": MBT_SELECTION,
            "scripts/check_workflows_check_pr.py": NOT_LISTED,
        }
        for name, text in stubs.items():
            (repo / name).parent.mkdir(parents=True, exist_ok=True)
            write(repo / name, text)
        for crate in scope.split() or ["fraktor-actor"]:
            (root / "repo" / "crates" / crate).mkdir(parents=True, exist_ok=True)
        bin_dir = root / "bin"
        bin_dir.mkdir()
        write(bin_dir / "cargo", CARGO)
        write(bin_dir / "git", GIT)
        write(bin_dir / "jq", JQ)
        for tool in TOOLS:
            write(bin_dir / tool, "#!/bin/sh\n")
        os.symlink(sys.executable, bin_dir / "python3")
        log = root / "cargo.log"
        log.touch()
        script_log = root / "scripts.log"
        script_log.touch()
        env = {
            "PATH": f"{bin_dir}:/usr/bin:/bin", "HOME": temporary, "FRAKTOR_CHECK_PR_QUEUED": "1",
            "FRAKTOR_CHECK_PR_LOG_DIR": str(root / "logs"), "CHECK_PR_CARGO_LOG": str(log), "CHECK_PR_SCOPE": scope,
            "CHECK_PR_ALL_JOBS": " ".join(select_check_pr_jobs.JOBS),
            "CHECK_PR_JOBS": jobs, "CHECK_PR_SCRIPT_LOG": str(script_log),
        }
        result = subprocess.run(
            ["bash", str(scripts / "check_pr.sh"), "--core-only", *args], cwd=root / "repo", env=env,
            capture_output=True, text=True, timeout=60, check=False,
        )
        if result.returncode != 0:
            raise RuntimeError(f"check_pr.sh under the stand-in cargo exited {result.returncode}:\n{result.stdout}{result.stderr}")
        calls = []
        for line in log.read_text(encoding="utf-8").splitlines():
            rustflags, _, argv = line.partition("\t")
            calls.append((rustflags, normalize(["cargo", *argv.split()])))
        return calls, script_log.read_text(encoding="utf-8").splitlines()


def write(path: Path, text: str) -> None:
    path.write_text(text, encoding="utf-8")
    path.chmod(0o755)


def matches(expected: tuple[str, ...], call: tuple[str, ...]) -> bool:
    return len(expected) == len(call) and all("$" in want or want == got for want, got in zip(expected, call))


def missing_commands(workflow: dict, calls: list[Command]) -> list[tuple[str, str, tuple[str, ...]]]:
    """The (job, RUSTFLAGS, command) of each cargo command of a job check_pr.sh runs that it does not run."""
    missing = []
    for job_id, (rustflags, command) in ((j, c) for j in local_jobs(workflow) for c in ci_commands(workflow, j)):
        text = " ".join(command)
        if text in MERGE_GROUP_ONLY:
            continue
        wanted = tuple(EQUIVALENT[text].split()) if text in EQUIVALENT else command
        if not any(flags == rustflags and matches(wanted, call) for flags, call in calls):
            missing.append((job_id, rustflags, command))
    return missing


def check_pr_violations(path: str, workflow: dict, make: Callable[[str, str], object],
                        check_pr: Path | None = None) -> list:
    """Violations (built by `make(rule, message)`) for each job without a row and each command check_pr.sh --all does not run."""
    if Path(path).name != "ci.yml":
        return []
    if CHECK_JOB not in (workflow.get("jobs") or {}):
        # The steps, commands and scripts are matched against the check job; the table of jobs still holds.
        return [make("check-pr", message) for message in job_messages(workflow)]
    calls, ran = check_pr_run(check_pr or CHECK_PR, "--all")
    messages = job_messages(workflow) + step_messages(workflow) + script_messages(workflow, ran)
    return [make("check-pr", message) for message in messages] + [
        make("check-pr", (
            f"job `{job_id}` の `{'RUSTFLAGS=' + repr(flags) + ' ' if flags else ''}{' '.join(command)}` を "
            "scripts/check_pr.sh が --all で流さない。merge group で初めて落ちる。check_pr.sh に同じコマンドを足す"
            "（merge group だけで流すなら、理由を付けて scripts/check_workflows_check_pr.py の MERGE_GROUP_ONLY に載せ、人の承認を取る）"
        ))
        for job_id, flags, command in missing_commands(workflow, calls)
    ]


def main() -> int:
    parser = argparse.ArgumentParser(prog="python3 scripts/check_workflows_check_pr.py", allow_abbrev=False)
    parser.add_argument("--merge-group-only", required=True, metavar="COMMAND",
                        help="exit 0 when the command is in MERGE_GROUP_ONLY, 1 otherwise")
    command = " ".join(normalize(shlex.split(parser.parse_args().merge_group_only)))
    return 0 if command in MERGE_GROUP_ONLY else 1


if __name__ == "__main__":
    sys.exit(main())
