#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Compares the tests of two sides of a change: before (main) and after (the branch).

Two lists are compared (docs/design/issue-931-crate-split.md §9.7):

* ``runs``: the tests that CI actually ran, read from the logs of two runs of
  ci.yml. Each test is keyed by (job, step, binary, test) and keeps its status.
* ``sources``: the ``#[test]`` functions in the sources of two git refs, keyed
  by (file, function).

A test on the before side that is missing on the after side fails the
comparison, and so does a test that ran and passed before but did not pass
after. Tests that moved are listed in a map file, so their old name counts as
their new one; a test that moved to another job or step is listed with both
places.

Usage:
    python3 scripts/compare_test_runs.py runs --before-run <id> --after-run <id> [--map <file>]
    python3 scripts/compare_test_runs.py sources --before-ref origin/main --after-ref HEAD [--map <file>]
    python3 scripts/compare_test_runs.py list (--run <id> | --log <file>) [--select <name prefix>]

See docs/design/ci-branch-run.md for the map format and the whole procedure.
"""

from __future__ import annotations

import argparse
import re
import subprocess
import sys
from collections import Counter
from dataclasses import dataclass, field
from pathlib import Path

REPO = "ideo-plus/fraktor-rs"

# libtest prints the status right after the name, but a test's captured
# output can land between them: "test a ... [WARN] ..." and then "ok" on a
# later line, or "ok[ERROR] ..." with the output glued on.
STATUS = r"(ok|FAILED|ignored(?:, [^\[]*)?)(?:\[.*)?"
TEST_LINE = re.compile(r"^test (.+?) \.\.\. ?(.*)$")
STATUS_ONLY = re.compile(rf"^{STATUS}$")
RUNNING = re.compile(r"^\s*Running (\S+(?: \S+)?) \((.+)\)$")
DOC_TESTS = re.compile(r"^\s*Doc-tests (\S+)$")
RESULT = re.compile(r"^test result: \w+\. (\d+) passed; (\d+) failed; (\d+) ignored;")
TIMESTAMP = re.compile(r"^﻿?\d{4}-\d\d-\d\dT[\d:.]+Z ?")
DOC_LINE = re.compile(r" \(line \d+\)$")
TEST_ATTRIBUTE = re.compile(r"^\s*#\[test\]\s*$")
QUIET = "(--quiet: names not printed)"
FN_NAME = re.compile(r"^\s*(?:pub(?:\([^)]*\))? )?(?:const )?(?:async )?(?:unsafe )?fn (\$?\w+)")
BETWEEN = re.compile(r"^\s*(?:#\[.*|//.*)?$")


@dataclass(frozen=True, order=True)
class Ran:
    job: str
    step: str
    binary: str
    test: str
    status: str


@dataclass
class RunLog:
    tests: list[Ran] = field(default_factory=list)
    # (job, step, binary, parsed, summary): blocks whose parsed counts of
    # passed, failed and ignored tests differ from libtest's own "test result:"
    # line. Comparing each status, not only the total, catches a line of
    # captured output that took the place of a test's real status.
    mismatches: list[tuple[str, str, str, str, str]] = field(default_factory=list)


def binary_label(kind_and_source: str, executable: str) -> str:
    """Names a test binary the same way on Linux and Windows, without its hash."""
    source = kind_and_source.replace("\\", "/")
    stem = re.split(r"[\\/]", executable)[-1]
    stem = re.sub(r"\.exe$", "", stem)
    stem = re.sub(r"-[0-9a-f]{16}$", "", stem)
    return f"{source} [{stem}]"


def counts(summary: tuple[int, ...] | None) -> str:
    if summary is None:
        return "no test result line"
    return "{} passed, {} failed, {} ignored".format(*summary)


def normalize_status(status: str) -> str:
    return "ignored" if status.startswith("ignored") else status


@dataclass
class Block:
    """The stdout of one test binary, from "running N tests" to "test result:"."""

    tests: list[tuple[str, str]] = field(default_factory=list)
    pending: list[str] = field(default_factory=list)
    # passed, failed, ignored from "test result:"; None until that line comes.
    summary: tuple[int, int, int] | None = None


def parse_log(text: str) -> RunLog:
    """Reads `gh run view --log` output: one "job<TAB>step<TAB>timestamp line" per line.

    Cargo writes "Running <binary>" to stderr and libtest writes the tests to
    stdout, and the log does not keep their order, so a "Running" line can
    come after the tests of its binary. The n-th "Running" (or "Doc-tests")
    line of a step names the n-th block of test lines of that step.
    """
    labels: dict[tuple[str, str], list[str]] = {}
    blocks: dict[tuple[str, str], list[Block]] = {}
    open_block: dict[tuple[str, str], Block] = {}

    for raw in text.splitlines():
        parts = raw.split("\t", 2)
        if len(parts) != 3:
            continue
        job, step, rest = parts
        context = (job, step)
        line = TIMESTAMP.sub("", rest).rstrip()
        if match := RUNNING.match(line):
            labels.setdefault(context, []).append(binary_label(match.group(1), match.group(2)))
            continue
        if match := DOC_TESTS.match(line):
            labels.setdefault(context, []).append(f"doc [{match.group(1)}]")
            continue
        if re.match(r"^running \d+ tests?$", line):
            open_block[context] = Block()
            blocks.setdefault(context, []).append(open_block[context])
            continue
        block = open_block.get(context)
        if block is None:
            continue
        if match := RESULT.match(line):
            passed, failed, ignored = (int(group) for group in match.groups())
            block.summary = (passed, failed, ignored)
            del open_block[context]
            continue
        if match := TEST_LINE.match(line):
            name = DOC_LINE.sub("", match.group(1))
            if status := re.match(rf"^{STATUS}$", match.group(2)):
                block.tests.append((name, status.group(1)))
            else:
                block.pending.append(name)
            continue
        if (match := STATUS_ONLY.match(line)) and block.pending:
            block.tests.append((block.pending.pop(0), match.group(1)))

    log = RunLog()
    for context in sorted(set(labels) | set(blocks)):
        job, step = context
        names, found = labels.get(context, []), blocks.get(context, [])
        if not names and all(block.summary and not block.tests for block in found):
            # `cargo test --quiet` prints no names: compare the step's counts.
            for block in found:
                for status, count in zip(("ok", "FAILED", "ignored"), block.summary or ()):
                    log.tests.extend(Ran(job, step, QUIET, QUIET, status) for _ in range(count))
            continue
        if len(names) != len(found):
            log.mismatches.append((job, step, "the binaries", f"{len(found)} blocks", f"{len(names)} binaries"))
        for label, block in zip(names, found):
            for name, status in block.tests:
                log.tests.append(Ran(job, step, label, name, normalize_status(status)))
            read = Counter(normalize_status(status) for _, status in block.tests)
            parsed = tuple(read[status] for status in ("ok", "FAILED", "ignored"))
            if parsed != block.summary:
                log.mismatches.append((job, step, label, counts(parsed), counts(block.summary)))
    return log


@dataclass(frozen=True)
class Mapping:
    old: str
    new: str

    def apply(self, name: str) -> str | None:
        if self.old.endswith("*"):
            prefix = self.old[:-1]
            return self.new[:-1] + name[len(prefix) :] if name.startswith(prefix) else None
        return self.new if name == self.old else None


@dataclass(frozen=True)
class Place:
    """A test that ran in one job and step before and in another after."""

    job: str
    step: str
    new_job: str
    new_step: str
    mapping: Mapping

    def apply(self, job: str, step: str, name: str) -> tuple[str, str, str] | None:
        if (job, step) != (self.job, self.step):
            return None
        moved = self.mapping.apply(name)
        return None if moved is None else (self.new_job, self.new_step, moved)


def read_map(path: Path | None) -> dict[str, list]:
    """Reads "kind<TAB>old<TAB>new" lines; kind is `ran` or `source`; `#` starts a comment.

    A `ran` name is "binary::test" and a `source` name is "file::function". An
    old name ending in `*` maps every name with that prefix, and its new name
    ends in `*` too.

    A `place` line moves ran tests to another job and step as well:
    "place<TAB>job<TAB>step<TAB>old<TAB>new job<TAB>new step<TAB>new".
    """
    maps: dict[str, list] = {"ran": [], "source": [], "place": []}
    if path is None:
        return maps
    for number, line in enumerate(path.read_text(encoding="utf-8").splitlines(), 1):
        if not line.strip() or line.lstrip().startswith("#"):
            continue
        fields = line.split("\t")
        if fields[0] == "place" and len(fields) == 7:
            _, job, step, old, new_job, new_step, new = fields
        elif len(fields) == 3 and fields[0] in ("ran", "source"):
            job = step = new_job = new_step = ""
            _, old, new = fields
        else:
            raise ValueError(
                f"{path}:{number}: expected kind<TAB>old<TAB>new (kind ran or source), "
                "or place<TAB>job<TAB>step<TAB>old<TAB>new job<TAB>new step<TAB>new"
            )
        if old.endswith("*") != new.endswith("*"):
            raise ValueError(f"{path}:{number}: both names or neither must end in *")
        if fields[0] == "place":
            maps["place"].append(Place(job, step, new_job, new_step, Mapping(old, new)))
        else:
            maps[fields[0]].append(Mapping(old, new))
    return maps


def remap(name: str, mappings: list[Mapping]) -> str:
    for mapping in mappings:
        if (moved := mapping.apply(name)) is not None:
            return moved
    return name


@dataclass
class RunDiff:
    missing: Counter[tuple[str, str, str]]
    added: Counter[tuple[str, str, str]]
    # (job, step, test, before status, after status)
    changed: list[tuple[str, str, str, str, str]]

    @property
    def failed(self) -> bool:
        return bool(self.missing) or any(before == "ok" for *_, before, _ in self.changed)


def relocate(test: Ran, mappings: list[Mapping], places: list[Place]) -> tuple[str, str, str]:
    """The job, step and name `test` has after the change, by the map."""
    name = f"{test.binary}::{test.test}"
    for place in places:
        if (moved := place.apply(test.job, test.step, name)) is not None:
            return moved
    return test.job, test.step, remap(name, mappings)


def compare_runs(
    before: list[Ran], after: list[Ran], mappings: list[Mapping], places: list[Place] | None = None
) -> RunDiff:
    def keyed(tests: list[Ran], rename: bool) -> Counter[tuple[str, str, str, str]]:
        keys: Counter[tuple[str, str, str, str]] = Counter()
        for test in tests:
            if rename:
                job, step, name = relocate(test, mappings, places or [])
            else:
                job, step, name = test.job, test.step, f"{test.binary}::{test.test}"
            keys[(job, step, name, test.status)] += 1
        return keys

    old, new = keyed(before, True), keyed(after, False)
    gone, came = old - new, new - old
    changed = []
    for job, step, name, status in sorted(gone):
        for other in sorted(key for key in came if key[:3] == (job, step, name)):
            pairs = min(gone[(job, step, name, status)], came[other])
            for _ in range(pairs):
                changed.append((job, step, name, status, other[3]))
            gone[(job, step, name, status)] -= pairs
            came[other] -= pairs
    missing = Counter({key[:3]: count for key, count in (+gone).items()})
    added = Counter({key[:3]: count for key, count in (+came).items()})
    return RunDiff(missing, added, changed)


def scan_sources(files: dict[str, str]) -> Counter[str]:
    """Counts "file::function" for each `#[test]` attribute line and the `fn` after it.

    A `#[test]` in a `macro_rules!` body counts once, under the macro's
    fragment name (`$name`); its expansions show up only in the runs.
    """
    found: Counter[str] = Counter()
    for path, text in files.items():
        lines = text.splitlines()
        for index, line in enumerate(lines):
            if not TEST_ATTRIBUTE.match(line):
                continue
            name = "?"
            for following in lines[index + 1 :]:
                if match := FN_NAME.match(following):
                    name = match.group(1)
                    break
                if not BETWEEN.match(following):
                    break
            found[f"{path}::{name}"] += 1
    return found


def sources_at(ref: str, root: Path) -> dict[str, str]:
    """Reads every tracked `.rs` file at `ref` that has a `#[test]` line, without a checkout."""
    listed = subprocess.run(
        ["git", "grep", "-l", "-E", r"^[[:space:]]*#\[test\][[:space:]]*$", ref, "--", "*.rs"],
        cwd=root,
        capture_output=True,
        text=True,
        check=False,
    )
    if listed.returncode not in (0, 1):
        raise RuntimeError(listed.stderr.strip())
    files = {}
    for entry in listed.stdout.splitlines():
        path = entry.split(":", 1)[1]
        files[path] = subprocess.run(
            ["git", "show", f"{ref}:{path}"], cwd=root, capture_output=True, text=True, check=True
        ).stdout
    return files


def compare_sources(before: Counter[str], after: Counter[str], mappings: list[Mapping]) -> tuple[Counter[str], Counter[str]]:
    moved: Counter[str] = Counter()
    for name, count in before.items():
        moved[remap(name, mappings)] += count
    return moved - after, after - moved


def fetch_log(run: str, repo: str) -> str:
    return subprocess.run(
        ["gh", "run", "view", run, "-R", repo, "--log"], capture_output=True, text=True, check=True
    ).stdout


def head_sha(run: str, repo: str) -> str:
    return subprocess.run(
        ["gh", "run", "view", run, "-R", repo, "--json", "headSha", "-q", ".headSha"],
        capture_output=True,
        text=True,
        check=True,
    ).stdout.strip()


def runs_table(before: list[Ran], after: list[Ran], diff: RunDiff) -> list[str]:
    steps = sorted({(test.job, test.step) for test in before + after})
    lines = ["| job | step | before | after | missing | status changed | added |", "|:--|:--|--:|--:|--:|--:|--:|"]
    for job, step in steps:
        count_before = sum(1 for test in before if (test.job, test.step) == (job, step))
        count_after = sum(1 for test in after if (test.job, test.step) == (job, step))
        missing = sum(count for key, count in diff.missing.items() if key[:2] == (job, step))
        changed = sum(1 for entry in diff.changed if entry[:2] == (job, step))
        added = sum(count for key, count in diff.added.items() if key[:2] == (job, step))
        lines.append(f"| {job} | {step} | {count_before} | {count_after} | {missing} | {changed} | {added} |")
    lines.append(
        f"| **total** | | {len(before)} | {len(after)} | {sum(diff.missing.values())} | {len(diff.changed)} "
        f"| {sum(diff.added.values())} |"
    )
    return lines


def report_mismatches(side: str, log: RunLog) -> None:
    for job, step, label, parsed, summary in log.mismatches:
        print(f"PARSE {side}: {job} / {step} / {label}: read {parsed}, libtest reported {summary}", file=sys.stderr)


def run_list(args: argparse.Namespace) -> int:
    """Prints every test a run ran, one "job<TAB>step<TAB>binary::test<TAB>status" line each."""
    log = parse_log(args.log.read_text(encoding="utf-8") if args.log else fetch_log(args.run, args.repo))
    report_mismatches("run", log)
    for test in sorted(log.tests):
        name = f"{test.binary}::{test.test}"
        if any(name.startswith(prefix) for prefix in args.select or [""]):
            print(f"{test.job}\t{test.step}\t{name}\t{test.status}")
    return 1 if log.mismatches else 0


def run_runs(args: argparse.Namespace) -> int:
    maps = read_map(args.map)
    mappings, places = maps["ran"], maps["place"]
    logs = {}
    for side, run, path in (("before", args.before_run, args.before_log), ("after", args.after_run, args.after_log)):
        text = path.read_text(encoding="utf-8") if path else fetch_log(run, args.repo)
        logs[side] = parse_log(text)
        report_mismatches(side, logs[side])
    before, after = logs["before"].tests, logs["after"].tests
    diff = compare_runs(before, after, mappings, places)
    if args.before_run and args.after_run and not (args.before_log or args.after_log):
        print(f"before: run {args.before_run} ({head_sha(args.before_run, args.repo)})")
        print(f"after: run {args.after_run} ({head_sha(args.after_run, args.repo)})")
        print()
    print("\n".join(runs_table(before, after, diff)))
    for (job, step, name), count in sorted(diff.missing.items()):
        print(f"MISSING {job} / {step} / {name}" + (f" x{count}" if count > 1 else ""))
    for job, step, name, old, new in diff.changed:
        print(f"CHANGED {job} / {step} / {name}: {old} -> {new}")
    if args.verbose:
        for (job, step, name), count in sorted(diff.added.items()):
            print(f"ADDED {job} / {step} / {name}" + (f" x{count}" if count > 1 else ""))
    mismatched = logs["before"].mismatches or logs["after"].mismatches
    return 1 if diff.failed or mismatched else 0


def run_sources(args: argparse.Namespace) -> int:
    mappings = read_map(args.map)["source"]
    root = Path(__file__).resolve().parents[1]
    before = scan_sources(sources_at(args.before_ref, root))
    after = scan_sources(sources_at(args.after_ref, root))
    missing, added = compare_sources(before, after, mappings)
    print("| side | ref | #[test] |")
    print("|:--|:--|--:|")
    for side, ref, found in (("before", args.before_ref, before), ("after", args.after_ref, after)):
        sha = subprocess.run(["git", "rev-parse", "--short", ref], cwd=root, capture_output=True, text=True, check=True)
        print(f"| {side} | {ref} ({sha.stdout.strip()}) | {sum(found.values())} |")
    for name, count in sorted(missing.items()):
        print(f"MISSING {name}" + (f" x{count}" if count > 1 else ""))
    for name, count in sorted(added.items()):
        print(f"ADDED {name}" + (f" x{count}" if count > 1 else ""))
    return 1 if missing else 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    commands = parser.add_subparsers(dest="command", required=True)
    runs = commands.add_parser("runs", help="compare the tests two CI runs ran")
    runs.add_argument("--before-run")
    runs.add_argument("--after-run")
    runs.add_argument("--before-log", type=Path, help="read a saved `gh run view --log` instead of fetching")
    runs.add_argument("--after-log", type=Path, help="read a saved `gh run view --log` instead of fetching")
    runs.add_argument("--repo", default=REPO)
    runs.add_argument("--map", type=Path)
    runs.add_argument("--verbose", action="store_true", help="also list the added tests")
    sources = commands.add_parser("sources", help="compare the #[test] functions of two git refs")
    sources.add_argument("--before-ref", required=True)
    sources.add_argument("--after-ref", required=True)
    sources.add_argument("--map", type=Path)
    listing = commands.add_parser("list", help="list the tests one CI run ran")
    source = listing.add_mutually_exclusive_group(required=True)
    source.add_argument("--run")
    source.add_argument("--log", type=Path, help="read a saved `gh run view --log` instead of fetching")
    listing.add_argument("--repo", default=REPO)
    listing.add_argument("--select", action="append", help="only names (binary::test) with this prefix; repeatable")
    args = parser.parse_args(argv)
    if args.command == "list":
        return run_list(args)
    if args.command == "runs":
        for side in ("before", "after"):
            if not (getattr(args, f"{side}_run") or getattr(args, f"{side}_log")):
                parser.error(f"--{side}-run or --{side}-log is required")
        return run_runs(args)
    return run_sources(args)


if __name__ == "__main__":
    sys.exit(main())
