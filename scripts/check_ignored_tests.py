#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Checks the reasons of the ignored Rust tests (#1557).

A test is left out of `cargo test` only with a reason, and a reason that
names an issue stops being one when the issue is closed. Three rules, each
for the run that can judge it without stopping unrelated PRs:

``offline`` (fast gates, every CI check): every `#[ignore]`, and every
`ignore` inside a `#[cfg_attr(...)]`, gives a non-empty reason string.

``pr`` and ``merge-group`` (ci.yml's check): no ignore names an issue that
the PR closes, by a closing keyword or a link made in the PR's sidebar. A PR that fixes the bug an ignore waits for removes the ignore
in the same PR, so the test sees the fix. The issues are the PR's closing
issues as GitHub reads them now; a merge group takes those of every PR in it.
An ignore on a line the change adds must also name an open issue, by the
``closed`` rule: another PR may close the issue between this PR's run and its
merge (#1770 added an ignore for #1713, closed hours before, #1923). Only the
added lines are judged, so an issue closed by hand stops no unrelated PR, and
GitHub is read for states only when an added ignore names an issue. The
change is ``--diff-base``..the checked tree (``pr``: the tree's first parent,
the base of the PR's test merge) or ``--base``..``--head`` (``merge-group``).

``closed`` (the nightly run): no ignore names an issue or PR that is closed,
or a number that does not exist. Issues close outside PRs too, so this rule
sees the whole tree, and it is not a required check: an issue closed by hand
would otherwise stop every PR at once.

Attributes are found after comments and string literals are blanked out, so
`#[ignore]` written in either does not count, and one after `#[test]` on the
same line does. An issue is a reason's `#N`, or a link to an issue or PR of
the checked repository. Exit status: 0 passes, 1 found violations, 2 could
not read GitHub.

    python3 scripts/check_ignored_tests.py
    python3 scripts/check_ignored_tests.py --tree 1c05eca02^ closed --repo ideo-plus/fraktor-rs
"""

from __future__ import annotations

import argparse
import json
import re
import subprocess
import sys
import time
from dataclasses import dataclass
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from bug_pr_mbt import group_pull_requests  # noqa: E402
from bug_pr_mbt_github import Indeterminate, connection_nodes, fetch_queue_entries, gh_graphql, parse_queue_ref  # noqa: E402

ROOT = Path(__file__).resolve().parents[1]
DEFAULT_REPOSITORY = "ideo-plus/fraktor-rs"
ATTRIBUTE = re.compile(r"#\[\s*(?:r#)?(ignore|cfg_attr)\b")
STRING = r'(?:"((?:[^"\\]|\\.)*)"|r(#*)"(.*?)"\2)'
STRING_LITERAL = re.compile(STRING, re.DOTALL)
ATTRIBUTE_NAME = re.compile(r"\s*(?:r#)?([A-Za-z_][\w:]*)")
ESCAPE = re.compile(r"\\(?:x([0-9a-fA-F]{2})|u\{([0-9a-fA-F_]{1,8})\}|\n\s*|(.))", re.DOTALL)
SIMPLE_ESCAPES = {"n": "\n", "t": "\t", "r": "\r", "0": "\0", "\\": "\\", "'": "'", '"': '"'}
RAW_STRING_START = re.compile(r"(?<![\w])[bc]?r(#*)\"")
CHAR_LITERAL = re.compile(r"'(?:\\(?:x[0-9a-fA-F]{2}|u\{[0-9a-fA-F]{1,6}\}|.)|[^\\'\n])'")
LOCAL_REF = re.compile(r"(?<![\w/&])#(\d+)\b")
URL_REF = re.compile(r"github\.com/([\w.-]+/[\w.-]+)/(?:issues|pull)/(\d+)\b")
STATE_QUERY_CHUNK = 50
ATTEMPTS = 3

CLOSING_QUERY = """
query($owner: String!, $name: String!, $number: Int!, $after: String) {
  repository(owner: $owner, name: $name) {
    nameWithOwner
    pullRequest(number: $number) {
      closingIssuesReferences(first: 100, after: $after, excludeUserLinked: false) {
        totalCount
        pageInfo { hasNextPage endCursor }
        nodes { number repository { nameWithOwner } }
      }
    }
  }
}
"""


@dataclass(frozen=True)
class Ignore:
    path: str
    line: int
    reason: str | None
    # The lines of the `ignore` with its reason, which a change adds to add or
    # rename the reason. In a `cfg_attr` over several lines they are not the
    # attribute's first line, `line` (0: the same as `line`).
    last: int = 0
    first: int = 0

    def lines(self) -> range:
        first = self.first or self.line
        return range(first, max(first, self.last) + 1)

    def issues(self, repository: str = DEFAULT_REPOSITORY) -> tuple[int, ...]:
        if not self.reason:
            return ()
        numbers = {int(match[1]) for match in LOCAL_REF.finditer(self.reason)}
        numbers |= {int(match[2]) for match in URL_REF.finditer(self.reason) if match[1].lower() == repository.lower()}
        return tuple(sorted(numbers))


@dataclass(frozen=True)
class Violation:
    ignore: Ignore
    message: str

    def render(self, annotate: bool) -> str:
        where = f"{self.ignore.path}:{self.ignore.line}"
        if annotate:
            return f"::error file={self.ignore.path},line={self.ignore.line}::{self.message}"
        return f"{where}: {self.message}"


def git(root: Path, *args: str) -> str:
    return subprocess.run(["git", "-C", str(root), *args], check=True, capture_output=True, text=True).stdout


def mask(text: str, strings: bool = True) -> str:
    """Blank out comments, and string and char literals unless `strings` is false, keeping every offset and newline."""
    out = list(text)

    def blank(start: int, end: int) -> None:
        for index in range(start, end):
            if out[index] != "\n":
                out[index] = " "

    index, size = 0, len(text)
    while index < size:
        literal = False
        if text.startswith("//", index):
            end = text.find("\n", index)
            end = size if end < 0 else end
        elif text.startswith("/*", index):
            depth, end = 0, index
            while end < size:
                if text.startswith("/*", end):
                    depth, end = depth + 1, end + 2
                elif text.startswith("*/", end):
                    depth, end = depth - 1, end + 2
                    if depth == 0:
                        break
                else:
                    end += 1
        elif raw := RAW_STRING_START.match(text, index):
            close = text.find('"' + raw[1], raw.end())
            end = size if close < 0 else close + 1 + len(raw[1])
            literal = True
        elif text[index] == '"':
            end = index + 1
            while end < size and text[end] != '"':
                end += 2 if text[end] == "\\" else 1
            end = min(end + 1, size)
            literal = True
        elif text[index] == "'" and (char := CHAR_LITERAL.match(text, index)):
            end = char.end()
            literal = True
        else:
            index += 1
            continue
        if strings or not literal:
            blank(index, end)
        index = end
    return "".join(out)


def matching_paren(masked: str, start: int) -> int | None:
    depth = 0
    for index in range(start, len(masked)):
        if masked[index] == "(":
            depth += 1
        elif masked[index] == ")":
            depth -= 1
            if depth == 0:
                return index
    return None


def skip_space(bare: str, position: int) -> int:
    while position < len(bare) and bare[position].isspace():
        position += 1
    return position


def unescape(body: str) -> str:
    def replace(match: re.Match) -> str:
        if match[1]:
            return chr(int(match[1], 16))
        if match[2]:
            return chr(int(match[2].replace("_", ""), 16))
        if match[3] is None:
            return ""
        return SIMPLE_ESCAPES.get(match[3], match[0])

    return ESCAPE.sub(replace, body)


def reason_at(text: str, bare: str, position: int) -> str | None:
    """The reason after `ignore` at `position`: `= "..."`, with comments around `=` skipped and escapes decoded."""
    return reason_span(text, bare, position)[0]


def reason_span(text: str, bare: str, position: int) -> tuple[str | None, int]:
    """The reason after `ignore` at `position`, and the offset where the `ignore` with its reason ends."""
    position = skip_space(bare, position)
    if bare[position:position + 1] != "=":
        return None, position
    match = STRING_LITERAL.match(text, skip_space(bare, position + 1))
    if match is None:
        return None, position
    return (unescape(match[1]) if match[1] is not None else match[3]), match.end()


def items(masked: str, start: int, end: int) -> list[int]:
    """The start offsets of the comma-separated items of `masked[start:end]`."""
    starts, depth = [start], 0
    for index in range(start, end):
        if masked[index] in "([{":
            depth += 1
        elif masked[index] in ")]}":
            depth -= 1
        elif masked[index] == "," and depth == 0:
            starts.append(index + 1)
    return starts


def cfg_attr_reasons(text: str, masked: str, bare: str, opening: int) -> list[str | None]:
    """The reasons of the `ignore` attributes a `cfg_attr(predicate, attr, ...)` applies, nested ones too."""
    return [reason for reason, _start, _end in cfg_attr_ignores(text, masked, bare, opening)]


def cfg_attr_ignores(text: str, masked: str, bare: str, opening: int) -> list[tuple[str | None, int, int]]:
    """Each `ignore` a `cfg_attr(...)` applies: its reason, and the offsets where the `ignore` and its reason start and end."""
    closing = matching_paren(masked, opening)
    if closing is None:
        return []
    found = []
    for start in items(masked, opening + 1, closing)[1:]:
        name = ATTRIBUTE_NAME.match(masked, start)
        if name is None:
            continue
        if name[1] == "ignore":
            reason, end = reason_span(text, bare, name.end())
            found.append((reason, name.start(1), end))
        elif name[1] == "cfg_attr":
            inner = skip_space(masked, name.end())
            if masked[inner:inner + 1] == "(":
                found += cfg_attr_ignores(text, masked, bare, inner)
    return found


def scan_text(path: str, text: str) -> list[Ignore]:
    masked, bare = mask(text), mask(text, strings=False)
    found = []
    def line_of(offset: int) -> int:
        return text.count("\n", 0, offset) + 1

    for attribute in ATTRIBUTE.finditer(masked):
        line = line_of(attribute.start())
        if attribute[1] == "ignore":
            reason, end = reason_span(text, bare, attribute.end())
            found.append(Ignore(path, line, reason, line_of(end)))
            continue
        opening = skip_space(masked, attribute.end())
        if masked[opening:opening + 1] == "(":
            found += [
                Ignore(path, line, reason, line_of(end), line_of(start))
                for reason, start, end in cfg_attr_ignores(text, masked, bare, opening)
            ]
    return found


def candidate_paths(root: Path, tree: str | None) -> list[str]:
    """Files with the word `ignore` anywhere, so an attribute split over lines is read too."""
    args = ["grep", "-l", "-w", "-e", "ignore", *([tree] if tree else ["--untracked"])]
    try:
        out = git(root, *args, "--", "*.rs")
    except subprocess.CalledProcessError as error:
        if error.returncode == 1:
            return []
        raise
    paths = [line for line in out.splitlines() if line]
    return [path.split(":", 1)[1] for path in paths] if tree else paths


def scan(root: Path, tree: str | None = None) -> list[Ignore]:
    found = []
    for path in candidate_paths(root, tree):
        text = git(root, "show", f"{tree}:{path}") if tree else (root / path).read_text(encoding="utf-8")
        found += scan_text(path, text)
    return found


def missing_reasons(ignores: list[Ignore]) -> list[Violation]:
    return [
        Violation(ignore, "#[ignore] に理由が無い。`#[ignore = \"<外す理由。issue なら #N>\"]` と書く")
        for ignore in ignores
        if ignore.reason is None or not ignore.reason.strip()
    ]


def cited(ignores: list[Ignore], repository: str, issues: set[int], message: str) -> list[Violation]:
    return [
        Violation(ignore, message.format(issue=issue))
        for ignore in ignores
        for issue in ignore.issues(repository)
        if issue in issues
    ]


def retried(call, *args):
    for attempt in range(1, ATTEMPTS + 1):
        try:
            return call(*args)
        except Indeterminate:
            if attempt == ATTEMPTS:
                raise
            time.sleep(attempt * 10)
    raise AssertionError("unreachable")


def fetch_closing_issues(graphql, repository: str, number: int) -> set[int]:
    owner, name = repository.split("/", 1)
    nodes, after = [], None
    while True:
        data = graphql(CLOSING_QUERY, {"owner": owner, "name": name, "number": number, "after": after})
        pull_request = data["repository"]["pullRequest"]
        if pull_request is None:
            raise Indeterminate(f"PR #{number} を取得できない")
        closing = pull_request["closingIssuesReferences"]
        nodes += connection_nodes(closing, "closingIssuesReferences")
        if not closing["pageInfo"]["hasNextPage"]:
            break
        after = closing["pageInfo"]["endCursor"]
    if len(nodes) != closing["totalCount"]:
        raise Indeterminate(f"PR #{number} の close 先が {closing['totalCount']} 件中 {len(nodes)} 件しか取れない")
    own = data["repository"]["nameWithOwner"].lower()
    return {issue["number"] for issue in nodes if issue["repository"]["nameWithOwner"].lower() == own}


def pull_request_closing(graphql, repository: str, number: int) -> set[int]:
    return retried(fetch_closing_issues, graphql, repository, number)


def merge_group_closing(root: Path, graphql, repository: str, base: str, head: str, head_ref: str) -> set[int]:
    branch, last_number = parse_queue_ref(head_ref)
    entries = retried(fetch_queue_entries, graphql, repository, branch)
    issues = set()
    for number, _parent, _commit in group_pull_requests(str(root), entries, base, head, last_number):
        issues |= pull_request_closing(graphql, repository, number)
    return issues


HUNK = re.compile(r"^@@ -\S+ \+(\d+)(?:,(\d+))? @@")


def added_lines(root: Path, base: str, head: str | None) -> dict[str, set[int]]:
    """The lines of each `.rs` file in `head` that the change from `base` adds.

    Without `head` the change runs to the working tree the scan reads, with
    its untracked files, so the two see the same files.
    """
    try:
        diff = git(root, "diff", "--no-color", "--no-ext-diff", "--unified=0", base, *([head] if head else []), "--", "*.rs")
        untracked = [] if head else git(root, "ls-files", "--others", "--exclude-standard", "--", "*.rs").splitlines()
    except subprocess.CalledProcessError as error:
        raise Indeterminate(f"{base}..{head or '作業ツリー'} の差分を読めない: {error.stderr.strip() if error.stderr else error}") from error
    added: dict[str, set[int]] = {}
    path, in_header = None, False
    for line in diff.splitlines():
        if line.startswith("diff --git "):
            path, in_header = None, True
        elif in_header and line.startswith("+++ "):
            path = line[6:] if line.startswith("+++ b/") else None
        elif hunk := HUNK.match(line):
            in_header = False
            if path:
                start, count = int(hunk[1]), int(hunk[2] or 1)
                added.setdefault(path, set()).update(range(start, start + count))
    for path in untracked:
        text = (root / path).read_text(encoding="utf-8")
        added[path] = set(range(1, text.count("\n") + 2))
    return added


def added_ignores(ignores: list[Ignore], added: dict[str, set[int]]) -> list[Ignore]:
    """The ignores with a line of the `ignore` or its reason that the change adds."""
    return [ignore for ignore in ignores if any(line in added.get(ignore.path, ()) for line in ignore.lines())]


def closed_in_change(ignores: list[Ignore], repository: str, added: dict[str, set[int]], graphql_response) -> list[Violation]:
    touched = added_ignores(ignores, added)
    numbers = {issue for ignore in touched for issue in ignore.issues(repository)}
    if not numbers:
        return []
    return closed_references(touched, repository, issue_states(graphql_response, repository, numbers))


def gh_graphql_response(query, variables):
    """Return the whole GraphQL response: a number with no issue or PR is a NOT_FOUND error beside the data."""
    command = ["gh", "api", "graphql", "-f", f"query={query}"]
    for key, value in variables.items():
        command += ["-f", f"{key}={value}"]
    result = subprocess.run(command, capture_output=True, text=True)
    try:
        return json.loads(result.stdout)
    except json.JSONDecodeError as error:
        raise Indeterminate(f"GraphQL の応答を読めない: {result.stderr.strip() or error}") from error


def states_of_chunk(graphql_response, owner: str, name: str, chunk: list[int]) -> dict[int, str | None]:
    fields = " ".join(
        f"n{number}: issueOrPullRequest(number: {number}) {{ ... on Issue {{ state }} ... on PullRequest {{ state }} }}"
        for number in chunk
    )
    query = f"query($owner: String!, $name: String!) {{ repository(owner: $owner, name: $name) {{ {fields} }} }}"
    response = graphql_response(query, {"owner": owner, "name": name})
    errors = [error for error in response.get("errors") or [] if error.get("type") != "NOT_FOUND"]
    repository = (response.get("data") or {}).get("repository")
    if errors or repository is None:
        raise Indeterminate(f"GraphQL のエラー: {errors or response}")
    return {number: (repository.get(f"n{number}") or {}).get("state") for number in chunk}


def issue_states(graphql_response, repository: str, numbers: set[int]) -> dict[int, str | None]:
    owner, name = repository.split("/", 1)
    ordered = sorted(numbers)
    states: dict[int, str | None] = {}
    for index in range(0, len(ordered), STATE_QUERY_CHUNK):
        states |= retried(states_of_chunk, graphql_response, owner, name, ordered[index:index + STATE_QUERY_CHUNK])
    return states


def closed_references(ignores: list[Ignore], repository: str, states: dict[int, str | None]) -> list[Violation]:
    violations = []
    for ignore in ignores:
        for issue in ignore.issues(repository):
            state = states.get(issue)
            if state is None:
                violations.append(Violation(ignore, f"#{issue} は issue にも PR にも無い。理由の番号を直す"))
            elif state != "OPEN":
                violations.append(Violation(
                    ignore,
                    f"#{issue} は閉じている（{state}）。試験が通るなら #[ignore] を外し、まだ落ちるなら開いている issue を名指しする",
                ))
    return violations


def main(argv: list[str] | None = None, graphql=gh_graphql, graphql_response=gh_graphql_response) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--root", type=Path, default=ROOT)
    parser.add_argument("--tree", help="read the files of this commit instead of the working tree")
    parser.add_argument("--annotate", action="store_true", help="print GitHub Actions error annotations")
    commands = parser.add_subparsers(dest="command")
    commands.add_parser("offline")
    pr = commands.add_parser("pr")
    pr.add_argument("--repo", required=True)
    pr.add_argument("--number", type=int, required=True)
    pr.add_argument("--diff-base", help="the commit the change is read from (default: the first parent of the checked tree)")
    group = commands.add_parser("merge-group")
    group.add_argument("--repo", required=True)
    group.add_argument("--base", required=True)
    group.add_argument("--head", required=True)
    group.add_argument("--head-ref", required=True)
    closed = commands.add_parser("closed")
    closed.add_argument("--repo", required=True)
    args = parser.parse_args(argv)

    ignores = scan(args.root, args.tree)
    violations = missing_reasons(ignores)
    try:
        if args.command == "pr":
            issues = pull_request_closing(graphql, args.repo, args.number)
            violations += cited(ignores, args.repo, issues, f"この PR（#{args.number}）が閉じる #{{issue}} を理由にしている。直したなら #[ignore] を外す")
            base = args.diff_base or f"{args.tree or 'HEAD'}^1"
            added = added_lines(args.root, base, args.tree)
            violations += closed_in_change(ignores, args.repo, added, graphql_response)
        elif args.command == "merge-group":
            issues = merge_group_closing(args.root, graphql, args.repo, args.base, args.head, args.head_ref)
            violations += cited(ignores, args.repo, issues, "このマージグループの PR が閉じる #{issue} を理由にしている。直したなら #[ignore] を外す")
            added = added_lines(args.root, args.base, args.head)
            violations += closed_in_change(ignores, args.repo, added, graphql_response)
        elif args.command == "closed":
            numbers = {issue for ignore in ignores for issue in ignore.issues(args.repo)}
            violations += closed_references(ignores, args.repo, issue_states(graphql_response, args.repo, numbers))
    except Indeterminate as error:
        print(f"GitHub を読めない: {error}", file=sys.stderr)
        return 2

    for violation in violations:
        print(violation.render(args.annotate))
    cited_count = sum(1 for ignore in ignores if ignore.issues(getattr(args, "repo", DEFAULT_REPOSITORY)))
    print(f"ignored tests: {len(ignores)} found, {cited_count} name an issue, {len(violations)} violation(s)")
    return 1 if violations else 0


if __name__ == "__main__":
    sys.exit(main())
