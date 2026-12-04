#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Check that a PR closing a bug issue changes the MBT route named for it (#924).

A PR to the default branch that closes a same-repository issue labelled `bug`
names, per issue, either `MBT #<issue>: <target ID, run or test name>` or
`MBT 対象外 #<issue>: <reason>` in its body. A named route is satisfied only
when the PR's own diff changes that route's content: the `run` declaration in
the module of its `.qnt`, the fixture entry keyed by the `run`, or the body of
the replay's Rust test when no other target shares that test. Other runs and
comments in the same files, unrelated specs, and moves or removals do not
count. A `run` whose helper definitions changed but whose declaration did not
shows no evidence in the `.qnt`; its regenerated fixture entry does.

The PR's diff is the merge base against the head for `pr`, and each merge
group commit against its first parent for `merge-group`, so another queued
PR's change never counts. The body, closing issues and labels are read from
GitHub at evaluation time. An incomplete read makes the result indeterminate.
"""

import argparse
import json
import re
import subprocess
import sys
from dataclasses import dataclass, field
from pathlib import Path

REPLAYS = "mbt-replays.json"
TARGETS = "ledger/mbt-targets.json"
BUG_LABEL = "bug"

QUINT_TOKENS = re.compile(r'//[^\n]*|/\*[\s\S]*?\*/|"(?:\\.|[^"\\])*"|[A-Za-z_][A-Za-z_0-9]*|\S')
QUINT_DECLARATIONS = {"run", "val", "def", "action", "pure", "var", "const", "import", "export", "temporal", "assume", "type"}
RUST_TOKENS = re.compile(
    r"//[^\n]*|/\*[\s\S]*?\*/"
    r'|b?r(#*)"[\s\S]*?"\1'
    r'|b?"(?:\\.|[^"\\])*"'
    r"|b?'(?:\\.|[^\\'])'"
    r"|'[A-Za-z_][A-Za-z_0-9]*"
    r"|[A-Za-z_][A-Za-z_0-9]*|\S"
)
OPENERS = {"(": ")", "[": "]", "{": "}"}
CLOSERS = set(OPENERS.values())

LIST_MARKER = r"^\s*(?:[-*+]\s+|\d+\.\s+)?"
EXEMPTION = re.compile(LIST_MARKER + r"MBT\s*対象外\s*#(\d+)\b\s*[:：]?\s*(.*)$")
UNNUMBERED_EXEMPTION = re.compile(LIST_MARKER + r"MBT\s*対象外(?!\s*#\d)")
CLAIM = re.compile(LIST_MARKER + r"MBT\s*#(\d+)\b\s*[:：]?\s*(.*)$")
HTML_COMMENT = re.compile(r"<!--[\s\S]*?-->")
FENCE = re.compile(r"^\s*(```|~~~)")
NAME_SEPARATORS = re.compile(r"[\s,、]+")

PR_QUERY = """
query($owner: String!, $name: String!, $number: Int!, $after: String) {
  repository(owner: $owner, name: $name) {
    nameWithOwner
    defaultBranchRef { name }
    pullRequest(number: $number) {
      number
      body
      baseRefName
      headRefOid
      closingIssuesReferences(first: 50, after: $after, excludeUserLinked: true) {
        totalCount
        pageInfo { hasNextPage endCursor }
        nodes {
          number
          repository { nameWithOwner }
          labels(first: 100) { totalCount nodes { name } }
        }
      }
    }
  }
}
"""

QUEUE_QUERY = """
query($owner: String!, $name: String!, $branch: String!, $after: String) {
  repository(owner: $owner, name: $name) {
    mergeQueue(branch: $branch) {
      entries(first: 100, after: $after) {
        totalCount
        pageInfo { hasNextPage endCursor }
        nodes {
          headCommit { oid }
          baseCommit { oid }
          pullRequest { number }
        }
      }
    }
  }
}
"""


class Indeterminate(Exception):
    """The inputs could not be read completely, so no verdict is given."""


# --- the body --------------------------------------------------------------


@dataclass(frozen=True)
class Declarations:
    claims: dict = field(default_factory=dict)
    exemptions: dict = field(default_factory=dict)
    problems: tuple = ()


def body_lines(body):
    in_fence = False
    for line in HTML_COMMENT.sub("", body or "").splitlines():
        if FENCE.match(line):
            in_fence = not in_fence
        elif not in_fence:
            yield line


def parse_body(body):
    """Collect `MBT #N: names` and `MBT 対象外 #N: reason` lines per issue."""
    claims, exemptions, problems = {}, {}, []
    for line in body_lines(body):
        if match := EXEMPTION.match(line):
            issue, reason = int(match[1]), match[2].strip()
            exemptions.setdefault(issue, []).append(reason)
        elif UNNUMBERED_EXEMPTION.match(line):
            problems.append(f"issue の参照がない `MBT 対象外` の行: {line.strip()}")
        elif match := CLAIM.match(line):
            names = [name.strip("`'\"。.") for name in NAME_SEPARATORS.split(match[2].strip())]
            claims.setdefault(int(match[1]), []).extend(name for name in names if name)
    return Declarations(claims, exemptions, tuple(problems))


# --- route content ---------------------------------------------------------


def closing_index(tokens, start):
    depth = 0
    for position in range(start, len(tokens)):
        if tokens[position] in OPENERS:
            depth += 1
        elif tokens[position] in CLOSERS:
            depth -= 1
            if depth == 0:
                return position
    return None


def quint_module(source, module):
    """Return the comment-free tokens of `module <module> { ... }` from its brace, or None."""
    tokens = [token for token in QUINT_TOKENS.findall(source) if not token.startswith(("//", "/*"))]
    depth = 0
    for index, token in enumerate(tokens):
        if depth == 0 and token == "module" and tokens[index + 1 : index + 3] == [module, "{"]:
            end = closing_index(tokens, index + 2)
            return None if end is None else tokens[index + 2 : end + 1]
        if token in OPENERS:
            depth += 1
        elif token in CLOSERS:
            depth -= 1
    return None


def quint_run(source, module, run):
    """Return the tokens of `run <run>` in `module`, up to the next declaration, or None."""
    body = quint_module(source, module) or []
    depth, collected = 0, None
    for index, token in enumerate(body):
        if depth == 1:
            if collected is not None and token in QUINT_DECLARATIONS:
                return collected
            if collected is None and token == "run" and body[index + 1 : index + 2] == [run]:
                collected = []
        if token in OPENERS:
            depth += 1
        elif token in CLOSERS:
            depth -= 1
            if depth == 0:
                return collected
        if collected is not None:
            collected.append(token)
    return collected


def rust_function_bodies(source, name):
    """Return the bodies of every `fn <name>` in the file, as comment-free tokens."""
    tokens = [match[0] for match in RUST_TOKENS.finditer(source) if not match[0].startswith(("//", "/*"))]
    bodies = []
    for index, token in enumerate(tokens[:-1]):
        if token != "fn" or tokens[index + 1] != name:
            continue
        start = next((position for position in range(index + 2, len(tokens)) if tokens[position] in ("{", ";")), None)
        if start is None or tokens[start] == ";":
            continue
        end = closing_index(tokens, start)
        if end is not None:
            bodies.append(tokens[start : end + 1])
    return bodies or None


def fixture_entry(source, run):
    try:
        value = json.loads(source)
    except json.JSONDecodeError:
        return None
    if not isinstance(value, dict) or run not in value:
        return None
    return json.dumps(value[run], sort_keys=True)


@dataclass(frozen=True)
class Route:
    target: str
    issue: int
    spec: str
    module: str
    run: str | None
    fixture: str | None
    source: str | None
    test: str | None


def json_object(text, path):
    try:
        value = json.loads(text)
    except json.JSONDecodeError as error:
        raise ValueError(f"{path}: {error}") from error
    if not isinstance(value, dict):
        raise ValueError(f"{path}: expected a JSON object")
    return value


def catalog_routes(snapshot):
    """Read the targets and replays of one snapshot as routes keyed by target ID."""
    targets_text, replays_text = snapshot.read(TARGETS), snapshot.read(REPLAYS)
    if targets_text is None:
        return {}
    targets = json_object(targets_text, TARGETS).get("targets", {})
    replays = {} if replays_text is None else json_object(replays_text, REPLAYS)
    routes = {}
    for name, row in targets.items():
        replay = replays.get(row["spec"], {}).get(row.get("replay"), {})
        routes[name] = Route(
            target=name,
            issue=int(row["issue"]),
            spec=row["spec"],
            module=row["module"],
            run=row.get("run"),
            fixture=replay.get("fixture"),
            source=replay.get("source"),
            test=replay["test"].rsplit("::", 1)[-1] if "test" in replay else None,
        )
    return routes


def route_parts(snapshot, route, with_rust):
    """The content of the route in one snapshot, per kind. A row without `run` has only its Rust replay."""
    parts = {}
    if route.run is not None:
        spec = snapshot.read(route.spec)
        parts["spec"] = None if spec is None else quint_run(spec, route.module, route.run)
        fixture = None if route.fixture is None else snapshot.read(route.fixture)
        parts["fixture"] = None if fixture is None else fixture_entry(fixture, route.run)
    if with_rust:
        source = None if route.source is None or route.test is None else snapshot.read(route.source)
        parts["rust"] = None if source is None else rust_function_bodies(source, route.test)
    return parts


def route_location(route):
    name = route.module if route.run is None else f"{route.module}::{route.run}"
    return f"`{route.spec}` の `{name}`"


PART_LABELS = {
    "spec": lambda route: route_location(route),
    "fixture": lambda route: f"`{route.fixture}` の `{route.run}`",
    "rust": lambda route: f"`{route.source}` の `{route.test}`",
}


def route_evidence(base, head, route, base_route, shared):
    """List the parts of the route whose content the diff adds or changes."""
    spec = head.read(route.spec)
    if route.run is None:
        present = spec is not None and quint_module(spec, route.module) is not None
    else:
        present = spec is not None and quint_run(spec, route.module, route.run) is not None
    if not present:
        return [], f"head に {route_location(route)} がない"
    after = route_parts(head, route, with_rust=not shared)
    before = route_parts(base, base_route or route, with_rust=not shared)
    evidence = [PART_LABELS[kind](route) for kind, content in after.items() if content is not None and content != before.get(kind)]
    return evidence, None


# --- verdicts --------------------------------------------------------------


@dataclass(frozen=True)
class IssueVerdict:
    issue: int
    status: str
    details: tuple

    @property
    def passed(self):
        return self.status in ("ok", "exempt")


@dataclass(frozen=True)
class PullRequestVerdict:
    number: int
    bug_issues: tuple
    issues: tuple = ()
    notes: tuple = ()
    indeterminate: str | None = None

    @property
    def passed(self):
        return self.indeterminate is None and all(verdict.passed for verdict in self.issues)


def judge_claim(issue, names, base, head, routes, base_routes):
    details, failed = [], False
    shared_tests = {}
    for route in routes.values():
        if route.source and route.test:
            shared_tests.setdefault((route.source, route.test), set()).add(route.target)
    for name in names:
        candidates = [
            route
            for route in routes.values()
            if name in (route.target, route.run, route.test) or (route.test is not None and name.endswith(f"::{route.test}"))
        ]
        own = [route for route in candidates if route.issue == issue]
        if not own:
            others = sorted({f"#{route.issue}" for route in candidates})
            where = f"{'・'.join(others)} の対象で #{issue} の対象ではない" if others else "対象一覧にない"
            details.append(f"`{name}` は{where}")
            failed = True
            continue
        for route in own:
            shared = len(shared_tests.get((route.source, route.test), ())) > 1
            evidence, problem = route_evidence(base, head, route, base_routes.get(route.target), shared)
            if problem or not evidence:
                details.append(f"`{route.target}`: {problem or 'この PR の差分に経路の内容の追加・変更がない'}")
                failed = True
            else:
                details.append(f"`{route.target}`: {'、'.join(evidence)} を変更")
    return IssueVerdict(issue, "missing" if failed else "ok", tuple(details))


def judge(number, bug_issues, body, base, head):
    """Judge one PR from its body and the base and head snapshots of its own diff."""
    declarations = parse_body(body)
    notes = list(declarations.problems)
    for issue in sorted((declarations.claims.keys() | declarations.exemptions.keys()) - set(bug_issues)):
        notes.append(f"#{issue} の記載があるが、この PR が閉じる bug issue ではない")
    if not bug_issues:
        return PullRequestVerdict(number, (), (), tuple(notes))
    routes, base_routes = catalog_routes(head), catalog_routes(base)
    verdicts = []
    for issue in bug_issues:
        names = declarations.claims.get(issue, [])
        reasons = declarations.exemptions.get(issue, [])
        if names and reasons:
            verdicts.append(IssueVerdict(issue, "missing", ("`MBT #` と `MBT 対象外 #` の両方がある",)))
        elif reasons:
            if all(reasons):
                verdicts.append(IssueVerdict(issue, "exempt", tuple(f"理由: {reason}" for reason in reasons)))
            else:
                verdicts.append(IssueVerdict(issue, "missing", ("`MBT 対象外` に理由がない",)))
        elif names:
            verdicts.append(judge_claim(issue, names, base, head, routes, base_routes))
        else:
            verdicts.append(IssueVerdict(issue, "missing", (f"本文に `MBT #{issue}:` も `MBT 対象外 #{issue}:` もない",)))
    return PullRequestVerdict(number, tuple(bug_issues), tuple(verdicts), tuple(notes))


# --- git snapshots ---------------------------------------------------------


def git(root, *args):
    result = subprocess.run(["git", "-C", str(root), *args], capture_output=True, text=True)
    if result.returncode != 0:
        raise Indeterminate(f"git {' '.join(args)}: {result.stderr.strip()}")
    return result.stdout


@dataclass(frozen=True)
class Snapshot:
    root: Path
    commit: str

    def read(self, path):
        listed = git(self.root, "ls-tree", self.commit, "--", path).split()
        if len(listed) < 2 or listed[1] != "blob":
            return None
        return git(self.root, "show", f"{self.commit}:{path}")


def commit_id(root, ref):
    return git(root, "rev-parse", "--verify", "--end-of-options", f"{ref}^{{commit}}").strip()


# --- GitHub ----------------------------------------------------------------


def gh_graphql(query, variables):
    command = ["gh", "api", "graphql", "-f", f"query={query}"]
    for key, value in variables.items():
        if value is not None:
            command += ["-F" if isinstance(value, int) else "-f", f"{key}={value}"]
    result = subprocess.run(command, capture_output=True, text=True)
    try:
        response = json.loads(result.stdout)
    except json.JSONDecodeError as error:
        raise Indeterminate(f"GraphQL の応答を読めない: {result.stderr.strip() or error}") from error
    if result.returncode != 0 or response.get("errors"):
        raise Indeterminate(f"GraphQL のエラー: {response.get('errors') or result.stderr.strip()}")
    return response["data"]


def connection_nodes(connection, what):
    if connection is None:
        raise Indeterminate(f"{what} を取得できない")
    return connection["nodes"]


@dataclass(frozen=True)
class PullRequestFacts:
    number: int
    body: str
    head: str
    targets_default_branch: bool
    bug_issues: tuple


def fetch_pull_request(graphql, repository, number):
    owner, name = repository.split("/", 1)
    nodes, after, first = [], None, None
    while True:
        data = graphql(PR_QUERY, {"owner": owner, "name": name, "number": number, "after": after})
        pull_request = data["repository"]["pullRequest"]
        if pull_request is None:
            raise Indeterminate(f"PR #{number} を取得できない")
        first = first or (data["repository"], pull_request)
        if pull_request["headRefOid"] != first[1]["headRefOid"] or pull_request["body"] != first[1]["body"]:
            raise Indeterminate(f"PR #{number} の head か本文が取得の途中で変わった")
        closing = pull_request["closingIssuesReferences"]
        nodes += connection_nodes(closing, "closingIssuesReferences")
        if not closing["pageInfo"]["hasNextPage"]:
            break
        after = closing["pageInfo"]["endCursor"]
    if len(nodes) != closing["totalCount"]:
        raise Indeterminate(f"PR #{number} の close 先が {closing['totalCount']} 件中 {len(nodes)} 件しか取れない")
    repository_data, pull_request = first
    bug_issues = []
    for issue in nodes:
        labels = connection_nodes(issue["labels"], f"#{issue['number']} のラベル")
        if len(labels) != issue["labels"]["totalCount"]:
            raise Indeterminate(f"#{issue['number']} のラベルを全件取れない")
        if issue["repository"]["nameWithOwner"] == repository_data["nameWithOwner"] and any(label["name"] == BUG_LABEL for label in labels):
            bug_issues.append(issue["number"])
    default_branch = (repository_data.get("defaultBranchRef") or {}).get("name")
    return PullRequestFacts(
        number=pull_request["number"],
        body=pull_request["body"] or "",
        head=pull_request["headRefOid"],
        targets_default_branch=default_branch is not None and pull_request["baseRefName"] == default_branch,
        bug_issues=tuple(sorted(set(bug_issues))),
    )


def fetch_queue_entries(graphql, repository, branch):
    owner, name = repository.split("/", 1)
    nodes, after = [], None
    while True:
        queue = graphql(QUEUE_QUERY, {"owner": owner, "name": name, "branch": branch, "after": after})["repository"]["mergeQueue"]
        entries = connection_nodes(None if queue is None else queue["entries"], "マージキュー")
        nodes += entries
        if not queue["entries"]["pageInfo"]["hasNextPage"]:
            break
        after = queue["entries"]["pageInfo"]["endCursor"]
    if len(nodes) != queue["entries"]["totalCount"]:
        raise Indeterminate("マージキューの項目を全件取れない")
    return nodes


def parse_queue_ref(head_ref):
    """Return the base branch and PR number in `refs/heads/gh-readonly-queue/<branch>/pr-<N>-<sha>`."""
    match = re.fullmatch(r"refs/heads/gh-readonly-queue/(.+)/pr-(\d+)-[0-9a-f]+", head_ref or "")
    if match is None:
        raise Indeterminate(f"マージキューの ref を読めない: {head_ref}")
    return match[1], int(match[2])


def group_pull_requests(root, entries, base, head, last_number):
    """Map each first-parent commit of the merge group to the queued PR it applies."""
    commits = git(root, "rev-list", "--first-parent", "--reverse", f"{base}..{head}").split()
    if not commits:
        raise Indeterminate(f"{base}..{head} にコミットがない")
    by_head = {entry["headCommit"]["oid"]: entry for entry in entries if entry.get("headCommit")}
    group, parent = [], base
    for commit in commits:
        entry = by_head.get(commit)
        if entry is None:
            raise Indeterminate(f"マージキューの項目に {commit} がない")
        if (entry.get("baseCommit") or {}).get("oid") != parent:
            raise Indeterminate(f"{commit} の項目の base が {parent} ではない")
        if commit_id(root, f"{commit}^") != parent:
            raise Indeterminate(f"{commit} の親が {parent} ではない")
        group.append((entry["pullRequest"]["number"], parent, commit))
        parent = commit
    if group[-1][0] != last_number:
        raise Indeterminate(f"ref の PR #{last_number} とグループの最後の PR #{group[-1][0]} が合わない")
    return group


# --- evaluation ------------------------------------------------------------


def evaluate(root, graphql, repository, number, base_commit, head_commit):
    """Judge PR `number` on the diff `base_commit..head_commit`, reading its body and issues twice."""
    facts = fetch_pull_request(graphql, repository, number)
    if not facts.targets_default_branch:
        return PullRequestVerdict(number, (), (), ("デフォルトブランチ向けではない",))
    verdict = judge(number, facts.bug_issues, facts.body, Snapshot(root, base_commit), Snapshot(root, head_commit))
    if fetch_pull_request(graphql, repository, number) != facts:
        raise Indeterminate(f"PR #{number} の本文・ラベル・head が判定の途中で変わった")
    return verdict


def evaluate_pull_request(root, graphql, repository, number, base, expected_head):
    try:
        head = fetch_pull_request(graphql, repository, number).head
        if expected_head is not None and head != expected_head:
            raise Indeterminate(f"PR #{number} の head が {head} に変わった。新しい head の実行が判定する")
        merge_base = git(root, "merge-base", commit_id(root, base), commit_id(root, head)).strip()
        return [evaluate(root, graphql, repository, number, merge_base, head)]
    except Indeterminate as error:
        return [PullRequestVerdict(number, (), indeterminate=str(error))]


def evaluate_merge_group(root, graphql, repository, base, head, head_ref):
    try:
        branch, last_number = parse_queue_ref(head_ref)
        group = group_pull_requests(root, fetch_queue_entries(graphql, repository, branch), base, head, last_number)
    except Indeterminate as error:
        return [PullRequestVerdict(0, (), indeterminate=str(error))]
    verdicts = []
    for number, parent, commit in group:
        try:
            verdicts.append(evaluate(root, graphql, repository, number, parent, commit))
        except Indeterminate as error:
            verdicts.append(PullRequestVerdict(number, (), indeterminate=str(error)))
    return verdicts


STATUS_LABELS = {"ok": "経路の変更あり", "exempt": "MBT 対象外", "missing": "未充足"}


def render(verdicts, context):
    lines = ["# bug を閉じる PR の MBT 照合", "", context, ""]
    for verdict in verdicts:
        title = f"PR #{verdict.number}" if verdict.number else "マージグループ"
        if verdict.indeterminate:
            lines += [f"## {title}: 判定不能", "", f"- {verdict.indeterminate}", ""]
            continue
        if not verdict.bug_issues:
            lines += [f"## {title}: 対象外（bug issue を閉じない）", ""]
        else:
            lines += [f"## {title}: {'充足' if verdict.passed else '未充足'}", ""]
            for issue in verdict.issues:
                lines.append(f"- #{issue.issue} {STATUS_LABELS[issue.status]}")
                lines += [f"  - {detail}" for detail in issue.details]
            lines.append("")
        if verdict.notes:
            lines += ["注記:", "", *(f"- {note}" for note in verdict.notes), ""]
    return "\n".join(lines)


def exit_code(verdicts, enforce):
    if not enforce:
        return 0
    if any(verdict.indeterminate for verdict in verdicts):
        return 2
    return 0 if all(verdict.passed for verdict in verdicts) else 1


def main(argv=None, graphql=gh_graphql):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--root", type=Path, default=Path.cwd())
    parser.add_argument("--repo", required=True, help="OWNER/NAME")
    parser.add_argument("--enforce", action="store_true", help="exit 1 when unsatisfied and 2 when indeterminate")
    commands = parser.add_subparsers(dest="command", required=True)
    pr = commands.add_parser("pr", help="judge one PR against the merge base with --base")
    pr.add_argument("--number", type=int, required=True)
    pr.add_argument("--base", required=True, help="commit or ref of the base branch")
    pr.add_argument("--expect-head", help="the head SHA this run was started for")
    group = commands.add_parser("merge-group", help="judge each PR of a merge group by its own commit")
    group.add_argument("--base", required=True)
    group.add_argument("--head", required=True)
    group.add_argument("--head-ref", required=True)
    args = parser.parse_args(argv)
    if args.command == "pr":
        verdicts = evaluate_pull_request(args.root, graphql, args.repo, args.number, args.base, args.expect_head)
        context = f"PR #{args.number}、比較の基線 `{args.base}` との merge base"
    else:
        verdicts = evaluate_merge_group(args.root, graphql, args.repo, args.base, args.head, args.head_ref)
        context = f"マージグループ `{args.head_ref}`（`{args.base}`..`{args.head}`）"
    sys.stdout.write(render(verdicts, context) + "\n")
    return exit_code(verdicts, args.enforce)


if __name__ == "__main__":
    sys.exit(main())
