#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""The content of an MBT route in one snapshot, for bug_pr_mbt.py (#924).

A route is a row of ledger/mbt-targets.json with the replay it names in
mbt-replays.json. Its content is the `run` declaration in the module of its
`.qnt`, the fixture entry keyed by that `run`, and the body of the replay's
Rust test, each as comment-free tokens. A row without `run` has only its
Rust replay.
"""

import json
import re
from dataclasses import dataclass

REPLAYS = "mbt-replays.json"
TARGETS = "ledger/mbt-targets.json"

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


def catalog_routes(snapshot):
    """Read the targets and replays of one snapshot as routes keyed by target ID."""
    targets_text, replays_text = snapshot.read(TARGETS), snapshot.read(REPLAYS)
    if targets_text is None:
        return {}
    try:
        targets = json.loads(targets_text)["targets"]
        replays = {} if replays_text is None else json.loads(replays_text)
        routes = {}
        for name, row in targets.items():
            spec_replays = replays.get(row["spec"], {})
            replay = spec_replays[row["replay"]] if row.get("replay") in spec_replays else {}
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
    except (ValueError, KeyError, TypeError, AttributeError) as error:
        raise ValueError(f"{snapshot.commit} の `{TARGETS}` か `{REPLAYS}` を読めない: {error!r}") from error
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
