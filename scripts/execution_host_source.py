# SPDX-License-Identifier: Apache-2.0
"""Finds where a package's Rust sources define the execution host symbols
(#999), for scripts/check_execution_host_definers.py.

The sources are read as tokens, not compiled: comments and string contents
never count, the body of a `macro_rules!` never counts, and a module or item
under a `cfg` that holds only in tests counts as test code. Modules declared
with `mod name;` are followed from each crate root, with `#[path]`."""

from __future__ import annotations

import os
import re
from dataclasses import dataclass
from pathlib import Path

PREFIXES = ("__fraktor_actor_port_execution_host_v", "__fraktor_actor_port_deadline_timer_v")

MACRO = "define_execution_host"

OPEN = {"(": ")", "[": "]", "{": "}"}

TOKEN = re.compile(
    r"""(?P<space>\s+)
    |(?P<line>//[^\n]*)
    |(?P<raw>[bc]?r(?P<hashes>\#*)"(?:.|\n)*?"(?P=hashes))
    |(?P<str>[bc]?"(?:\\.|[^"\\])*")
    |(?P<char>b?'(?:\\(?:x[0-9a-fA-F]{2}|u\{[0-9a-fA-F]+\}|.)|[^\\'\n])')
    |(?P<lifetime>'[A-Za-z_][A-Za-z0-9_]*)
    |(?P<ident>(?:r\#)?[A-Za-z_][A-Za-z0-9_]*)
    |(?P<num>[0-9][A-Za-z0-9_.]*)
    |(?P<punct>.)""",
    re.VERBOSE | re.DOTALL,
)


@dataclass(frozen=True)
class Token:
    kind: str
    text: str
    line: int


def tokens_of(text: str) -> list[Token]:
    """The tokens of Rust source, without comments, whitespace and lifetimes."""
    found, at, line = [], 0, 1
    while at < len(text):
        if text.startswith("/*", at):
            depth, end = 0, at
            while end < len(text):
                if text.startswith("/*", end):
                    depth, end = depth + 1, end + 2
                elif text.startswith("*/", end):
                    depth, end = depth - 1, end + 2
                    if depth == 0:
                        break
                else:
                    end += 1
        else:
            match = TOKEN.match(text, at)
            kind = match.lastgroup if match.lastgroup != "hashes" else "raw"
            end = match.end()
            if kind in ("raw", "str"):
                found.append(Token("str", match.group(), line))
            elif kind in ("ident", "num", "punct"):
                found.append(Token(kind, match.group(), line))
        line += text.count("\n", at, end)
        at = end
    return found


def string_value(text: str) -> str:
    """The contents of a string literal's token, raw or not, without escapes resolved."""
    body = text.lstrip("bc")
    if body.startswith("r"):
        hashes = len(body) - len(body[1:].lstrip("#")) - 1
        return body[2 + hashes : len(body) - 1 - hashes]
    return body[1:-1]


def matching(tokens: list[Token]) -> dict[int, int]:
    """The index of the closing delimiter of each opening one."""
    pairs, stack = {}, []
    for index, token in enumerate(tokens):
        if token.kind != "punct":
            continue
        if token.text in OPEN:
            stack.append(index)
        elif token.text in OPEN.values() and stack:
            pairs[stack.pop()] = index
    return pairs


def implies_test(tokens: list[Token]) -> bool:
    """Whether a cfg predicate's tokens hold only when `test` does."""

    def parse(at: int) -> tuple[bool, int]:
        name = tokens[at].text
        if at + 1 < len(tokens) and tokens[at + 1].text == "(":
            values, at = [], at + 2
            while tokens[at].text != ")":
                value, at = parse(at)
                values.append(value)
                at += tokens[at].text == ","
            if name == "all":
                return any(values), at + 1
            if name == "any":
                return bool(values) and all(values), at + 1
            return False, at + 1
        at += 1
        if at < len(tokens) and tokens[at].text == "=":
            return False, at + 2
        return name == "test", at

    try:
        return parse(0)[0] if tokens else False
    except IndexError:
        return False


@dataclass
class Attribute:
    """What the attributes of an item say: whether only tests compile it, the
    `#[path]` it always has, and the paths a `cfg_attr` may give it."""

    test: bool = False
    path: str | None = None
    conditional: tuple[str, ...] = ()

    def merged(self, other: Attribute) -> Attribute:
        return Attribute(self.test or other.test, other.path or self.path, self.conditional + other.conditional)


def read_attribute(tokens: list[Token]) -> Attribute:
    """The cfg and paths of one attribute's tokens, between the brackets."""
    if len(tokens) > 2 and tokens[0].text == "cfg" and tokens[1].text == "(":
        return Attribute(test=implies_test(tokens[2:-1]))
    if len(tokens) == 3 and tokens[0].text == "path" and tokens[1].text == "=" and tokens[2].kind == "str":
        return Attribute(path=string_value(tokens[2].text))
    if len(tokens) > 2 and tokens[0].text == "cfg_attr":
        paths = [
            string_value(tokens[at + 2].text)
            for at in range(2, len(tokens) - 2)
            if tokens[at].text == "path" and tokens[at + 1].text == "=" and tokens[at + 2].kind == "str"
        ]
        return Attribute(conditional=tuple(paths))
    return Attribute()


@dataclass(frozen=True)
class ModuleDeclaration:
    name: str
    path: str | None
    conditional: tuple[str, ...]
    test: bool
    inline: tuple[str, ...]


def defines_at(tokens: list[Token], at: int, pairs: dict[int, int]) -> bool:
    """Whether the token at `at` begins a definition of the host symbols."""
    token = tokens[at]
    following = tokens[at + 1] if at + 1 < len(tokens) else None
    if token.text == MACRO and following is not None and following.text == "!":
        return True
    if token.text == "export_name" and at + 2 < len(tokens) and tokens[at + 2].kind == "str":
        return tokens[at + 1].text == "=" and string_value(tokens[at + 2].text).startswith(PREFIXES)
    if token.text == "fn" and following is not None and following.text.startswith(PREFIXES):
        step = at + 2
        while step < len(tokens) and tokens[step].text not in ("{", ";"):
            step = pairs.get(step, step) + 1
        return step < len(tokens) and tokens[step].text == "{"
    return False


def item_end(tokens: list[Token], at: int, end: int, pairs: dict[int, int]) -> int:
    """The index after the item that starts at `at`."""
    while at < end:
        text = tokens[at].text
        if text == ";":
            return at + 1
        if text == "{":
            return pairs.get(at, end - 1) + 1
        at = pairs.get(at, at) + 1 if text in OPEN else at + 1
    return end


class SourceFile:
    """One file's definitions and the module declarations to follow."""

    def __init__(self, text: str, test: bool) -> None:
        self.tokens = tokens_of(text)
        self.pairs = matching(self.tokens)
        self.definitions: list[tuple[int, bool]] = []
        self.modules: list[ModuleDeclaration] = []
        self.items(0, len(self.tokens), test, ())

    def items(self, at: int, end: int, test: bool, inline: tuple[str, ...]) -> None:
        tokens, pending, lines = self.tokens, Attribute(), []
        while at < end:
            if tokens[at].text == "#":
                inner = at + 1 < end and tokens[at + 1].text == "!"
                bracket = at + 1 + inner
                close = self.pairs.get(bracket, bracket)
                attribute = read_attribute(tokens[bracket + 1 : close])
                found = [tokens[step].line for step in range(bracket + 1, close) if defines_at(tokens, step, self.pairs)]
                if inner:
                    test = test or attribute.test
                    self.definitions += [(line, test) for line in found]
                else:
                    pending = pending.merged(attribute)
                    lines += found
                at = close + 1
                continue
            last = item_end(tokens, at, end, self.pairs)
            self.definitions += [(line, test or pending.test) for line in lines]
            self.item(at, last, test or pending.test, pending, inline)
            pending, lines, at = Attribute(), [], last

    def item(self, at: int, end: int, test: bool, attribute: Attribute, inline: tuple[str, ...]) -> None:
        tokens = self.tokens
        if tokens[at].text == "macro_rules":
            return
        start = at
        if tokens[start].text == "pub":
            start += 1
            if tokens[start].text == "(":
                start = self.pairs.get(start, start) + 1
        if tokens[start].text == "mod" and start + 2 < len(tokens):
            name, after = tokens[start + 1].text, tokens[start + 2].text
            if after == ";":
                self.modules.append(ModuleDeclaration(name, attribute.path, attribute.conditional, test, inline))
                return
            if after == "{":
                self.items(start + 3, self.pairs[start + 2], test, inline + (attribute.path or name,))
                return
        step = at
        while step < end:
            if tokens[step].text == "macro_rules" and step + 3 < end:
                step = self.pairs.get(step + 3, step + 3) + 1
                continue
            if tokens[step].text == "{" and step in self.pairs:
                # The items and statements of a body keep their own cfgs.
                self.items(step + 1, self.pairs[step], test, inline)
                step = self.pairs[step] + 1
                continue
            if defines_at(tokens, step, self.pairs):
                self.definitions.append((tokens[step].line, test))
            step += 1


def module_files(source: Path, root: bool, declaration: ModuleDeclaration) -> list[Path]:
    """The files a `mod name;` of the source may name: the one it always
    names, and each a `cfg_attr` may name instead."""
    base = source.parent if root or source.name == "mod.rs" else source.parent / source.stem
    directory = base.joinpath(*declaration.inline)
    attributed = source.parent if not declaration.inline else directory
    if declaration.path is not None:
        files = [attributed / declaration.path]
    else:
        files = [directory / f"{declaration.name}.rs", directory / declaration.name / "mod.rs"]
    return files + [attributed / path for path in declaration.conditional]


def crate_roots(directory: Path, data: dict) -> list[tuple[Path, bool]]:
    """Each crate root of the package, and whether only a test compiles it.
    Files Cargo would find on its own count only while the package keeps that
    discovery on (`autobins`, `autotests`, `autobenches`, `autoexamples`)."""
    package = data["package"]
    library = data["lib"]["path"] if "path" in data.get("lib", ()) else "src/lib.rs"
    roots = [(directory / library, False)]
    if package.get("autobins", True):
        roots.append((directory / "src/main.rs", False))
        roots += [(path, False) for path in sorted((directory / "src/bin").glob("*.rs"))]
        roots += [(path, False) for path in sorted((directory / "src/bin").glob("*/main.rs"))]
    roots += [(directory / target["path"], False) for target in data.get("bin", ()) if "path" in target]
    for folder, table in (("tests", "test"), ("benches", "bench"), ("examples", "example")):
        if package.get(f"auto{folder}", True):
            roots += [(path, True) for path in sorted((directory / folder).glob("*.rs"))]
            roots += [(path, True) for path in sorted((directory / folder).glob("*/main.rs"))]
        roots += [(directory / target["path"], True) for target in data.get(table, ()) if "path" in target]
    return [(path, test) for path, test in roots if path.exists()]


def definitions_in_package(directory: Path, data: dict) -> tuple[list[str], list[str]]:
    """Where the package's library and binaries, and where its tests alone,
    define the host symbols, as `path:line` relative to the package."""
    product, test_only = [], []
    seen: set[tuple[Path, bool]] = set()
    pending = [(path, test, True) for path, test in crate_roots(directory, data)]
    while pending:
        path, test, root = pending.pop()
        key = (path.resolve(), test)
        if key in seen:
            continue
        seen.add(key)
        source = SourceFile(path.read_text(encoding="utf-8"), test)
        where = Path(os.path.relpath(path.resolve(), directory.resolve())).as_posix()
        for line, only_in_tests in source.definitions:
            (test_only if only_in_tests else product).append(f"{where}:{line}")
        for declaration in source.modules:
            for candidate in module_files(path, root, declaration):
                if candidate.exists():
                    pending.append((candidate, declaration.test, False))
    return sorted(set(product)), sorted(set(test_only))
