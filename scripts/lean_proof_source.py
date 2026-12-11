#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Inspect a Lean proof file for theorem names and unfinished proofs."""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from pathlib import Path

# Lean's isLetterLike and isSubScriptAlnum in Init/Meta/Defs.lean.
LETTER = (
    r"A-Za-z_\u0391-\u039f\u03a1-\u03a2\u03a4-\u03a9\u03b1-\u03ba\u03bc-\u03fb"
    r"\u1f00-\u1ffe\u2100-\u214f\U0001d49c-\U0001d59f\u00c0-\u00d6\u00d8-\u00f6\u00f8-\u017f"
)
CONTINUATION = LETTER + r"0-9'!?\u2080-\u2089\u2090-\u209c\u1d62-\u1d6a\u2c7c"
IDENTIFIER = rf"[{LETTER}][{CONTINUATION}]*"
QUALIFIED_IDENTIFIER = rf"{IDENTIFIER}(?:\.{IDENTIFIER})*"
QUALIFIED_IDENTIFIER_RE = re.compile(QUALIFIED_IDENTIFIER)
NAME_PART = rf"(?:{IDENTIFIER}|«[^»]*»)"
NAME = rf"{NAME_PART}(?:\.{NAME_PART})*"
NAME_PART_RE = re.compile(NAME_PART)
NAME_RE = re.compile(rf"`?{NAME}")
SECTION_TOKEN_RE = re.compile(rf"tactic\||{NAME_RE.pattern}|:=|[^\s]")
TERM_DECLARATIONS = {"abbrev", "def", "example", "instance", "lemma", "theorem"}
PARENTHESIZED_TERMS = {":", ":=", "from", "apply", "exact", "refine", "refine'"}
SCOPE_COMMANDS = {"section", "namespace", "end", "open", "mutual"}
SYNTAX_DECLARATIONS = {"elab", "macro", "syntax"}
COMMAND_MODIFIER = r"@\[[^\]]*\]|public|noncomputable|meta|private|protected|local|scoped"
COMMAND_MODIFIERS_RE = re.compile(rf"\s*(?:(?:{COMMAND_MODIFIER})\s+)*#?")
COMMAND_MODIFIER_RE = re.compile(rf"(?:{COMMAND_MODIFIER})(?![{CONTINUATION}])")
SCOPE_ARGUMENT_END = TERM_DECLARATIONS | SCOPE_COMMANDS | SYNTAX_DECLARATIONS | {
    "axiom", "attribute", "local", "scoped", "set_option", "variable",
}
PRECEDENCE_RE = re.compile(r":\w+")
DECLARATION_OPTION_RE = re.compile(r"\(\s*(?:name|priority)\s*:=\s*[^)]+\)")
STRING_PREFIX_RE = re.compile(rf'"\s*({QUALIFIED_IDENTIFIER})\s*"')
SYNTAX_BINDER_RE = re.compile(rf"{NAME}:")
INTERPOLATED_STR_RE = re.compile(r"interpolatedStr(?=\()")
TOKEN_RE = re.compile(
    rf"""(?P<line>--)|(?P<block>/-)|r(?P<hashes>\#*)"|(?P<string>")
    |(?P<char>'(?:\\(?:x[0-9a-fA-F]{{2}}|.)|[^\\'\n])')
    |(?P<name>{NAME_RE.pattern})|(?P<delimiter>[()\[\]{{}}⟨⟩,;])""",
    re.VERBOSE,
)
THEOREM_RE = re.compile(
    rf"^[ \t]*(?:@\[[^\]]*\]\s*)*(?:(?:public|private|protected|noncomputable|nonrec)\s+)*"
    rf"(?:theorem|lemma)\s+({NAME})",
    re.MULTILINE,
)
AXIOM_SIGNATURE_RE = re.compile(rf"\s+{NAME}\s*(?=[:(\[{{⦃]|\.\{{)")
INTERPOLATED_PREFIXES = {"s!", "m!", "f!", "println!", "dbg_trace", "throwError"}


@dataclass(frozen=True)
class LeanProofs:
    theorems: tuple[str, ...]
    forbidden: tuple[str, ...]


_Namespace = tuple[str, ...]


@dataclass
class _SyntaxScope:
    label: str = ""
    namespace: _Namespace = ()
    local: set[str] = field(default_factory=set)
    opened: set[_Namespace] = field(default_factory=set)
    names_opened: set[_Namespace] = field(default_factory=set)


@dataclass
class _OpenIn:
    body_line: int
    column: int
    namespaces: set[_Namespace]
    opens_names: bool
    context: int
    term_depth: int | None
    has_sequence: bool = False

    def covers(self, line: int, column: int, token: str, depth: int, at_command: bool) -> bool:
        if self.term_depth is None:
            return not at_command or line <= self.body_line or column > self.column
        # A semicolon can belong to a tactic or term sequence inside the opened term.
        boundary = token in ")]}⟩," or (token == ";" and not self.has_sequence)
        if depth <= self.term_depth and boundary:
            return False
        return depth > self.term_depth or line <= self.body_line or column > self.column


@dataclass
class _InterpolationSyntax:
    global_names: set[str] = field(default_factory=lambda: set(INTERPOLATED_PREFIXES))
    scoped_names: dict[_Namespace, set[str]] = field(default_factory=dict)
    scopes: list[_SyntaxScope] = field(default_factory=lambda: [_SyntaxScope()])
    open_in: list[_OpenIn] = field(default_factory=list)

    def accepts(self, prefix: str) -> bool:
        if prefix in self.global_names:
            return True
        for scope in self.scopes:
            if prefix in scope.local or any(prefix in self.scoped_names.get(ns, ()) for ns in scope.opened):
                return True
        return any(prefix in self.scoped_names.get(ns, ()) for scoped in self.open_in for ns in scoped.namespaces)

    def declare(self, prefix: str, modifier: str) -> None:
        scope = self.scopes[-1]
        if modifier == "local":
            scope.local.add(prefix)
        elif modifier == "scoped":
            self.scoped_names.setdefault(scope.namespace, set()).add(prefix)
        else:
            self.global_names.add(prefix)

    def resolve_namespaces(self, name: _Namespace) -> set[_Namespace]:
        if name[0] == "_root_":
            return {name[1:]}

        def known(namespace: _Namespace) -> bool:
            return any(scope[:len(namespace)] == namespace for scope in self.scoped_names)

        opened = {ns for scope in self.scopes for ns in scope.names_opened}
        opened.update(ns for temporary in self.open_in if temporary.opens_names for ns in temporary.namespaces)
        resolved = {ns + name for ns in opened if known(ns + name)}
        namespace = self.scopes[-1].namespace
        for size in range(len(namespace), -1, -1):
            qualified = namespace[:size] + name
            if known(qualified):
                resolved.add(qualified)
                break
        return resolved or {name}


def _blank(code: list[str], start: int, end: int) -> None:
    code[start:end] = (char if char == "\n" else " " for char in code[start:end])


def _block_end(text: str, start: int) -> int:
    depth = 1
    index = start
    while index < len(text) and depth:
        if text.startswith("/-", index):
            depth += 1
            index += 2
        elif text.startswith("-/", index):
            depth -= 1
            index += 2
        else:
            index += 1
    return index


def _line_end(text: str, start: int) -> int:
    end = text.find("\n", start)
    return len(text) if end < 0 else end


def _skip_trivia(text: str, index: int) -> int:
    while index < len(text):
        if text[index].isspace():
            index += 1
        elif text.startswith("--", index):
            index = _line_end(text, index)
        elif text.startswith("/-", index):
            index = _block_end(text, index + 2)
        else:
            break
    return index


def _column(text: str, index: int) -> int:
    return index - text.rfind("\n", 0, index) - 1


def _command_body(text: str, index: int) -> int:
    index = _skip_trivia(text, index)
    while modifier := COMMAND_MODIFIER_RE.match(text, index):
        index = _skip_trivia(text, modifier.end())
    return index


def _open_namespaces(
    text: str, index: int, column: int, syntax: _InterpolationSyntax
) -> tuple[set[_Namespace], bool, int | None]:
    namespaces: set[_Namespace] = set()
    modifier = NAME_RE.match(text, index)
    scoped_only = modifier is not None and modifier[0] == "scoped"
    if scoped_only:
        index = _skip_trivia(text, modifier.end())
    while name := NAME_RE.match(text, index):
        if _column(text, index) <= column or name[0] in SCOPE_ARGUMENT_END or name[0] in {"in", "hiding", "renaming"}:
            break
        namespaces.update(syntax.resolve_namespaces(tuple(NAME_PART_RE.findall(name[0]))))
        index = _skip_trivia(text, name.end())
    if name and name[0] == "in" and _column(text, index) > column:
        return namespaces, not scoped_only, _command_body(text, name.end())
    if text.startswith("(", index) or (name and name[0] == "renaming"):
        return set(), False, None
    return namespaces, not scoped_only, None


def _track_syntax(
    text: str, code: list[str], syntax: _InterpolationSyntax, token: re.Match[str], position: tuple[int, int]
) -> None:
    start, end = token.span()
    line = start - _column(text, start)
    leading = "".join(code[line:start])
    column = len(leading) - len(leading.lstrip())
    context, depth = position
    at_command = context == 0 and depth == 0 and COMMAND_MODIFIERS_RE.fullmatch(leading) is not None
    command = token[0]
    syntax.open_in = [
        opened for opened in syntax.open_in
        if opened.context != context or opened.covers(line, column, command, depth, at_command)
    ]
    if command in {"by", "do", "let"}:
        for opened in syntax.open_in:
            if opened.context == context and opened.term_depth == depth:
                opened.has_sequence = True
    if command == "open":
        names, opens_names, body = _open_namespaces(text, _skip_trivia(text, end), column, syntax)
        if body is not None:
            term_depth = None if at_command else depth
            body_line = body - _column(text, body)
            for opened in syntax.open_in:
                if opened.context == context and opened.body_line == line and opened.term_depth == term_depth:
                    opened.body_line = body_line
            syntax.open_in.append(_OpenIn(body_line, column, names, opens_names, context, term_depth))
        elif at_command:
            syntax.scopes[-1].opened.update(names)
            if opens_names:
                syntax.scopes[-1].names_opened.update(names)
        return
    if not at_command or command not in SCOPE_COMMANDS:
        return

    index = _skip_trivia(text, end)
    if command == "mutual":
        syntax.scopes.append(_SyntaxScope(namespace=syntax.scopes[-1].namespace))
        return

    name = NAME_RE.match(text, index)
    parts = [""]
    if name and _column(text, index) > column and name[0] not in SCOPE_ARGUMENT_END:
        parts = NAME_PART_RE.findall(name[0])
    for part in parts if command != "end" else reversed(parts):
        scope = syntax.scopes[-1]
        if command == "end":
            if len(syntax.scopes) > 1 and scope.label == part:
                syntax.scopes.pop()
        elif command == "namespace":
            namespace = scope.namespace + (part,)
            syntax.scopes.append(_SyntaxScope(part, namespace, opened={namespace}))
        else:
            syntax.scopes.append(_SyntaxScope(part, scope.namespace))


def _interpolation_prefix(text: str, index: int) -> str | None:
    if precedence := PRECEDENCE_RE.match(text, index):
        index = precedence.end()
    index = _skip_trivia(text, index)
    while option := DECLARATION_OPTION_RE.match(text, index):
        index = _skip_trivia(text, option.end())
    prefix = STRING_PREFIX_RE.match(text, index)
    if prefix is None:
        return None
    index = _skip_trivia(text, prefix.end())
    if binder := SYNTAX_BINDER_RE.match(text, index):
        index = _skip_trivia(text, binder.end())
    if text.startswith("(", index):
        index = _skip_trivia(text, index + 1)
    return prefix[1] if INTERPOLATED_STR_RE.match(text, index) else None


def _mask_string(text: str, code: list[str], start: int, syntax: _InterpolationSyntax | None) -> int:
    # Each interpolation hole contains Lean code, including nested literals.
    index = segment = start
    while index < len(text) and text[index] != '"':
        if text[index] == "\\":
            index += 2
        elif syntax is not None and text[index] == "{":
            _blank(code, segment, index)
            index = segment = _mask_code(text, code, syntax, index + 1, in_hole=True)
        else:
            index += 1
    _blank(code, segment, min(index, len(text)))
    return min(index + 1, len(text))


def _mask_code(text: str, code: list[str], syntax: _InterpolationSyntax, index: int = 0, in_hole: bool = False) -> int:
    context = index
    depth = 0
    previous = None
    while token := TOKEN_RE.search(text, index):
        start, index = token.span()
        if token.lastgroup in {"name", "delimiter"} and (token[0] in SCOPE_COMMANDS or syntax.open_in):
            _track_syntax(text, code, syntax, token, (context, depth))
        match token.lastgroup:
            case "line":
                index = _line_end(text, index)
                _blank(code, start, index)
                continue
            case "block":
                index = _block_end(text, index)
                _blank(code, start, index)
                continue
            case "hashes":
                closing = '"' + token["hashes"]
                end = text.find(closing, index)
                _blank(code, index, len(text) if end < 0 else end)
                index = len(text) if end < 0 else end + len(closing)
            case "string":
                interpolated = text[start - 1:start] == "!" or (
                    previous is not None
                    and syntax.accepts(previous[0])
                    and not "".join(code[previous.end():start]).strip()
                )
                index = _mask_string(text, code, index, syntax if interpolated else None)
            case "name":
                if not in_hole and depth == 0:
                    if token[0] in SYNTAX_DECLARATIONS and (prefix := _interpolation_prefix(text, index)):
                        syntax.declare(prefix, previous[0] if previous is not None else "")
                if "«" in token[0]:
                    code[start:index] = token[0].replace("\n", " ")
            case "char":
                _blank(code, start + 1, index - 1)
            case "delimiter":
                if in_hole and token[0] == "}" and depth == 0:
                    break
                if token[0] in "([{⟨":
                    depth += 1
                elif token[0] in ")]}⟩":
                    depth = max(0, depth - 1)
        previous = token
    syntax.open_in = [opened for opened in syntax.open_in if opened.context != context]
    return index if token else len(text)


def _anonymous_receiver(code: str, end: int) -> bool:
    # Lean scopes section variables to parentheses. In a tactic sequence,
    # the same middle dot and ASCII period can instead be two bullets.
    tactic = False
    parens: list[bool] = []
    previous = ""
    for match in SECTION_TOKEN_RE.finditer(code, 0, end):
        token = match[0]
        if token == "(":
            parens.append(tactic)
            if previous in PARENTHESIZED_TERMS:
                tactic = False
        elif token == ")" and parens:
            tactic = parens.pop()
        elif token in {"by", "decreasing_by", "tactic|"}:
            tactic = True
        elif not parens and token in TERM_DECLARATIONS:
            tactic = False
        previous = token
    return bool(parens) and not tactic


def _field_projection(code: str, start: int) -> bool:
    # An ASCII tactic bullet can also introduce a bare keyword, as in 'by .admit'.
    if start < 2 or code[start - 1] != ".":
        return False
    left = code[start - 2]
    if left == "·":
        return _anonymous_receiver(code, start - 2)
    return left in ")]}0123456789" or code[max(0, start - 3):start] == "|>."


def _forbidden_markers(code: str) -> tuple[str, ...]:
    markers: set[str] = set()
    for token in NAME_RE.finditer(code):
        name = token[0]
        if "sorryAx" in name and any(part in {"sorryAx", "«sorryAx»"} for part in NAME_PART_RE.findall(name)):
            markers.add("sorryAx")
        elif name in {"sorry", "admit"} and not _field_projection(code, token.start()):
            markers.add(name)
        elif name == "axiom" and code[token.start() - 1:token.start()] != ".":
            if AXIOM_SIGNATURE_RE.match(code, token.end()):
                markers.add(name)
    return tuple(sorted(markers))


def _local_imports(text: str, lean_root: Path) -> list[Path]:
    paths: list[Path] = []
    index = _skip_trivia(text, 0)
    while keyword := QUALIFIED_IDENTIFIER_RE.match(text, index):
        if keyword[0] not in {"module", "prelude", "public", "meta", "import"}:
            break
        index = _skip_trivia(text, keyword.end())
        if keyword[0] != "import":
            continue
        module = QUALIFIED_IDENTIFIER_RE.match(text, index)
        if module and module[0] == "all":
            module = QUALIFIED_IDENTIFIER_RE.match(text, _skip_trivia(text, module.end()))
        if module is None:
            break
        paths.append(lean_root.joinpath(*module[0].split(".")).with_suffix(".lean"))
        index = _skip_trivia(text, module.end())
    return paths


def _load_imported_syntax(text: str, lean_root: Path, seen: set[Path], syntax: _InterpolationSyntax) -> None:
    for path in _local_imports(text, lean_root):
        imported = path.resolve()
        if imported in seen or not imported.is_relative_to(lean_root) or not imported.is_file():
            continue
        seen.add(imported)
        source = imported.read_text(encoding="utf-8")
        _load_imported_syntax(source, lean_root, seen, syntax)
        _mask_code(source, list(source), _InterpolationSyntax(syntax.global_names, syntax.scoped_names))


def read_lean_proofs(path: Path, lean_root: Path) -> LeanProofs:
    text = path.read_text(encoding="utf-8")
    masked = list(text)
    syntax = _InterpolationSyntax()
    _load_imported_syntax(text, lean_root.resolve(), {path.resolve()}, syntax)
    _mask_code(text, masked, syntax)
    code = "".join(masked)
    return LeanProofs(tuple(dict.fromkeys(THEOREM_RE.findall(code))), _forbidden_markers(code))
