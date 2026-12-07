#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""要求の領域（specs/requirements/<domain>/）を読む（#1826）。

読む先は Tree で包む。作業ツリーとコミット（git show）を同じ形で読めるので、PR ごとの検査は
base と head の両方で同じ規則を当て、差だけを PR の責任にできる。
"""
from __future__ import annotations

from collections.abc import Iterator

import json
import re
import subprocess
from dataclasses import dataclass, field
from pathlib import Path

import yaml
from gherkin.parser import Parser
from gherkin.token_scanner import TokenScanner

REQUIREMENTS = "specs/requirements"
EARS_PATTERNS = f"{REQUIREMENTS}/ears-patterns.yaml"
EXCLUSIONS = f"{REQUIREMENTS}/trace-exclusions.yaml"
DOMAIN_FILES = ("srs.yaml", "ears.yaml", "scenarios.feature", "links.yaml", "pekko-snapshot.json")


class Tree:
    """作業ツリーを読む。"""

    def __init__(self, root: Path):
        self.root = root

    def read(self, path: str) -> str | None:
        try:
            return (self.root / path).read_text(encoding="utf-8")
        except (FileNotFoundError, NotADirectoryError):
            return None

    def domains(self) -> list[str]:
        base = self.root / REQUIREMENTS
        if not base.is_dir():
            return []
        return sorted(p.name for p in base.iterdir() if any((p / f).is_file() for f in DOMAIN_FILES))


class GitTree(Tree):
    """コミット `rev` の木を読む（PR ごとの検査の base）。"""

    def __init__(self, root: Path, rev: str):
        super().__init__(root)
        self.rev = rev

    def read(self, path: str) -> str | None:
        shown = subprocess.run(["git", "-C", str(self.root), "show", f"{self.rev}:{path}"],
                               capture_output=True, text=True, encoding="utf-8")
        return shown.stdout if shown.returncode == 0 else None

    def domains(self) -> list[str]:
        listed = subprocess.run(["git", "-C", str(self.root), "ls-tree", "-r", "--name-only", self.rev,
                                 "--", REQUIREMENTS], capture_output=True, text=True).stdout
        found = {p.split("/")[2] for p in listed.splitlines()
                 if p.count("/") == 3 and p.rsplit("/", 1)[1] in DOMAIN_FILES}
        return sorted(found)


@dataclass(frozen=True)
class Finding:
    """検証機の指摘。(rule, domain, key, message) が同じものは同じ指摘として base と head で突き合わせる。
    同じ対象の別の切れ目（理由が無い → spec が無い）を、base にある指摘で隠さないため message も含める。"""

    rule: str
    domain: str
    key: str
    message: str

    @property
    def identity(self) -> tuple[str, str, str, str]:
        return (self.rule, self.domain, self.key, self.message)

    def render(self) -> str:
        return f"[{self.rule}] {self.domain}: {self.key}: {self.message}"


@dataclass
class QuintSymbols:
    runs: set[str] = field(default_factory=set)
    invariants: set[str] = field(default_factory=set)
    actions: set[str] = field(default_factory=set)
    definitions: set[str] = field(default_factory=set)
    missing_roots: list[str] = field(default_factory=list)


_RUN = re.compile(r"^\s*run\s+(\w+)\s*=", re.M)
_DEFINITION = re.compile(r"^\s*(?:pure\s+)?(?:val|def|action|run|temporal)\s+(\w+)", re.M)


def _block_after(text: str, header: re.Pattern) -> str | None:
    """`header` の直後の `{ ... }` の中身（入れ子の括弧を数える）。"""
    found = header.search(text)
    if not found:
        return None
    start = text.index("{", found.end() - 1)
    depth = 0
    for index in range(start, len(text)):
        depth += {"{": 1, "}": -1}.get(text[index], 0)
        if depth == 0:
            return text[start + 1:index]
    return None


_COMMENT_OR_STRING = re.compile(r'"(?:\\.|[^"\\])*"|//[^\n]*|/\*.*?\*/', re.S)


def _strip_comments(text: str) -> str:
    """`//` と `/* */` のコメントを外す。文字列の中の `//` や `/*` は残す。行の数は変えない。"""
    def blank(match: re.Match) -> str:
        found = match.group(0)
        return found if found.startswith('"') else "\n" * found.count("\n")
    return _COMMENT_OR_STRING.sub(blank, text)


def quint_symbols(text: str, invariant_root: str, step_action: str) -> QuintSymbols:
    """.qnt から run・`invariant_root` の and の項・`step_action` の any の枝の action を拾う。"""
    text = _strip_comments(text)
    symbols = QuintSymbols(runs=set(_RUN.findall(text)), definitions=set(_DEFINITION.findall(text)))
    invariant = _block_after(text, re.compile(rf"\bval\s+{re.escape(invariant_root)}\s*=\s*and\s*\{{"))
    if invariant is not None:
        symbols.invariants = set(_top_level_heads(invariant))
    else:
        symbols.missing_roots.append(f"val {invariant_root} = and {{ … }}")
    step = _block_after(text, re.compile(rf"\baction\s+{re.escape(step_action)}\s*=\s*any\s*\{{"))
    if step is not None:
        symbols.actions = set(_top_level_heads(step))
    else:
        symbols.missing_roots.append(f"action {step_action} = any {{ … }}")
    return symbols


def _top_level_heads(body: str) -> list[str]:
    """`and { }`・`any { }` の中身を最上位のカンマで項に分け、各項の頭の名前を返す。
    括弧の中のカンマでは分けない。項の前の `nondet x = …` と `val x = …` の束縛は飛ばす。"""
    terms, depth, start = [], 0, 0
    for index, char in enumerate(body):
        depth += {"(": 1, "[": 1, "{": 1, ")": -1, "]": -1, "}": -1}.get(char, 0)
        if char == "," and depth == 0:
            terms.append(body[start:index])
            start = index + 1
    terms.append(body[start:])
    heads = []
    for term in terms:
        lines = [line.strip() for line in term.splitlines() if line.strip()]
        lines = [line for line in lines if not re.match(r"(?:nondet|val)\s", line)]
        if lines and (head := re.match(r"(\w+)", lines[0])):
            heads.append(head.group(1))
    return heads


@dataclass
class Scenario:
    scenario_id: str | None
    name: str
    line: int
    tags: list[str]
    steps: list[str]

    def tagged(self, prefix: str) -> list[str]:
        return [t[1:] for t in self.tags if t.startswith(f"@{prefix}")]


def _step_text(step: dict) -> str:
    """手順の本文と、付いた表と DocString の中身（行番号と parser の ID は含めない）。"""
    parts = [f"{step['keyword'].strip()} {step['text']}"]
    for row in (step.get("dataTable") or {}).get("rows", []):
        parts.append("| " + " | ".join(c["value"] for c in row.get("cells", [])) + " |")
    if step.get("docString"):
        parts.append(step["docString"].get("content", ""))
    return "\n".join(parts)


def _examples_text(node: dict) -> list[str]:
    """シナリオアウトラインの Examples の名前・列名・行の値（行番号と parser の ID は含めない）。"""
    lines = []
    for examples in node.get("examples", []):
        lines.append(f"{examples.get('keyword', '').strip()} {examples.get('name', '')}".strip())
        rows = [examples["tableHeader"]] if examples.get("tableHeader") else []
        for row in [*rows, *examples.get("tableBody", [])]:
            lines.append("| " + " | ".join(c["value"] for c in row.get("cells", [])) + " |")
    return lines


def _scenario_nodes(children: list[dict]) -> Iterator[dict]:
    """機能の直下と、`Rule`（ルール）の下のシナリオ。ルールのタグはシナリオに引き継がない。"""
    for child in children:
        if child.get("scenario"):
            yield child["scenario"]
        elif child.get("rule"):
            yield from _scenario_nodes(child["rule"].get("children", []))


def parse_feature(text: str) -> tuple[list[Scenario], str | None, str | None]:
    """Gherkin を公式の parser で読む。返すのはシナリオ、言語、構文の誤り。"""
    try:
        document = Parser().parse(TokenScanner(text))
    except Exception as error:  # gherkin は誤りの種類ごとに別の例外を投げる
        return [], None, str(error).splitlines()[0]
    feature = document.get("feature") or {}
    scenarios = []
    for node in _scenario_nodes(feature.get("children", [])):
        tags = [t["name"] for t in node.get("tags", [])]
        ids = [t[1:] for t in tags if t.startswith("@SCN-")]
        scenarios.append(Scenario(ids[0] if len(ids) == 1 else None, node["name"], node["location"]["line"],
                                  tags, [*(_step_text(s) for s in node.get("steps", [])), *_examples_text(node)]))
    return scenarios, feature.get("language"), None


@dataclass
class Domain:
    name: str
    srs: dict
    ears: dict
    links: dict
    feature_text: str | None
    snapshot: dict
    load_errors: list[str]

    @property
    def code(self) -> str:
        return str(self.links.get("domain_code", ""))

    @property
    def quint(self) -> dict:
        return self.links.get("quint") or {}


def _load_yaml(tree: Tree, path: str, errors: list[str]) -> dict:
    text = tree.read(path)
    if text is None:
        errors.append(f"{path} が無い")
        return {}
    try:
        loaded = yaml.safe_load(text)
    except yaml.YAMLError as error:
        errors.append(f"{path} を YAML として読めない: {error}")
        return {}
    if not isinstance(loaded, dict):
        errors.append(f"{path} の最上位が対応表でない")
        return {}
    return loaded


def _keep_mappings(path: str, loaded: dict, key: str, errors: list[str]) -> None:
    """`loaded[key]` の一覧から対応表でない要素を外し、読み込みの誤りとして残す（規則を例外で止めない）。"""
    items = loaded.get(key)
    if items is None:
        return
    if not isinstance(items, list):
        errors.append(f"{path} の {key} が一覧でない")
        loaded[key] = []
        return
    bad = [index for index, item in enumerate(items) if not isinstance(item, dict)]
    if bad:
        errors.append(f"{path} の {key} の {bad} 番目の要素が対応表でない")
        loaded[key] = [item for item in items if isinstance(item, dict)]
    if key in ("requirements", "gaps"):
        no_id = [index for index, item in enumerate(loaded[key])
                 if not (isinstance(item.get("id"), str) and item["id"].strip())]
        if no_id:
            errors.append(f"{path} の {key} の {no_id} 番目の要素の id が空でない文字列でない")
            loaded[key] = [item for index, item in enumerate(loaded[key]) if index not in no_id]


def load_domain(tree: Tree, name: str) -> Domain:
    base = f"{REQUIREMENTS}/{name}"
    errors: list[str] = []
    srs = _load_yaml(tree, f"{base}/srs.yaml", errors)
    ears = _load_yaml(tree, f"{base}/ears.yaml", errors)
    links = _load_yaml(tree, f"{base}/links.yaml", errors)
    for path, loaded, key in ((f"{base}/srs.yaml", srs, "requirements"), (f"{base}/ears.yaml", ears, "requirements"),
                              (f"{base}/links.yaml", links, "gaps"), (f"{base}/links.yaml", links, "source_cases")):
        _keep_mappings(path, loaded, key, errors)
    snapshot_text = tree.read(f"{base}/pekko-snapshot.json")
    try:
        snapshot = json.loads(snapshot_text) if snapshot_text else {}
    except json.JSONDecodeError as error:
        errors.append(f"{base}/pekko-snapshot.json を JSON として読めない: {error}")
        snapshot = {}
    if not isinstance(snapshot, dict):
        errors.append(f"{base}/pekko-snapshot.json の最上位が対応表でない")
        snapshot = {}
    return Domain(name, srs, ears, links, tree.read(f"{base}/scenarios.feature"), snapshot, errors)


def load_patterns(tree: Tree) -> dict[str, dict]:
    text = tree.read(EARS_PATTERNS)
    loaded = yaml.safe_load(text) if text else None
    return {p["id"]: p for p in (loaded or {}).get("patterns", [])}


def load_exclusions(tree: Tree) -> list[dict]:
    text = tree.read(EXCLUSIONS)
    loaded = yaml.safe_load(text) if text else None
    return list((loaded or {}).get("exclusions") or [])
