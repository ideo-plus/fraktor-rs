#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""実装はあるのに原典の Spec の移植が足りないノードを、台帳と原典から一覧にする（issue #1263）。

台帳（ledger/nodes.yaml）は読むだけで書かない。行は台帳のノード（原典の試験ファイル）で、
fraktor に crate がある 4 モジュールだけを見る。

- red と green のノードは、Rust の試験ファイルがあるので実装済みとみなし、
  原典の件数から移植・承認済みの除外・作らないを引いた残りを不足とする
- unported のノードは、Spec の主題（クラス名から Spec・Test を外した名前）を fraktor の
  本番コードに探す。型の名前、ファイル名、原典の `.scala` を挙げたコメントのどれかで
  見つかれば実装済みとし、原典の件数（台帳の test_cases_approx、概数）を不足とする

使い方:
    uv run --with pyyaml python3 ledger/tools/spec_port_gaps.py render   # 一覧を書き直す
    uv run --with pyyaml python3 ledger/tools/spec_port_gaps.py check    # 差を出す（差があれば 1）
"""
from __future__ import annotations

import argparse
import difflib
import re
import sys
from dataclasses import dataclass, replace
from pathlib import Path

import pekko_baseline
import rollup

REPO = Path(__file__).resolve().parents[2]
DEFAULT_LEDGER = REPO / "ledger" / "nodes.yaml"
DEFAULT_OUT = REPO / "docs" / "baseline" / "v2.0.0-spec-port-gaps.md"
DEFAULT_CRATES = REPO / "crates"

# fraktor に crate がある原典のモジュール。ほかのモジュール（stream・remote・cluster など）は実装が無い。
MODULES = ("actor-tests", "testkit", "actor-typed-tests", "actor-testkit-typed")
# 原典のモジュールごとに、その機能を実装する fraktor の crate。根拠はこの crate の本番コードからだけ探す
# （typed の Spec の根拠を classic の kernel に取らない）。
MODULE_CRATES = {
    "actor-tests": ("fraktor-actor", "fraktor-actor-kernel", "fraktor-actor-port",
                    "fraktor-actor-adaptor-std", "fraktor-actor-adaptor-tokio"),
    "testkit": ("fraktor-testkit",),
    "actor-typed-tests": ("fraktor-actor-typed",),
    "actor-testkit-typed": ("fraktor-testkit-typed",),
}
# 主題の定義を探す原典の本番コード。
MAIN_SOURCES = ("actor", "actor-typed", "testkit", "actor-testkit-typed")
SKIPPED = ("do_not_port", "not_built")

HIGH, MEDIUM, LOW = "高", "中", "低"
# 原典のパッケージ（org/apache/pekko/ より後ろ）ごとの優先度。全アクターが通る経路を高にする。
PACKAGE_PRIORITY = {
    "actor": HIGH, "actor/dungeon": HIGH, "actor/dispatch": HIGH, "dispatch": HIGH,
    "dispatch/sysmsg": HIGH, "event": HIGH, "routing": HIGH, "actor/typed": HIGH,
    "actor/typed/scaladsl": HIGH, "actor/typed/internal": HIGH,
    "util": LOW, "io": LOW, "serialization": LOW, "japi": LOW, "config": LOW, "dataflow": LOW,
}
PRIORITY_ORDER = (HIGH, MEDIUM, LOW)
PRIORITY_REASON = {
    HIGH: "全アクターが通る経路（生成・監督・配送・停止・ログ・ルーティング・typed の基本）",
    MEDIUM: "使う人が選んで使う機能（pattern・testkit・eventstream・receptionist など）",
    LOW: "補助の部品・Java API・docs のサンプル（util・io・直列化・javadsl など）",
}

# 原典の試験で見つかったはずの既知の漏れ。一覧がこれらを拾うことが負の対照になる。
KNOWN_MISSES = (
    ("#1167", "deployment の mailbox・dispatcher が生成に使われない",
     "actor-tests/src/test/scala/org/apache/pekko/actor/dispatch/DispatchersSpec.scala",
     "use dispatcher in deployment config"),
    ("#1186", "Pool の routee に deployment の節を当てない",
     "actor-tests/src/test/scala/org/apache/pekko/routing/ConfiguredLocalRoutingSpec.scala",
     "not get confused when trying to wildcard-configure children"),
    ("#1181", "debug.lifecycle が監督・起動・再起動・停止完了を記録しない",
     "actor-tests/src/test/scala/org/apache/pekko/event/LoggingReceiveSpec.scala",
     "log LifeCycle events if requested"),
)
# Spec の件数の突き合わせでは見つからない既知の漏れと、その理由。
UNCATCHABLE = (
    ("#1230", "親の停止と開始の再試行で子に Terminate を送る順（原典は名前の順）",
     "原典の Spec に子の順を観測するケースが無い（SupervisorHierarchySpec の未移植の 2 件も順を見ない）"),
    ("#1222", "既定の pre_restart・Suspend・Resume・生き残りの Recreate の子の順",
     "原典の Spec に子の順を観測するケースが無い"),
    ("#1211", "scheduler の close で TaskRunOnClose が失敗したときの log",
     "原典の SchedulerSpec の「run TaskRunOnClose when Scheduler is closed」は失敗する task を流さず、log を観測しない"),
)

_TYPE_DEF = re.compile(r"\b(?:struct|enum|trait|type)\s+([A-Z]\w*)")
# `#[cfg(test)]` の付いた項目（試験モジュール・試験だけの型や関数）は、本体ごと実装の根拠から外す。
_CFG_TEST = re.compile(r"#\[cfg\(test\)\]\s*(?:#\[[^\]]*\]\s*)*")
# 波かっこを数えるときに読み飛ばす、コメント・文字列・raw 文字列・文字リテラル。
_RUST_OPAQUE = re.compile(r'//[^\n]*|/\*[\s\S]*?\*/|r(#*)"[\s\S]*?"\1|b?"(?:\\.|[^"\\])*"'
                          r"|b?'(?:\\.|[^'\\])'")
_SCALA_CITE = re.compile(r"\b([A-Z]\w*)\.scala\b")
# 最上位の定義だけを見る（入れ子の小さな型で主題を取り違えない）。
_SCALA_DEF = re.compile(r"^(?:(?:private\[\w+\]|final|abstract|sealed|case)\s+)*(?:class|trait|object)\s+([A-Z]\w*)",
                        re.MULTILINE)


@dataclass(frozen=True)
class Evidence:
    """ノードの主題を fraktor が実装している根拠。`name` が見つかった名前、`path` が Rust の場所。"""

    name: str
    path: str


@dataclass(frozen=True)
class Row:
    node_id: str
    module: str
    spec: str
    status: str
    total: int
    approx: bool
    ported: int
    accounted: int
    evidence: Evidence | None

    @property
    def gap(self) -> int:
        return max(self.total - self.ported - self.accounted, 0)

    @property
    def package(self) -> str:
        head, sep, tail = self.node_id.partition("/org/apache/pekko/")
        return tail.rsplit("/", 1)[0] if sep and "/" in tail else ""

    @property
    def priority(self) -> str:
        if self.node_id.endswith(".java") or "/javadsl" in self.node_id or "/docs/" in self.node_id:
            return LOW
        return PACKAGE_PRIORITY.get(self.package, MEDIUM)


@dataclass(frozen=True)
class Implementation:
    """fraktor の本番コードの索引。`entries` は (段, 名前, crate, Rust のパス) の並び。

    段は 0 が原典の `.scala` を挙げたコメント、1 が型の名前、2 がファイル名。
    `defined_in` は原典の型の名前から、その定義ファイル名（拡張子なし）を引く。
    """

    entries: tuple[tuple[int, str, str, str], ...]
    defined_in: dict[str, str]

    def find(self, subject: str, crates: tuple[str, ...], package: str) -> Evidence | None:
        """主題の根拠を段の順に探す。同じ段では、パスに原典のパッケージの末尾の語を含むものを先にする。"""
        cited = {subject, self.defined_in.get(subject)}
        snake = _snake(subject)
        matches = (lambda n: n in cited,
                   lambda n: _starts_word(n, subject),
                   lambda n: n == snake or n.startswith(snake + "_"))
        hint = f"/{package.rsplit('/', 1)[-1]}/" if package else "\0"
        found = [(stage, hint not in path, name, path) for stage, name, crate, path in self.entries
                 if crate in crates and matches[stage](name)]
        if not found:
            return None
        stage, _, name, path = min(found)
        return Evidence((f"{name}.scala", name, f"{name}.rs")[stage], path)


def _starts_word(name: str, prefix: str) -> bool:
    """`name` が語 `prefix` で始まるか。頭字語の大小（`TestFSMRef` と `TestFsmRef`）は区別しない。"""
    if not name.lower().startswith(prefix.lower()):
        return False
    return len(name) == len(prefix) or name[len(prefix)].isupper()


def _snake(name: str) -> str:
    """頭字語の連続を一語にする（`TestFSMRef` は `test_fsm_ref`）。"""
    return re.sub(r"(?<=[a-z0-9])(?=[A-Z])|(?<=[A-Z])(?=[A-Z][a-z])", "_", name).lower()


def subject_of(spec: str) -> str:
    return re.sub(r"(?:Spec|Tests?)$", "", spec)


def _is_production(path: Path) -> bool:
    return ("src" in path.parts and "tests" not in path.parts and path.name != "tests.rs"
            and not path.name.endswith(("_test.rs", "_tests.rs")))


def _mask(text: str) -> str:
    """コメントと文字列を同じ長さの空白に置き換える（位置を保ったまま、構文の記号だけを残す）。"""
    return _RUST_OPAQUE.sub(lambda m: re.sub(r"[^\n]", " ", m.group(0)), text)


def _item_end(masked: str, start: int) -> int:
    """`start` から始まる項目の終わり（`;` まで、または最初の波かっこに対応する閉じかっこまで）。"""
    depth = 0
    for index in range(start, len(masked)):
        char = masked[index]
        if char == ";" and depth == 0:
            return index + 1
        if char == "{":
            depth += 1
        elif char == "}":
            depth -= 1
            if depth == 0:
                return index + 1
    return len(masked)


def production_text(text: str) -> str:
    """`#[cfg(test)]` の付いた項目を、本体ごと外した本文。"""
    while match := _CFG_TEST.search(_mask(text)):
        text = text[:match.start()] + text[_item_end(_mask(text), match.end()):]
    return text


def index_implementation(crates: Path, pekko: Path) -> Implementation:
    entries: set[tuple[int, str, str, str]] = set()
    for path in sorted(crates.glob("*/src/**/*.rs")):
        if not _is_production(path.relative_to(crates)):
            continue
        rel = path.relative_to(crates.parent).as_posix()
        crate = path.relative_to(crates).parts[0]
        text = production_text(path.read_text(encoding="utf-8", errors="replace"))
        entries.update((0, name, crate, rel) for name in _SCALA_CITE.findall(text))
        entries.update((1, name, crate, rel) for name in _TYPE_DEF.findall(text))
        entries.add((2, path.stem, crate, rel))
    return Implementation(tuple(sorted(entries)), index_pekko_definitions(pekko))


def index_pekko_definitions(pekko: Path) -> dict[str, str]:
    """原典の本番コードで定義された型の名前から、定義のファイル名（拡張子なし）を引く。"""
    defined: dict[str, str] = {}
    for module in MAIN_SOURCES:
        for path in sorted((pekko / module / "src" / "main").rglob("*.scala")):
            text = path.read_text(encoding="utf-8", errors="replace")
            for name in _SCALA_DEF.findall(text):
                defined.setdefault(name, path.stem)
    return defined


def _int(value) -> int:
    return value if type(value) is int else 0


def build_row(node: dict, impl: Implementation) -> Row | None:
    pekko = node.get("pekko") or {}
    status = node.get("status")
    if pekko.get("module") not in MODULES or status in SKIPPED:
        return None
    cases = node.get("cases") or {}
    spec = pekko.get("class", "")
    if status == "unported":
        row = Row(node["id"], pekko["module"], spec, status, _int(pekko.get("test_cases_approx")),
                  True, 0, 0, None)
        evidence = impl.find(subject_of(spec), MODULE_CRATES[row.module], row.package)
        return replace(row, evidence=evidence)
    counts = rollup.case_counts([node])
    test_file = (node.get("rust") or {}).get("test_file") or ""
    total = cases.get("total")
    if type(total) is not int:
        # 移植を始めたばかりで件数を数えていないノードは、台帳の概数で不足を出す。
        return Row(node["id"], pekko["module"], spec, status, _int(pekko.get("test_cases_approx")),
                   True, _int(cases.get("ported")), counts["excluded"] + counts["not_built"],
                   Evidence("試験ファイル", test_file))
    return Row(node["id"], pekko["module"], spec, status, total, False,
               _int(cases.get("ported")), counts["excluded"] + counts["not_built"],
               Evidence("試験ファイル", test_file))


def build_rows(nodes: list[dict], impl: Implementation) -> list[Row]:
    rows = (build_row(node, impl) for node in nodes)
    return sorted((r for r in rows if r is not None), key=lambda r: r.node_id)


def gaps(rows: list[Row]) -> list[Row]:
    """実装の根拠があり、移植が足りないノード。unported は件数の概数が 0 でも載せる。"""
    found = [r for r in rows if r.evidence is not None and (r.gap > 0 or r.status == "unported")]
    return sorted(found, key=lambda r: (PRIORITY_ORDER.index(r.priority), -r.gap, r.node_id))


def known_miss_errors(rows: list[Row]) -> list[str]:
    """既知の漏れのノードが、移植の不足を残したまま一覧から落ちていれば誤りにする。

    移植が済んで不足が 0 になったノードが一覧から消えるのは正しいので、誤りにしない。
    """
    by_id = {r.node_id: r for r in rows}
    listed = {r.node_id for r in gaps(rows)}
    errors = []
    for bug, _, node_id, _ in KNOWN_MISSES:
        row = by_id.get(node_id)
        if row is None:
            errors.append(f"{bug}: {node_id} が台帳の対象に無い")
        elif row.node_id not in listed and (row.gap > 0 or row.status == "unported"):
            errors.append(f"{bug}: {node_id} が一覧に無い（既知の漏れを拾えていない）")
    return errors


def _short(row: Row) -> str:
    """原典のパッケージより後ろ。scala-2 などの版ごとの置き場所は、区別できるよう括弧で足す。"""
    short = row.node_id.partition("/org/apache/pekko/")[2] or row.node_id
    source_dir = row.node_id.partition("/src/test/")[2].split("/", 1)[0]
    return short if source_dir in ("scala", "java", "") else f"{short}（{source_dir}）"


def _cases(row: Row) -> str:
    return f"約 {row.total}" if row.approx else str(row.total)


def _evidence(row: Row) -> str:
    ev = row.evidence
    return "" if ev is None else f"`{ev.name}`（`{ev.path}`）"


def render_header(tag: str) -> list[str]:
    return [
        f"# 原典 {tag} の Spec の移植の不足（実装の根拠が見つかった機能）",
        "",
        "この文書は `ledger/tools/spec_port_gaps.py render` が生成する。手で直さない。"
        "差は `check` で出る（定時の CI が報告する）。",
        "",
        "## 読み方",
        "",
        f"- 行は台帳のノード（原典の試験ファイル）。対象は fraktor に crate がある {', '.join(MODULES)}。"
        "`do_not_port` と `not_built` のノードは除く",
        "- red と green のノードは、原典の件数から移植・承認済みの除外・作らないを引いた残りを不足とする",
        "- unported のノードは、Spec の主題（クラス名から Spec・Test を外した名前）が fraktor の本番コードに"
        "あるときだけ載せる。根拠は、原典の定義ファイル（`.scala`）を挙げたコメント、名前がその語で始まる型、"
        "その語のファイル名の順に探す。根拠は名前の一致による候補で、実装の確認ではない（型やファイルの"
        "名前が主題の語で始まるだけのものを含む）。件数は台帳の `test_cases_approx`（概数）",
        "- 優先度は原典のパッケージで決める: "
        + "。".join(f"{p} は{PRIORITY_REASON[p]}" for p in PRIORITY_ORDER),
        "",
    ]


def render_summary(found: list[Row]) -> list[str]:
    lines = ["## 集計", "", "| モジュール | 優先度 | ノード | 不足のケース |", "|---|---|---|---|"]
    for module in MODULES:
        for priority in PRIORITY_ORDER:
            rows = [r for r in found if r.module == module and r.priority == priority]
            if rows:
                lines.append(f"| {module} | {priority} | {len(rows)} | {sum(r.gap for r in rows)} |")
    total = sum(r.gap for r in found)
    lines += ["", f"合計 {len(found)} ノード、不足 {total} ケース（unported は概数を含む）。", ""]
    return lines


def render_known(rows: list[Row]) -> list[str]:
    listed = {r.node_id for r in gaps(rows)}
    by_id = {r.node_id: r for r in rows}
    lines = ["## 既知の漏れの検出（負の対照）", "",
             "原典の試験を先に移していれば見つかった漏れが、一覧に載ることを確かめる。"
             "移植の不足が残ったまま載らなければ `check` が失敗する（移植が済んで消えるのは正しい）。", "",
             "| bug | 漏れ | ノード | 拾えたはずの原典のケース | 一覧での扱い |", "|---|---|---|---|---|"]
    for bug, what, node_id, case in KNOWN_MISSES:
        row = by_id.get(node_id)
        if row is None:
            where = "台帳の対象に無い"
        elif row.node_id in listed:
            where = f"{row.priority}・{row.status}・不足 {row.gap}"
        else:
            where = "移植済み（不足 0）" if row.gap == 0 and row.status != "unported" else "載っていない"
        lines.append(f"| {bug} | {what} | `{node_id.rsplit('/', 1)[-1]}` | \"{case}\" | {where} |")
    lines += ["", "件数の突き合わせでは見つからない漏れもある。"
              "これらは原典の実装との読み合わせで見つかった。", "",
              "| bug | 漏れ | 見つからない理由 |", "|---|---|---|"]
    lines += [f"| {bug} | {what} | {why} |" for bug, what, why in UNCATCHABLE]
    return lines + [""]


def render_gaps(found: list[Row]) -> list[str]:
    lines = ["## 一覧（実装の根拠があり、移植が足りないノード。unported の根拠は名前の一致による候補）", "",
             "| 優先度 | モジュール | 原典 | 状態 | 原典の件数 | 移植 | 除外・作らない | 不足 | 実装の根拠 |",
             "|---|---|---|---|---|---|---|---|---|"]
    for r in found:
        lines.append(f"| {r.priority} | {r.module} | `{_short(r)}` | {r.status} | {_cases(r)} | "
                     f"{r.ported} | {r.accounted} | {r.gap} | {_evidence(r)} |")
    return lines + [""]


def render_unmatched(rows: list[Row]) -> list[str]:
    unmatched = [r for r in rows if r.evidence is None]
    lines = ["## 実装の根拠が見つからない未移植のノード", "",
             "主題が fraktor の本番コードに見つからなかったノード。実装があるのに漏れたものがあれば、"
             "主題の名前と fraktor の名前がずれている。", "",
             "| モジュール | 原典 | 原典の件数 |", "|---|---|---|"]
    lines += [f"| {r.module} | `{_short(r)}` | {_cases(r)} |" for r in unmatched]
    return lines + [""]


def render(rows: list[Row], tag: str) -> str:
    found = gaps(rows)
    parts = (render_header(tag), render_summary(found), render_known(rows),
             render_gaps(found), render_unmatched(rows))
    return "\n".join(line for part in parts for line in part).rstrip("\n") + "\n"


def generate(ledger: Path, crates: Path, pekko: Path) -> tuple[str, list[str]]:
    baseline = pekko_baseline.load()
    pekko_baseline.source_tag(baseline, pekko)
    impl = index_implementation(crates, pekko)
    rows = build_rows(rollup.load_nodes(str(ledger)), impl)
    return render(rows, baseline.tag), known_miss_errors(rows)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("command", choices=("render", "check"))
    parser.add_argument("--ledger", type=Path, default=DEFAULT_LEDGER)
    parser.add_argument("--crates", type=Path, default=DEFAULT_CRATES)
    parser.add_argument("--pekko", type=Path, default=None)
    parser.add_argument("--out", type=Path, default=DEFAULT_OUT)
    args = parser.parse_args(argv)
    pekko = args.pekko or pekko_baseline.source_root()
    try:
        text, errors = generate(args.ledger, args.crates, pekko)
    except pekko_baseline.BaselineError as error:
        print(error, file=sys.stderr)
        return 2
    for error in errors:
        print(error, file=sys.stderr)
    if args.command == "render":
        args.out.write_text(text, encoding="utf-8")
        return 1 if errors else 0
    return report_diff(args.out, text) or (1 if errors else 0)


def report_diff(out: Path, text: str) -> int:
    current = out.read_text(encoding="utf-8") if out.is_file() else ""
    if current == text:
        print(f"{out.name}: 差なし")
        return 0
    diff = difflib.unified_diff(current.splitlines(), text.splitlines(),
                                f"{out.name}（現在）", f"{out.name}（再生成）", lineterm="")
    print("```diff\n" + "\n".join(diff) + "\n```")
    return 1


if __name__ == "__main__":
    sys.exit(main())
