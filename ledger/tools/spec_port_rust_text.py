#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Rust の本番のファイルから、試験だけの部分を外した本文を作る（issue #1263）。

spec_port_gaps.py が、実装の根拠を探す前に使う。コメントと文字列はかっこを数えるときだけ
読み飛ばし、本文には残す（原典の `.scala` を挙げたコメントは根拠になる）。
"""
import re

# `#[cfg(test)]` の付いた項目（試験モジュール・試験だけの型や関数・フィールド）は、本体ごと実装の根拠から外す。
# `cfg(all(test, ...))` も試験だけ。`cfg(any(test, ...))` は本番にも入るので外さない。
_TEST_CFG = r"cfg\((?:test|all\((?:[^()]|\([^()]*\))*\btest\b(?:[^()]|\([^()]*\))*\))\)"
_CFG_TEST = re.compile(rf"#\[{_TEST_CFG}\]\s*(?:#\[[^\]]*\]\s*)*")
# ファイル全体が試験だけ（`#![cfg(test)]`）。
_FILE_CFG_TEST = re.compile(rf"#!\[{_TEST_CFG}\]")
# 波かっこを数えるときに読み飛ばす、コメント・文字列・raw 文字列・文字リテラル。
_RUST_OPAQUE = re.compile(r'//[^\n]*|/\*[\s\S]*?\*/|r(#*)"[\s\S]*?"\1|b?"(?:\\.|[^"\\])*"'
                          r"|b?'(?:\\.|[^'\\])'")


def _mask(text: str) -> str:
    """コメントと文字列を同じ長さの空白に置き換える（位置を保ったまま、構文の記号だけを残す）。"""
    return _RUST_OPAQUE.sub(lambda m: re.sub(r"[^\n]", " ", m.group(0)), text)


_OPENERS, _CLOSERS = "([{", ")]}"


def _item_end(masked: str, start: int) -> int:
    """`start` から始まる、属性の付いた項目の終わり。

    かっこ（丸・角・波）の外にある `;` か `,` までか、外側で開いた波かっこの対応する閉じかっこまで。
    属性がフィールドや enum の値に付いていて、外側の閉じかっこに先に当たったときは、その手前で止める。
    """
    depth = 0
    for index in range(start, len(masked)):
        char = masked[index]
        if char in _OPENERS:
            depth += 1
        elif char in _CLOSERS:
            if depth == 0:
                return index
            depth -= 1
            if depth == 0 and char == "}":
                return index + 1
        elif char in ";," and depth == 0:
            return index + 1
    return len(masked)


def production_text(text: str) -> str:
    """`#[cfg(test)]` の付いた項目を、本体ごと外した本文。"""
    if _FILE_CFG_TEST.search(_mask(text)):
        return ""
    while match := _CFG_TEST.search(_mask(text)):
        text = text[:match.start()] + text[_item_end(_mask(text), match.end()):]
    return text
