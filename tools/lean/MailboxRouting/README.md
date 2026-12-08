# 閉鎖・溢れメールボックスの封筒振り分けの証明（#1706 / J7）

`crates/fraktor-actor-kernel-domain/src/mailbox/` の純粋な状態語遷移（`MailboxStatusWord`）と拒否封筒振り分け判定表（`ClosedSystemRoute::decide`・`NormalOfferRoute::decide`・`NormalOfferRoute::decide_bounded`）が、Quint 仕様 `crates/fraktor-actor/specs/closed_mailbox_routing.qnt`（不変条件 2 件・遷移 3 件）および `crates/fraktor-actor/specs/mailbox_dead_letter_routing.qnt`（不変条件 2 件・遷移 3 件）の分類 P 項目を満たすことを Lean 4 で証明する。

## 構成

| ファイル | 役割 |
|---|---|
| `Generated.lean` | Charon + Aeneas（`-loops-to-rec`）が `fraktor-actor-kernel-domain::mailbox` から生成した Lean コード |
| `Spec.lean` | `closed_mailbox_routing.qnt`・`mailbox_dead_letter_routing.qnt` から翻訳した仕様と不変条件 |
| `Proofs.lean` | 状態語ビット遷移・ルーティング判定表の洗練定理・6 遷移の不変条件保存証明（`sorry` 0・`omega` 0） |
| `Axioms.lean` | 全定理が Lean 標準公理（`propext`・`Classical.choice`・`Quot.sound`）のみに依存することの検証 |
| `extract.sh` | Charon + Aeneas による再抽出スクリプト（`tools/lean/scripts/build.sh` 経由で `--kind lean` 札を取得） |
| `mutants.py` | 対照 1 件（SURVIVED）＋ 11 件の変異（Rust 9 件・Spec 2 件、すべて KILLED）の検証 |

## 実行方法

```sh
bash tools/lean/scripts/build.sh run bash tools/lean/MailboxRouting/extract.sh
cp tools/lean/MailboxRouting/.extract/MailboxRouting.lean tools/lean/MailboxRouting/Generated.lean
bash tools/lean/scripts/build.sh lake build MailboxRouting
bash tools/lean/scripts/build.sh lake env lean MailboxRouting/Axioms.lean
bash tools/lean/scripts/build.sh run python3 tools/lean/MailboxRouting/mutants.py
python3 scripts/lean_regenerate_check.py MailboxRouting
```
