# 開発ガイド（`docs/guides/`）

本ディレクトリには、`fraktor-rs` で設計・実装・試験・形式検証・GitHub 運用を行う全員が共通して守る開発ナレッジと規約を集約する。

出どころ：オーナー指示（2026-12-07「docsに開発ナレッジ残さないとワーカーの動きも不安定にならない？」「ワーカーにも教えたほうがいいことはリポジトリ側においてください」）

## ガイド一覧

| ファイル | 内容 |
|---|---|
| [porting-and-design.md](porting-and-design.md) | Pekko v2.0.0 移植原則、互換性と拡張（`extends Pekko`）、失敗・`null` の型の写し方、Java/Scala 固有ケースの除外基準、レシーバの形、モジュール設計、着手前の洗い出し、`docs/pekko-differences/` の運用 |
| [testing-and-verification.md](testing-and-verification.md) | 原典 Spec 移植時の `#[ignore]` 運用、台帳の数え方、Quint・MBT の 1:1 規則と合格基準、バグのシフトレフト、ライセンスヘッダーと帰属の確認 |
| [lean-aeneas.md](lean-aeneas.md) | Lean 4 / Aeneas の対象範囲、Quint をマスターとする定理作成手順、抽出・証明の書き方、計算時間の上限とローカル実行時の資源保護 |
| [github-workflow.md](github-workflow.md) | Issue テンプレート・ラベル・マイルストーン、PR の言語と作成作法、レビュー対応とスレッド解決、CI・ブランチ CI・API 制限、マージキューと auto-merge、ローカル検査と作業環境の衛生 |

## 既存の正本との関係

本ガイドは既存の正本と重複する規則を上書きしない。矛盾が生じた場合は既存の正本を優先する。

- ゲート・強制手段の正本：[AGENTS.md](../../AGENTS.md)（`CLAUDE.md` はそのシンボリックリンク）
- Rust 構造規約・チェッカー定義の正本：[tools/syn-check/README.md](../../tools/syn-check/README.md)・[.takt/workflows/rules/fraktor-coding-rules.md](../../.takt/workflows/rules/fraktor-coding-rules.md)
- 移植規約の要約：[.takt/facets/knowledge/fraktor-porting-rules.md](../../.takt/facets/knowledge/fraktor-porting-rules.md)
- 設計判断の記録：[docs/decisions/pekko-semantics-first.md](../decisions/pekko-semantics-first.md)・[docs/decisions/scala-java-to-rust-correspondence.md](../decisions/scala-java-to-rust-correspondence.md)
- Pekko v2.0.0 との差の一覧：[docs/pekko-differences/README.md](../pekko-differences/README.md)
- バグのシフトレフト分類と検査：[docs/design/bug-shift-left.md](../design/bug-shift-left.md)
- 形式検証の未然防止件数（N/M）仕様：[docs/design/formal-verification-catches.md](../design/formal-verification-catches.md)
- Lean 検証の試行と構成：[docs/design/lean-pilot.md](../design/lean-pilot.md)
- MBT / Quint 登録形式：[docs/design/issue-1341-registry-split.md](../design/issue-1341-registry-split.md)
