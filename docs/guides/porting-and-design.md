# Pekko v2.0.0 移植・設計・型の写し方

`fraktor-rs` における Apache Pekko v2.0.0 からの移植原則、型の対応、モジュール設計、着手前の確認事項をまとめる。
意味論優先の基本決定は [docs/decisions/pekko-semantics-first.md](../decisions/pekko-semantics-first.md)、個別パターンの前例は [docs/decisions/scala-java-to-rust-correspondence.md](../decisions/scala-java-to-rust-correspondence.md) を正本とする。

## 1. 原典の参照方法

- 原典は Apache Pekko **v2.0.0** である。ローカルの Pekko リポジトリ作業ツリーが別バージョン（例：`v1.7.1`）を指していることがあるため、必ず `git -C <pekko-repo> show v2.0.0:<path>` で v2.0.0 の内容と行番号を確認する。別バージョンの行番号を v2.0.0 として記載しない。
  - 出どころ：開発記録（2026-11-27、`v1.7.1` 作業ツリーとの取り違え防止）
- コードの読み取りと実際の実行結果が食い違うことがあるため、迷う場合は原典を実行して振る舞いを実測する。
  - 出どころ：オーナー原則・開発記録（2026-12-06）

## 2. Pekko 互換の原則と拡張（`extends Pekko`）

- 既定の振る舞いは Pekko v2.0.0 の観察できる振る舞いと同一に保つ。設計の選択肢や承認案に、既定の振る舞いを変える案を並べない（作り直し・検査の追加・試験の除外・性能最適化も同様）。
- 互換性を保ったままの拡張（新しい API・設定・利用者が選んで使う補助）や調整は選択肢に含めてよい。
- 各選択肢には Pekko 互換への影響を 1 行で記載し、根拠として原典の `file:line` または原典での実行観測を添える。拡張案には「既定の振る舞いが原典と同一であること」「拡張を使わない利用者から見て何も変わらないこと」の根拠を添える。
- Rust や `no_std` の制約により既定の互換を保てない場合は、独断で選択肢にせず設計判断としてエスカレーションする。
  - 出どころ：オーナー（2026-12-06「どんな選択肢をとってもPekko互換の目的を壊したらダメです」「fraktor-rs extends Pekkoならよいです。互換性があってさらなる拡張や調整ならよいです」）

## 3. 失敗・`null`・例外の型の写し方

### 3.1 Scala / Java の型と Rust の型の対応

- `Either[L, R]` → `Result<R, L>`（左右が入れ替わり、`Left` が `Err`）
- `Try[T]` → `Result<T, E>`
- `Future[T]` の失敗 → 完了値の `Result` の `Err`
- `Option[T]` → `Option<T>`
- `null` になり得る値 → `Option<T>`
  - 出どころ：オーナー（2026-12-06、原典の失敗の型の写し方）

### 3.2 `null` になり得る型と `null` 判定

- 原典で `null` になり得る値（引数・戻り値・フィールド）は、Rust で必ず `Option<T>` で表す。番兵値・空文字・既定値で代用しない。既存コードで代用している箇所を見つけたら、修正するか issue に切り出す。
  - 出どころ：オーナー（2026-12-06「nullになり得るデータ型は必ずOption型にせよ」）
- 原典の `null` の扱い（`null` を渡す・返す・拒否する）は JVM 固有として除外しない。`Option::None` に対応させ、`None` の場面で原典と同じ振る舞い（拒否・空扱い・既定値）を試験として移す。
  - 出どころ：オーナー（2026-12-06「null判定は、OptionのNoneに置換え可能だろが」）

### 3.3 例外は `panic` か `Result` に対応させる

- 原典が投げる**回復不能な例外**（前提条件違反＝バグ：`IllegalArgumentException`・`IllegalStateException`・`require` 失敗・`NullPointerException`・到達不可）は Rust の `panic`（`assert!`・`panic!`・`unreachable!`）に対応させる。
- **回復可能な失敗**（外部要因・入力エラー・`Future` の失敗・`Either` の `Left`・戻り値で返す失敗）は `Result` の `Err` に対応させる。
- 原典の「例外を投げることを確かめる」ケースは JVM 固有として除外せず、`#[should_panic]` または `Err` を検証する試験として移すか、型で起こり得ないこと（`Option`・符号なし型など）の根拠を付けて扱う。
  - 出どころ：オーナー（2026-12-06「Java,Scalaの場合はpanicが特定の例外になっています」、`j5ik2o/ai-tools` error-handling guidelines）

### 3.4 公開 API 境界の `Option` / `Result`

- 型の境界面（公開 API）に現れる `Option` と `Result` の形は、原典の「`null` になり得る・失敗の返し方」と一致させる。
  - 出どころ：オーナー（2026-12-06「各型の境界面に現れるデータ型でOption型が必要なものは早急に直さないとね」「Result型も同じ」）

## 4. Java・Scala 固有ケースの除外基準

- Pekko どおりに写せるものは、JVM・Scala の癖であっても伺わずにそのまま写す。
  - 出どころ：オーナー（2026-11-26、元帥項目452、`docs/decisions/pekko-semantics-first.md`）
- Java・Scala 固有のケースを除外申請・記録するときは、ケースごとに次の 3 点を必ず明記する。
  1. そのケースが守る目的（利用者に約束する振る舞い）
  2. Rust でその目的をどう達成しているか（型で起こり得ない・別の試験が見ている等、根拠となるファイルと行）
  3. 穴が残る場合の代替試験（`compile_fail` 試験など）
- (3) が必要であるにもかかわらず代替案が無い場合は、除外にしない。
  - 出どころ：オーナー（2026-12-06「目的が達成できるなら、Java/Scala固有は外してもよい。達成できない穴ができるなら、代替案が必要」）

## 5. 状態遷移のレシーバの形

- 値オブジェクトの状態遷移は `&mut self` が目標だが、Pekko（Scala）からそのまま写した結果が `&self` で新しい値を返す不変スタイルになっていてもよい。
- 切り出しや移植の PR で形を変えるために振る舞いを変えない。Rust らしい形への最適化は着地後に別タスクで行う。
  - 出どころ：オーナー（2026-12-07「Pekkoからそのまま写すと&mut selfではなく&selfでScala的Immutableになっているかも。これは仕方ないです。着地してから、随時Rustらしく最適化すればいい」）

## 6. モジュール構造・命名・境界・構造規約

- **低結合・高凝集**：crate 内のファイルをフラットに並べず、責務ごとのモジュールにまとめ、モジュール間の依存を一方向で少なく保つ。
  - 出どころ：オーナー（2026-12-04「なんでもかんでもフラットに置くのはやめて。低結合高凝集まもって」）
- **ファイル・ディレクトリ名**：Pekko の名前を写す場合でも、Rust のモジュールファイル名・ディレクトリ名は `snake_case` の小文字にする（例：`Logging/` ではなく `logging/`）。
  - 出どころ：オーナー（2026-12-05、`kernel/actor/Logging/` に関する指摘）
- **1 型 1 ファイル・再エクスポート・`syn-check`**：
  - 構造規約の正本は [AGENTS.md](../../AGENTS.md) および [.takt/workflows/rules/fraktor-coding-rules.md](../../.takt/workflows/rules/fraktor-coding-rules.md) である。
  - 再エクスポートは利用者向けの公開面であり、crate 内部のコード・試験・`tools` は定義元の crate のパスから直接参照する。許可されるのは末端モジュールの直属の親による `mod x; pub use x::X;` のみ（#1045）。
  - `syn-check` に抑制コメントの仕組みは無い（#1044）。`// syn-check: allow(...)` 等の抑制コメントはルール違反となるため、構造を直して対応する。
  - 出どころ：オーナー（2026-12-04・2026-12-05、#1044・#1045）
- **Port & Adaptor と crate 構成**：
  - actor 層は `fraktor-actor-port`（`no_std`）、`fraktor-actor-kernel-domain`（`no_std`、外部を含む一切の依存を持たない純粋ドメインモデル）、`fraktor-actor-kernel`（`no_std`、ワークスペース内依存は port と kernel-domain のみ）、`fraktor-actor-adaptor-std`・`fraktor-actor-adaptor-tokio`（ワークスペース内依存は port のみ）、および利用者向けバンドル `fraktor-actor` の構成を守る。adaptor は kernel を知らず駆動しない。
  - typed 層は `fraktor-actor-typed`（`no_std`、ワークスペース内依存は port・kernel・typed-domain・kernel-domain）と `fraktor-testkit-typed`（`std`）に分かれる。classic 試験基盤は `fraktor-testkit`（`std`）が担う。
  - typed と typed testkit は `fraktor_actor_kernel_domain::actor` の公開値オブジェクトを定義元から参照する（#2163、元帥裁定 `msg_d6819cc84ca4`）。kernel 内部の判定は kernel 側で使う。Cargo の依存方向に加え、`tools/actor-architecture` がソースの参照先を検査する。bundle は dev-dependency も含めて kernel-domain に直接依存しない。
  - 機械検査の `scripts/check_crate_dependencies.py` の許可リスト（`ALLOWED`）はワークスペース内部 crate（`fraktor-*` / path 依存）間の依存方向を対象とし、外部 crate は `fraktor-actor-kernel-domain` の全面禁止および `port` / `kernel` 系のロギングファサード禁止を除き対象外である。
  - 出どころ：オーナー（2026-12-04・2026-12-05、#931、`docs/design/issue-931-crate-split.md`、`docs/design/actor-typed-plan.md`）
- **試験専用の処理・迂回コードの禁止**：
  - `kernel`・`port`・`adaptor`・`testkit` を含む製品コード全体に、`#[cfg(test)]` 等で試験時のみ有効になる実行処理や迂回コードを置かない。詳細は [.takt/workflows/rules/fraktor-coding-rules.md](../../.takt/workflows/rules/fraktor-coding-rules.md) を参照。
  - 出どころ：オーナー（2026-12-04、#958）
- **`lib` 内試験の同期プリミティブ**：
  - `fraktor-actor` 等の `lib` 内の単体試験（`*_mbt_test.rs` 等）で Mutex が必要な場合、`std::sync::Mutex` を使うと `syn-check` の `cfg-std-forbid` に抵触するため `spin::Mutex` を使う。
  - 出どころ：開発記録（2026-12-04、#718・#843）
- **組み込み（`thumbv7em`・`embassy`）の検証範囲**：
  - 組み込み実機基盤が整うまでは、Mac 上で確認できる範囲（`std` テストおよび `cargo check -p fraktor-actor --no-default-features --target thumbv7em-none-eabihf`）で検証し、実機検証をブロッカーにしない。
  - 出どころ：オーナー（2026-11-30、#263 ほか）

## 7. 着手前の事前洗い出し

修正・実装に着手する前に次の 3 点を洗い出し、PR 本文の「影響範囲」に記載する。

1. **原典 Spec の全ケース確認**：対象機能の Pekko v2.0.0 Spec のケースをすべて挙げ、移植済みか・今回移すかを決める（実装より先に原典の試験を RED で移す）。
2. **同じ根・同じ形の兄弟経路**：同じ関数の呼び元、同じロック・再入・終了経路、同じ API の兄弟を挙げ、今回の PR に含めるか着手時点で別 issue に切り出すかを決める。
3. **CI・ワークフロー・運用の影響見積り**：CI や運用スクリプトを変更する場合は、起動条件・1 時間あたりの起動回数・他 workflow・マージキュー・ボットとの絡みを見積もる。

- 出どころ：オーナー（2026-12-06「芋づる式に問題が露呈するのは事前の考慮が無かったから」）

## 8. `docs/pekko-differences/` の運用

基本規則は [docs/pekko-differences/README.md](../pekko-differences/README.md) 冒頭の 4 ルールを正本とする。

- `docs/pekko-differences/<issue>-<slug>.yaml` に「一時的」のエントリを追加する PR は、同じ PR 内で戻すか、すぐ後に続く issue（番号）で戻す道筋を PR 本文とファイルに明記する。戻す道筋の無い一時的なずれは追加しない。
- 一時的なずれを戻す作業は bug と同じ扱いとし、新しい移植より優先する。
- 原典どおりに直したら、同じ PR で `status: closed` を残さず該当する `docs/pekko-differences/<file>.yaml` を削除する（履歴は Git に任せる。`AGENTS.md`）。
- Rust で同じ振る舞いを作れる差を「承認待ち」「許された差」と書かず、「原典と違う。直すのは #N、原典の行はここ」と記録して原典どおりに寄せる。
  - 出どころ：オーナー（2026-11-28）、元帥（2026-11-28・2026-12-07）
