# stream 段 7 検証設計書：順方向仕様鎖・クリーンルーム Quint・MBT・Lean 4 引き継ぎ契約（#1895）

- **対象 Issue**: `#1895`（親: `#1842`、`docs/design/stream-port-plan.md` 段 7）
- **原典固定版**: Apache Pekko `v2.0.0`（commit `9fbd2283b1cf701c90a1223bf621942c191db61f`）
- **対象範囲**: 段 7A（順方向仕様鎖 4 ドメイン・クリーンルーム Quint 4 仕様・`quint-verify/*.json`・`mbt-replays/stream-*.json`）から段 7B〜7E（実装＋Lean 4＋MBT＋Pekko Spec 移植）への引き継ぎ契約。

---

## 1. 4 ドメイン分割と 12 Spec（100% 割当）

| # | ドメイン名 | `domain_code` | `.qnt`（`crates/fraktor-stream-kernel/specs/`） | `mbt-replays/` | 主担当 Spec 数 | 抽出ケース数 |
|---:|---|---|---|---:|---:|---|
| 1 | `substream_lifecycle` | `SSU` | `substream_lifecycle.qnt` | `stream-substream-lifecycle.json` | 2 | 7 |
| 2 | `substream_groupby_split` | `SGS` | `substream_groupby_split.qnt` | `stream-substream-groupby-split.json` | 3 | 47 |
| 3 | `substream_flatten_concat` | `SFC` | `substream_flatten_concat.qnt` | `stream-substream-flatten-concat.json` | 5 | 54 |
| 4 | `substream_prefix_tail` | `SPT` | `substream_prefix_tail.qnt` | `stream-substream-prefix-tail.json` | 2 | 51 |
| — | **合計** | — | **4 `.qnt` ファイル** | **4 件（`selection_tracking_issue: 1895`）** | **12** | **159** |

- 担当 Spec 内訳（Pekko v2.0.0 一次確認済み）:
  - `SSU`: `SubInletOutletSpec.scala`（4）、`SubstreamSubscriptionTimeoutSpec.scala`（3）
  - `SGS`: `FlowGroupBySpec.scala`（23）、`FlowSplitWhenSpec.scala`（13）、`FlowSplitAfterSpec.scala`（11）
  - `SFC`: `FlowConcatAllSpec.scala`（9）、`FlowConcatAllLazySpec.scala`（6）、`FlowFlatMapConcatParallelismSpec.scala`（9）、`FlowFlattenMergeSpec.scala`（26）、`FlowMergeAllSpec.scala`（4）
  - `SPT`: `FlowPrefixAndTailSpec.scala`（16）、`FlowFlatMapPrefixSpec.scala`（35）
- 全 12 Spec・159 ケースを 4 ドメインへ 100% 割当済み（`requirements_trace.py check --all` で穴 0・指摘 0）。

---

## 2. Rust 固有異常遷移 3 観点（2026-12-10 オーナー承認）の組み込み

全 4 `.qnt` に、正常系に加えて以下 3 観点の状態遷移・不変条件・負の対照を組み込んだ。

| 仕様 | ① `pop` 後〜完了前の `in-flight`/`deferred` | ② キュー投入後の未実行 `Drop`（shutdown/cancel/abort） | ③ コールバック内の再入（re-entry） |
|---|---|---|---|
| `substream_lifecycle.qnt` | `SubSink` の materialize 前 `RequestOne`/`Cancel` 保留と滞留 `inFlightCallbacks` | `parentStageTerminateClosesChildren` による全子ポート閉鎖・滞留解放（負の対照: `bugParentStopLeaksChild`） | 閉鎖後コールバック配送抑止（負の対照: `bugDeliverCallbackAfterClose`） |
| `substream_groupby_split.qnt` | 未配送初回要素 `firstPushPending` と背圧保持 `hasNextElement` の `keepGoing` 維持（負の対照: `bugCompleteDroppingFirstPush`） | `onUpstreamFailureAbort`・`substreamCancelOrTimeout` での全稼働サブストリーム解放（負の対照: `bugAbortLeaksActiveSubstream`） | サブストリーム `onPull`/`onDownstreamFinish` からの重複 `pull(in)` 防止（負の対照: `bugReentrantDoublePull`） |
| `substream_flatten_concat.qnt` | `pendingInflight`（`InflightPendingFutureSource`）のスロット占有と `FlattenConcat` 先頭順序保持（負の対照: `bugConcatEmitsOutOfOrder`） | `stopOrFailCancelsAllInflight` による全 `SubSinkInlet`・滞留ソース解放（負の対照: `bugStopLeaksInflight`） | 非同期完了・`SubSinkInlet.onPush` からの未要求二重 `push` 防止（負の対照: `bugReentrantDoublePush`） |
| `substream_prefix_tail.qnt` | `propagateToNestedMaterialization` による早期下流キャンセル保留と `materializeFlow` 時適用（負の対照: `bugDropDeferredCancelOnMaterialize`） | `abruptTerminateOrFail` による `matPromise` 失敗完了と `tailSubscriptionTimeoutCancel` の `tail` 閉鎖（負の対照: `bugStopLeavesMatPromisePending`） | 先頭完了後の再入による二重 `materializeFlow` 防止（負の対照: `bugReentrantDoubleMaterialize`） |

---

## 3. `fraktor-stream-kernel-domain` + Lean 4（`sorry 0`）引き継ぎ対象（4 モジュール・16 定理）

`docs/design/stream-port-plan.md` 初稿では段 7 の Lean 対象を「なし」としていたが、2026-12-08・2026-12-10 オーナー方針（純粋な状態遷移・上限判定・境界条件は `*-domain` へ切り出して Lean 4 証明する）に従い、段 7B〜7E で以下の 4 モジュール・16 定理を実装・証明する。

| モジュール | 翻訳元 `.qnt` | 実装段 | 定理数 | 主な定理対象 |
|---|---|---|---:|---|
| `substream_state` | `substream_lifecycle.qnt` | 段 7B | 4 | `Cancel` による保留 `RequestOne` 上書き・`Cancel` 冪等性・重複 `RequestOne` 拒否・`SubSource` 終端先勝ち |
| `groupby_budget` | `substream_groupby_split.qnt` | 段 7C | 4 | `maxSubstreams >= 1`・`active + closed <= maxSubstreams` 保存・非再生成時の閉鎖キー消費抑止・再生成時の `closed` 非増加 |
| `flatten_budget` | `substream_flatten_concat.qnt` | 段 7D | 4 | `breadth/parallelism >= 1`・稼働ソース総数上限・`active == cap` 除去時の pull 再開・`upstreamClosed && active == 0` 完了同値 |
| `prefix_counter` | `substream_prefix_tail.qnt` | 段 7E | 4 | `PrefixAndTail` 負値クランプ・`FlatMapPrefix` 負値拒否・先頭残数非負単調減少・早期キャンセル伝播方針分岐 |

- **本段 7A の `Lean 対象外` 区分**: 厳格 4 類 ③（仕様・ドキュメント・Quint 定義のみ。製品 Rust コード変更なし）。
- **段 7B〜7E での厳格 4 類 `Lean 対象外` 境界**: `subFusingMaterializer` の島内シェル登録・`AsyncCallback` 並行配送（①④）、`TimerGraphStageLogic` の実タイマー発火（④）、`SubFlow` のジェネリック型配線・ユーザー閉包（③④）。

---

## 4. 段階 PR 引き継ぎ順（段 7A → 段 7B〜7E）

各実装 PR（段 7B〜7E）では、追加した MBT 再生が CI に選ばれるようになった同一 PR 内で対応する `mbt-replays/stream-*.json` の `selection_tracking_issue: 1895` を解除し、Lean 4 定理（`sorry 0`）と Pekko Spec 移植を揃える。

1. **段 7A（本設計の対象）**: 4 ドメイン仕様鎖（`specs/requirements/<domain>/` × 5）・4 `.qnt`・4 `quint-verify/*.json`・4 `mbt-replays/stream-*.json`（`selection_tracking_issue: 1895`）。製品コードなし。
2. **段 7B**: `SubSink` / `SubSource` / `SubSinkInlet` / `SubSourceOutlet` + `subFusingMaterializer` 島内子シェル登録 + `SSU`（2 Spec）、`domain::substream_state`（4 定理）、`SSU` MBT 再生＋負の対照、`stream-substream-lifecycle.json` の `selection_tracking_issue` 解除。
3. **段 7C（段 7B 後並列可）**: `SubFlow` + `GroupBy` + `SplitWhen` / `SplitAfter` + `SGS`（3 Spec）、`domain::groupby_budget`（4 定理）、`SGS` MBT 再生＋負の対照、`stream-substream-groupby-split.json` の `selection_tracking_issue` 解除。
4. **段 7D（段 7B 後並列可）**: `FlattenMerge` + `FlattenConcat` + `concatAllLazy` + `mergeAll` + `SFC`（5 Spec）、`domain::flatten_budget`（4 定理）、`SFC` MBT 再生＋負の対照、`stream-substream-flatten-concat.json` の `selection_tracking_issue` 解除。
5. **段 7E（段 7B 後並列可）**: `PrefixAndTail` + `FlatMapPrefix` + `SPT`（2 Spec）、`domain::prefix_counter`（4 定理）、`SPT` MBT 再生＋負の対照、`stream-substream-prefix-tail.json` の `selection_tracking_issue` 解除、および `#1895` 完了確認。

---

## 5. 段 7A 検証実測記録（Apalache 48s 上限・負の対照ミュータント）

全 4 仕様について `heavy-queue run --kind apalache` で `quint verify --max-steps=6 --invariant=invariant` および `--step=mutantStep` を実測した（Apalache 0.56.1）。全仕様とも 48 秒上限を大きく下回る 6 秒台で完了し、全ミュータントで `[violation]` を実証した。

| `.qnt` 仕様 | `quint test` | Apalache `[ok]` (`max_steps=6`) | Apalache ミュータント (`--step=mutantStep`) | 破綻不変条件・反例ステップ |
|---|---:|---:|---:|---|
| `substream_lifecycle.qnt` | 7 passing | `[ok]` 6.27s（壁時計 7.16s） | `[violation]` 6.03s（壁時計 6.98s） | `bugParentStopLeaksChild` → State 1 で `parentTerminationClosesAllChildren` 破綻 |
| `substream_groupby_split.qnt` | 9 passing | `[ok]` 6.71s（壁時計 7.55s） | `[violation]` 6.88s（壁時計 7.70s） | `bugExceedMaxSubstreams` → State 3 で `budgetNeverExceeded` 破綻 |
| `substream_flatten_concat.qnt` | 8 passing | `[ok]` 6.18s（壁時計 7.28s） | `[violation]` 5.37s（壁時計 6.13s） | `bugStopLeaksInflight` → State 2 で `stopDrainsAllInflightSources` 破綻 |
| `substream_prefix_tail.qnt` | 10 passing | `[ok]` 6.16s（壁時計 6.77s） | `[violation]` 5.92s（壁時計 7.01s） | `bugStopLeavesMatPromisePending` → State 2 で `matPromiseResolvedOnFlatMapStop` 破綻 |
