# stream 段 12 検証設計書：stream-typed 順方向仕様鎖・クリーンルーム Quint・MBT・Lean 4 引き継ぎ契約（#1903）

- **対象 Issue**: `#1903`（親: `#1842`、`docs/design/stream-port-plan.md` 段 12）
- **原典固定版**: Apache Pekko `v2.0.0`（commit `9fbd2283b1cf701c90a1223bf621942c191db61f`）
- **対象範囲**: 段 12A（順方向仕様鎖 3 ドメイン・クリーンルーム Quint 3 仕様・`quint-verify/*.json`・`mbt-replays/stream-typed-*.json`・`fraktor-stream-typed` クレート構成および Lean 4 検証設計）から段 12B（実装＋Lean 4＋MBT＋Pekko Spec 移植）への引き継ぎ契約。
- **段 12A の Lean 扱い**: `Lean 対象外`（厳格 4 類 ③：仕様・設計文書および登録 JSON のみ。製品 Rust コードを追加する段 12B 実装時に純粋ドメイン判定の Lean 4 証明を追加する）。

---

## 1. 3 ドメイン分割と 5 Spec（100% 割当）

| # | ドメイン名（`specs/requirements/`） | `domain_code` | `.qnt`（`crates/fraktor-stream-kernel/specs/`） | `mbt-replays/` | 主担当 Spec | 静的ケース数 |
|---:|---|---|---|---|---|---:|
| 1 | `stream_stage12_actor_flow` | `TAF` | `stream_typed_actor_flow.qnt` | `stream-typed-actor-flow.json` / `-mutants.json` | `ActorFlowSpec`（9）、`MapAsyncPartitionedSpec`（22） | 31 |
| 2 | `stream_stage12_actor_source_sink` | `TAS` | `stream_typed_actor_source_sink.qnt` | `stream-typed-actor-source-sink.json` / `-mutants.json` | `ActorSourceSinkSpec`（6） | 6 |
| 3 | `stream_stage12_typed_materializer_pubsub` | `TMP` | `stream_typed_materializer_pubsub.qnt` | `stream-typed-materializer-pubsub.json` / `-mutants.json` | `MaterializerForTypedSpec`（4）、`PubSubSpec`（2） | 6 |
| — | **合計** | — | **3 `.qnt` ファイル** | **6 件（正 3・負 3、`selection_tracking_issue: 1903`）** | **5 Spec** | **43** |

- 全 5 Spec の `ledger/nodes.yaml` 状態は `unported`。`MapAsyncPartitionedSpec.scala`（`stream-typed-tests`）は ScalaTest `AnyFlatSpec`（`it should "..." in {`）形式のため `trace_snapshot.spec_cases` および現行 `ledger/nodes.yaml` では 0 件計上（`#1846` の数え直し対象、`GAP-TAF-001` に記載）。
- `stream-typed` 配下の Java DSL 3 ファイル（`ActorFlowCompileTest.java`・`ActorSourceSinkCompileTest.java`・`CustomGuardianAndMaterializerTest.java`）は 2026-12-09 オーナー承認（`bundle-1-javadsl`）の条件付き除外対象であり、段 12B で Rust 単一 DSL のコンパイル結合試験と独自 2 ケース代替試験を実装して閉じる。
- 先行依存 GAP:
  - 段 9 `#1898`: `Flow.watch`・`Source.actorRef`/`actorRefWithAck`・`Sink.actorRef`/`actorRefWithAck`
  - actor 側 `#1881`（`ClassicActorSystemProvider`）・`#1882`（typed/classic 公開 adapter `to_classic`/`to_typed`）・`#1776`（`pattern.extended.ask` に当たる `ExplicitAsk`）

---

## 2. `fraktor-stream-typed` クレート構成とモジュール設計（段 12B 実装契約）

`docs/design/stream-port-plan.md` §1.1・§1.5 に従い、段 12B で `crates/fraktor-stream-typed` を新規作成する（`no_std + alloc`、依存は `fraktor-stream-kernel` と `fraktor-actor-typed` のみ。`parking_lot`・再エクスポート・`syn-check: allow` は禁止）。

| モジュール（`crates/fraktor-stream-typed/src/`） | 主な公開型・API（1 型 1 ファイル） | 原典 Pekko v2.0.0 |
|---|---|---|
| `actor_flow` | `ActorFlow`（`ask`・`ask_with_context`・`ask_with_status`・`ask_with_status_and_context`、既定 `parallelism = 2`） | `stream-typed/.../scaladsl/ActorFlow.scala:31-214` |
| `actor_source` | `ActorSource`（`actor_ref`・`actor_ref_with_backpressure`） | `stream-typed/.../scaladsl/ActorSource.scala:24-108` |
| `actor_sink` | `ActorSink`（`actor_ref`・`actor_ref_with_backpressure`［固定 ack / 任意 ack］） | `stream-typed/.../scaladsl/ActorSink.scala:24-114` |
| `pub_sub` | `PubSub`（`source`・`sink`、`Topic::Subscribe` / `Topic::Publish` 橋渡し） | `stream-typed/.../scaladsl/PubSub.scala:29-74` |
| `materializer` | `TypedMaterializer`（`ClassicActorSystemProvider`・`ClassicActorContextProvider` 経由の既定/カスタム/アクター束縛生成） | `stream/.../Materializer.scala:204-290` |

- `Arc` はスレッド境界のみに限定し、ロック保持中のコールバック呼び出し・外部値 `drop` を禁止する（`syn-check` `lock-callback` 準拠）。
- `MapAsyncPartitioned` 本体ステージは `fraktor-stream-kernel` 側（段 6 基盤）に置き、`stream-typed-tests/MapAsyncPartitionedSpec` の 22 ケースを `fraktor-stream-typed/tests/` で typed `ActorSystem` 上の結合試験として移植する。

---

## 3. Rust 固有異常遷移 3 観点の反映（2026-12-10 オーナー承認）

| `.qnt` 仕様 | ① `pop` 後〜完了前の `in-flight`/`deferred` | ② キュー投入後の未実行 `Drop` | ③ コールバック内の再入 |
|---|---|---|---|
| `stream_typed_actor_flow.qnt` | `inFlightAsks` 追跡・`upstreamComplete` は `inFlightAsks == 0` まで待機・終了後遅延応答 `lateReplyIgnoredAfterTerminal` 無視 | `downstreamCancel` / `targetActorTerminates` / `askTimeoutFailure` で未完了 `inFlightAsks` を全件破棄し終了後放出を禁止 | `reentrantReplySerialized` で `callbackDepth <= 1` を維持し `reentrantDoubleComplete` を防止 |
| `stream_typed_actor_source_sink.qnt` | `sourceAwaitingAck`・`sinkState == "awaiting_init_ack" \| "awaiting_elem_ack"` で ack 到着前の次要素送信を禁止 | `sourceCancelDrop` / `sourceMatchFailure` で未配送バッファ破棄＋実体化アクター停止、`sinkTargetTerminates` でストリームキャンセル | `sinkReentrantAckSerialized` で同期再入 ack を直列化し `reentrantDoubleSend` を防止 |
| `stream_typed_materializer_pubsub.qnt` | `pubSubSourceState == "subscribing"`（`Topic.Subscribe` 送信後〜確定前の発行は `deadLetters` 扱い） | `boundActorStops` で束縛ストリーム強制終了、`pubSubSourceCancel` で未配送バッファ破棄＋購読解除、`topicActorStops` 後は dead letters | `reentrantStopIdempotent` で再入停止通知を冪等にし `reentrantDoubleAbrupt` を防止 |

---

## 4. Lean 4 ドメイン検証設計（段 12B 引き継ぎ対象）

`stream-typed` の大部分は classic stream ステージと typed `ActorRef` / `ActorSystem` / `Topic` の薄い型アダプタ層だが、状態遷移・境界判定は `fraktor-stream-kernel-domain`（または段 12B で pure 判定モジュール切り出し）として Lean 4 で証明する（`sorry 0`）。

| 対象モジュール（段 12B） | 翻訳元 `.qnt` | 定理数 | 主な定理対象 |
|---|---|---:|---|
| `typed_ask_policy` | `stream_typed_actor_flow.qnt` | 3 | `parallelism >= 1` 検証、`AskTimeoutException -> TimeoutException` / `StatusReply` 写像決定性、終了状態での遅延応答破棄 |
| `typed_ack_protocol` | `stream_typed_actor_source_sink.qnt` | 3 | `OverflowStrategy::Backpressure` 拒否、`ActorSink` の `Init -> Ack -> Elem` 遷移合法性、終了通知高々 1 回性 |
| `typed_pubsub_accounting` | `stream_typed_materializer_pubsub.qnt` | 2 | `PubSub` の `delivered + buffered + dropped + dead_letters == published` 保存則、束縛 Materializer 停止の冪等性 |

- **厳格 4 類による `Lean 対象外`（段 12B 実装時）**:
  - ① 並行・非同期配送：`ActorRef.tell`・`ExplicitAsk` の実アクター間配送・`Watch` 監視・`Topic` への並行発行。
  - ④ 薄い型委譲：`ActorFlow.ask`→`Flow.watch.mapAsync.mapError`、`ActorSource`/`ActorSink`→classic `Source.actorRef`/`Sink.actorRefWithAck` への型変換クロージャ、`PubSub.source`/`sink` の `Topic.Subscribe`/`Topic.Publish` 委譲。

---

## 5. 段 12A 検証実測記録（Apalache 48s 上限・負の対照ミュータント）

全 3 仕様について `heavy-queue run --kind apalache -- timeout 300 quint verify --max-steps=6 --invariant=invariant` および `--step=mutantStep` を実測した。

| `.qnt` 仕様 | `quint test` | Apalache `[ok]` (`max_steps=6`) | Apalache ミュータント (`--step=mutantStep`) | 破綻不変条件・反例ステップ |
|---|---:|---:|---:|---|
| `stream_typed_actor_flow.qnt` | 10 passing (139ms) | `[ok]` 4.97s (4969ms) | `[violation]` 3.33s (3326ms) | `bugExceedParallelism` → State 1 で `inFlightWithinParallelism` 破綻 |
| `stream_typed_actor_source_sink.qnt` | 9 passing (129ms) | `[ok]` 3.64s (3638ms) | `[violation]` 3.30s (3300ms) | `bugSinkSendBeforeInitOrAck` → State 1 で `sinkInitPrecedesElements` / `sinkBackpressureAckObeyed` 破綻 |
| `stream_typed_materializer_pubsub.qnt` | 7 passing (89ms) | `[ok]` 3.59s (3587ms) | `[violation]` 3.39s (3391ms) | `bugKeepBoundStreamsAliveAfterActorStop` → State 2 で `deadBoundActorStopsMaterializerAndStreams` 破綻 |
