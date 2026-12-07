# 束 2：Reactive Streams TCK（24 ファイル）の規則別件数と台帳下書き（#1945）

- 原典: Apache Pekko `v2.0.0`（`9fbd2283b1`、`project/Dependencies.scala` で `reactiveStreamsVersion = "1.0.4"`）
- TCK 原典: `reactive-streams/reactive-streams-jvm` tag `v1.0.4`（commit `944163a4b2477a2bebaaada86b0ba910b6302f2f`）の `tck/src/main/java/org/reactivestreams/tck/` 配下 4 ファイル。
- 数え方: 各 Java 検証クラス内のコメント外 `@Test` 注釈（`@Override @Test` を含む）に続く `public void <name>(...)` メソッドを機械抽出し、接頭辞（`required_`・`stochastic_`・`optional_`・`untested_`・その他）および規則節（`spec1xx`＝Rule 1.x、`spec2xx`＝Rule 2.x、`spec3xx`＝Rule 3.x）ごとに集計した。除外の可否は決めない。

## 2.1 `reactive-streams-tck` 1.0.4 検証クラス別の `@Test` 件数

| 検証クラス（v1.0.4） | `@Test` 計 | `required` | `stochastic` | `optional` | `untested`（スキップ） | その他 | Rule 1.x | Rule 2.x | Rule 3.x | 他 | Pekko 24 ファイル中の該当数 | 延べ件数 |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `PublisherVerification.java` | 38 | 22 | 1 | 8 | 7 | 0 | 20 | 0 | 14 | 4 | 15 | 570 |
| `SubscriberBlackboxVerification.java` | 26 | 11 | 0 | 0 | 15 | 0 | 0 | 19 | 7 | 0 | 4 | 104 |
| `SubscriberWhiteboxVerification.java` | 27 | 14 | 0 | 0 | 13 | 0 | 0 | 19 | 7 | 1 | 1 | 27 |
| `IdentityProcessorVerification.java` | 68 | 38 | 1 | 8 | 20 | 1 | 21 | 19 | 21 | 7 | 4 | 272 |
| **合計** | — | — | — | — | — | — | — | — | — | — | **24** | **973** |

（延べ 973 件の内訳：実行対象 715 件［必須系 `required`+`stochastic`+`mustImmediatelyPassOnOnErrorEventsReceivedFromItsUpstreamToItsDownstream` 563 件、`optional` 152 件］、`untested` 258 件。）

## 2.2 Pekko `stream-tests-tck` 全 24 ファイル一覧

| # | ファイル（`stream-tests-tck/.../tck/`） | 基底クラス | 継承 `@Test` 数 |
|---:|---|---|---:|
| 1 | `CancelledSinkSubscriberTest.scala` | `PekkoSubscriberBlackboxVerification` | 26 |
| 2 | `ConcatTest.scala` | `PekkoPublisherVerification` | 38 |
| 3 | `EmptyPublisherTest.scala` | `PekkoPublisherVerification` | 38 |
| 4 | `FanoutPublisherTest.scala` | `PekkoPublisherVerification` | 38 |
| 5 | `FilePublisherTest.scala` | `PekkoPublisherVerification` | 38 |
| 6 | `FlatMapConcatDoubleSubscriberTest.scala` | `PekkoSubscriberBlackboxVerification` | 26 |
| 7 | `FlatMapPrefixTest.scala` | `PekkoPublisherVerification` | 38 |
| 8 | `FlattenTest.scala` | `PekkoPublisherVerification` | 38 |
| 9 | `FoldSinkSubscriberTest.scala` | `PekkoSubscriberBlackboxVerification` | 26 |
| 10 | `ForeachSinkSubscriberTest.scala` | `PekkoSubscriberBlackboxVerification` | 26 |
| 11 | `FusableProcessorTest.scala` | `PekkoIdentityProcessorVerification` | 68 |
| 12 | `FuturePublisherTest.scala` | `PekkoPublisherVerification` | 38 |
| 13 | `GroupByTest.scala` | `PekkoPublisherVerification` | 38 |
| 14 | `InputStreamSourceTest.scala` | `PekkoPublisherVerification` | 38 |
| 15 | `IterablePublisherTest.scala` | `PekkoPublisherVerification` | 38 |
| 16 | `IterablePublisherViaJavaFlowPublisherTest.scala` | `PekkoPublisherVerification` | 38 |
| 17 | `MapTest.scala` | `PekkoIdentityProcessorVerification` | 68 |
| 18 | `MaybeSourceTest.scala` | `PekkoPublisherVerification` | 38 |
| 19 | `PrefixAndTailTest.scala` | `PekkoPublisherVerification` | 38 |
| 20 | `SingleElementSourceTest.scala` | `PekkoPublisherVerification` | 38 |
| 21 | `SinkholeSubscriberTest.scala` | `SubscriberWhiteboxVerification` | 27 |
| 22 | `SplitWhenTest.scala` | `PekkoPublisherVerification` | 38 |
| 23 | `TransformProcessorTest.scala` | `PekkoIdentityProcessorVerification` | 68 |
| 24 | `VirtualPublisherTest.scala` | `PekkoIdentityProcessorVerification` | 68 |

## 2.3 規則ごとの代わり（Quint 不変条件＋Rust 試験）の台帳行下書き

台帳へ正式に入れる形式は元帥確認後のため、ここでは規則群ごとの下書き（YAML）として示す。

```yaml
# Draft: Reactive Streams 1.0.4 TCK rule-level alternatives (not yet in ledger/nodes.yaml)
tck_rule_alternatives:
  - rule_group: RS-1.x-Publisher
    tck_tests_per_publisher: 20 # spec101..spec111 in PublisherVerification.java (v1.0.4)
    purpose: 要求量超過の送出禁止、onComplete/onError 後の非送出、単一終了保証、再入上限、複数購読者独立性
    quint_spec: crates/fraktor-stream-kernel-domain/specs/boundary_demand.qnt
    quint_invariants: [emittedNeverExceedsDemand, noSignalAfterTerminal, singleTerminalSignal]
    rust_test_harness: crates/fraktor-stream-testkit/tests/rs_publisher_rules_test.rs
    target_stage_count: 19 # Publisher 15 + IdentityProcessor 4
  - rule_group: RS-2.x-Subscriber
    tck_tests_per_subscriber: 19 # spec201..spec213 in Subscriber{Blackbox,Whitebox}Verification.java (v1.0.4)
    purpose: onSubscribe 後の適切な request、二重 onSubscribe の即時 cancel、onNext/onError/onComplete の null 禁止・例外非送出
    quint_spec: crates/fraktor-stream-kernel-domain/specs/boundary_demand.qnt
    quint_invariants: [duplicateSubscribeCancels, terminalReleasesSubscription]
    rust_test_harness: crates/fraktor-stream-testkit/tests/rs_subscriber_rules_test.rs
    target_stage_count: 9 # Blackbox 4 + Whitebox 1 + IdentityProcessor 4
  - rule_group: RS-3.x-Subscription
    tck_tests_per_subscription: 14 # spec302..spec317 in PublisherVerification.java (v1.0.4)
    purpose: request(n<=0) への onError、request 積算の飽和（Long.MAX_VALUE）、cancel 冪等性と cancel 後の停止、同期再入上限
    quint_spec: crates/fraktor-stream-kernel-domain/specs/boundary_demand.qnt
    quint_invariants: [nonPositiveDemandErrors, demandSaturatesAtMax, cancelIsIdempotent]
    rust_test_harness: crates/fraktor-stream-testkit/tests/rs_subscription_rules_test.rs
    target_stage_count: 24 # 全 TCK 対象
  - rule_group: RS-4.x-IdentityProcessor
    tck_tests_per_processor: 1 # mustImmediatelyPassOnOnErrorEventsReceivedFromItsUpstreamToItsDownstream + Publisher/Subscriber 合成
    purpose: 上流 onError の即時下流伝搬および Publisher/Subscriber 両規則の同時充足
    quint_spec: crates/fraktor-stream-kernel-domain/specs/graph_interpreter.qnt
    quint_invariants: [upstreamErrorPropagatesDownstream]
    rust_test_harness: crates/fraktor-stream-testkit/tests/rs_processor_rules_test.rs
    target_stage_count: 4 # FusableProcessor, Map, TransformProcessor, VirtualPublisher
```
