# Java API Spec ノードの一括移植（項目2225）

固定の版：Pekko v2.0.0（`9fbd2283b1cf701c90a1223bf621942c191db61f`）。

`docs/baseline/v2.0.0-spec-port-gaps.md` の一覧（実装の根拠がある 37 ノード）のうち、Java API（`javadsl`・Java から使う口）の 5 ノード・全 31 ケースを対象とした整理と移植の記録である。

## 対象ノード集計

| モジュール | 原典（v2.0.0） | 原典件数 | 今回移植 | 除外申請（未除外） | 未実装待ち | 移植先 |
|---|---|---:|---:|---:|---:|---|
| `actor-tests` | `actor/ActorSelectionTest.java` | 1 | 1 | 0 | 0 | `crates/fraktor-actor/tests/actor_selection_test.rs` |
| `actor-tests` | `actor/ActorSystemTest.java` | 3 | 3 | 0 | 0 | `crates/fraktor-actor/tests/actor_system_test.rs` |
| `actor-typed-tests` | `actor/typed/javadsl/StashBufferTest.java` | 2 | 2 | 0 | 0 | `crates/fraktor-testkit-typed/tests/typed/stash_buffer_test.rs` |
| `actor-tests` | `actor/ActorCreationTest.java` | 7 | 7（うち 2 件は `compile_fail` doctest） | 0 | 0 | `crates/fraktor-actor/tests/actor_creation_test.rs`・`crates/fraktor-actor-kernel/src/kernel/actor/props.rs` |
| `actor-testkit-typed` | `actor/testkit/typed/javadsl/BehaviorTestKitTest.java` | 18 | 9 | 1（オーナー承認・項目2273） | 8 | `crates/fraktor-testkit-typed/tests/testkit/behavior_test_kit_test.rs` |
| **合計** | **5 ノード** | **31** | **22** | **1** | **8** | |

注：`ActorCreationTest.java` の台帳概数 17 は v1.7.1 以前の推定であり、Pekko v2.0.0 の `@Test` 実測は 7 件である。`BehaviorTestKitTest.java` の `@Test` 実測は 18 件（うち 1 件は本体の無い `@Disabled`）である。

## 全 31 ケース一覧

### 1. `actor-tests/src/test/java/org/apache/pekko/actor/ActorSelectionTest.java`（1 件）

| ケース名 | 原典の行 | 移せるか | 扱い |
|---|---:|---|---|
| `testResolveOne` | 34–44 | 可 | 移植済み（`actor_selection_test.rs::test_resolve_one`）。文字列パス `"user/ref1"` は `ActorSelectionSpec`（#1305 待ち）と同じく `user/ref1` の `ActorPath` で組む |

### 2. `actor-tests/src/test/java/org/apache/pekko/actor/ActorSystemTest.java`（3 件）

| ケース名 | 原典の行 | 移せるか | 扱い |
|---|---:|---|---|
| `testGetWhenTerminated` | 39–44 | 可 | 移植済み（`actor_system_test.rs::test_get_when_terminated`） |
| `testGetWhenTerminatedWithoutTermination` | 46–49 | 可 | 移植済み（`actor_system_test.rs::test_get_when_terminated_without_termination`） |
| `testTryWithResources` | 51–59 | 可 | 移植済み（`actor_system_test.rs::test_try_with_resources`）。Java の `try-with-resources` を Rust のスコープ離脱（`Drop`）に対応させた |

### 3. `actor-typed-tests/src/test/java/org/apache/pekko/actor/typed/javadsl/StashBufferTest.java`（2 件）

| ケース名 | 原典の行 | 移せるか | 扱い |
|---|---:|---|---|
| `testProcessElementsInTheRightOrder` | 36–52 | 可 | 移植済み（`stash_buffer_test.rs::test_process_elements_in_the_right_order`） |
| `testAnyMatchAndContains` | 54–65 | 可 | 移植済み（`stash_buffer_test.rs::test_any_match_and_contains`）。Java の `anyMatch` は fraktor の `StashBuffer::exists` に対応 |

### 4. `actor-tests/src/test/java/org/apache/pekko/actor/ActorCreationTest.java`（7 件）

| ケース名 | 原典の行 | 移せるか | 扱い |
|---|---:|---|---|
| `testWrongAnonymousInPlaceCreator` | 177–195 | 可（`compile_fail`） | オーナー判断（2026-12-06、項目2273）により `Props::new` の `compile_fail` doctest として移植済みに計上 |
| `testRightTopLevelNonStaticCreator` | 197–202 | 可 | 移植済み（`actor_creation_test.rs::test_right_top_level_non_static_creator`） |
| `testWrongAbstractActorClass` | 204–211 | 可（`compile_fail`） | オーナー判断（2026-12-06、項目2273）により `Props::new` の `compile_fail` doctest として移植済みに計上 |
| `testRightPropsUsingLambda` | 222–226 | 可 | 移植済み（`actor_creation_test.rs::test_right_props_using_lambda`） |
| `testRightPropsUsingCreator` | 228–232 | 可 | 移植済み（`actor_creation_test.rs::test_right_props_using_creator`） |
| `testPropsUsingCreatorWithoutClass` | 234–238 | 可 | 移植済み（`actor_creation_test.rs::test_props_using_creator_without_class`） |
| `testIssue20537Reproducer` | 240–254 | 可 | 移植済み（`actor_creation_test.rs::test_issue_20537_reproducer`） |

### 5. `actor-testkit-typed/src/test/java/org/apache/pekko/actor/testkit/typed/javadsl/BehaviorTestKitTest.java`（18 件）

| ケース名 | 原典の行 | 移せるか | 扱い |
|---|---:|---|---|
| `allowAssertionsOnEffectType` | 205–211 | 可 | 移植済み（`behavior_test_kit_test.rs::allow_assertions_on_effect_type`） |
| `allowExpectingNoEffects` | 213–217 | 可 | 移植済み（`behavior_test_kit_test.rs::allow_expecting_no_effects`） |
| `allowsExpectingNoEffectByType` | 219–223 | 可 | 移植済み（`behavior_test_kit_test.rs::allows_expecting_no_effect_by_type`） |
| `allowRetrieveAllLogs` | 225–233 | 未実装待ち | T5（#1336：`context.log()`・`CapturedLogEvent`・`getAllLogEntries`）待ち |
| `allowClearLogs` | 235–243 | 未実装待ち | T5（#1336：`clearLog`）待ち |
| `returnEffectsThatHaveTakenPlace` | 245–251 | 可 | 移植済み（`behavior_test_kit_test.rs::return_effects_that_have_taken_place`） |
| `allowAssertionsUsingPartialFunctions` | 253–255 | 除外済み | オーナー判断（2026-12-06、項目2273）により `cases.excluded` へ記録（原典で `@Disabled("Not supported for Java API")`） |
| `spawnChildrenWithNoProps` | 257–267 | 可 | 移植済み（`behavior_test_kit_test.rs::spawn_children_with_no_props`） |
| `spawnChildrenWithProps` | 269–274 | 未実装待ち | T6（#1337：typed の `Props`）待ち |
| `spawnAnonChildrenWithNoProps` | 276–286 | 可 | 移植済み（`behavior_test_kit_test.rs::spawn_anon_children_with_no_props`） |
| `spawnAnonChildrenWithProps` | 288–293 | 未実装待ち | T6（#1337：typed の `Props`）待ち |
| `createMessageAdapters` | 295–307 | 未実装待ち | T2（#1334：`messageAdapter`・`Effect::MessageAdapter`）待ち |
| `recordWatching` | 309–317 | 可 | 移植済み（`behavior_test_kit_test.rs::record_watching`） |
| `recordWatchWith` | 319–330 | 可 | 移植済み（`behavior_test_kit_test.rs::record_watch_with`） |
| `allowRetrievingAndKilling` | 332–353 | 可 | 移植済み（`behavior_test_kit_test.rs::allow_retrieving_and_killing`） |
| `canUseTimerScheduledInJavaApi` | 355–367 | 未実装待ち | T3（#1335：`Effect::TimerScheduled`）待ち。Java API 向けの compile test だが、`Effect::TimerScheduled` 実装後に構築試験として移せる |
| `reifyAskAsEffect` | 369–384 | 未実装待ち | T2（#1334：`context.ask`・`Effect::AskInitiated`）待ち |
| `scheduleOnceReturnsNonCancelledCancellable` | 386–406 | 未実装待ち | T3（#1335：`context.scheduleOnce`・`Effect::Scheduled`・`Cancellable`）待ち |

## 除外申請（オーナーへ 1 件ずつ伺う対象・台帳では未除外）

### 1. `ActorCreationTest.java` / `testWrongAnonymousInPlaceCreator`（原典 L177–195）

- **守る目的**：非 static なローカル無名 `Creator` が外側のインスタンス（`this`）や局所参照を暗黙に捕捉し、アクターの分離やスレッド間受け渡しを壊すことを防ぐ。
- **Rust で達成している箇所**：`Props::new`（`crates/fraktor-actor-kernel/src/kernel/actor/props.rs:99-105`）および `Props::with_context`（`crates/fraktor-actor-kernel/src/kernel/actor/props.rs:115-130`）が工場クロージャに `F: Fn(...) -> A + Send + Sync + 'static` 境界を課しているため、非 `'static` な外側参照や非 `Send`/`Sync` な状態を捕捉する工場はコンパイル時に拒否される。
- **代わりの試験の案**：境界の回帰を防ぐなら、`Props::new` の rustdoc にローカル参照を捕捉する `compile_fail` doctest を 1 本足す案がある。

### 2. `ActorCreationTest.java` / `testWrongAbstractActorClass`（原典 L204–211）

- **守る目的**：抽象クラスなど実体化できない型で `Props` を組み立てる誤りを防ぐ。
- **Rust で達成している箇所**：Rust には抽象クラスが存在せず、`Props::new`（`crates/fraktor-actor-kernel/src/kernel/actor/props.rs:99-105`）は `A: Actor + 'static`（暗黙の `Sized`）を返す具体値の工場を要求するため、トレイト単体や `dyn Actor` のような実体化不能な型はコンパイル時に拒否される。
- **代わりの試験の案**：境界の回帰を防ぐなら、`Props::new` の rustdoc に `dyn Actor` を返そうとする `compile_fail` doctest を 1 本足す案がある。

### 3. `BehaviorTestKitTest.java` / `allowAssertionsUsingPartialFunctions`（原典 L253–255）

- **守る目的**：部分関数による `Effect` の照合。原典の Java 版では `@Disabled("Not supported for Java API")` が付いておりメソッド本体が空である。
- **Rust で達成している箇所**：fraktor は Scala/Java の DSL を統一した単一の `BehaviorTestKit::expect_effect_matching`（`crates/fraktor-testkit-typed/src/behavior_test_kit/behavior_test_kit_value.rs`）を提供しており、部分関数相当の照合（不一致・一致・`NoEffects` 一致の 3 ケース）は `crates/fraktor-testkit-typed/tests/testkit/behavior_test_kit_spec.rs:139-173` で検証済みである。
- **代わりの試験の案**：穴は残らないため追加の代替試験は不要。
