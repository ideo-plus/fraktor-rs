# Java API Spec ノードの移植（項目2225）

固定の版：Pekko v2.0.0（`9fbd2283b1cf701c90a1223bf621942c191db61f`）。

`docs/baseline/v2.0.0-spec-port-gaps.md` の一覧のうち、調べた時点の版（56db2e932、#1409 で生成。実装の根拠がある 37 ノード）に載っていた、Java API（`javadsl`・Java から使う口）の 5 ノードを調べ、`actor-tests` の 3 ノード・11 ケースを扱った記録である。`ActorSystemTest.java` の 3 件は先に #1435 で main に入ったので、この PR では移さず、#1435 の試験（`crates/fraktor-actor/tests/actor_system_test.rs`）をそのまま使う。残る 2 ノード（`actor-typed-tests` の `javadsl/StashBufferTest.java`、`actor-testkit-typed` の `javadsl/BehaviorTestKitTest.java`）は、オーナー承認（msg_6ca015af441c、#1274・#1295）により Scala の `StashBufferSpec`・`BehaviorTestKitSpec` へ畳み、#1379 で台帳に記録済みなので、ここでは移さない。

今の main の一覧（5f7eeff9a の時点で 44 ノード、Java は 7 ノード）との差：`actor/ActorCreationTest.java`・`actor/ActorSelectionTest.java` はこの記録で扱い、`actor/ActorSystemTest.java` は #1435 で移植済み（一覧は生成し直す前なので残っている）。`StashBufferTest.java`・`BehaviorTestKitTest.java` は #1379 の畳みで一覧から外れた。そのあと一覧に加わった 4 ノード（`actor-typed-tests` の `actor/typed/javadsl/AdapterTest.java`・`actor/typed/ActorSystemTest.java`、`actor-testkit-typed` の `actor/testkit/typed/javadsl/TestProbeTest.java`・`actor/testkit/typed/javadsl/ActorTestKitTest.java`）はこの記録では調べておらず、未移植（`unported`）のまま残る。

## 対象ノード集計

| モジュール | 原典（v2.0.0） | 原典件数 | 今回移植 | 除外（代わりの試験あり） | 移植先 |
|---|---|---:|---:|---:|---|
| `actor-tests` | `actor/ActorSelectionTest.java` | 1 | 1 | 0 | `crates/fraktor-actor/tests/actor_selection_test.rs` |
| `actor-tests` | `actor/ActorSystemTest.java` | 3 | 3（#1435 で移植済み） | 0 | `crates/fraktor-actor/tests/actor_system_test.rs` |
| `actor-tests` | `actor/ActorCreationTest.java` | 7 | 5 | 2（`compile_fail` doctest、オーナー判断・項目2273） | `crates/fraktor-actor/tests/actor_creation_test.rs`・`crates/fraktor-actor-kernel/src/kernel/actor/props.rs` |
| **合計** | **3 ノード** | **11** | **9** | **2** | |

注：`ActorCreationTest.java` の台帳概数 17 は v1.7.1 以前の推定であり、Pekko v2.0.0 の `@Test` 実測は 7 件である。台帳の式は `#[test]` 関数を数えるので、`compile_fail` doctest の 2 件は `alternative` つきの `cases.excluded` に記録した。

## 全 11 ケース一覧

### 1. `actor-tests/src/test/java/org/apache/pekko/actor/ActorSelectionTest.java`（1 件）

| ケース名 | 原典の行 | 移せるか | 扱い |
|---|---:|---|---|
| `testResolveOne` | 34–44 | 可 | 移植済み（`actor_selection_test.rs::test_resolve_one`）。文字列パス `"user/ref1"` は `ActorSelectionSpec`（#1305 待ち）と同じく `user/ref1` の `ActorPath` で組む |

### 2. `actor-tests/src/test/java/org/apache/pekko/actor/ActorSystemTest.java`（3 件）

| ケース名 | 原典の行 | 移せるか | 扱い |
|---|---:|---|---|
| `testGetWhenTerminated` | 39–44 | 可 | 移植済み（#1435、`actor_system_test.rs::test_get_when_terminated`） |
| `testGetWhenTerminatedWithoutTermination` | 46–49 | 可 | 移植済み（#1435、`actor_system_test.rs::test_get_when_terminated_without_termination`） |
| `testTryWithResources` | 51–59 | 可 | 移植済み（#1435、`actor_system_test.rs::test_try_with_resources`）。Java の `try-with-resources` を Rust のスコープ離脱（`Drop`）に対応させた |

### 3. `actor-tests/src/test/java/org/apache/pekko/actor/ActorCreationTest.java`（7 件）

| ケース名 | 原典の行 | 移せるか | 扱い |
|---|---:|---|---|
| `testWrongAnonymousInPlaceCreator` | 177–195 | 可（`compile_fail`） | オーナー判断（2026-12-06、項目2273）により `Props::new` の `compile_fail` doctest として移植済み（台帳は `alternative` つきの除外） |
| `testRightTopLevelNonStaticCreator` | 197–202 | 可 | 移植済み（`actor_creation_test.rs::test_right_top_level_non_static_creator`） |
| `testWrongAbstractActorClass` | 204–211 | 可（`compile_fail`） | オーナー判断（2026-12-06、項目2273）により `Props::new` の `compile_fail` doctest として移植済み（台帳は `alternative` つきの除外） |
| `testRightPropsUsingLambda` | 222–226 | 可 | 移植済み（`actor_creation_test.rs::test_right_props_using_lambda`） |
| `testRightPropsUsingCreator` | 228–232 | 可 | 移植済み（`actor_creation_test.rs::test_right_props_using_creator`） |
| `testPropsUsingCreatorWithoutClass` | 234–238 | 可 | 移植済み（`actor_creation_test.rs::test_props_using_creator_without_class`） |
| `testIssue20537Reproducer` | 240–254 | 可 | 移植済み（`actor_creation_test.rs::test_issue_20537_reproducer`） |


## 除外（`compile_fail` doctest を代わりの試験に置く 2 件）

### 1. `ActorCreationTest.java` / `testWrongAnonymousInPlaceCreator`（原典 L177–195）

- **守る目的**：非 static なローカル無名 `Creator` が外側のインスタンス（`this`）や局所参照を暗黙に捕捉し、アクターの分離やスレッド間受け渡しを壊すことを防ぐ。
- **Rust で達成している箇所**：`Props::new`（`crates/fraktor-actor-kernel/src/kernel/actor/props.rs:186-192`）および `Props::with_context`（`crates/fraktor-actor-kernel/src/kernel/actor/props.rs:202-214`）が工場クロージャに `F: Fn(...) -> A + Send + Sync + 'static` 境界を課しているため、非 `'static` な外側参照や非 `Send`/`Sync` な状態を捕捉する工場はコンパイル時に拒否される。
- **代わりの試験**：`Props::new` の rustdoc にローカル参照を捕捉する `compile_fail` doctest を置いた（オーナー判断、2026-12-06、項目2273）。

### 2. `ActorCreationTest.java` / `testWrongAbstractActorClass`（原典 L204–211）

- **守る目的**：抽象クラスなど実体化できない型で `Props` を組み立てる誤りを防ぐ。
- **Rust で達成している箇所**：Rust には抽象クラスが存在せず、`Props::new`（`crates/fraktor-actor-kernel/src/kernel/actor/props.rs:186-192`）は `A: Actor + 'static`（暗黙の `Sized`）を返す具体値の工場を要求するため、トレイト単体や `dyn Actor` のような実体化不能な型はコンパイル時に拒否される。
- **代わりの試験**：`Props::new` の rustdoc に `dyn Actor` を返そうとする `compile_fail` doctest を置いた（オーナー判断、2026-12-06、項目2273）。

