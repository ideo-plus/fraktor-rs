# #683　子の名前順 MBT の実測の記録

- 基点：main `4c8e13ba0625b631c77324fdf3699164218e7f48`
- 試験したコミット：`6358217d4`（`j5ik2o/mbt-child-order`）
- 環境：macOS aarch64、cargo 1.100.0（stable）、quint 0.32.0。専用の `CARGO_TARGET_DIR` と `CARGO_BUILD_BUILD_DIR` を使い、すべて `--locked -j2` で実行
- 試験の説明：[issue-333-child-order-reproduction.md](../issue-333-child-order-reproduction.md) の「Quint のトレースを Rust の実装に通す」

## 正：実装がモデルのトレースに一致する

`cargo test --locked -j2 -p fraktor-actor --lib child_order_mbt_test:: -- --ignored`

```
test kernel::executor::executor_value::tests::stage4a::child_order_mbt_test::rust_matches_the_model_trace_for_either_failing_child ... ok
test kernel::executor::executor_value::tests::stage4a::child_order_mbt_test::rust_rejects_the_trace_that_asks_past_the_first_refusal ... ok
test kernel::executor::executor_value::tests::stage4a::child_order_mbt_test::rust_rejects_the_trace_that_asks_in_registration_order ... ok
test kernel::executor::executor_value::tests::stage4a::child_order_mbt_test::model_history_holds_and_its_order_and_short_circuit_mutants_violate_it ... ok
test result: ok. 4 passed; 0 failed; 0 ignored; 0 measured; 1012 filtered out; finished in 1.08s
```

CI と同じ入口 `cargo test --locked -j2 -p fraktor-actor --lib _mbt_test:: -- --ignored`：

```
test result: ok. 13 passed; 0 failed; 0 ignored; 0 measured; 1003 filtered out; finished in 4.01s
```

既存の #333 試験 `cargo test --locked -j2 -p fraktor-actor --lib issue333`：

```
test result: ok. 10 passed; 0 failed; 0 ignored; 0 measured; 1006 filtered out; finished in 0.00s
```

モデルのトレース（`quint run --mbt --max-steps 2 --max-samples 1 --seed 0x333`）と、実装が状態ごとに示した値は同じになる。(a, b) の回数と許否は、(0,0) 許可、(1,1) 許可、(2,1) 拒否の順である。

## 負：モデルの変異（quint だけで確かめる）

| 変異 | 状態 2 | `--invariant=history` の終了値 |
|---|---|---|
| なし | (2,1) 拒否 | 0 |
| 照会を登録順にする（`names.foldl` → `created.foldl`） | (1,2) 拒否 | 1 |
| 拒否後も照会を続ける（`if (not(d.granted)) d else {` → `{`） | (2,2) 拒否 | 1 |

どちらの変異のトレースも、実装に流すと状態 2 で `State invariant failed` になる。これは試験 `rust_rejects_the_trace_that_asks_in_registration_order` と `rust_rejects_the_trace_that_asks_past_the_first_refusal` で確かめている。

## 負：実装の変異（使い捨てのコピーで確かめる）

`git archive 6358217d4` で展開したコピーごとに、次の置き換えを 1 つだけ入れた。そのうえで `cargo test --locked -j2 -p fraktor-actor --lib child_order_mbt_test::rust_matches_the_model_trace_for_either_failing_child -- --ignored` を流し、終わったらコピーを消した。どちらも終了値 101 で失敗した。

### 名前で並べ替えない

```diff
@@ -7078,7 +7078,6 @@
           .map(|entry| entry.children.iter().map(|record| (record.name.clone(), record.child.clone())).collect())
           .unwrap_or_default()
       });
-      named_siblings.sort_by(|left, right| left.0.cmp(&right.0));
       let siblings: Vec<ActorRef> = named_siblings.into_iter().map(|(_, child)| child).collect();
       let granted = if restart {
         match strategy.restart_permission() {
```

```
failing A: State invariant failed; Rust observed [ChildOrderState { round: 0, decision: Decision { counts: {0: 0, 1: 0}, granted: true } }, ChildOrderState { round: 1, decision: Decision { counts: {0: 1, 1: 1}, granted: true } }, ChildOrderState { round: 2, decision: Decision { counts: {0: 1, 1: 2}, granted: false } }]
```

### 最初の拒否のあとも照会を続ける

```diff
@@ -7100,7 +7100,6 @@
                 }
                 if !allowed {
                   granted = false;
-                  break;
                 }
               }
               granted
```

```
failing A: State invariant failed; Rust observed [ChildOrderState { round: 0, decision: Decision { counts: {0: 0, 1: 0}, granted: true } }, ChildOrderState { round: 1, decision: Decision { counts: {0: 1, 1: 1}, granted: true } }, ChildOrderState { round: 2, decision: Decision { counts: {0: 2, 1: 2}, granted: false } }]
```

正しい実装は状態 2 で (2,1) 拒否である。名前で並べ替えない変異は (1,2)、照会を続ける変異は (2,2) になる。どちらの変異でも、状態 0 と 1 はモデルと一致した。

## 静的な検査

- `cargo clippy --locked -j2 -p fraktor-actor --all-targets -- -D warnings`：終了値 0
- `cargo fmt --check`：終了値 0
- crate ごとの syn-check（`tools/syn-check -- --format json crates/<crate>`）：fraktor-actor は 656 ファイルを調べて違反 0、fraktor-testkit も違反 0
- `bash scripts/check_fast_gates.sh`：`fast gates: ALL PASS`。ライセンスは `checked: 1363  apache: 696  dual: 0  external: 0  held: 58  missing: 0  errors: 0`
