# 監督の再起動の許可を Lean で証明する（#1687）

`RestartHistory::request_permission`（`crates/fraktor-actor-kernel/src/kernel/supervision/restart_history.rs`）が、Quint の模型 `crates/fraktor-actor/specs/restart_permission.qnt` の `requestWith("none", ...)` と同じ答えを返し、同じ状態に進むことを証明する。模型は Pekko v2.0.0 の `FaultHandling.scala:47-86`（`ChildRestartStats.requestRestartPermission`）の行を名指しして書いてあり、Quint Verify と Rust の再生（`restart_permission_mbt_test.rs`）で確かめている。Rust のコードは kernel に置いたまま、Charon の `--start-from` で抜く（置き場の案A）。

## 中身

| ファイル | 中身 |
|---|---|
| `Types.lean`・`Funs.lean`・`*External_Template.lean` | Aeneas の出力（手を入れていない）。`extract.sh` で作り直す |
| `TypesExternal.lean` | `Duration` の型。`CoreTime.lean` の模型を使う |
| `FunsExternal.lean` | `Option` の `PartialEq` の模型。`Duration` の `eq`・`partial_cmp`・`saturating_sub` の模型は `CoreTime.lean` にある（Rust の文書から書いた） |
| `Spec.lean` | `restart_permission.qnt` から訳した遷移（`requestRestartPermission`）と不変条件 |
| `Proofs.lean` | 証明。冒頭に、`.qnt` のどの名前をどの定理に訳したかの表がある |
| `Axioms.lean` | 定理の使う公理を出す。CI は `propext`・`Classical.choice`・`Quot.sound` 以外があれば落とす |
| `mutants.py` | Rust のコードか Spec を1か所ずつ壊し、証明が通らないことを確かめる |

## 前提

`request_permission_refines` は、模型と同じ2つの前提を置く。

- 数（`count`）が `u32` の最大値より小さい。模型は上限の無い整数で数え、コードは最大値で止まる。
- `now` が 0 ではない。模型の時計は 1 から始まる。Pekko は窓の始まりの 0 を「窓が無い」の印に使う（`FaultHandling.scala:73`）ので、時刻 0 で開いた窓は、Pekko では次の要求で開き直し、fraktor では `Some(0)` として残る。違いはこの1点だけで、単調な時計が 0 を返すことは無い。

## 流し方

`tools/lean` の lake の project の `RestartHistory` ライブラリで、ほかの証明と Aeneas の release・Mathlib を共有する（置き方は `syn-check/README.md` と同じ）。重い処理はすべて heavy-queue で包む。

```sh
cd tools/lean
heavy-queue run -- bash RestartHistory/extract.sh          # 訳し直し（.extract に出る）
heavy-queue run -- lake build RestartHistory
heavy-queue run -- lake env lean RestartHistory/Axioms.lean
cd RestartHistory && heavy-queue run -- python3 mutants.py
```

## 壊したコードと Spec

`python3 mutants.py` が、下の 9 通りをそれぞれ訳し直して `lake build` する。9 通りとも証明が通らない。何も変えない対照（`control`）は通る。

| 名前 | 壊し方 | 原典の行 |
|---|---|---|
| `boundary-exclusive` | 窓の境界を含めない（`<=` を `<`） | 77 |
| `no-reset` | 窓を過ぎても数を 1 に戻さない | 82 |
| `keep-start` | 窓を過ぎても始まりを `now` に替えない | 83 |
| `plain-no-count` | 窓の無い上限で、拒んだ要求を数えない（#485 の形） | 59 |
| `zero-allows` | 上限が 1 未満でも拒まない | 58 |
| `window-unlimited` | 窓があって上限を省いたとき、上限を 1 でなく無限にする | 60 |
| `unlimited-counts` | 上限も窓も無いときに数える | 61 |
| `spec-boundary-exclusive` | Spec の側で窓の境界を含めない | 77 |
| `spec-no-reset` | Spec の側で窓を過ぎても数を 1 に戻さない | 82 |

`window-unlimited` は、証明の失敗ではなく `whnf` の heartbeat の打ち切りで落ちる（上限が `u32::MAX` になり、比較の展開が終わらない）。
