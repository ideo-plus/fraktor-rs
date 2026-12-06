# ゴール G0issue1303：gracefulStop・after・timeout と PatternSpec

Pekko v2.0.0（`9fbd2283b1cf701c90a1223bf621942c191db61f`）の `actor/src/main/scala/org/apache/pekko/pattern/GracefulStopSupport.scala` と `FutureTimeoutSupport.scala` の `after`・`timeout` を足し、`actor-tests/.../pattern/PatternSpec.scala` の8件を移す。

## 対象ノード

| id | Rust | 原典のケース数 |
| --- | --- | ---: |
| `actor-tests/src/test/scala/org/apache/pekko/pattern/PatternSpec.scala` | `crates/fraktor-actor/tests/pattern_spec.rs` | 8 |

## Rust の API

`fraktor_actor_kernel::kernel::pattern` に置く。

- `graceful_stop(&target, timeout)` と `graceful_stop_with(&target, timeout, stop_message)`（`blocking-api`）は `GracefulStopFuture` を返す。ask と同じ一時の参照が target を watch し、停止のメッセージ（既定は `PoisonPill`）を送る。target の `Terminated` で `true`、ほかのメッセージで `false`、期限までに止まらなければ `AskError::AskTimedOut`（原典の `AskTimeoutException`）。既に止まった target は watch に `Terminated` で答えるので、すぐに `true` になる。
- 原典の `transform`（`GracefulStopSupport.scala:58-61`）は、結果が `true` 以外で決まると `Unwatch` を送る。fraktor の ask の期限は読まれたときに切れるので、結果を読む人がいなくても外れるよう、期限のタイマ（`AskTimer::LINKED`）が期限に結果を見て `Unwatch` を送る。読んだときにも同じく送る（`Unwatch` は重ねてもよい）。`true` 以外のメッセージが期限より前に届いた場合も、外すのは期限の時点になる。
- 原典は停止のメッセージを `noSender` から送る。fraktor は `AskFuture::pipe_to` と同じく何もしない一時の参照から送る。
- `after(duration, wait_for, value)` と `timeout(duration, wait_for, value)` は async fn。`retry_with`（docs/goals/issue-303-pattern-specs.md）と同じく、待ちは呼び出し元が `wait_for`（`Duration` を受けて、その時間が過ぎると完了する `Future<Output = ()>` を返す関数）で渡す。スケジューラや時計に縛らない。
- `after` は待ちが終わってから `value` を始める。`duration` が0なら待たずに始める（原典の `duration.length < 1`）。
- `timeout` は `value` をすぐ始め、最初の poll で完了していれば待ちを始めずに返す（原典の `future.value match { case Some(_) => future }`）。そうでなければ先に完了した方で決まり、期限が先なら `TimeoutException`（`Timeout of <ミリ秒> milliseconds expired`）。期限で終わると `value` を drop する（原典は `CompletableFuture` を cancel する）。`value` が先なら待ちを drop する（原典は予定した期限を cancel する）。出力は `Result<F::Output, TimeoutException>` で、`value` の失敗は `Ok` の中に残る。

## ケース対応

| 原典の組とケース | Rust のテスト | 観測する結果 |
| --- | --- | --- |
| gracefulStop / provide Future for stopping an actor | `graceful_stop_provides_a_future_for_stopping_an_actor` | 6 秒の待ちで `true` |
| gracefulStop / complete Future when actor already terminated | `graceful_stop_completes_when_actor_already_terminated` | 1 回目も、止まった後の 1 ms の2回目も、待ちの期限より前に完了する |
| gracefulStop / complete Future with AskTimeoutException when actor not terminated within timeout | `graceful_stop_fails_with_ask_timeout_when_actor_not_terminated_within_timeout` | 500 ms で `AskError::AskTimedOut` |
| after / be completed successfully eventually | `after_is_completed_successfully_eventually` | 1 秒進めると `Ok(5)` |
| after / be completed abnormally eventually | `after_is_completed_abnormally_eventually` | 1 秒進めると `Err(Mexico)` |
| timeout / be completed successfully eventually | `timeout_is_completed_successfully_eventually` | `Ok(Ok(5))` |
| timeout / be completed abnormally eventually | `timeout_is_completed_abnormally_eventually` | `Ok(Err(ABC))` |
| timeout / be completed with a TimeoutException if not completed within the specified time | `timeout_fails_with_timeout_exception_if_not_completed_within_the_specified_time` | 100 ms 進めると `Err(TimeoutException)` |

## 実行環境で異なるところ

除外は0件。

- 原典の `TargetActor` は `receive` の中で `Await.ready(testLatch, duration)` する。この系は1本のスレッドが運転するので、3件目の待ちは止まった `receive` をその場で動かす。ラッチは系を運転しない標準ライブラリのラッチにし、停止が期限切れになったら別のスレッドが開ける。原典の `intercept` の後の `latch.open()` と同じ順になり、ラッチの期限切れで target が失敗することはない。
- `after`・`timeout` の4件は、`retry_spec.rs` と同じ手で進める時計で、原典の時間だけ進める。`Future.firstCompletedOf(Seq(Promise[Int]().future, f))` は、完了しない future と `f` の先に完了した方を返す試験の中の関数にした。

## 期限での Unwatch の試験

`crates/fraktor-actor-kernel/src/kernel/pattern/graceful_stop_test.rs` が、system メッセージを記録する target と、決定を手で走らせる期限のタイマで確かめる。期限切れでは、結果を読まなくても `Watch` の後に同じ一時の参照の `Unwatch` が届く。target の `Terminated` が先なら `Unwatch` は届かず、結果は `true`。負の対照として、期限の処理で `Unwatch` を送らない版では1件目が落ちる（`Watch` だけが残る）。

## Quint と MBT

この PR には入れない。オーナーの決定（2026-12-06「Spec写した後でいいから考慮して」）に従い、項目2225 の報告で、状態と順序に関わるケースの一覧として `.qnt` と MBT の不足を挙げる。gracefulStop の watch・停止・`Terminated`・期限・`Unwatch` の順と、`timeout` の競争が対象になる。
