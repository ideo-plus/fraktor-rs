# 仕様と検証の注意点

## StashBuffer の `clear` は貸し出し元のバッファを空にする

Pekko の `clear` はバッファの先頭と末尾を外す。`foreach` や `exists` はノードから値を読んでコールバックを呼ぶ。Rust 版ではロックを外してコールバックを呼ぶため、読み手が値を持っている間に `clear` が実行されることがある。 [Pekko v2.0.0 の `StashBufferImpl.scala:93–98,136–155`](https://github.com/apache/pekko/blob/v2.0.0/actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/StashBufferImpl.scala#L93-L155)

`clearWhileLentTest` は、先頭の値を貸し出してから `clear` を呼び、読み手が戻った後もバッファが空であることを確認する。貸し出し中の ID は返却まで残るため、バッファ内の貸し出し印とは別に追跡する。 [`stash_buffer_lending.qnt:214–220`](../../crates/fraktor-actor-typed/specs/stash_buffer_lending.qnt#L214-L220)

## LoggingTestKit の計数と判定は `run` の期待値で照合する

Pekko の `TestAppender` はロガーごとに、登録が新しいフィルタからイベントを渡し、最初に受理したフィルタで止まる。`LoggingTestKitImpl` は、計数が指定回数を超えたときに `checkExcess` が有効なら失敗する。 [Pekko v2.0.0 の `TestAppender.scala:115–126`](https://github.com/apache/pekko/blob/v2.0.0/actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/TestAppender.scala#L115-L126) [Pekko v2.0.0 の `LoggingTestKitImpl.scala:79–119`](https://github.com/apache/pekko/blob/v2.0.0/actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/LoggingTestKitImpl.scala#L79-L119)

同じロガーのフィルタを二つ登録して一件を発行すると、期待する計数は新しいフィルタで 1、古いフィルタで 0 になる。指定回数 1 で二件を発行すると、期待する判定は `excess` になる。Quint の不変条件は購読の有無と結果のキーを検査する。具体的な計数と判定は `nestedSameLoggerTest` と `excessTest` の期待値を使って、負の対照と Rust のリプレイで照合する。 [`logging_test_kit.qnt:104–160`](../../crates/fraktor-testkit-typed/specs/logging_test_kit.qnt#L104-L160)

## 配達中のアクターは、致命的な停止の後始末の途中で is_live が先に偽になる

メッセージの配達のフレームは、全体の `running` ではなく、実行器の表の `ActorEntry` とセルが共有する `CellActivity` の数で数える（#2322）。致命的な停止の後始末は、実行器の表を取り出してから全体の `running` を消すまでの間に別の区間を挟む。この間、配達中のアクターの `is_live`・`live_actor_at` は、`running` に残るフックのフレームより少し早く偽になる。メールボックスはこのときすでに閉じている。 [`executor_value.rs:7636`](../../crates/fraktor-actor-kernel/src/kernel/executor/executor_value.rs#L7636) [`executor_value.rs:7683`](../../crates/fraktor-actor-kernel/src/kernel/executor/executor_value.rs#L7683)

この窓に入る試験は `fatal_stop_all_publishes_termination_once_after_last_reservation_drops` だけで、観測は変わらない。 [`executor_value_test.rs:9480`](../../crates/fraktor-actor-kernel/src/kernel/executor/executor_value_test.rs#L9480)

## 繰り返しタイマーの再 arm での期限の下限の引き下げは、外しても試験では見分けられない

実行器は期限の下限を、索引へタイマーを入れるたびに下げる。繰り返しの FSM タイマーの再 arm は `fire_due_timers` の遅い道の中でしか起きない。そこでは下限が `now` 以下で、次の期限は `now` より後にある。そのため、再 arm で下限を下げなくても、下限はすでに次の期限より前にある。この引き下げは、索引へ入れるたびに下げるという規則を構造として保つために残している（#2322）。 [`fsm_timers.rs:399`](../../crates/fraktor-actor-kernel/src/kernel/executor/fsm_timers.rs#L399) [`executor_value.rs:2515`](../../crates/fraktor-actor-kernel/src/kernel/executor/executor_value.rs#L2515)
