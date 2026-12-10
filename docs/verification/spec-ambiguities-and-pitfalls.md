# 仕様と検証の注意点

## StashBuffer の `clear` は貸し出し元のバッファを空にする

Pekko の `clear` はバッファの先頭と末尾を外す。`foreach` や `exists` はノードから値を読んでコールバックを呼ぶ。Rust 版ではロックを外してコールバックを呼ぶため、読み手が値を持っている間に `clear` が実行されることがある。 [Pekko v2.0.0 の `StashBufferImpl.scala:93–98,136–155`](https://github.com/apache/pekko/blob/v2.0.0/actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/StashBufferImpl.scala#L93-L155)

`clearWhileLentTest` は、先頭の値を貸し出してから `clear` を呼び、読み手が戻った後もバッファが空であることを確認する。貸し出し中の ID は返却まで残るため、バッファ内の貸し出し印とは別に追跡する。 [`stash_buffer_lending.qnt:214–220`](../../crates/fraktor-actor-typed/specs/stash_buffer_lending.qnt#L214-L220)

## LoggingTestKit の計数と判定は `run` の期待値で照合する

Pekko の `TestAppender` はロガーごとに、登録が新しいフィルタからイベントを渡し、最初に受理したフィルタで止まる。`LoggingTestKitImpl` は、計数が指定回数を超えたときに `checkExcess` が有効なら失敗する。 [Pekko v2.0.0 の `TestAppender.scala:115–126`](https://github.com/apache/pekko/blob/v2.0.0/actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/TestAppender.scala#L115-L126) [Pekko v2.0.0 の `LoggingTestKitImpl.scala:79–119`](https://github.com/apache/pekko/blob/v2.0.0/actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/LoggingTestKitImpl.scala#L79-L119)

同じロガーのフィルタを二つ登録して一件を発行すると、期待する計数は新しいフィルタで 1、古いフィルタで 0 になる。指定回数 1 で二件を発行すると、期待する判定は `excess` になる。Quint の不変条件は購読の有無と結果のキーを検査する。具体的な計数と判定は `nestedSameLoggerTest` と `excessTest` の期待値を使って、負の対照と Rust のリプレイで照合する。 [`logging_test_kit.qnt:104–160`](../../crates/fraktor-testkit-typed/specs/logging_test_kit.qnt#L104-L160)
