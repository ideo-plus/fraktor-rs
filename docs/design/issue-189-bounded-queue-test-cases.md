# BoundedBlockingQueueSpec の即時操作

Pekko v2.0.0 の原典 62 件のうち、`BoundedQueue` の公開 API で検証できる 6 件を移植する。62 件には `TimingTest` 10 件を含む。原典はコミット `9fbd2283b1cf701c90a1223bf621942c191db61f` の `actor-tests/src/test/scala/org/apache/pekko/util/BoundedBlockingQueueSpec.scala`。行番号はこの版を指す。 [原典のテスト](https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor-tests/src/test/scala/org/apache/pekko/util/BoundedBlockingQueueSpec.scala)

## 移植するケース

| 原典の節と行 | 期待する振る舞い | `BoundedQueue` の公開 API | Rust テスト |
|---|---|---|---|
| `offer` L254–259 | 容量 1 で `Hello` を受け入れ、満杯なら `World` を即時に拒否する。先に入った要素は残る | `enqueue` は満杯で `Err(Envelope)` を返す。`dequeue` で空いた枠に再度投入できる | `offer_rejects_the_message_when_full` |
| `offer` L261–266 | 容量 2 で `Hello`、`World` を順に受け入れる | `enqueue` 2 回が `Ok(())` を返し、その順で取り出せる | `offer_accepts_messages_up_to_capacity` |
| `poll` L369–372 | 空のキューからの取り出しは空を返す | `dequeue` の `None` が原典の `null` に当たる | `poll_returns_none_when_empty` |
| `poll` L380–385 | 先に入れた `Hello` を最初に取り出す | `dequeue` で `Hello`、`World` の順に取得する | `poll_returns_the_first_message_inserted` |
| `drainTo` L558–564 | 全件を排出し、容量 2 の空きを全て取り戻す | `drain` 後の `number_of_messages` は 0。`enqueue` で 2 件を再び受け入れる | `drain_removes_all_messages_and_restores_capacity` |
| `drainTo` L566–573 | 排出先に `Hello`、`World` が揃う | `drain` が返す `Vec<Envelope>` の要素を照合する。`MessageQueue::drain` が定める FIFO 順も確かめる | `drain_returns_all_messages_in_fifo_order` |

`offer` の 2 件では、背後のキューへの呼び出し記録に対応する観測として、受け入れ結果と実際に取り出せる内容を確かめる。`Envelope` は `ActorRef::tell` と `ChannelBoundary::poll` で用意する。取り出した `Envelope` を境界に戻し、存在しないアクターへの配送で発行される `DeadLetter` から内容を読む。キューの操作は `MessageQueue` に直接行い、配送は `run_until_idle` で進める。

## 残る 56 ケース

| 原典の節と行 | 続きに必要な前提 |
|---|---|
| `Constructor` 5 件 L49–80、`remainingCapacity` 1 件 L82–90 | 原典は外から背後のキューを注入し、初期状態、容量、注入後の変更を検査する。`BoundedQueue::new` は固有のキューを作り、容量 0 は全件拒否として扱う。 |
| `put` と `take` 11 件 L92–244、`offer with timeout` と `poll with timeout` 12 件 L275–366、L395–465 | 空きや要素を待つ API、期限、条件変数への通知を制御して観測できる仕組みが要る。待機側の実装は [#256](https://github.com/j5ik2o/fraktor-ng-rs/issues/256) で追跡されている。 |
| `offer` 2 件 L247–252、L268–272、`poll` 2 件 L374–378、L387–392 | `null` の投入、背後のキューの呼び出し、条件変数の通知を観測する前提が要る。L387–392 は準備の `put` が出す `notEmpty` も観測する。原典の `poll()` 自体は `notFull` を通知する。 [原典の実装](https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/util/BoundedBlockingQueue.scala#L132-L142) |
| `remove` 4 件、`contains` 3 件、`clear` 1 件、`peek` 2 件 L467–534 | 要素を指定した取消、包含判定、`clear`、非破壊の先頭参照に当たる公開操作が要る。全件排出で検証できるのはキューが空になる効果まで。 |
| `drainTo` の引数検証 3 件 L537–556 | `drain` は排出先を受け取らない。`null`、自分自身、背後のキューを排出先に渡すケースは、それぞれの入力を表せる API が要る。 |
| `containsAll`、`removeAll`、`retainAll`、`iterator` の 10 件 L576–675 | 集合を渡す照会や削除、イテレータの `remove` に当たる公開操作が要る。 |

## 負の対照

`bounded_queue.rs` に以下の変更を 1 つずつ入れ、`cargo test -p fraktor-actor --test bounded_queue_spec` を実行した。

| 一時的な変更 | 検出した違い |
|---|---|
| 投入条件を `len < capacity` から `len <= capacity` に変える | 満杯で `World` の投入が `Ok(())` になり、拒否テストが失敗した。 |
| `dequeue` で末尾から取り出す | `Hello` を期待する 2 件が先に `World` を受け取り、失敗した。 |
| `drain` でキューを空にせず空の `Vec` を返す | キューに 2 件が残り、戻り値は 0 件になるため、排出の 2 件が失敗した。 |

3 つの変更を戻すと 6 件すべてが通った。台帳では `ported` と `passing` が各 6 件で、ノードは部分移植の `red` とする。
