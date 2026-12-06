# BoundedBlockingQueueSpec の即時操作と全件消去

Pekko v2.0.0 の原典 62 件のうち、`BoundedQueue` と `BlockingBoundedQueue` の公開 API で検証できる 21 件を移植した（#189 で 7 件、項目2225 で 14 件）。62 件には `TimingTest` 10 件を含む。原典はコミット `9fbd2283b1cf701c90a1223bf621942c191db61f` の `actor-tests/src/test/scala/org/apache/pekko/util/BoundedBlockingQueueSpec.scala`。行番号はこの版を指す。 [原典のテスト](https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor-tests/src/test/scala/org/apache/pekko/util/BoundedBlockingQueueSpec.scala)

## 移植するケース

| 原典の節と行 | 期待する振る舞い | `BoundedQueue` の公開 API | Rust テスト |
|---|---|---|---|
| `offer` L254–259 | 容量 1 で `Hello` を受け入れ、満杯なら `World` を即時に拒否する。先に入った要素は残る | `enqueue` は満杯で `Err(Envelope)` を返す。`dequeue` で空いた枠に再度投入できる | `offer_rejects_the_message_when_full` |
| `offer` L261–266 | 容量 2 で `Hello`、`World` を順に受け入れる | `enqueue` 2 回が `Ok(())` を返し、その順で取り出せる | `offer_accepts_messages_up_to_capacity` |
| `poll` L369–372 | 空のキューからの取り出しは空を返す | `dequeue` の `None` が原典の `null` に当たる | `poll_returns_none_when_empty` |
| `poll` L380–385 | 先に入れた `Hello` を最初に取り出す | `dequeue` で `Hello`、`World` の順に取得する | `poll_returns_the_first_message_inserted` |
| `clear` L513–518 | `Hello` を消去して件数を 0 にする | `drop(queue.drain())` で排出した封筒を破棄する。`number_of_messages` が 0 になり、メッセージへの弱参照が無効になる | `clear_discards_all_queued_messages` |
| `drainTo` L558–564 | 全件を排出し、容量 2 の空きを全て取り戻す | `drain` 後の `number_of_messages` は 0。`enqueue` で 2 件を再び受け入れる | `drain_removes_all_messages_and_restores_capacity` |
| `drainTo` L566–573 | 排出先に `Hello`、`World` が揃う | `drain` が返す `Vec<Envelope>` の要素を照合する。`MessageQueue::drain` が定める FIFO 順も確かめる | `drain_returns_all_messages_in_fifo_order` |

`offer` の 2 件では、背後のキューへの呼び出し記録に対応する観測として、受け入れ結果と実際に取り出せる内容を確かめる。`Envelope` は `ActorRef::tell` と `ChannelBoundary::poll` で用意する。取り出した `Envelope` を境界に戻し、存在しないアクターへの配送で発行される `DeadLetter` から内容を読む。キューの操作は `MessageQueue` に直接行い、配送は `run_until_idle` で進める。

原典の `clear` のケースが確かめるのは消去後の件数である。Rust 側では `drain` の戻り値を破棄し、保持していたメッセージが解放されることも確かめる。原典の実装が `clear` で行う待機中の投入側への通知には、待機 API が要る。 [原典の実装](https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/util/BoundedBlockingQueue.scala#L162-L168)

## 送り手の待機で移植するケース（項目2225）

原典の `BoundedBlockingQueue` を使うのは `BoundedPriorityMailbox` と `BoundedStablePriorityMailbox` だけ（`actor/src/main/scala/org/apache/pekko/dispatch/Mailbox.scala` L793、L842）で、fraktor にはどちらも無い。満杯のキューで送り手が待つ振る舞いは、`BoundedMailbox` に当たる `BlockingBoundedQueue` が持つ。原典の `put` と期限付きの `offer` は、`enqueue` が拒否したら `wait_for_room` で待ち、空きができたら投入し直す、メールボックスと同じ手順（試験の `offer_waiting`）に当てる。`put` の期限の無い待機は、試験が待ち切らない 30 秒の push time-out で代える。原典が `Condition` の差し替えで観測する `notFull` の通知は、待っている送り手が起きることで観測する。送り手の待機の時計は実時間に限られ（`ExecutionHost::wait_time`）、原典の `manualTimeControl` に当たる手段は無いので、期限は実時間で待つ。

| 原典の節と行 | Rust テスト |
|---|---|
| `Constructor` L64 | `constructor_creates_an_empty_queue` |
| `put` L100 | `put_queues_the_messages_in_order_when_not_full` |
| `put` L113 | `put_blocks_when_the_queue_is_full` |
| `put` L124 | `put_blocks_until_the_queue_has_room` |
| `put` L144 | `put_checks_the_queue_size_again_after_a_wake_up`（`wake_waiting_senders` を満杯のまま呼ぶ） |
| `take` L170 | `take_returns_the_queued_message_when_not_empty` |
| `take` L178 | `take_wakes_a_sender_waiting_for_room` |
| `offer with timeout` L276 | `offer_with_timeout_does_not_wait_when_not_full` |
| `offer with timeout` L288 | `offer_with_timeout_waits_at_least_the_timeout_when_full` |
| `offer with timeout` L310 | `offer_with_timeout_refuses_the_message_once_the_timeout_is_exceeded` |
| `offer with timeout` L317 | `offer_with_timeout_returns_early_when_the_queue_gets_room` |
| `offer with timeout` L341 | `offer_with_timeout_checks_the_queue_size_again_after_a_wake_up` |
| `put` L93 | `put_never_takes_the_empty_marker_for_an_element` |
| `offer` L247 | `offer_never_takes_the_empty_marker_for_an_element` |

原典の `null` は `Option::None` に置き換える（オーナーの原則、2026-12-06）。原典の `put`・`offer` が `null` を拒むのは、`poll` が空を `null` で返すため、要素と空の印を取り違えないためである。Rust では空の印は `dequeue` の `None` で、`enqueue` は `Envelope` を値で受けるので `None` を入れられない。L93・L247 は、空のキューが `None` を返し、入れた要素は `Some` で返り、取り出したあとは再び `None` になることを見る。

負の対照として、`wait_for_room` を待たずに `false` を返す版に変えると、待機を確かめる 7 件（L113、L124、L144、L178、L288、L317、L341）が落ちた。`dequeue` が待っている送り手を起こさない版に変えると、起床を確かめる 3 件（L124、L178、L317）が落ちた（起こされない送り手は 1 回の待機の区切り 1 秒で戻るので、上限を 900 ミリ秒にしている）。

## 残る 41 ケース

期限付きの `offer` は上の表で移した。残る期限付きの `poll` 6 件は、取り出す側が待つ操作を要する。fraktor のメールボックスでは取り出す側は実行器に予定されて動き、空のキューで待たない。 [待機実装を追跡する #256](https://github.com/ideo-plus/fraktor-rs/issues/256)

区分 B は原典の API の形（背後のキューの注入、排出先の引数との同一性、`java.util.Iterator.remove`、`null` の引数）に関わり、今の `MessageQueue` には対応する口が無い前提。区分 C は原典の `BoundedBlockingQueue` が持ち、fraktor の `MessageQueue` に無い操作（期限の無い `take`、期限付きの `poll`、`remove`、`contains`、`peek`、集合の操作、`remainingCapacity`、容量 0 の拒否、`notEmpty` の通知）。区分 C は除外の候補にせず、`BoundedPriorityMailbox`・`BoundedStablePriorityMailbox` とそれが使う有界の blocking queue を移す enhancement（起票待ち）で移す。区分 B の 8 件も除外せず、同じ enhancement の設計の論点（背後のキューを受け取るか、反復子の取り消しを型で防ぐか、`null` の引数を `Option` のどの口に置くか）で扱いを決める。

| 原典の節 | 開始行 | 区分 | 移植に足りない前提 |
|---|---:|---|---|
| `Constructor` | 50 | B | 背後のキューを `Option` で受け取り、`None` を拒否する口が要る。今の `new` は背後のキューを受け取らず、自分で記憶域を作る。 |
| `Constructor` | 56 | B | 要素を入れた背後のキューを渡して拒否を確かめる入口が要る。 |
| `Constructor` | 68 | C | 原典は容量 0 を拒否する。Rust は容量 0 のキューを作り、全件を拒否する。 |
| `Constructor` | 74 | B | 要求容量より小さい背後のキューを注入して拒否を確かめる入口が要る。 |
| `remainingCapacity` | 83 | C | 背後のキューへの直接投入、空き容量の問い合わせ、`getSize` の観測が要る。 |
| `put` | 107 | C | `put` が要素を入れた直後の `notEmpty` 通知を観測できる必要がある。 |
| `take` | 185 | C | 空のまま `notEmpty` を待ち、取り出しを試みないことを観測できる必要がある。 |
| `take` | 201 | C | 要素の投入で待機中の `take` を再開し、その取り出しを観測できる必要がある。 |
| `take` | 220 | C | 空のまま `notEmpty` を通知し、件数の再確認と再待機を観測する手段が要る。 |
| `offer` | 268 | C | 投入成功時の `notEmpty` 通知を観測できる必要がある。 |
| `offer with timeout` | 282 | C | 期限付きの投入が空きのある場合にも `notEmpty` を通知することを観測する手段が要る。 |
| `poll` | 374 | C | 空のときにも背後のキューの `poll` を呼ぶことを観測できる必要がある。 |
| `poll` | 387 | C | 準備の `put` も発行する `notEmpty` の観測点が要る。原典の `poll()` 自体の通知は `notFull`。 |
| `poll with timeout` | 396 | C | 期限を渡した取得が空でない場合に即時成功する操作と、背後への委譲を観測する手段が要る。 |
| `poll with timeout` | 403 | C | 期限付きの取得で要素を取り出したときの `notFull` 通知を観測する手段が要る。 |
| `poll with timeout` | 411 | C | 空のときに待機に入り、期限直前まで未完了であることを制御した時刻で確かめる手段が要る。 |
| `poll with timeout` | 431 | C | 期限付きの取得が待機前に背後の `poll` を呼ぶことを観測できる必要がある。 |
| `poll with timeout` | 438 | C | 空のまま期限に達したとき、期限付きの取得が空を返す操作が要る。 |
| `poll with timeout` | 444 | C | 期限より先に要素を入れ、待機中の取得がその要素を返すことを観測できる必要がある。 |
| `remove` | 468 | C | 空のキューに要素を指定して取消を試み、失敗を受け取る操作が要る。 |
| `remove` | 473 | C | 別の要素があるキューに取消対象を指定し、失敗を受け取る操作が要る。 |
| `remove` | 479 | C | 指定した要素をキューから取り消し、成功を受け取る操作が要る。 |
| `remove` | 485 | C | 要素の取消で空きができたときの `notFull` 通知を観測する手段が要る。 |
| `contains` | 494 | C | 空のキューに指定した要素が含まれるか問い合わせる操作が要る。 |
| `contains` | 499 | C | 異なる要素を入れたキューに対して、指定値が含まれるか問い合わせる操作が要る。 |
| `contains` | 505 | C | 背後のキューへの直接投入と、投入値が含まれるか問い合わせる操作が要る。 |
| `peek` | 522 | C | 先頭の値を取り出さずに読む操作が要る。 |
| `peek` | 528 | C | 先頭を参照したあと、同じ要素がキューに残ることを観測できる必要がある。 |
| `drainTo` | 537 | B | 排出先を `Option` で受け取り、`None` を拒否する口が要る。今の `drain` は排出先を取らず、全件を新しい `Vec` で返す。 |
| `drainTo` | 544 | B | 排出元自身を排出先として渡し、拒否を受け取る操作が要る。 |
| `drainTo` | 551 | B | 背後のキューを排出先として渡し、拒否を受け取る操作が要る。 |
| `containsAll` | 577 | C | 指定した集合の一部がキューに欠けるとき、`false` を返す包含判定が要る。 |
| `containsAll` | 584 | C | 指定した集合とキューの要素が一致するとき、`true` を返す包含判定が要る。 |
| `containsAll` | 591 | C | キューに指定外の要素があっても、指定した集合を含むと判定する操作が要る。 |
| `removeAll` | 601 | C | 指定した集合の要素をまとめて削除し、成功と空き容量を確かめる操作が要る。 |
| `removeAll` | 612 | C | 指定した値が一つもなければ `false` を返し、内容を保つ削除操作が要る。 |
| `retainAll` | 623 | C | 指定した集合以外を削除し、成功、空き容量、残る内容を検証する手段が要る。 |
| `retainAll` | 635 | C | 全件が指定した集合に含まれるときに `false` を返し、内容を保つ操作が要る。 |
| `iterator` | 647 | C | 空のキューを消費せずにイテレータを作り、次の要素がないことを検証する入口が要る。 |
| `iterator` | 652 | B | イテレータが最初の `next` より前の `remove` を拒否する契約が要る。 |
| `iterator` | 663 | B | イテレータが同じ `next` に対する 2 回目の `remove` を拒否する契約が要る。 |

原典の `drainTo` に上限を渡すオーバーロードは実装にあり、Spec の 5 件はすべて上限を渡さない呼び出しを使う。Rust の `drain` は全件を排出する。 [原典の実装](https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/util/BoundedBlockingQueue.scala#L189-L211)

## 負の対照

`bounded_queue.rs` に以下の変更を 1 つずつ入れ、`cargo test -p fraktor-actor --test bounded_queue_spec` を実行した。

| 一時的な変更 | 検出した違い |
|---|---|
| 投入条件を `len < capacity` から `len <= capacity` に変える | 満杯で `World` の投入が `Ok(())` になり、拒否テストが失敗した。 |
| `dequeue` で末尾から取り出す | `Hello` を期待する 2 件が先に `World` を受け取り、失敗した。 |
| `drain` でキューを空にせず空の `Vec` を返す | キューに 2 件が残り、戻り値は 0 件になるため、排出の 2 件が失敗した。 |
| `drain` でキューを空にしてから、取り出した封筒を `mem::forget` で解放せず空の `Vec` を返す | 件数は 0 になるが、`Hello` への弱参照が有効なままで、消去のテストが失敗した。 |

実装を戻した状態で 7 件すべてが通った。項目2225 の 14 件を足したあと、台帳では `ported` と `passing` が各 21 件で、ノードは部分移植の `red` とする。
