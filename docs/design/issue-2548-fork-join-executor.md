# #2548 std の fork-join 実行器の設計

既定と内部の dispatcher に、ワーカーごとの FIFO、共有の投入 FIFO、ワークスティーリングを持つ実行器を使う。同じプールで実行中のランからの投入はワーカーの手元、ほかからの投入は共有 FIFO に入れる。手元に入ったランはほかのワーカーも先頭から取れる。探索中のワーカーがいれば起床通知を省き、探索を引き受けるワーカーがいなくなるときに取りこぼしを確認する。手元のランを続ける上限は 3 を推す。Blocking IO と明示の thread-pool-executor には、共有 FIFO で動く既存の `ThreadPoolExecutor` を使う。

## 原典との対応

JDK の行は GA タグの `src/java.base/share/classes/java/util/concurrent/ForkJoinPool.java` を指す。Pekko は v2.0.0 タグを参照した。

| 項目 | JDK 17 | JDK 21 | Pekko の約束と #2548 の対応 |
|---|---|---|---|
| 実行器の選択 | `ForkJoinPool` | `ForkJoinPool` | 既定は ActorSystem に渡された ExecutionContext があればそれを使い、なければ fork-join へフォールバックする。並列度は CPU 数 × 1.0 を切り上げ、既定は 8〜64、内部は 4〜64 に収める。#2548 は std の既定・内部のファクトリーを配線する。 [reference.conf:388–400](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/resources/reference.conf#L388-L400) · [同:474–490](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/resources/reference.conf#L474-L490) · [同:641–650](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/resources/reference.conf#L641-L650) · [ForkJoinExecutorConfigurator.scala:155–186](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/scala/org/apache/pekko/dispatch/ForkJoinExecutorConfigurator.scala#L155-L186) |
| 末尾に投入し、先頭を取る | 同じプールの `execute` は手元に置く。FIFO の持ち主と盗む側が `base` 側を取る。 [2187–2198](https://github.com/openjdk/jdk/blob/jdk-17-ga/src/java.base/share/classes/java/util/concurrent/ForkJoinPool.java#L2187-L2198) · [1134–1152](https://github.com/openjdk/jdk/blob/jdk-17-ga/src/java.base/share/classes/java/util/concurrent/ForkJoinPool.java#L1134-L1152) · [1640–1655](https://github.com/openjdk/jdk/blob/jdk-17-ga/src/java.base/share/classes/java/util/concurrent/ForkJoinPool.java#L1640-L1655) | 同じ規則。 [2358–2372](https://github.com/openjdk/jdk/blob/jdk-21-ga/src/java.base/share/classes/java/util/concurrent/ForkJoinPool.java#L2358-L2372) · [1165–1189](https://github.com/openjdk/jdk/blob/jdk-21-ga/src/java.base/share/classes/java/util/concurrent/ForkJoinPool.java#L1165-L1189) · [1824–1843](https://github.com/openjdk/jdk/blob/jdk-21-ga/src/java.base/share/classes/java/util/concurrent/ForkJoinPool.java#L1824-L1843) | `task-peeking-mode = "FIFO"` が既定。Configurator は `"FIFO"` を `asyncMode = true`、`"LIFO"` を `false` にし、`Runnable` を包んで JDK に渡す。#2548 は既定の FIFO の取り出しを写す。保証の単位は各キューから取得する順。並行ランの完了順はワーカーごとに変わる。 [reference.conf:474–490](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/resources/reference.conf#L474-L490) · [ForkJoinExecutorConfigurator.scala:50–70](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/scala/org/apache/pekko/dispatch/ForkJoinExecutorConfigurator.scala#L50-L70) · [同:163–175](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/scala/org/apache/pekko/dispatch/ForkJoinExecutorConfigurator.scala#L163-L175) |
| いつ起こすか | 空だったと見えたときかキューの拡張時に `signalWork`。稼働数が足りなければ idle の 1 本を `unpark` するか、総数も足りなければ作る。盗んだあと、取り元に残りがあれば通知を伝播する。 [971–980](https://github.com/openjdk/jdk/blob/jdk-17-ga/src/java.base/share/classes/java/util/concurrent/ForkJoinPool.java#L971-L980) · [1579–1606](https://github.com/openjdk/jdk/blob/jdk-17-ga/src/java.base/share/classes/java/util/concurrent/ForkJoinPool.java#L1579-L1606) · [1646–1655](https://github.com/openjdk/jdk/blob/jdk-17-ga/src/java.base/share/classes/java/util/concurrent/ForkJoinPool.java#L1646-L1655) | 同じ形。idle の 1 本を再活性化し、そのワーカーが `PARKED` なら `unpark`。同じ取り元への通知の伝播にも抑制がある。 [1153–1156](https://github.com/openjdk/jdk/blob/jdk-21-ga/src/java.base/share/classes/java/util/concurrent/ForkJoinPool.java#L1153-L1156) · [1691–1723](https://github.com/openjdk/jdk/blob/jdk-21-ga/src/java.base/share/classes/java/util/concurrent/ForkJoinPool.java#L1691-L1723) · [1833–1844](https://github.com/openjdk/jdk/blob/jdk-21-ga/src/java.base/share/classes/java/util/concurrent/ForkJoinPool.java#L1833-L1844) | Pekko は JDK の通知をそのまま使う。#2548 では手元の空→非空、外からの投入、探索終了などで待機者を起こす候補を選ぶ。通知そのものや実行ワーカーの同一性は dispatcher の契約に含まれない。 [ForkJoinExecutorConfigurator.scala:50–70](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/scala/org/apache/pekko/dispatch/ForkJoinExecutorConfigurator.scala#L50-L70) |
| 起こしの間引きと、眠る前の確認 | `ctl` の稼働数と idle のスタックを使う。全員が idle になりそうなとき、競合した外部投入を再確認する。 [1579–1606](https://github.com/openjdk/jdk/blob/jdk-17-ga/src/java.base/share/classes/java/util/concurrent/ForkJoinPool.java#L1579-L1606) · [1671–1711](https://github.com/openjdk/jdk/blob/jdk-17-ga/src/java.base/share/classes/java/util/concurrent/ForkJoinPool.java#L1671-L1711) | 稼働数と idle のスタックを使う。稼働数が 0 以下になると、待機登録後に未処理の投入を再確認する。 [1691–1723](https://github.com/openjdk/jdk/blob/jdk-21-ga/src/java.base/share/classes/java/util/concurrent/ForkJoinPool.java#L1691-L1723) · [1858–1877](https://github.com/openjdk/jdk/blob/jdk-21-ga/src/java.base/share/classes/java/util/concurrent/ForkJoinPool.java#L1858-L1877) | JDK 17/21 の `signalWork` に、探索中の本数で通知を省く判定はない。#2548 は起床予約も探索中と数え、最後の探索者が離れるとき、公開済みのランがあれば探索を引き継がせる。実行可能なワーカーを残す条件を Quint で確認する。 |
| 手元の連続実行の上限 | `topLevelExec` はまず手元を取り、空なら直前の取り元を再び見る。実行件数でそのループを抜ける分岐はない。 [1174–1191](https://github.com/openjdk/jdk/blob/jdk-17-ga/src/java.base/share/classes/java/util/concurrent/ForkJoinPool.java#L1174-L1191) | 同じ形。 `scan` の通知伝播回数を抑える条件が別にある。 [1304–1321](https://github.com/openjdk/jdk/blob/jdk-21-ga/src/java.base/share/classes/java/util/concurrent/ForkJoinPool.java#L1304-L1321) · [1837–1844](https://github.com/openjdk/jdk/blob/jdk-21-ga/src/java.base/share/classes/java/util/concurrent/ForkJoinPool.java#L1837-L1844) | 上限に達したワーカーは次の取得で共有 FIFO を先に見る。共有 FIFO が空なら手元を続ける。Pekko の `throughput = 5` は、1 ランが処理するメールボックス内のメッセージの上限。ランとランの間で効くこの上限は、`throughput` やアクター固有の順序を変えない。 [reference.conf:617–625](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/resources/reference.conf#L617-L625) · [Dispatcher.scala:146–171](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/scala/org/apache/pekko/dispatch/Dispatcher.scala#L146-L171) · [Mailbox.scala:262–294](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/scala/org/apache/pekko/dispatch/Mailbox.scala#L262-L294) |

Pekko が保証するメッセージ順序は送り手と受け手の組ごと。別の送り手同士は交ざりうる。アクターをまたぐランの順は dispatcher の先取り、別のワーカーによる取得、OS のスケジューリングで変わる。#2548 ではメールボックスが自身を再登録するまでの処理と監督を既存の actor kernel に委ねる。 [Pekko の配信順序:105–153](https://github.com/apache/pekko/blob/v2.0.0/docs/src/main/paradox/general/message-delivery-reliability.md#L105-L153)

### 承認済みの環境の違い

| 観察できる差 | 根拠と扱い |
|---|---|
| ブロック時に追加で立つワーカー | Pekko の `maximum-pool-size = 32767` と `minimum-runnable = -1` は JDK に渡る。17/21 では後者が 1 に解決され、JDK が把握する join や managed blocking では補償スレッドが立ちうる。任意の I/O や同期すべてに対する保証は JDK にもない。今回の固定ワーカー数では空きワーカーを利用するので、全ワーカーがブロックする負荷の結果は環境で異なりうる。固定構成で進める判断を確認する。 [reference.conf:492–526](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/resources/reference.conf#L492-L526) · [ForkJoinExecutorConfigurator.scala:26–58](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/scala/org/apache/pekko/dispatch/ForkJoinExecutorConfigurator.scala#L26-L58) · [JDK 17:78–96](https://github.com/openjdk/jdk/blob/jdk-17-ga/src/java.base/share/classes/java/util/concurrent/ForkJoinPool.java#L78-L96) · [JDK 21:1964–1999](https://github.com/openjdk/jdk/blob/jdk-21-ga/src/java.base/share/classes/java/util/concurrent/ForkJoinPool.java#L1964-L1999) |
| shutdown 後の同じワーカーからの再投入 | Javadoc は既に受けた仕事を実行し、新しい仕事を受けない、と定める。GA の `execute` では同じプールのワーカーが外部キューの shutdown 判定を通らず手元へ push する。Rust の `DispatcherExecutor` では、終了の境界以降は呼び手にタスクを返す。shutdown 中に先に引き受けたランから再投入する場合も、この境界を通す。 [JDK 17:2150–2198](https://github.com/openjdk/jdk/blob/jdk-17-ga/src/java.base/share/classes/java/util/concurrent/ForkJoinPool.java#L2150-L2198) · [JDK 17:3179–3197](https://github.com/openjdk/jdk/blob/jdk-17-ga/src/java.base/share/classes/java/util/concurrent/ForkJoinPool.java#L3179-L3197) · [JDK 21:2341–2371](https://github.com/openjdk/jdk/blob/jdk-21-ga/src/java.base/share/classes/java/util/concurrent/ForkJoinPool.java#L2341-L2371) · [DispatcherExecutor](../../crates/fraktor-actor-port/src/dispatcher_executor.rs#L31-L44) |

承認は元帥項目 3155 e59577 の上の 2 点だけ。次の 2 つは原典との差に数えない（元帥 msg_dd9d5aabc134）。

- 手元の連続の上限 3 と 1 本の共有 FIFO：原典は異なるアクターのランの順を約束しない。原典の `ForkJoinPoolStarvationSpec` の「外から来た仕事が飢えない」を満たす側に決めた。
- 空いたワーカーを時間で終わらせない（JDK の keepAlive が無い）：プールのワーカーは固定本数で、資源の持ち方の違いにとどまり、観察できる約束を変えない。

panic したランは失敗として終わり、同じワーカーが同じスレッドで次のランを続ける。JDK の `ForkJoinTask.doExec` が `exec` の Throwable を受け止めてタスクを例外完了にし、ワーカーは生き続けるのと同じ扱い（Pekko の `PekkoForkJoinTask.exec` は例外をハンドラーに渡して再送出し、`doExec` が受け止める）。ワーカーの手元の FIFO と連続の数はそのまま残る。 [ForkJoinExecutorConfigurator.scala:79–96](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/scala/org/apache/pekko/dispatch/ForkJoinExecutorConfigurator.scala#L79-L96) · [JDK 17 ForkJoinTask.java:369–382](https://github.com/openjdk/jdk/blob/jdk-17-ga/src/java.base/share/classes/java/util/concurrent/ForkJoinTask.java#L369-L382)

Pekko の明示的な LIFO と仮想スレッド設定は既定の FIFO から切り替えた構成に当たる。今回の配線対象は std の既定と内部の FIFO。上の差は原典と試作のソースから確かめたもので、JDK との比較ベンチは行っていない。 [reference.conf:488–526](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/resources/reference.conf#L488-L526)

## StarvationSpec の移植と上限

原典は 2 ワーカー、`throughput = 5`、単一消費者の非有界メールボックスを使う。2 体が `self ! "tick"` を繰り返す中、同じ対象 dispatcher に置いた 3 体目に外から `ping` を送り、`"All fine"` の返事を 1 件ずつ 1,000 回確かめる。`expectMsg` の既定は時間倍率適用前で 3 秒。Pekko は Java 17 以降で試験を `pending` にする。参照先の Akka #31117 には JDK 17 CI の応答時間切れとローカル再現が記録されている。JDK 21 でも同じ失敗を実測したという記録ではない。 [ForkJoinPoolStarvationSpec.scala:24–80](https://github.com/apache/pekko/blob/v2.0.0/actor-tests/src/test/scala/org/apache/pekko/dispatch/ForkJoinPoolStarvationSpec.scala#L24-L80) · [TestKit reference.conf:17–24](https://github.com/apache/pekko/blob/v2.0.0/testkit/src/main/resources/reference.conf#L17-L24) · [Akka #31117](https://github.com/akka/akka-core/issues/31117)

段 2 は classic の実アクターで上の 1 ケースを移植する。2 ワーカーとも自己再投入を始めたことを外から確認し、テスト側のスレッドまたは別 dispatcher から、各 ping の応答を待って次を送る。全応答と自己再投入の継続を照合し、失敗時にも 2 体を停止できるようにする。Java の版で切り替える `pending` は不要。別の実行器境界の再生で、上限直前に共有 FIFO に入れた先頭が次の取得で選ばれることと、上限を欠いた変異がそれをすり抜けることを、処理順で直接確かめる。試験を通してから `ledger/nodes.yaml` の `ForkJoinPoolStarvationSpec` の移植状態を更新する。

| 連続上限 | 4 ワーカーの classic ping_pong | 4 ワーカーの typed ping_pong | 共有 FIFO 先頭を後回しにできる回数 |
|---:|---:|---:|---|
| 3 | 1.635 ［1.546–1.763］ | 1.673 ［1.655–1.721］ | 1 ワーカーあたり最多 3 件の手元取得 |
| 8 | 1.646 ［1.522–1.654］ | 1.811 ［1.616–2.107］ | 同 8 件 |
| 16 | 1.578 ［1.547–1.592］ | 1.773 ［1.573–2.026］ | 同 16 件 |

#2501 案 B の LIFO 枠なし 3 構成。数は µs/往復の中央値［最小–最大］。各構成で直前の main と交互に 5 組測った。全構成が 2.6 µs/往復以内で、1 ワーカーの ping_pong と全ワーカー数の MPSC には、試作の判定法で有意な悪化は出なかった。上限 3 の 2 ワーカー classic ping_pong は 1.533 → 1.621 µs/往復で、5 組とも遅くなった。1 ワーカーの MPSC には中央値の増加もある。より大きな上限で classic の一部は縮んだものの、4 ワーカーの範囲が重なり、typed まで一貫して速くなる結果は出ていない。実行器の 1 ワーカー試験では、3・8・16 とも設定した上限に達した後の取得で共有 FIFO のランを処理した。共有先頭を最も早く見られる 3 から始め、段 2 で元の試験と前後の負荷を測る。上限は取得回数に効き、ランの実行時間やスレッドのスケジューリングによる待ち時間は含まない。 [#2501 の試作結果](https://github.com/ideo-plus/fraktor-rs/issues/2501#issuecomment-7635133920)

## 実行器と純粋判定

手元と共有には標準ライブラリの `VecDeque` を使い、末尾追加と先頭取得を行う。タスクを取得したスレッドが実行中のランを持つ。投入と shutdown は同じ受理境界を通り、実行中のランまたは未処理のキューがあれば停止を待つ。実行中のランが panic したときは失敗として終え、同じワーカーが同じスレッドで手元の FIFO と連続の数をそのまま使って続ける。空いているワーカーは、その手元からも盗める。ランと通知はキューのロックを解放した後に実行する。ランから呼ばれた `shutdown` は受理を閉じたところで戻り、呼び手自身が終わるのを待たない。

- `should_wake(has_work, parked, searching) = has_work && parked > 0 && searching == 0`。探索中の本数は、通知予約を含めて原子状態で数える。`parked` と `searching` は同じ通知用の状態で判断する。1 本を選んだ時点で待機から探索予約へ移し、その後に通知する。通知を受ける前も探索責任を持つ。
- ワーカーが空を確認してから待機に登録されるまでに、投入が割り込める。待機登録と探索責任の解除を通知状態で直列化し、最後の探索者が離れるときは公開済みのキューを再確認する。最後の探索者がランを取った場合も、残りがあれば起こす。投入側はキューに公開した後で通知状態を取り直す。再確認側が先に空を見たなら、投入側が待機登録後の状態を見る。投入が先なら、再確認側が仕事を見る。再確認でキューを読む場合は、キューを持ったまま通知用のロックを取る経路を作らない。通知を省いた印を使う場合は、探索責任の解除と同じ同期で扱う。
- `poll_shared_first(streak, budget) = streak >= budget`。手元が空か上限に達したら共有 FIFO を先に見る。空なら手元に戻り、どちらにもなければ他のワーカーのキューを探す。共有のランを取ったとき、他のキューから盗んだとき、探索を終えて待機するときは streak を 0 にする。上限で共有を確認して空なら、次に取る手元のランを 1 件目と数える。カウントは取得時に更新し、次にそのワーカーが取得するのは前のランが終わった後。

### Lean の定理案 [#1707](https://github.com/ideo-plus/fraktor-rs/issues/1707)

| 定理案 | 純粋な入力と結論 | Quint との対応 |
|---|---|---|
| `shouldWake_iff` | `shouldWake work parked searching = true ↔ work ∧ 0 < parked ∧ searching = 0`。同じ判定から、予約を 1 本カウントした後の同じ仕事には追加通知を発行しない系を得る。 | `shouldWake`、`notify` |
| `lastSearcherRecheck_wakes` | 公開済みの仕事があり、最後の探索者の解除後のスナップショットで待機者がいるなら通知を選ぶ。公開と待機の同期順序は別に与える前提。 | `parkAfterScan`、`noStrandedWork` の通知判定 |
| `sharedSelectedAtLimit` | 正の `budget` について、`streak ≥ budget` かつ共有先頭を取得可能なら次の選択は `Shared`。 | `pollSharedFirst`、`source` |
| `sharedHeadBypassesBounded` | 同じ共有先頭が取り出し可能な間、ワーカーが連続して手元を選ぶステップで `budget - streak` が 1 減る。上限に達すると共有を取るので、同じ先頭を待たせる手元の取得は、そのワーカーで最多 `budget` 回。共有が空であることを読んだステップに限り、手元を 1 件目から数え直す。 | `sharedHeadDoesNotStarve` の一般の正の上限への対応 |

純粋判定は Rust の値を読んで取得先または通知の要否を返す形にし、後続段で Aeneas の抽出対象にする。通知予約とキュー公開の順、ロックの境界、close を読む順とワーカーの終了は、Quint と実行器の再生で扱う。`own_or_shared` は取得と連続の数の更新をキューの操作と一緒に行う手続きで、純粋な判定は `poll_shared_first` だけなので、Lean はこれに当てる。

## Quint と実装の対応

[std_fork_join_executor.qnt](../../crates/fraktor-actor-adaptor-std/specs/std_fork_join_executor.qnt) は 2 ワーカーと 3 ラン枠を使う。完了し、待機中の呼び手からも参照されていない枠は別のランに再利用できる。起床の候補が 2 本なら識別子が小さい方を選ぶ。Quint の連続上限は 1。共有先頭がある間の 2 回目の手元取得を、少ない状態で観察する。受付の前後関係と公開から待機への競合を列挙する。キューの追加・取得、受理境界、通知予約はそれぞれ同期済みの操作として表す。

| 不変条件 | 検査すること | 対応する Rust の入口・状態と再生 |
|---|---|---|
| `acceptedIsNeverLost` | 受理したラン枠ごとに、共有、手元、実行中、正常終了、失敗のいずれか 1 箇所にある。 | `DispatcherExecutor::execute` からの外部投入・ラン内からの再投入。 `finish` / `panicWorker` に相当する完了・失敗。キューを放棄する変異では失われたラン枠を照合する。 |
| `shutdownDoesNotStopEarly` | 停止済みなら全ての受理枠が終端状態にあり、キューと実行中のランが空。 | `shutdown` / 最後のハンドルの `Drop` の受理停止とワーカーの終了。未実行の手元と in-flight が残った状態から、待って全件が終わる順を確かめる。 |
| `noStrandedWork` | 未処理なら、実行・待ちの解除・取得・再確認からの取得のいずれかで仕事を進められる。 | `claimTask` / `seeEmpty` / `parkAfterScan` / `retire`、他ワーカーからの先頭取得。再生では持ち主のランを実際に待たせ（`Wait`）、別スレッドが応答して持ち主が戻る（`Resume`）ことを照合する。panic の後は、同じスレッドが手元の次のランを取ることを照合する。 |
| `noWorkerSleepsAfterClose` | close の後に眠っているワーカーがいない。close は眠っているワーカーを全部起こし、close を読んだワーカーは待機に登録しない。 | `shutdown` の `wake_for_close`、`park` の登録の拒否、`claim` が走査の前に close を読むこと。再生の `End` で、ランを動かしたワーカーのスレッドが全部終わったことを照合する。 |
| `sharedHeadDoesNotStarve` | 同じ共有 FIFO 先頭がある間の、各ワーカーによる手元の後回し回数が上限以下。 | ワーカーの取得先選択と連続カウント。上限時の先頭取得と変異時の手元の取得を処理順で照合する。 |

モデルでは待ち続けるランを最大 1 本とし、実行可能になったワーカーがいずれ進むことを前提とする。全ワーカーが永久にブロックする場合、OS がワーカーをスケジュールしない場合、スレッド作成失敗、プロセスの abort に対する進捗は対象外。`noStrandedWork` は仕事を進める手が残っているかを見る不変条件で、時間制限内に shutdown が終わることの証明ではない。`Drop` は受理停止までを `shutdown` と共有する抽象化。`waitForLocal` / `resume` は実行中のランとその応答への依存を表し、再入した `execute` をキューのロック外で呼べることは実際の Rust で確かめる。

### 検証

`quint test` の実行列で、`submitExternal`、`submitLocal`、`claimTask` の 3 取得元、`finish`、`shutdown`、`terminate`、`panicWorker`、`retire`、`waitForLocal`、`resume`、`seeEmpty`、`parkAfterScan` を実際に通す。Apalache は空の初期状態と、実行列から到達する 4 状態（手元に保留・共有への優先切替直前・空確認と待機の間に公開・両ワーカーが開いたプールを走査し終えた後に受理と close）から分岐を調べる。各初期状態はテストで実行列の末尾と一致させる。通常検査はこれら 5 状態から 2 遷移。shutdown による手元キューの消失、panic による消失、盗めない場合の停滞、上限後の後回し、最後の探索者の起こし損ね、close の読み遅れ、close 後の待機を起こせる深さとした。shutdown 完了とワーカーの終了までの長い列は `quint test` でも通す。

| 負の対照 | 最初に食い違う操作 | 破る不変条件 |
|---|---|---|
| `DropLocalOnShutdown` | `shutdown` 後に受理済みの手元ランが消える。 | `acceptedIsNeverLost` |
| `DropLocalOnPanic` | `panicWorker` で未着手の手元ランも消える。 | `acceptedIsNeverLost` |
| `DisableStealing` | `waitForLocal` で持ち主が止まると、探索中の相手が手元キューから取れない。 | `noStrandedWork` |
| `IgnoreLimit` | `claimTask` が上限後にも手元を取り、同じ共有先頭を残す。 | `sharedHeadDoesNotStarve` |
| `SkipLastRecheck` | `parkAfterScan` が、空の確認後に投入されたランを見ずに最後の探索責任を手放す。 | `noStrandedWork` |
| `ReadCloseAfterScan` | `retire` が走査の後に close を読み、走査と close の間に受理したランを残して両方のワーカーが終わる。 | `noStrandedWork` |
| `RegisterIgnoresClose` | `parkAfterScan` が close の後にも待機に登録する。 | `noWorkerSleepsAfterClose` |
| `CloseWakesNobody` | `shutdown` が眠っているワーカーを起こさない。 | `noWorkerSleepsAfterClose` |

Quint 0.35.0 と Apalache 0.62.4 の結果は次のとおり。秒数は Apalache の呼び出しから Quint が判定を返すまでの時間で、順番待ちとリポジトリ転送を含まない。負の対照は、正仕様の操作を使って各競合の直前から検査した。

| 検査 | 遷移の上限 | 結果 | 秒 | 実行機 |
|---|---:|---|---:|---|
| 正仕様 | 2 | `[ok]` | 12.331 | spark1 |
| 正仕様の追加検査 | 4 | `[ok]` | 130.247 | spark1 |
| shutdown で手元を捨てる | 1 | `[violation]` | 5.286 | j5ik2o-desktop-ai |
| panic で手元を失う | 1 | `[violation]` | 6.247 | spark1 |
| 盗めない | 1 | `[violation]` | 6.391 | spark1 |
| 上限がない | 1 | `[violation]` | 6.188 | spark1 |
| 起こしを間引いたまま眠る | 2 | `[violation]` | 6.528 | spark1 |

通常検査は 12.331 秒で 48 秒の目安内。4 遷移までの追加検査も通ったが 130.247 秒だった。段 2 の定期検査では 2 遷移と 4 初期状態の組を使い、長い列は `quint test` の再生で確かめる。Quint の型検査と 14 件の `quint test` は通過。空のプールからの `quint run` は最大 24 遷移、3,000 本で `[ok]` だった。

```sh
spec=crates/fraktor-actor-adaptor-std/specs/std_fork_join_executor.qnt
heavy-queue-quint-verify -- --main std_fork_join_executor --invariant invariant --max-steps 2 "$spec"
heavy-queue run -- quint test "$spec" --main std_fork_join_executor_test
heavy-queue run -- quint run "$spec" --main std_fork_join_executor --init initCold --invariant invariant --max-steps 24 --max-samples 3000 --seed 0x2548
```
