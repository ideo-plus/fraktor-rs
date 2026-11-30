# #515　起動済みの TestActorRef を読んでも受信期限を延ばさない

監査項目585。対象は fraktor の固定 main `5f246bf7153879c78b9faa9c3504e9ba7776c24a` と Apache Pekko v2.0.0（タグの指すコミット `9fbd2283b1cf701c90a1223bf621942c191db61f`）。**起動済みアクターの設定値と状態のコピーは、読む直前に有効だった受信期限を保つ。** 一方、初期化待ちで実際に送った取得要求は、処理時に受信期限を張り直しうる。この区別は読み始めたときに決まる。[#515](https://github.com/j5ik2o/fraktor-ng-rs/issues/515)

## Pekko で期限が変わる箇所

| 読み始めたときの状態 | v2.0.0 の動作 | 期限への影響 |
| --- | --- | --- |
| 停止済み | `underlyingActor` は最初に `isTerminated` を調べて例外を投げる | 取得要求を送らない |
| 個体が見える | `case ref => ref`。続く `context.receiveTimeout` は設定値を返す。一般の状態なら、呼び出し側がその個体のフィールドを読む | セルへの配送が発生せず、予約を保つ |
| 個体がまだ null | `InternalGetActor` を ask し、`DefaultTimeout` を上限に待つ。セルの `autoReceiveMessage` がその時の個体を返信する | `invoke` が分類して前後処理する。有限の設定があれば再予約する |

原典の Spec では、文字列を送った後に個体のフィールド `s` を読み、別のケースで設定値 `Duration.Undefined` を読む。前者が Rust の一般の `underlying_snapshot::<T>()` に対応する。Pekko に汎用 snapshot API はない。上表の期限はソースからの帰結であり、Scala の時計実験は行っていない。[TestActorRef.scala の取得と参照寿命](https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/testkit/src/main/scala/org/apache/pekko/testkit/TestActorRef.scala#L119-L133)・[取得要求への返信](https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/testkit/src/main/scala/org/apache/pekko/testkit/TestActorRef.scala#L85-L98)・[TestActorRefSpec.scala](https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/testkit/src/test/scala/org/apache/pekko/testkit/TestActorRefSpec.scala#L238-L257)

`InternalGetActor` は `AutoReceivedMessage with PossiblyHarmful`。自動受信にも `ActorCell.invoke` の取消と finally の再予約が効く。分類の除外対象は `Identify` と `NotInfluenceReceiveTimeout` で、取得要求はどちらにも該当しない。[要求の型](https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/testkit/src/main/scala/org/apache/pekko/testkit/TestActorRef.scala#L157-L160)・[invoke](https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala#L568-L585)・[分類](https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala-2.13/org/apache/pekko/actor/dungeon/ReceiveTimeoutCompat.scala)・[設定の getter と予約処理](https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/actor/dungeon/ReceiveTimeout.scala#L36-L93)

## 固定 main の実測

固定 SHA の `git archive` を空の一時ディレクトリに展開し、一時的な統合試験3件を直列実行した。各ケースに独立した `FraktorSpec`、秒単位の `Clock`（初期値0）、一般の `Actor` を用意した。`TestActorRef::new` の生成時に `pre_start` が有限10秒を設定する。状態フックは `73u32` を返し、`receive` は `ReceiveTimeout` のたびに外部のアトミックカウンタを増やす。各観測秒に時計を設定して `run_until_idle()`。5秒の排出後だけ指定の公開 API を1回呼び、件数はアクター外から読んだ。

| 5秒の操作 | 戻り値 | 0秒 | 5秒 | 9秒 | 10秒 | 14秒 | 15秒 |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 何もしない | ― | 0 | 0 | 0 | 1 | 1 | 1 |
| `receive_timeout()` | `Finite(10s)` | 0 | 0 | 0 | 0 | 0 | 1 |
| `underlying_snapshot::<u32>()` | `73` | 0 | 0 | 0 | 0 | 0 | 1 |

実行コマンドは `cargo test --locked --offline -j 2 -p fraktor-testkit --test issue515 -- --nocapture --test-threads=1`。3件とも上表の現状値に一致した。現行の両 getter は毎回 `sync_with_probe → ActorHandle::send_probe → ActorControl` を通る。セルが snapshot と設定値を記録する前後で `receive_timeout_before/after` が走るため、5秒で10秒を読み返せても初回配送は15秒になる。[公開 getter と待機](../../crates/fraktor-testkit/src/test_actor_ref/test_actor_ref_value.rs)・[ActorHandle](../../crates/fraktor-actor/src/kernel/actor/test_support/actor_handle.rs)・[Executor::invoke](https://github.com/j5ik2o/fraktor-ng-rs/blob/5f246bf7153879c78b9faa9c3504e9ba7776c24a/crates/fraktor-actor/src/kernel/executor/executor_value.rs#L3803-L3836)

## 最小の変更範囲と MUST

1. **初期化の順序を守る。** 停止を先に調べる。`ActorCell::create` は factory、`pre_start` 成功、behavior の格納、`mark_started` の順で進み、executor は create 成功後に初回の期限を設定する。通常の生成は起動を待つが、`WeakActorSystem`／`in_context` による生成は待たない。未起動の読み取りは既存の番号付き実プローブを送り、その処理を待つ。配送時には既に start 済みになるので、配送時の `has_started` でプローブの意味を変更してはならない。生成失敗を空の snapshot や `Undefined` として返さない。[ActorCell](../../crates/fraktor-actor/src/kernel/executor/actor_cell.rs)・[生成時の期限設定と失敗](https://github.com/j5ik2o/fraktor-ng-rs/blob/5f246bf7153879c78b9faa9c3504e9ba7776c24a/crates/fraktor-actor/src/kernel/executor/executor_value.rs#L2773-L2803)
2. **起動済みの読み取りだけを期限処理から外す。** Rust の手動 dispatcher では `tell` が返っても先行メッセージが残りうる。最小案は現在の待機と対象メールボックス上の順序を再利用し、起動済みの通常読み取りを表す非公開の要求を実プローブと区別すること。要求が自分の順番に達したら、ユーザー behavior に渡す前に、設定だけなら `receive_timeout_setting(cell.key())`、snapshot ならその時の `cell.probe_snapshot()` を読む。読み取り要求自身は timeout の取消・再予約・版更新を一切行わない。先行する通常メッセージ、停止要求、既に満期のタイマーには既存の配送規則を適用する。全システムを空にするまでの drain や、読後に期限を旧値へ書き戻す処理は不要である。
3. **結果はその読み取りに対応付ける。** 一般の snapshot は必要な時だけ取得し、型の合う所有値を返す。常時キャッシュした前回値では、先行する変更や `post_restart` 後の状態を読めない。要求ごとに完了と結果を対応付け、時間切れ後の遅い応答や別の読み手の応答を流用しない。状態フックの実行中はハンドルのロックを保持しない。期限の getter は状態フックの有無・型・成否に依存しない。
4. **停止・失敗・参照寿命を守る。** 送信前、待機中、結果を返す前の停止判定と既存の待機上限（固定 main は5秒）を維持する。先行する停止や system の terminate は `underlying actor is terminated` で速やかに終え、破棄した内部要求を利用者の behavior や dead letters の購読者へ渡さない。有限メールボックスで要求が受理されず、対象が生きている場合にも無期限に待たない。snapshot 未提供・型違いは現在の別々の失敗として扱い、catcher 下のフックの panic はその読み取りの失敗に閉じる。再起動では同じ ActorRef と handle から新個体を読み、既に返ったコピーは呼び出し側に残る。裸の参照やセルの借用を返さず、system の弱参照を強参照に替えない。
5. **実プローブの分類を保つ。** `ActorHandle::send_probe` で実際に送った `ActorControl` は、起動済みの対象でも従来どおり分類し、有限の期限を張り直す。`ActorControl` 全体の除外登録や、タイマー側の分類規則の変更では両立しない。番号、再起動をまたぐ単調性、behavior／stash に隠れない処理も実プローブの契約に残す。固定 main の I3 試験は文字列 `"probe"` を分類しており、実プローブの証拠には使えない。#329 の進行中の枝、試験の形、取り込み順に依存しない。[I3 試験](../../crates/fraktor-testkit/tests/test_actor_ref_property_test.rs)・[#329](https://github.com/j5ik2o/fraktor-ng-rs/issues/329)

再起動中の `has_started` は「初回の起動に成功した」ことだけを表す。個体を借りられる印として使わない。通常読み取りの要求は停止・中断・再開について既存のメールボックス規則に従わせる。成功した `post_restart` の後で配送された要求は新個体から採取し、再生成に失敗して停止した場合は停止扱いにする。待機中にタイマーが満期を迎えたときは通常どおり配送を進める。

### 公開 API と保留点

`TestActorRef::receive_timeout() -> ReceiveTimeoutSetting`、`underlying_snapshot<T>() -> T`、既存の `Actor` フック、`ActorHandle::send_probe` と最後の実プローブ結果を読む getter の契約を維持する。通常読み取り用の内部要求は、Rust の手動 dispatcher で先行作業を追い越さずに読むための手段であり、Pekko 利用者が送れるメッセージではない。

実装着手時の判断点は crate 境界にある。`fraktor-testkit` 側の両 getter が使える送信口は現在 `ActorHandle::send_probe` であり、`ActorControl` の生成、セルへのアクセス、期限の取得は `fraktor-actor` の内部にある。既存の送信口を初期化後だけ別の意味にすると MUST 5 が壊れる。新しい要求型・送信 API・任意のセルを読むコールバックを `pub` にする案は**保留**とする。`test-support` 限定や `#[doc(hidden)]` でも crate 外に公開される。後続実装では、境界を越える操作を上記二つの原典対応の読み取りだけで表せるかを先に確認する。新たな公開機構が必要と判明した場合は、そのシグネチャと既存の口で代替できない理由を添えて判断を戻す。FSM 専用の同期プローブや通常の actor 配送への変更はこの設計の対象外である。

## 後続の合格条件

| 試験 | 合格条件 |
| --- | --- |
| 公開 API を個別に読む | 上の3ケースを独立に実行。各列で9秒まで0、10・14・15秒で累計1。両 API の戻り値も上表どおり。2回以上の読み取りでも初回は10秒 |
| 実プローブ | kernel の test-support で実際の `send_probe` を5秒で配送し、対応する番号の完了を確認。10・14秒で0、15秒で1。文字列を代用しない |
| 初期化前の参照 | 起動待ちをしない経路で Create 前に読み始める。`pre_start` 完了後の設定・状態を返し、実プローブを完了する。初期化失敗では成功値を返さない |
| キューと期限 | 5秒の読み取り前に通常の更新を enqueue。読み取りは新状態を返し、その更新が張り直した15秒の期限を保つ。停止要求を先行させれば古い状態を返さず停止エラー。キューが連続していても後着メッセージの全消化を待たない |
| 停止・再起動・失敗 | 停止済み／待機中の停止／system terminate、snapshot 未提供・型違い・catcher 下の panic、再起動後の新値と既取得の旧値を照合する。状態フックが失敗する個体でも設定値は読める。停止後に内部要求の dead letter を観測しない |
| 既存試験との整合 | P2 の先行 `tell`、P5 の停止競合を通す。P3 の白箱試験は今、通常の snapshot ごとに実プローブ番号が増える前提である。後続試験では状態の前後比較を残し、番号と世代の検査は明示的な実プローブで同じ回数・順序を確認する。#329 の実プローブ分類試験も独立に成立すること |

この設計で採取したのは固定 main の現状値までである。上記の合格条件は後続の試験・実装で検証する。
