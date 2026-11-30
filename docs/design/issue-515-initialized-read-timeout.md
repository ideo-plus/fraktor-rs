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

独立レビューも同じ固定 main で一般の snapshot と設定を個別に再現した。明示的な `send_probe` は番号1を完了し、10秒と14秒で0件、15秒で1件だった。`WeakActorSystem` から作った未起動の参照で設定だけを読むと、`pre_start` の呼出回数は0→1、snapshot フックも0→1で、設定は `Finite(10s)` だった。この最後のフック呼び出しは後続実装で取り除く。

## 採用する公開境界

`fraktor-testkit` の `TestActorRef::underlying_snapshot<T>() -> T` と `receive_timeout() -> ReceiveTimeoutSetting` はそのまま使える。`fraktor-actor` の `test-support` に限り、次の2操作と、それぞれの所有値を一度だけ取り出す不透明な応答を公開する。呼び出し側が待機を駆動し、kernel は actor や cell の借用を外へ返さない。

| ActorHandle の操作 | 所有する応答 | セルで採取する値 |
| --- | --- | --- |
| `request_snapshot(&self, target: &ActorRef) -> SnapshotRead` | `Option<Box<dyn Any + Send + Sync>>` | 配送時点の `cell.probe_snapshot()` |
| `request_receive_timeout(&self, target: &ActorRef) -> ReceiveTimeoutRead` | `ReceiveTimeoutSetting` | 配送時点の `receive_timeout_setting(cell.key())` |

各応答の `try_take(&mut self)` は標準の `Poll<Result<V, ()>>` で、未完了、取得可能な所有値、受け渡し不能を区別する。`V` は表中の応答値であり、snapshot の `Ready(Ok(None))` は「未提供」を表す。取得済みの再取得は失敗とする。送信用の内部型、返信側の書込み口、任意のコールバックは crate 内に置く。既存 `ActorHandle::read_snapshot` とハンドル側の `receive_timeout` は明示プローブが最後に採取した値を読む口であり、新しい要求の結果を書き込まない。[既存のハンドルとプローブ](../../crates/fraktor-actor/src/kernel/actor/test_support/actor_handle.rs)

追加の根拠は crate 境界と順序にある。既存の `send_probe` は番号付きで両値を採取し、`WeakActorSystem::receive_directly` はキュー外でユーザーの behavior を動かす。どちらも FIFO 上で特定の値だけを取る読み取りを表せない。標準機能のビルドにこの公開面を出さず、kernel に新たな `std` 依存を持ち込まない。独立レビューでは固定 main の `--no-default-features --features test-support` に既存の `adaptor` 解決エラーがあり、今回の完了条件からその修正を切り離した。

## 配送と期限の MUST

| 入口 | 読み始めた時点 | FIFO での処理 | 番号と採取先 |
| --- | --- | --- | --- |
| 上の2要求 | 初回起動済み（suspend 中も含む） | 期限処理を前後とも通らず、指定の値だけを取る | 要求固有の応答 |
| 上の2要求 | 初回起動前 | Create と先行配送を待ち、実際の `InternalGetActor` 相当の影響ありの前後処理を通す。設定要求はここでも snapshot フックを呼ばない | 要求固有の応答 |
| 明示的な `send_probe` | 初回起動前・後 | 既存の分類に従い、フックで snapshot を採取し、設定も取得する | 従来の番号、処理済み番号、両値のキャッシュ |

1. **送出時に分岐を固定する。** 対象との対応と停止を確認し、同一 handle の初回起動印を、システムを駆動する前に一度だけ読む。spawn 時に対象メールボックスの弱参照を handle に記録し、初回 Create 前に参照を返す経路でも照合できるようにする。比較は同じ mailbox の割り当てを指すかで行う。別アクター・別システムの同名対象や未接続 handle は送信前に拒否する。要求の用途と初期化待ちの有無は非公開 envelope に記録する。Rust の `ActorCell::create` は factory → `pre_start` 成功 → behavior 格納 → `mark_started` と進み、executor が初回の受信期限を設定する。Pekko では `_actor` を `aroundPreStart` より先に設定する。初回印は Rust で安全に観測できる境界である。[Rust の Create](../../crates/fraktor-actor/src/kernel/executor/actor_cell.rs)・[Pekko の生成順](https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala#L641-L673)
2. **同じ対象に enqueue 済みの通常メッセージと FIFO を共有する。** `tell` 済みの更新は先に反映する。読み取りに応答できた時点で待機を終え、後着の全消化は待たない。system message は通常配送より優先し、suspend 中は要求を残す。Create の再試行が成功すれば開始後に処理し、再起動後なら `post_restart` を終えた新個体を読む。初回の印だけで suspend 中のセルを直接読む経路を作らない。この順序の対象は固定 main の対象メールボックスであり、境界に留まっている配送や将来の優先度キューまで保証を広げない。[メールボックスの実行](../../crates/fraktor-actor/src/kernel/dispatch/mailbox_run.rs)
3. **起動済み読み取りの遷移は、設定・予約（期限と task）・版・インデックスのキーおよび同期限内の順番をすべて保つ。** `receive_timeout_before(false)` でもインデックスが再挿入され、`after` は未反映の設定を予約・取消し得る。読み取り自身はこの両方を飛ばす。既にキューに入った `ReceiveTimeout` はそのまま配送する。`run_one` や `finish_run` の満期処理、先行する通常更新が5秒に作った15秒の期限は有効である。[期限のインデックスと前後処理](https://github.com/j5ik2o/fraktor-ng-rs/blob/5f246bf7153879c78b9faa9c3504e9ba7776c24a/crates/fraktor-actor/src/kernel/executor/executor_value.rs#L1274-L1355)
4. **各要求の返信先は送信時に一つだけ作る。** 初期化待ちの要求も同じ方式で照合する。呼び出し側が短命のスロットを所有し、envelope はその要求の返信先だけを指す。配送側は値を作り、まだ有効な同じスロットに一度だけ渡す。待機打切り・応答の drop で受取権が消える。遅着した値は捨て、別の要求を起こさない。失効しても既に受理された初期化待ち要求の期限分類は配送時に適用する。フックは共有ロック外で実行し、結果は move で引き取り、ユーザー型の downcast・Clone・Drop も共有ロック外で行う。番号の大小や直近の probe キャッシュは応答の代用にならない。
5. **停止・失敗は既存の公開 getter の意味に合わせる。** 送出前、待機中、完了を返す前に handle の停止印と system 上の生存を確認する。停止済み・初回 Create の終端失敗・再起動の終端失敗・system terminate は `underlying actor is terminated` を優先し、準備済みの値も返さない。watcher 通知は通常停止の印より後である。生きている間の enqueue 拒否・失効は待ちを終え、既存の5秒は駆動ステップ間の待機予算とする。同期実行中の `pre_start` やフックを割り込んで止める期限ではない。既存の再入・同時駆動制限も維持する。送信時の拒否と停止時の drain では、内部要求の破棄経路が未完了の返信先を閉じる。受け手は停止を再確認し、生きている対象への拒否だけを受け渡し失敗とする。いずれの経路でも内部要求を behavior や dead letters の購読者へ漏らさない。snapshot 未提供と型違いは既存どおり区別し、catcher 下のフックの panic は当該 snapshot 未提供に閉じる。設定要求は両経路ともフックを呼ばない。
6. **寿命を延ばす強参照を増やさない。** cell → handle → target の mailbox や executor に戻る強参照を足さない。返信スロットには system、target、cell、それらを捕捉したクロージャを保持しない。一例は呼び出し側の `Arc` と envelope の `Weak` で、返信側の一時的な upgrade はその要求の処理で終える。返った snapshot の内容は呼び出し側の所有で、再起動・停止後も既取得値を利用できる。`TestActorRef` は従来の `WeakActorSystem` を保ち、system の所有者が消えた後の操作には既存の弱参照の失敗が適用される。[所有関係の決定](../decisions/ownership-model-arc-overhead.md)

`send_probe` は引き続き両値を記録し、実プローブだけが番号を消費する。再起動をまたぐ単調性、stash や変更された behavior より前の処理も維持する。#329 の実プローブ分類は独立の契約である。固定 main の I3 の文字列 `"probe"` ではその契約を検査できない。[I3 試験](../../crates/fraktor-testkit/tests/test_actor_ref_property_test.rs)・[#329](https://github.com/j5ik2o/fraktor-ng-rs/issues/329)

## Quint と Rust の対応

単一アクター、通常 FIFO（最大4件）、独立した要求2件、明示プローブ最大4件をモデル化した。送出、配送、結果回収を別々に進めるため、1件が Ready のまま別の要求や再起動を処理できる。`Returned` が保持する値は呼び出し側の取得済みコピーを表す。番号付きプローブのキャッシュは別にある。[更新したモデル](../../crates/fraktor-actor/specs/test_actor_ref.qnt)

| 検査する性質 | Quint の対応 | Rust での観測点 |
| --- | --- | --- |
| 起動状態別の期限、読み取り前後の全フィールド、既にキューにあるタイマー | `request` が送出時の状態を記録。`deliverHead` で `readTimeoutContract` がタイマー全体と待機中の timeout 件数を比較。初期化待ち・実 probe は予約を更新 | `invoke` の分岐、`ReceiveTimeoutState`、executor の期限インデックスとタイマーの配送 |
| FIFO、suspend、初期化と再起動 | `probesKeepOrder`、先行送信件数、先頭位置。失敗した Create の再試行、resume、restart 成功・終端失敗を別の操作とした | Create/system 優先、通常キューの先行 `tell`、`post_restart` 済みの個体 |
| 要求と所有値の対応、フック分離 | `readsSeeCurrent` は要求 ID ごとに配送時の期待値・世代と照合。`settingSkipsHook` はフック回数を検査。失効、拒否、未提供、回収、他の読み手を独立に進める | 不透明な応答の所有者だけが一度取得、既取得コピーの寿命、未起動の設定要求のフック0回 |
| 停止と待機終了 | `readNeverStuck`、`noProbeLeak`、`handleBeforeWatchers`。一括終了は handle 未マークでも生存表消滅で終了 | 停止前後の確認、拒否・drain、監督による失敗、system terminate |
| 既存機能 | `sequenceMonotonic` と明示 probe の番号・両値の検査、`directStopSettles` | 共有 handle の世代と実プローブ番号、calling-thread dispatcher 上の直接受信での自己停止 |

タイマーは既存の `receive_timeout.qnt` の `Empty / Scheduled / Fired` と `processInfluencing` の射影を読み取りモデルに組み込んだ。有限10と非有限（モデル値0）、予約の世代、変更版、インデックスの同期限内の順序を識別する印だけを持つ。時間の経過は `fire` で表し、有限のゼロ秒と非有限の区別、版の実際の増分、整数の桁あふれ、同期限の他アクターとの比較は Rust 側で検査する。既存の完全なタイマー仕様を変更する必要はない。[既存の受信タイムアウトモデル](../../crates/fraktor-actor/specs/receive_timeout.qnt)

### 検査結果と再実行

Quint 0.32.0 の Rust backend で typecheck が通り、`quint test` は **31件成功**（正常列16、誤りを注入した列15）。通常の `step` で seed 515、10,000トレース、各30遷移を実行し、結合した `invariant` の違反は0件だった。最大トレース長は初期状態を含め31。下表は同じ実行で各操作を1回以上通ったトレース数で、各列の件数には重複がある。

| 操作群 | `audit.last` の到達件数 |
| --- | --- |
| 送出と拒否 | requestBeforeStart 1446、requestStarted 513、readStopped 8924、reject 2011、sendUser 3259、sendProbe 3296 |
| 配送 | initSnapshot 15、initSetting 21、startedSnapshot 15、startedSetting 15、missingSnapshot 37、deliverProbe 287、deliverUser 180、deliverTimeout 87 |
| 応答待ち | expire 1225、late 39、finishRead 795 |
| 初期化・停止・監督 | start 2518、retryCreate 2008、startFails 3321、requestStop 3574、processStop 1366、suspend 723、resume 160、restart 149、restartFails 225、terminateSystem 4908、notify 5091 |
| タイマーと直接受信 | uncheckedSetting 857、fire 799、direct 623、idle 10000 |

7種の変異を通常の `step` に1種ずつ混ぜた独立のサンプリングでも、すべて指定の不変条件に反例が出た。次の seed は Quint が出した個々の反例用である。

| 変異 | 破れた不変条件 | 反例 seed |
| --- | --- | --- |
| 起動済み読み取りで再予約 `RearmRead` | readTimeoutContract | 0x22e49 |
| インデックスだけ付け直す `ReindexRead` | readTimeoutContract | 0x22e49 |
| 配送時の起動状態で初期化待ちを読み替える `RecheckInit` | readTimeoutContract | 0x1f77 |
| 設定要求でフックを実行 `SettingCallsHook` | settingSkipsHook | 0xa1aa |
| 別要求の返信先に書く `CrossReply` | readsSeeCurrent | 0x1445b |
| 既にキューにあるタイマーを落とす `LoseQueuedTimeout` | readTimeoutContract | 0xeb729 |
| suspend 中に配送 `DeliverSuspended` | probesKeepOrder | 0x11c0c |

リポジトリルートから実行する。到達件数の検査は通常の run に `--witnesses 'audit.last == "initSetting"'` など上表の各ラベルの式を渡す。最後のコマンドは記載の seed で反例を再現し、終了コード1を確認した。

```sh
model=crates/fraktor-actor/specs/test_actor_ref.qnt
quint typecheck "$model"
quint test "$model" --seed=515
quint run "$model" --invariant=invariant --seed=515 --max-samples=10000 --max-steps=30 --n-threads=1
quint run "$model" --step='any {step, deliverAt(0, CrossReply)}' --invariant=readsSeeCurrent --seed=0x1445b --max-samples=1 --max-steps=30 --n-threads=1
```

以上は設計モデルの有限長サンプリングと固定列の検査である。待機の実時間、実スレッドでの排他、メモリ解放、エラー文言、異なる target の実際の同一性、catcher の有無と型の downcast は Rust の合格条件に残る。時間切れは独立した操作で、無条件の進行性は仮定しない。未提供と catcher 下の hook panic は「snapshot なし」にまとめた。

## 後続の Rust 合格条件

- **期限を読む2経路と実プローブ。** 冒頭の3ケースを別システムで反復し、通常読み取り後は9秒まで0件、10・14・15秒で累計1件、戻り値も照合する。実際の `send_probe` は10・14秒で0件、15秒で1件で、番号と両値が揃う。繰り返し読みでも同じ。未起動参照の読み取りは Create 前に送ったことを確認し、駆動時刻を分けて分類を識別する（または一時的な kernel 側観測で版と予約の更新を照合）。設定要求のフック回数は起動前・後とも0。
- **タイマーの境界。** 5秒で先行更新が作った15秒の期限を後続の読み取りが保つ。有限の未予約、未反映の非有限設定、同期限の2アクターのインデックス順、既にキューにあるゼロ秒の `ReceiveTimeout` でも読み取り自体による変化がない。
- **応答と所有。** 2要求を未回収にして明示 probe、先行 `tell`、再起動を挟み、逆順で回収しても各要求が配送時の値を一度だけ返す。片方を失効させた後の遅着がもう一方に届かない。別 target の要求は非公開に拒否し、相手のフックや期限に影響しない。snapshot 未提供・型違い・catcher 下の panic を区別して確認する。既取得コピーを保持して system owner を drop し、テスト側の既存 ActorRef 等も手放して弱参照または Drop カウンタで cell と system の解放を確かめる（寿命観測用の値は actor/system を所有しないものを使う）。
- **停止と失敗。** 先行停止、待機中の停止、Ready 後の停止、初回失敗（再試行と終端）、suspend → 再開／再起動成功・失敗、system terminate を検査する。終端では成功値を返さず、内部要求が dead letters に出ない。固定 main は通常の生成で unbounded queue を使うため、送信時の拒否を試す場合は拒否可能なテスト用経路を用い、停止時 drain と個別に確認する。
- **既存の検査。** P2 の先行 `tell`、P5 の停止、P3 の再起動前後の状態比較を残す。P3 の番号検査は同じ回数・順序の明示プローブで行う。#329 の実プローブ分類と #515 の読み取りは個別に通す。
