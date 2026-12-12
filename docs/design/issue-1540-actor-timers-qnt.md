# Issue #1540: `actor_timers.qnt` 設計メモ（Pekko v2.0.0 クリーンルームモデル）

- 対象 issue：`#1540`（通常アクターの `Timers`・監督・Stash 連動）
- モデル：`crates/fraktor-actor/specs/actor_timers.qnt`（module `actor_timers`）
- 登録：`quint-verify/actor_timers.json`
- 作成方針：Pekko v2.0.0 の原典ソースおよび試験のみから作成（fraktor 側のコードは参照していない）。後続の Opus 担当が 1:1 の Rust MBT（`actor_timers_mbt_test.rs`）および `ledger/mbt-targets/`・`mbt-replays/` へ接続する前提の仕様モデル。

---

## 1. 原典（Pekko v2.0.0）の行との対応

| モデル要素 | Pekko v2.0.0 ファイル・行 | 対応する振る舞い |
|---|---|---|
| `owner`（インカーネーション ID） | `actor/src/main/scala/org/apache/pekko/actor/Timers.scala:34`, `dungeon/TimerSchedulerImpl.scala:30, 140-143` | アクター再起動ごとに新しい `TimerSchedulerImpl` が作られ、旧インカーネーションの `TimerMsg` は同キー・同世代でも `owner ne this` で破棄される |
| `timerGen`（単調増加世代） | `dungeon/TimerSchedulerImpl.scala:64-68, 90, 144-156` | `startTimer` のたびに世代を進め、同キーで置換された旧世代の `TimerMsg` を破棄する |
| `startSingle` / `startRepeating` | `dungeon/TimerSchedulerImpl.scala:70-109` | 同キーの既存タイマーをキャンセルし、新世代の `Timer` を登録してスケジューラへ予約する |
| `fireTimer` | `dungeon/TimerSchedulerImpl.scala:98-105` | 予約済みタイマーが発火し、`TimerMsg(key, gen, owner)` をメールボックス末尾へ積む（`replace` / `cancel` / `restart` / `stop` との競合を再現） |
| `cancelTimer` | `dungeon/TimerSchedulerImpl.scala:114-124` | 指定キーを `timers` から削除（未登録キーでも無操作）。既にメールボックスにある `TimerMsg` は `deliverNext` 時に破棄される |
| `deliverNext`（`TimerEnv` 受理・破棄・単発削除） | `Timers.scala:51-67`, `dungeon/TimerSchedulerImpl.scala:133-159` | 未登録・`owner` 不一致・`gen` 不一致は破棄。一致すれば受理し、非繰り返し（`!repeat`）は `timers` から即座に削除する |
| `deliverNext`（`PoisonPill`） | `Timers.scala:55-56`, `TimerSpec.scala:70-72, 309-315` | `AutoReceivedMessage` はユーザ `receive` ではなく `autoReceiveMessage` に渡され、アクターを停止して `aroundPostStop`（`cancelAll`）を実行する |
| `deliverNext`（Stash 中のアンラップ） | `Timers.scala:57-61`, `Stash.scala:88-102`, `TimerSpec.scala:368-450` | `actorCell.currentMessage` をアンラップ済みペイロードへ差し替えてから `receive` を呼ぶため、`stash()` は `PlainEnv(payload)` を退避し、`unstashAll()` 後に通常メッセージとして配信される |
| `deliverTimerAndFail` | `Timers.scala:41-44, 57-61`, `TimerSpec.scala:326-360` | タイマー由来の通常メッセージ処理で例外が起きると、`aroundPreRestart` が全タイマーをキャンセルし、`preRestart` へアンラップ済みメッセージが渡される |
| `triggerRestart` | `Timers.scala:41-44`, `Stash.scala:88-90`, `TimerSpec.scala:251-300` | 通常例外による再起動で `aroundPreRestart` が `cancelAll()` を呼び、`preRestart` 内では `isTimerActive == false` となる。Stash を持つアクターの `preRestart` は先に `unstashAll()` を呼ぶので、退避していたメッセージはメールボックスの先頭に戻る（`deliverTimerAndFail` も同じ）。新インカーネーションは `owner + 1`, `timerGen = 0` で始まり、メールボックス残留分は `owner` 判定で破棄される |
| `stopActor` | `Timers.scala:46-49`, `TimerSpec.scala:302-307` | `aroundPostStop` が `cancelAll()` を呼び、`postStop` 内では `isTimerActive == false` となる |

### `TimerSpec.scala` 対象 13 ケースとの対応

| `TimerSpec.scala` 行・ケース | 対応する witness `run` |
|---|---|
| L201 `schedule non-repeated ticks` | `singleTimerFiresOnceAndStopsTest` |
| L212 `schedule repeated ticks` | `repeatingTimerFiresMultipleTimesTest` |
| L225 `replace timer` | `replaceTimerDiscardsEnqueuedOldGenTest` |
| L240 `cancel timer` | `cancelTimerDiscardsEnqueuedTimerTest` |
| L251 `cancel timers when restarted` | `restartCancelsActiveTimersTest` |
| L261 `discard timers from old incarnation after restart, alt 1` | `restartDiscardsOldIncarnationSameKeySameGenAlt1Test` |
| L281 `discard timers from old incarnation after restart, alt 2` | `restartDiscardsOldIncarnationAfterBumpAlt2Test` |
| L302 `cancel timers when stopped` | `stopCancelsActiveTimersTest` |
| L309 `handle AutoReceivedMessages automatically` | `autoReceivedPoisonPillStopsActorTest` |
| L350 `pass the unwrapped timer message to preRestart for non-stash actors` | `supervisionPassesUnwrappedTimerMsgToPreRestartTest` |
| L425 / L433 / L441 `Timers combined with stashing`（`Stash` / `UnboundedStash` / `UnrestrictedStash`） | `stashUnstashesUnwrappedTimerMessageTest` |

---

## 2. 不変条件（`invariant`）

`val invariant` は以下 8 つの安全性の連言である。

1. `noActiveTimersInPreRestart`：`preRestartLog` の全記録で `timerActive == false`（`Timers.scala:42`）。
2. `preRestartReceivesUnwrappedMessage`：`preRestartLog` の全記録で `unwrapped == true`（`Timers.scala:60`）。
3. `noActiveTimersInPostStop`：`postStopLog` の全記録で `timerActive == false`（`Timers.scala:47`）。
4. `stoppedActorHasNoTimers`：`not(w.alive)` ならば `w.timers` は空（`Timers.scala:47`）。
5. `noStaleDelivery`：`owner` 不一致・`gen` 不一致・キャンセル済みの `TimerEnv` が一度も受理されない（`TimerSchedulerImpl.scala:134-158`）。
6. `singleTimerRemovedOnDelivery`：単発タイマー（`repeat == false`）は受理後に `timers` に残留しない（`TimerSchedulerImpl.scala:146-147`）。
7. `stashedTimerNotWrapped`：`stash` に積まれる要素は常にアンラップ済みの `PlainEnv` であり、生の `TimerEnv` が入らない（`Timers.scala:60`）。
8. `poisonPillNeverDeliveredToUserReceive`：`PoisonPill`（`AutoReceivedMessage`）はユーザの `delivered` に現れない（`Timers.scala:55-56`）。

---

## 3. わざと壊した版（負の対照・7 種）

各 `Mode` は Pekko の重要な分岐を 1 か所だけ壊した版であり、それぞれ対応する `run` が `.expect(not(invariant) and not(<対象不変条件>))` で違反を返すことを `quint test` で検証する。

| 壊した版（`Mode`） | 壊した仕様 | 破れる不変条件 | 検証 `run` |
|---|---|---|---|
| `BugIgnoreOwner` | `interceptTimerMsg` で `owner ne this` 判定を外す | `noStaleDelivery` | `bugIgnoreOwnerViolatesInvariantTest` |
| `BugIgnoreGen` | `interceptTimerMsg` で `generation == t.generation` 判定を外す | `noStaleDelivery` | `bugIgnoreGenViolatesInvariantTest` |
| `BugKeepSingleActive` | 非繰り返しタイマー受理後に `timers -= key` しない | `singleTimerRemovedOnDelivery` | `bugKeepSingleActiveViolatesInvariantTest` |
| `BugSkipCancelOnRestart` | `aroundPreRestart` で `timers.cancelAll()` を省く | `noActiveTimersInPreRestart` | `bugSkipCancelOnRestartViolatesInvariantTest` |
| `BugSkipCancelOnStop` | `aroundPostStop` で `timers.cancelAll()` を省く | `noActiveTimersInPostStop`, `stoppedActorHasNoTimers` | `bugSkipCancelOnStopViolatesInvariantTest` |
| `BugPassWrappedOnFail` | 例外時に `currentMessage` をアンラップせず渡す | `preRestartReceivesUnwrappedMessage` | `bugPassWrappedOnFailViolatesInvariantTest` |
| `BugStashWrappedTimer` | `stash()` 前に `currentMessage` をアンラップしない | `stashedTimerNotWrapped` | `bugStashWrappedTimerViolatesInvariantTest` |

---

## 4. 各 action の到達性（少なくとも 1 回起きること）

`step` を構成する全 10 action は、正の witness `run` 群によってすべて少なくとも 1 回以上発火することが保証されている。

| action | 到達を確認する witness `run` |
|---|---|
| `startSingle` | `singleTimerFiresOnceAndStopsTest`, `autoReceivedPoisonPillStopsActorTest`, `supervisionPassesUnwrappedTimerMsgToPreRestartTest`, `stashUnstashesUnwrappedTimerMessageTest` |
| `startRepeating` | `repeatingTimerFiresMultipleTimesTest`, `replaceTimerDiscardsEnqueuedOldGenTest`, `cancelTimerDiscardsEnqueuedTimerTest`, `restartCancelsActiveTimersTest`, `restartDiscardsOldIncarnationSameKeySameGenAlt1Test`, `restartDiscardsOldIncarnationAfterBumpAlt2Test`, `stopCancelsActiveTimersTest` |
| `fireTimer` | `singleTimerFiresOnceAndStopsTest` ほか 9 run |
| `cancelTimer` | `cancelTimerDiscardsEnqueuedTimerTest` |
| `deliverNext` | `singleTimerFiresOnceAndStopsTest` ほか 8 run（通常配信・キャンセル破棄・旧世代破棄・旧 owner 破棄・PoisonPill 自動停止・Stash 退避・unstash 後配信の全分岐） |
| `deliverTimerAndFail` | `supervisionPassesUnwrappedTimerMsgToPreRestartTest` |
| `triggerRestart` | `restartCancelsActiveTimersTest`, `restartDiscardsOldIncarnationSameKeySameGenAlt1Test`, `restartDiscardsOldIncarnationAfterBumpAlt2Test` |
| `stopActor` | `singleTimerFiresOnceAndStopsTest` ほか 9 run |
| `enterStashing` | `stashUnstashesUnwrappedTimerMessageTest` |
| `stopStashingAndUnstashAll` | `stashUnstashesUnwrappedTimerMessageTest` |

---

## 5. 検査の大きさと見られないもの

### 検査の大きさ

- キー集合：`KEYS = Set("T", "A")`（2 キー）
- ペイロード集合：`Tick(1)`, `Tick(2)`, `Scheduled`, `PoisonPill`（4 値）
- メールボックス上限：`MAX_MAILBOX = 4`
- `quint typecheck`・`quint test --main=actor_timers`（全 18 run：正 11＋負 7）・`quint run --main=actor_timers --invariant=invariant --max-samples=2000 --max-steps=20` を `heavy-queue` で実行して検証。
  - 実行結果：`quint typecheck` 通過、`quint test` 18 passing (426ms)、`quint run` `[ok] No violation found (47ms at 42553 traces/second)`（Trace length: max=21, min=2, average=7.65、再現シード `--seed=0x5a30990dba754950 --backend=rust`）。
- `quint-verify/actor_timers.json`：`max_steps = 6`（CI 通常、上限 60 秒）、`full_max_steps = 7`（CI full、上限 120 秒）。Apalache 0.62.4 の手元の実測は 6 手 14 秒・7 手 23 秒・8 手 58 秒（CI の PR 枠の 6 手は 16.9 秒）。最初の登録の 10 手は CI の full 枠で 120 秒を超えたので、#1593 の考え方（上限の半分を超えない）で 7 手にした。witness の run の手数は 2〜9 手で、7 手では 12 本のうち 10 本に最後まで届く。alt 1（8 手）と alt 2（9 手）は、旧インカーネーションのタイマーのメッセージを捨てる手までは 7 手以内で届き（alt 1 は 6 手目、alt 2 は 7 手目）、そのあとの新しい Tick の配信と停止に届かない。深さを戻すのは #1678 で行う。

### このモデルで見られないもの（抽象化による限界）

1. **実時間・遅延間隔の算術（`FixedDelay` と `FixedRate` のドリフト差・初期遅延・負／ゼロ期間拒否）**：発火タイミングは非決定的な `fireTimer` に抽象化しており、ホイールタイマーの期限算術は既存の `executor_timer_deadline.qnt` / `repeating_message_scheduler.qnt` の担当範囲とする。
2. **受信タイムアウトの設定と時刻**：本モデルは有限の期限がすでに予約され、処理中に設定が変わらない状態で、タイマー由来の包みによる張り直しを数える。設定変更・期限到来・次の予約は `receive_timeout.qnt` が扱う。
3. **有界 Stash / 有界メールボックスの容量超過（`StashOverflowException`・DeadLetters）**：`bounded_stash.qnt`・`mailbox_dead_letter_routing.qnt` の担当範囲とし、本モデルでは `Stash` / `UnboundedStash` / `UnrestrictedStash` に共通する「アンラップ済み `currentMessage` の退避と `unstashAll` 後の再配信」に絞っている。
4. **スレッド間のメモリ可視性・ロック再入**：スケジューラスレッドからの `Cancellable.cancel()` とアクター実行スレッドの物理競合は、メールボックスへの先行投入（`fireTimer`→`cancel`/`replace`/`restart`→`deliverNext`）として逐次インターリーブに抽象化している。

---

## 6. Rust の再生（MBT）

- 試験：`crates/fraktor-actor/tests/actor_timers_mbt_test.rs`。fixture は `scripts/quint_fixtures/actor_timers.py` から `scripts/quint_run_fixtures.py actor_timers` で書き出す（`crates/fraktor-actor/tests/actor_timers_traces.json` と、壊した版ごとの `actor_timers_<Mode>_traces.json`）。
- 再生は本物の `ActorSystem` と、試験が動かす時計で行う。`fireTimer` と `deliverNext` 以外の action は、アクターがメッセージを処理する間に起きる。そこで命令を制御メッセージにし、制御を先に渡すメールボックスで、すでに積まれたタイマーのメッセージより先に処理させる。再起動は、もう1つの制御メッセージで、積まれたタイマーのメッセージより先に終わらせる。Stash を使う run は、Pekko の `Stash` と同じく deque のメールボックスを使う（この run の命令は、積まれたメッセージを追い越す必要がない）。
- 毎手のあとに、受け取ったペイロード、生きているか、有効なタイマーのキー、`preRestart` と `postStop` が見た値を比べる。
- 負の対照：壊した版7つそれぞれで `init` を `initWith(<Mode>)` に替えた .qnt の run を再生し、その版が振る舞いを変える手で系が退けることを確かめる。
- 再起動で Stash が戻ることは、witness の run `restartUnstashesStashedTimerMessageTest`（Stash.scala:88-90）で見る。負の対照は、再起動で stash を捨てる写し（`RestartDropsStash`）で、再起動のあとの配信を除いた run を再生し、系が退けることを確かめる。
- Stash を使う run の deque のメールボックスでは、制御メッセージも、再起動がメールボックスの先頭に戻した stash を追い越せない。そこで、Stash 中に再起動する run では、アクターがタイマーのメッセージより先に、観測に入らない印のメッセージを stash する。再起動を終わらせる drive は、その印を渡す。
- 登録：`mbt-replays/actor-timers.json`・`mbt-replays/actor-timers-mutants.json`・`quint-verify/actor_timers.json`。`ledger/mbt-targets/` は bug ごとの行なので、bug が出ていない #1540 では足さない。

## 7. 単発のキュー投入と受信タイムアウト

- `Timers.scala:338-347` と `TimerSchedulerImpl.scala:98-105,144-148` に従い、単発は世代ごとに 1 回だけ投入し、受理までは登録が残る。同じキーの再登録で新しい単発を予約でき、反復は受信前に再び投入できる。Rust の `TimerSchedulerImpl::start_timer` は `schedule_once_message` に予約し、`intercept_timer_msg` まで登録を保持する。
- `ActorContext.setReceiveTimeout` の説明（`ActorCell.scala:85-98`）と `TimerSchedulerImpl.scala:92-96` に従い、包みは元の型の `NotInfluenceReceiveTimeout` 属性を引き継ぐ。`ActorCell.invoke` と `ReceiveTimeout.scala:49-67,88-92` は受信前後で包みを見て、破棄したタイマーにも同じ規則を適用する。Rust では型を最初の配送前に登録する公開契約に沿って試験する。`TimerSchedulerImpl::start_timer` が包みを選び、実行時の `receive_timeout_begin` / `receive_timeout_end` が期限を扱う。
- 単発の負の対照 `BugRefireSingleTask` は、同じ登録の 2 回目の `fireTimer` で不変条件を破る。Rust 再生では、その行の後にメールボックスをドライブし、変異版の 2 件に対して 1 件だけ進むことを照合する。先行する `fireTimer` は時計を進めるだけで、まだ受信しない。
- `BugLoseTimeoutMarker` は、非影響ペイロードの `fireTimer` で包みを誤分類する。Rust 再生は `deliverNext` の後に元の期限を通過させ、変異版なら延期される `ReceiveTimeout` が予定どおり届くことを確かめる。取消済みのタイマーでも同じ比較を行う。この経路では元のペイロードを受信に渡さず、包みが保持した属性によって期限が決まる。影響する包みの場合は、新しい期限の 1 tick 前と到来時で `ReceiveTimeout` を観測する。
