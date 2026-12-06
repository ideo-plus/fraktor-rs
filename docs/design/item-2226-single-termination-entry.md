# 系の終了の入口を1つにする（項目2226 の型 3、構造の案）

> **状態：承認済み（オーナー、元帥 msg_bb655af43985、項目2241）。** 作り直しを S0〜S7 の順に、1段1本の PR で進める。S4 のマージで止めて報告し、S5 へは元帥がオーナーに報告してから進む。D1〜D4 は元帥の決め（msg_93f62a917add、§9）による。最初の構造の案は未承認だった（元帥 msg_07c85cc6688a）。行番号はすべて main `1c05eca02` のもの。

## 1. 目的と範囲

pstack:correct の結果（`correct-report-20261206.md` の §1）は、型 3「系の終了の経路が複数ある」に 11 件の bug を数えた。#707・#708・#709・#836・#983・#1142・#705・#772・#775・#737・#849 である。この文書では、終了を「始めるだけ」の入口1つにまとめる形を示す。あわせて、次の4つを書く。

- 原典 v2.0.0 の流れとの対応
- 今の入口の一覧（file:line）
- 移す順と、各段の安全網
- 過去の bug それぞれについて、この形で起き得なくなるかどうか

先に結論を書く。11 件のうち、入口を1つにすることで、直しで足した guard ごと要らなくなるのは 3 件と 1 つの場合である（#707・#708・#836 と、#737 の場合 3）。#983 は guard が消えるのではなく、1か所に寄る。残る 6 件と #737 の場合 1・2・4 は、この形でも根が残る。#1142・#849 は「誰が駆動するか」の問題、#705・#772・#775 は一時的な返信アドレスの止め方（型 4 に近い）、#709 は子の一覧の問題、#737 の場合 1・2 は使い回した permit の境で panic に気づく問題である。§7 で分けて書く。なお、報告の §1 は #849 を「一時的な差として登録してから計画どおり直したもので、対策の対象にしない」としながら、型 3 の根拠にも数えている。この食い違いは §7 にも記す。

## 2. 原典 v2.0.0 の終了の流れ

原典の終了は、入口が「始める」1つ、完了が「root が止まり終えた」1つである。間はすべて、dispatcher の上で走る通常のアクターの終了でつながっている。

**始める（1つ）**

- `ActorSystem.terminate()`（`actor/ActorSystem.scala:1120-1135`）は `terminating = true` を立てる。そのうえで、`run-by-actor-system-terminate` が on なら `CoordinatedShutdown(this).run(ActorSystemTerminateReason)` を呼び、off なら `finalTerminate()` を呼ぶ。どちらの場合も、まだ完了していない `whenTerminated` を返すだけである。
- `finalTerminate()`（`:1143-1148`）は、dead letter の listener を止め、`guardian.stop()` を呼ぶだけである。冪等で、系を駆動しない。
- ほかの入口は、すべてこの2つのどちらかを呼ぶ。
  - `close()`（`:1137-1141`）：`terminate()` のあと `whenTerminated` を待つ。
  - uncaught handler（`:875-896`）：`jvm-exit-on-fatal-error` が off なら `terminate()`。
  - 起動の失敗（`:1107-1111`）：`terminate()`。
  - CoordinatedShutdown の最後の phase（`CoordinatedShutdown.scala:238-283`）：`system.finalTerminate()`。

**間（通常のアクターの終了）**

- `guardian.stop()` は `/user` に `Terminate` を送る。`/user` の `FaultHandling.terminate()`（`dungeon/FaultHandling.scala:180-211`）は、子を止めて、子がいなくなるまで待つ。そのあと `finishTerminate()`（`:247-280`）が `postStop` を呼び、親と watcher に `DeathWatchNotification` を送る。
- `/system` の `SystemGuardian`（`ActorRefProvider.scala:338-380`）は、`Terminated(guardian)` を受けると終了フックに `TerminationHook` を送る。フックがすべて答えると、自分を止める。
- root の `Guardian` は `Terminated` を受けると自分を止める（`:322-328`）。root の親は「bubble walker」で、`DeathWatchNotification` を受けると `stop()` する（`:450-490`）。

**完了（1つ）**

- bubble walker の `stop()` が `terminationPromise` を完了させる（`:464-468`）。guardian が失敗したときは、`causeOfTermination.tryFailure(ex)` で失敗として完了する（`:482-489`）。
- `TerminationCallbacks`（`ActorSystem.scala:1335-1363`）は、この完了を受けて callback を逆順に走らせる。`whenTerminated` が完了するのは、その後である。

**ActorCell の流れ**

- 実行中のアクターが受け取った `Terminate` は system message として mailbox に積まれ、今の受信が戻ってから処理される（`dispatch/Mailbox.scala:285-290`）。
- そのため、どの文脈から `terminate()` を呼んでも、呼んだ受信や callback の途中で系が終わりきることはない。

## 3. 今の fraktor の終了の入口

入口には4つの種類がある。bug は1種類目だけでなく、残りの3種類からも出ている。

### 3.1 終了を求める口（requester）

| 口 | 場所 | していること |
|---|---|---|
| `ActorSystem::terminate` | `crates/fraktor-actor-kernel/src/kernel/actor_system/actor_system_value.rs:977` | `Executor::lend` の中で `terminate_system` を呼ぶ。run の外ならその場で最後まで止める |
| `ActorSystem::close`（blocking-api） | `actor_system_value.rs:1064` | `terminate()` のあと、`WaitDeadline` で `run_one` を回す（#849） |
| `Drop for ActorSystem` | `actor_system_value.rs:1078` | `terminate()`。巻き戻しの後に `try_lend` でもう一度駆動する |
| 起動の失敗 | `actor_system_value.rs:311`、`:551` | `terminate()` |
| 非同期の駆動 | `actor_system/async_drive.rs:119` | `shutdown_requested` を見て `system.terminate()` |
| バンドルの `shutdown` と `Drop` | `crates/fraktor-actor/src/adaptor.rs:57`、`:64` | `request_shutdown()` で、上の非同期の駆動へ回す |
| testkit | `crates/fraktor-testkit/src/test_kit/test_kit_value.rs:299`、`fraktorspec/fraktor_spec.rs:441` | `terminate()` |
| guardian の停止・失敗 | `executor/executor_value.rs:3564`（`stop_guardian`）、`:3484`（`stop_user_guardian`）、`:3577`（`stop_system_guardian`） | `/user` の子を止める。止め終えたら `reserve_termination`（`:3478`、呼び元は `:3498`・`:3525`） |
| `/system` のフックが終わった | `executor_value.rs:3967`（`maybe_finish_system_guardian`） | `terminate_system` |
| 予約の消費 | `executor_value.rs:7059`（`run_reserved_termination`）。呼び元は `settle_after_run`（`:7054`）、`with_permit`（`:9388`）、`drive_termination_callbacks` の末尾（`:6445`） | `terminate_system` か `finish_fatal_termination` |
| 致命の経路 | `mark_fatal`（`:7817`、`FatalOnUnwind` の `Drop` `:9630`）、`request_fatal_termination`（`:7839`、呼び元 `:9360`・`:9391`）、`finish_fatal_termination`（`:7865`）、`with_permit` 冒頭の `fatal` 判定（`:9385`） | フックか `terminate_system`。だめなら `stop_all` |
| CoordinatedShutdown | `actor_system/coordinated_shutdown/coordinated_shutdown_value.rs:160` | 系とつながっていない（#1261 で open）。`terminate()` は CoordinatedShutdown を通らず、最後の phase も系を止めない |

`terminate_system`（`:7424`）は、求めを受けたときに、その場で次のどれかを選ぶ。

- 予約に回す：`in_run_depth > 0 || driving_termination_callbacks`（`:7432`。#820 と #841 で足した）
- 何もしない：`terminating_system`
- その場で最後まで止める

### 3.2 `terminate_system` の中だけにある駆動（pump）

- `drive_branch`（`:7588`）：枝の止まりを、`manual` の仕事を回しながら見張る。仕事が無い回が4回続くと抜ける（`idle_rounds >= 4`）。#708 の「実行中のアクターを止めきれずに空回りの上限で抜ける」は、ここで起きた。
- `deliver_pending_notices`（`:7613`）：同じ上限で、通知の配達を回す。
- `drive_termination_hooks`（`:3921`）：仕事が無いと戻り、phase を `Terminating` のまま残す（#849 の 2）。

この3つは、通常の駆動（`run_one`・`run_until_idle`）とは別の、終了だけのための駆動である。

### 3.3 後片付け（finisher）

`stop_all`（`:7650`）の呼び元は3か所ある。3 は2つの関数から呼ばれる。

1. `finish_system_guardian`（`:3956`）
2. `terminate_system` の `SystemFirst` の枝（`:7486`）
3. `stop_all_marking_fatal_on_unwind`（`:7644`）。呼び元は `with_permit`（`:9386`）と `finish_fatal_termination`（`:7885`）

巻き戻しを受ける guard は、呼び元ごとに違う。1 と 2 は `terminate_system` の `FatalOnUnwind`（`:7448`）に入る。3 は `catch_unwind` と `mark_fatal` で受ける（#983 で足した）。

### 3.4 完了を公開する口（publisher）

- `complete_termination`（`:7796`）。呼び元は `stop_all` の末尾（`:7760`）と `CompleteOnUnwind`（`:9601`）。
- `with_permit` の `FinishOnDrop`（`:9640-9650`）。`pending_termination_completion` が立っていれば、permit を返した後に完了させる。

### 3.5 終了を表す状態

終了の状態は、`ExecutorState` の 17 個の欄と、`SharedTables` の 2 つの atomic に散っている。

- `ExecutorState`（`:1008-1075`）：`terminating_system`、`termination_reserved`、`in_run_depth`、`driving_termination_callbacks`、`fatal_delivery`（4値、`:1099`）、`user_guardian_stopping`、`user_guardian_told`、`user_guardian_down`、`system_guardian_stopping`、`system_guardian_told`、`system_guardian_phase`（3値、`:668`）、`system_guardian_down`、`root_guardian_told`、`root_guardian_down`、`termination_order`、`pending_termination_completion`、`boundary_close_attempted`
- `SharedTables`（`:1267-1268`）：`routes_closed`、`fatal`

組み合わせのほとんどは意味を持たない。たとえば `terminating_system && termination_reserved`、`fatal && fatal_delivery == Idle`。#983 は、`stop_all` が冒頭で `fatal` を戻したあとに巻き戻り、どの欄も「終わりかけ」を表さなくなった状態だった。

## 4. 根：同じ「系の終了」を、2本の道が別々に進める

fraktor には、もう原典の形に近い道がある。guardian の停止の道で、次のように進む。

1. `stop_user_guardian` が子を止める。
2. 子の終了の通知を処理するたびに `check_guardian_branch_progress`（`:3511`。呼び元は `:5409`・`:5890`・`:6568`）が呼ばれ、`/user` が空になったら予約する。
3. 最外の run の終わりで、予約を消費する。

これは通知で進む道で、受信の中から始まっても、受信が戻ってから進む。ただし、今この道が通知で進めるのは、`/user` の段と、`/system` か root が失敗したときの最初の `/system` の段（`system_ready`）だけである。次の4つの限りがある。

- `check_guardian_branch_progress` は、`terminating_system` が立っている間は何もせずに戻る（`:3515-3517`）。
- 進む条件は `/user` にセルを持つ子が残っていないこと（`has_cell_children`）で、関数参照・待ちの関数参照・`ref_parents` を見る `branch_complete` ではない。
- `stop_user_guardian` が止めるのはトップレベルのアクター（`top_level_actors()`）だけである。関数参照・待ちの関数参照の停止は `stop_branch`（`:7520`）にしかない。
- フックの後の `/system` の段と root の段には、通知で進む道が無い。予約を消費した `terminate_system` が同期で押し切る。

一方、`ActorSystem::terminate` はこの道を通らない。`terminate_system` が、呼んだ文脈の中で次のすべてを同期で行う。

- 枝の停止（3.2 の pump）
- フックの待ち
- `stop_all`
- 完了の公開

つまり、同じ終了に「通知で進む道」と「呼んだ文脈で押し切る道」が並んでいる。後者がどの文脈から入っても安全であるように、文脈ごとの例外を後から足してきた。

| bug | 押し切る道に入ってきた文脈 | 足した例外 |
|---|---|---|
| #708 | 受信の中 | `in_run_depth > 0` |
| #836 | 終了 callback の中 | `driving_termination_callbacks` |
| #707 | callback が `/user` を止めた | `settle_after_run` を callback の駆動の末尾でも呼ぶ |
| #983 | 致命の経路 | `stop_all` の巻き戻しの guard |
| #737 | 入れ子の permit・別の系・終了の最中 | 4つの場合 |

型 3 の本体は、この「文脈ごとに例外を足す」ことの繰り返しである。

## 5. まとめた形

### 5.1 3つの規則

1. **始める口は1つだけ。** `begin_termination(cause)` は、記録して guardian に止まれと送るだけにする。駆動しない。利用者のコードを呼ばない。後片付けをしない。完了させない。冪等にする。どの文脈から呼んでもよい。原典の `finalTerminate()` に当たる。
2. **進めるのは通常の駆動だけ。** 終了は、ほかのメッセージと同じく `run_one`・`run_until_idle`・`drive_async` が回す通知で進む。3.2 の終了だけの pump は消す。
3. **終える口は1つだけ。** `stop_all` を呼ぶのは `finish_termination` だけにする。`finish_termination` は、root の枝が止まり終えた通知（原典の bubble walker の `stop()`）と、致命の経路の後片付けのどちらからも、同じ guard の下で、「区切り」（最外の run の外で、callback を駆動していないとき）にだけ走る。

### 5.2 型

案の段階のシグネチャで、名前は仮のものである。

```rust
// crates/fraktor-actor-kernel/src/kernel/executor/system_lifecycle.rs（新規、Apache-2.0）

/// 系の終了の状態。3.5 の欄を、意味を持つ組み合わせだけにまとめる。
pub(crate) enum SystemLifecycle {
  Running,
  Ending(Ending),
  /// 経路は閉じた。完了は ReservationTracker に預けた。
  Closed,
}

pub(crate) struct Ending {
  cause: EndCause,
  order: TerminationOrder,   // 既存の UserFirst / SystemFirst
  stage: EndStage,
}

pub(crate) enum EndCause {
  /// terminate()・close()・Drop・起動の失敗・CoordinatedShutdown の最後の phase
  Requested,
  /// /user・/system・root の停止か失敗（失敗なら whenTerminated が Err）
  Guardian(Option<TerminationFailure>),
  /// 捕まえられなかった配送の panic。利用者のコードを再び走らせない（#480 の安全側の差）
  Fatal,
}

pub(crate) enum EndStage {
  StoppingFirst,   // order の最初の枝
  AwaitingHooks,   // /system の終了フック（原典の SystemGuardian.terminating）
  StoppingSecond,
  StoppingRoot,
  Finishing,       // root が止まり終えた。区切りで finish_termination を待つ
}

/// 「区切り」の証。最外の permit の work が戻った後でだけ作れる。
/// gated_executor.rs に置き、HolderRecord を消費する口からしか作らない。
pub(crate) struct SettlePoint<'a> { _gate: &'a GatedExecutor }

impl SharedTables {
  /// 唯一の始める口。Running なら Ending に移し、order の最初の guardian に止まれと送る。
  /// それ以外では、原因をより強いものに上げるだけにする（Requested < Guardian < Fatal）。
  pub(crate) fn begin_termination(&self, cause: EndCause);

  /// 唯一の終える口。stage が Finishing のときだけ動き、stop_all を1つの guard の下で走らせる。
  fn finish_termination(&self, _at: SettlePoint<'_>);
}
```

**区切りは1か所にする。** 区切りは `with_permit`（`:9375`）の後半、`work` が戻った後の1か所だけにする。今は区切りが3か所に散っている。

- `with_permit` の冒頭（`:9388`）
- 最外の run の終わりの `settle_after_run`（`:7054`）
- callback の駆動の末尾（`:6445`、`in_run_depth == 0` のとき）

受信も、関数参照の終了 callback（`WeakActorSystem::on_termination`）も、すべて `work` の中で走る。そのため `work` が戻った時点では、この系の利用者のコードはスタックに残っていない。この1か所に寄せれば、`in_run_depth` と `driving_termination_callbacks` を区切りの判定に使う必要がなくなる。どちらも #820・#841 で足した例外である。使い回した permit（`with_reused_permit`、`:9356`）は最外でないので、区切りを作らない。

**型だけでは足りない。** `executor_value.rs` は1つのモジュールなので、`SettlePoint` の作り方をモジュールの私有にしても、同じファイルの中のコードは止められない。そこで次の2つを組み合わせる。

- `SettlePoint` を `gated_executor.rs` に置く。作る口は `HolderRecord`（`gated_executor.rs:106` の `record_holder` が返す）を消費する1つだけにする。`executor_value.rs` からは作れない。
- `finish_termination` の呼び元が1か所であることを、検査（syn-check の規則か試験）で固定する（§8.3）。

この2つで、受信の中や callback の中から系を終えるコードは書きにくくなり、書けば検査で落ちる。#708・#836・#707 は、この同じ1つの理由で起き得なくなる。

### 5.3 各入口の行き先

| 今の口 | まとめた後 |
|---|---|
| `ActorSystem::terminate` | `lend(begin_termination(Requested))` だけ。原典どおり始めるだけで、回しきらない（D1）。区切りは `finish_termination` が要るときだけ走り、仕事を回すのは呼んだ側の駆動（`run_one`・`run_until_idle`・`close`・`drive_async`）である |
| `close` | `terminate()` と同じ始め方をして、今と同じく `WaitDeadline` で `run_one` を回す |
| `Drop` | `begin_termination(Requested)` のあと、終わるまで駆動する（`close` と同じく wait の上限つき）。D1 で `terminate()` が始めるだけになるので、区切りを1回作るだけでは何も止まらない。testkit の `shutdown`・`terminate` も同じく終わるまで駆動する。上限は S4 の前に決める |
| 起動の失敗・testkit | `terminate()` のまま（中身が変わる） |
| `drive_async` | `begin_termination(Requested)` を呼び、駆動は今の turn のまま |
| guardian の停止・失敗 | `stop_guardian` を `begin_termination(Guardian(..))` に替える。`reserve_termination` と `termination_reserved` は消す |
| `maybe_finish_system_guardian` | 消す。フックの最後の答えで、stage を `AwaitingHooks` から `StoppingSecond` に移す（原典の `stopWhenAllTerminationHooksDone`） |
| 致命の経路 | `mark_fatal` を `begin_termination(Fatal)` にする。`request_fatal_termination` のフックの呼び出し（`exit_on_fatal_error`）は、始める前の方針として残す |
| CoordinatedShutdown（#1261） | `run-by-actor-system-terminate` が on なら、`terminate()` は `CoordinatedShutdown::run(ActorSystemTerminateReason)` を呼ぶ。最後の phase のタスクが `begin_termination(Requested)` を呼ぶ。新しい口は増えない |

### 5.4 枝の止まりを、見張るのでなく通知で知る

`drive_branch` は、枝が空になるまで仕事を回して見張っていた。これをやめ、枝の止まりは通知の処理の中で判定する。実行中のアクターのセルが外にあっても、そのアクターの `Terminate` は受信が戻ってから処理され、その通知で stage が進む。そのため「4回空回りしたら抜ける」上限は要らない。

§4 の限りのとおり、今の通知の道でこれを全部受けることはできない。次の4つは新しく作る仕事である。

1. **止める側と見張る側を分ける。** `stop_branch`（`:7520`）は、枝の下のアクター・関数参照・待ちの関数参照に止まれと送るだけの関数として残す。stage が `StoppingFirst`・`StoppingSecond`・`StoppingRoot` に入るときに1回呼ぶ。関数参照を止めるのは今と同じ `stop_function_refs_of` で、原典の `finishTerminate` の `stopFunctionRefs`（`dungeon/FaultHandling.scala:247-280`）に当たる。
2. **判定を3つの枝にそろえる。** `check_guardian_branch_progress` を、`/user`・`/system`・root のどれについても `branch_complete` で判定する形に広げる。今の `has_cell_children` では、関数参照の残りを見落とす。
3. **早く戻る判定を消す。** `terminating_system` の間に何もせずに戻る判定（`:3515-3517`）は、`SystemLifecycle` に置き換わるので消す。
4. **新しい段を作る。** フックの後の `/system` の段と root の段は、今は同期で押し切っている。これを通知で進める段として新しく作る。root が止まり終えたら stage を `Finishing` にする。原典の bubble walker の `stop()` に当たる。

## 6. 移す順

各段は、それぞれ検査で確かめられる状態で終わる。段ごとに PR を分け、前の段が main に入ってから次へ進む。

| 段 | 中身 | 安全網（既存のもの） | 消える bug の action |
|---|---|---|---|
| S0 | 原典 `ActorSystemSpec` の終了のケースを、原典どおり終わりを待つ形にする。終了のケース（6〜10・14・15・18）はもう `crates/fraktor-actor/tests/actor_system_spec.rs` にあり、台帳では部分引き継ぎの規則で deferred として数えていない（`ledger/nodes.yaml` の `tests_not_counted`）。ケース 6・8 は `terminate()` の直後に終わりを読み、7・10 は wait driver を付けずに待っていたので、待つ形に直す（#1440、PR #1442）。ケース 13 は #732 で #256 待ち | CI | ― |
| S1 | 3.5 の欄のうち、状態表のロックの下にある終了の欄（`terminating_system`・`termination_reserved`・`fatal_delivery`・guardian の `*_stopping`・`*_told`・`*_down`・`system_guardian_phase`・`termination_order`・`pending_termination_completion`・`boundary_close_attempted`）を、自分のファイルの `SystemLifecycle` 構造体に移す。欄は私有にし、移す前の閉包の中身をそのままメソッドにする。1つの列挙型にはまだしない（`terminating_system` は「押し切りがスタックにいる」ことを表し、終わりかけかどうかとは別なので、今は1つの列挙型で同じ振る舞いを示せない）。`in_run_depth`・`driving_termination_callbacks`（S2・S4 で消す実行の文脈）と、ロックの外で読む atomic の `fatal`・`routes_closed` は動かさない。振る舞いは変えない | `system_termination.qnt`、`terminate_from_receive.qnt`、`termination_callback_end.qnt`、`fatal_delivery.qnt`、`fatal_delivery_contexts.qnt`、`fatal_stop_unwind.qnt`、`actor_system_close.qnt`、`boundary_close.qnt` の MBT 再生と、S0 の試験。`pub_api_diff.py` の差が無いこと | ― |
| S2 | `stop_all` を私有にし、呼び元を `finish_termination` の1つにする。巻き戻しの受けは `finish_termination` の1つ（捕まえてから `mark_fatal`）にまとめる。呼び元が1つであることを試験で固定する。終わる時機は変えない。`finish_termination` を区切り（`with_permit` の後半）へ移すのは S4 にする。今の押し切りの中で終わりを区切りまで延ばすと、`run_until_idle` などの駆動の輪が、`manual` が閉じないまま仕事を回し続けるため | `fatal_stop_unwind.qnt`（#983 の bug の action を、そのまま負の対照に使う）、kernel の単体試験と MBT（`tools/kernel-source-tests`） | 致命の経路だけ guard が無い形 |
| S3 | `begin_termination` を入れる。guardian の停止と予約（`reserve_termination`、`termination_reserved`）をそこへ移す。§5.4 の新しい仕事（止める側と見張る側の分離、3つの枝の `branch_complete` の判定、フックの後の `/system` の段と root の段）を作る | `system_termination.qnt`、`child_terminated_siblings.qnt` | ― |
| S4 | `terminate_system` の同期の押し切り（`drive_branch`、`deliver_pending_notices`、`drive_termination_hooks`）を消し、`ActorSystem::terminate` を `begin_termination` に替える。`in_run_depth > 0 \|\| driving_termination_callbacks` の例外も消す。`finish_termination` を区切り（`with_permit` の後半、`SettlePoint`）へ移す（S2 から移した） | `terminate_from_receive.qnt`（#708 の `reenterTerminateBugAtOnce`）、`termination_callback_end.qnt`（#836 の `terminateBugEnds`）、`actor_system_close.qnt`、`tokio_tick_shutdown.qnt` | 受信と callback の中で「その場で終える」action（区切りの外の finish は、書けば §8.3 の検査で落ちる） |
| S5 | 致命の経路を `begin_termination(Fatal)` にまとめる。`finish_fatal_termination` と `FatalDelivery` の `ShutdownRequested` を消す。使い回した permit の境で panic に気づく仕組み（`with_reused_permit`）は残す | `fatal_delivery.qnt`、`fatal_delivery_contexts.qnt`（#737 の4つの場合） | 場合 3 の「終了の最中は始めない」 |
| S6 | CoordinatedShutdown を `terminate()` につなぐ部分は、#1261（PR #1456、9a95dd9b5）が main に入れた。`terminate()` は `run-by-actor-system-terminate` が on なら CoordinatedShutdown を回し、最後の phase が `final_terminate` を呼ぶ。`ActorSystem::final_terminate` と `WeakActorSystem::final_terminate` の2つが原典の `finalTerminate` に当たる。S4 でこの2つを `begin_termination` に向ける。S6 では、CoordinatedShutdown の phase の駆動と `begin_termination` の順を `coordinated_shutdown_system.qnt` で確かめる（D4） | `coordinated_shutdown_tasks.qnt`、`coordinated_shutdown_system.qnt`、原典 `CoordinatedShutdownSpec` | ― |
| S7 | 新しい Quint 仕様 `system_lifecycle.qnt` を1つ書く。始める口・通知・区切り・終える口を action にし、「`Closed` の前に callback の区間が開いていない」「`finish` は区切りでだけ取れる」を不変条件にする。作り直しで書けなくなる bug の action（`reenterTerminateBugAtOnce`・`terminateBugEnds` など）は、負の対照としてここに移す。`terminate_from_receive.qnt`・`termination_callback_end.qnt` とその MBT は、この仕様とその MBT に入れ替える（.qnt と MBT は 1:1 のまま。D3） | 新しい MBT と、壊した版を退ける負の対照 | ― |

この順にする理由は2つある。

- S1 の置き換えは振る舞いを変えないので、既存の MBT がそのまま安全網になる。
- S2 で終える口を先に1つにしておくと、S4 で押し切りの道を消すときに、`stop_all` の呼び元を数え直さなくてよい。

## 7. 過去の bug ごとの見立て

「消える」は、直しのときに足した guard が、この形では要らなくなる（消す）ことをいう。「残る」は、guard を残すか、別の型で受ける必要があることをいう。

| bug | 直し（main の commit） | 直しで足した guard | この形で | 根拠 |
|---|---|---|---|---|
| #708 | bcf05a41e（#820） | `terminate_system` の `in_run_depth > 0` で予約に回す | **消える** | 始める口は記録だけで、終える口は `SettlePoint` が要る。受信の中では `SettlePoint` を作れない。呼んだアクターの `Terminate` は受信の後に処理され、`postStop` も走る（原典 `Mailbox.scala:285-290`） |
| #836 | 85912e414（#841） | `driving_termination_callbacks` で予約に回す | **消える** | 同じ理由。関数参照の終了 callback は `with_permit` の `work` の中で走るので、区切り（`work` が戻った後）では callback はスタックに無い。`driving_termination_callbacks` を区切りの判定に使わなくなる |
| #707 | 8e0312288（#821） | callback の駆動の末尾で `settle_after_run`（`:6445`）。`stop_all` は通常の終了ではキューを捨てない | **消える** | 区切りを `with_permit` の後半の1か所に寄せるので、callback の駆動の末尾の `settle_after_run` は消す。完了を公開するのは `finish_termination` だけで、区切りでしか走らない。`Finishing` に入る条件に「callback のキューが空」を入れるので、待たせた通知を捨てる形も無くなる。#708・#836 と同じ1つの理由である |
| #983 | 217757790（#1297） | `stop_all_marking_fatal_on_unwind` | **1か所に寄る** | guard は消えない。`stop_all` の呼び元が1つになるので、guard も1つにまとまる。「ある道にだけ guard が無い」形は書けなくなる。`fatal_stop_unwind.qnt` の bug の action は S2 の負の対照に使う |
| #737 | 2f65c911a（#833）。差は d89b284f0（#738）で生まれた | 場合 1・2：使い回した permit の境（`with_reused_permit`、`:9356`）で `request_fatal_termination` を呼ぶ。場合 3：終了の最中・予約の間・フック待ちの間も `fatal_delivery` の印を立てる | **場合 3 は消える。場合 1・2・4 は残る** | 場合 3 は、終了の状態がいくつもの欄に散り、「終了の最中」に印を立てない例外があったことが根である（`docs/design/issue-737-fatal-delivery.md`）。`begin_termination(Fatal)` は記録と原因の格上げだけなので、どの段からでも同じに呼べる。場合 1・2 は、抜けた panic にどこで気づくかの問題で、入口を1つにしても変わらない。`with_reused_permit` の受けは残す。場合 4 は環境の違いで、`docs/pekko-differences.md:86` の行のまま |
| #1142 | a95ae9031（#1152） | 駆動 Future の `Drop` を、spawner の切り離した drop に回す | **残る** | 根は、利用者の callback を誰のスレッドで走らせるかにある。始める口が駆動しなくなるので、`Drop` で走るのは区切り1回だけになる。それでも、同期の `Drop` は今と同じく callback を走らせる。切り離した drop は残す |
| #849 | c3dcb309e（#920） | `close` が待つ間に駆動する | **残る（駆動の問題）** | 終了だけの pump（`drive_termination_hooks`）が消えるので、「フックが後から答えると誰も駆動しない」形は無くなる。ただし `close` が駆動することは、この形でも要る。報告の §1 は、#849 を「計画どおり直したので対策の対象にしない」としながら、型 3 の根拠にも数えている。食い違いとしてここに記す |
| #705 | 41765f889（#745） | `stop_all` で ScatterGather の返信待ちを閉じ、watcher に知らせる | **残る（型 4）** | 一時的な返信アドレスの止め方の問題で、`stop_all` の中の個別の処理が残る。原典の `PromiseActorRef.stop()`（`pattern/AskSupport.scala:654-678`）に当たる1つの止め方に寄せるのは、型 4（中身1つと、委ねるだけの入口）の仕事である |
| #772 | df72d2ff9（#780） | 返信アドレスを閉じるとき `Stopped` で失敗させる | **残る（型 4）** | 同上 |
| #775 | 4f86d06b9（#807） | 公開の `stop` を返信アドレスに届ける | **残る（型 4）** | 同上。系の終了の道と公開の `stop` の道が、同じ止め方を呼ぶようにするのは型 4 の案 |
| #709 | ce577ee75（#746） | 子の終了フックに `children_of()` を渡す | **残る（関係が薄い）** | 子の一覧の作り方の問題で、終了の入口とは関係が薄い。この形では、`stop_all` の中で表を消すのが `Finishing` の後だけになる。そのため、終了の途中で一覧から子が抜ける形は減る。効き目は間接的である |

まとめると、型 3 の 11 件のうち、この形で guard ごと要らなくなるのは #707・#708・#836 の 3 件と #737 の場合 3 である。3 件は「区切りを `with_permit` の後半の1か所にする」という同じ理由で消える。#983 は guard が1か所に寄る。残りは次の3つで受ける。

- 型 4 の案（返信アドレスの止め方を1つにする）：#705・#772・#775
- 駆動の受け持ち：#1142・#849
- この形の外：#709、#737 の場合 1・2・4

## 8. 手間とリスク

### 8.1 手間（見積もり。測っていない）

- 製品のコード：`executor_value.rs`（9672 行）のうち、終了にかかわる約 600 行（`:3478-3600`、`:3901-3980`、`:6385-6450`、`:7040-7080`、`:7410-7900`、`:9340-9650`）を書き換える。新しいファイルは `system_lifecycle.rs` の1つで、`gated_executor.rs` に `SettlePoint` を足す。
- 新しく作る仕事：§5.4 の4つ。とくに、フックの後の `/system` の段と root の段を通知で進める道は、今は無い。今ある道を付け替えるだけでは済まないので、S3 がいちばん大きくなる見込みである。
- 試験：`.terminate()` を呼ぶ試験は 149 ファイル・736 か所ある（`grep`、main `1c05eca02`）。そのうち直後の3行で `is_terminated()` か `is_completed()` を確かめるものは 38 か所ある。D1 で `terminate()` を始めるだけにするので、この 38 か所は `when_terminated()` の完了を待つ形（駆動しながら待つ）に直す。S4 の PR に入れる。
- Quint：S7 の新しい仕様1つと、S1〜S5 の既存の再生の手直し。
- PR：S0〜S7 の 8 本。S1・S3・S4 が大きい。
- kernel の単体試験は、kernel の crate では流れない（`[lib] test = false`）。`tools/kernel-source-tests` が kernel のソースを組んで流す（CI の kernel-no-std の job と quint-connect MBT の step）。`scripts/check_pr.sh` はこれを流さないので、各段で手元でも流す。
- 38 か所は下限である。`terminate()` の後で `post_stop` や `Terminated` の副作用を見る試験は、この grep に入っていない。S3 の後に、手元で `terminate()` を始めるだけにした版を流して、実際に直す数を測る。

### 8.2 リスク

1. **誰が回すか（いちばん大きい）。** 原典には dispatcher のスレッドがあるので、`terminate()` が始めるだけでも終了は進む。fraktor の manual の実行器には、呼んだ側のほかに回す者がいない。D1 で、`terminate()` は原典どおり始めるだけにし、回すのは各 driver（`close`・`Drop`・`drive_async`・testkit・利用者の `run_one`）の受け持ちとした。区切りで回しきる案は、原典より強い保証（呼び出しが戻った時点で終わっている）になるので採らない。呼んだ側が回す必要があることは、no_std の `close()`（#730、`docs/pekko-differences.md:87`）と同じ「環境の違い」として `docs/pekko-differences.md` に行を足す（S4 の PR）。
2. **致命の終わり方は2つ目の様式として残る。** `Fatal` は、利用者のコードを再び走らせない（`docs/pekko-differences.md:141`、#480）。そのため `finish_termination` の中で、`Fatal` のときは callback を捨てる分岐が残る。分岐は1か所にまとまるが、消えるわけではない。
3. **`SystemFirst` の順。** `/system` か root の失敗では、`/system` を先に止める。今は `terminate_system` の中に別の枝として書かれている（`:7459-7490`）。stage の進め方で表せるかを、S3 の前に `system_termination.qnt` で確かめる。
4. **`drive_branch` の空回りの上限をやめた後の止まり。** 通知が来ないまま止まる道（セルが外に出たまま戻らない、など）があると、今は上限で抜けて `stop_all` に進んでいたのが、`Ending` のまま止まる。原典も、止まらないアクターがいれば終わらない。今の振る舞いとは差が出るので、S4 の PR で試験に書く。
5. **CoordinatedShutdown をつなぐと順が変わる。** 原典の既定（`run-by-actor-system-terminate = on`）に合わせると、`terminate()` が phase を回してから系を止めるようになる。phase のタスクは非同期なので、`terminate()` が始めるだけ（D1）であることとは合う。順の変化は S6 の PR で確かめる。

### 8.3 型 3 の検査として残すもの

構造でまとめた後は、次の2つで後戻りを止める。

- `finish_termination`（`stop_all` の唯一の呼び元）と `SettlePoint` を作る口の呼び元の数を、syn-check の規則か試験で固定する（案）。`executor_value.rs` は1つのモジュールなので、型だけでは同じファイルの中の呼び出しを止められない（§5.2）。
- S7 の `system_lifecycle.qnt` の負の対照で、「区切りの外で終える」action を退ける。

## 9. 決めたこと（元帥 msg_93f62a917add）

- **D1：`terminate()` は原典どおり「始めるだけ」。** 区切りで回しきる案は、原典より強い保証になるので採らない。直後に完了を確かめている試験の 38 か所は、`when_terminated()` を待つ形に直す。manual の実行器で呼んだ側が回す必要があることは、no_std の `close()`（#730）と同じ「環境の違い」として `docs/pekko-differences.md` に書く。
- **D1 の補足（オーナー、元帥 msg_7542c66cf3d8）：同期の補助は拡張として足してよい。** `terminate()` は始めるだけ（既定は原典どおり）のまま、同期で終わりまで回したい利用者や試験のために、別名の補助（終了を始めて、終わるまで回しきるもの）を足してよい。38 か所の試験を直すときに、補助を使うか `when_terminated()` を待つかは S4 で選ぶ。補助を足す PR の本文には、既定の振る舞いが原典と同じことと、補助を使わない利用者から見て何も変わらないことの根拠を書く。
- **D2：S0 から始めて S1 へ進む。** 型 4（返信アドレスの止め方を1つにする）の設計は待たずに、別の文書として出す。
- **D3：作り直しで書けなくなる bug の action は、負の対照として `system_lifecycle.qnt` に移す。** .qnt と MBT は 1:1 のまま入れ替える。
- **D4：S6 は #1261 のマージ後に別の PR で行う。**
