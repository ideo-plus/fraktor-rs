# 返信アドレスの止め方を1つにする（項目2226 の型 4、構造の案）

> **状態：未承認の案。** 元帥の決め（msg_93f62a917add）の D2 で、型 3 の設計（`docs/design/item-2226-single-termination-entry.md`）を待たずに別に出すことになった。D1〜D3 は元帥が決めた（msg_485ef994c752、§7）。作り直しはオーナーの承認待ちで、R0（原典の Spec を先に移す）だけを進める。この文書は設計だけで、製品のコードは変えない。行番号はすべて main `a7cf9ae30` のもの。

## 1. 目的と範囲

pstack:correct の結果（`correct-report-20261206.md` の §1）は、型 4「同じ操作の入口が複数あり、直しが1つにしか入らない」に 9 件の bug を数えた。そのうちこの文書が扱うのは、一時的な返信アドレス（原典の `PromiseActorRef`）の終わり方である。根拠の bug は次の3件。

- #705：系の終了で、ScatterGather の返信待ちアドレスの watcher に知らせずに捨てる。
- #772：ScatterGather の問い合わせを閉じるときに、asker へ `ActorKilledException("Stopped")` を返さない。
- #775：`ActorSystem::stop` と `ActorContext::stop` が、ask と ScatterGather の返信アドレスに届かない。

3件とも直してある。ただ、直しは毎回、入口の1つにだけ入った。#772 は `Terminate` の道と系の終了の道を直したが、公開の `stop` の道は #775 として残った。#705 は系の終了の道だけを直した。

型 4 のほかの bug（#1167→#1186、#1205→#1291・#1292、#1222→#1230、#1166→#1192、#1176→#1211）は、生成・子の順・testkit・scheduler の入口の問題で、返信アドレスとは中身が違う。この文書では扱わず、§8 で触れるだけにする。

## 2. 原典 v2.0.0 の形：終わり方は `stop()` の1つ

原典の一時的な返信アドレスは `PromiseActorRef`（`pattern/AskSupport.scala:514-704`）の1種類だけである。ScatterGather も、この `ask` で返事を集める。

終わり方は、どの入口から来ても `stop()`（`:654-678`）の1つに集まる。

| 入口 | 原典の流れ |
|---|---|
| 返事が届く | `!`（`:615-630`）が `result.tryComplete` を呼ぶ。`PromiseActorRef.apply` が付けた `result.future.onComplete`（`:742-745`）が `a.stop()` を呼ぶ |
| 期限が切れる | scheduler の `scheduleOnce`（`:727-741`）が `result.tryComplete(Failure(AskTimeoutException))` を呼ぶ。同じ `onComplete` が `stop()` を呼ぶ |
| 外から止める | `ActorSystem.stop`（`ActorSystem.scala:970-979`）と `ActorCell.stop`（`dungeon/Children.scala:132-145`）が `InternalActorRef.stop()` を呼ぶ。これが `PromiseActorRef.stop()` である |
| 止まった後の `Watch` | `sendSystemMessage`（`:632-646`）で `addWatcher` が偽を返すと、その場で `DeathWatchNotification` を返す |

`stop()` は次の2つを、この順で1度だけ行う。

1. `result.tryComplete(ActorStopResult)`：まだ終わっていなければ、`Failure(ActorKilledException("Stopped"))`（`:711`）で終える。
2. `clearWatchers()`：watcher ごとに `DeathWatchNotification` を送る。

返事と期限切れも `onComplete` から `stop()` を通るので、watcher への知らせは常に `stop()` が送る。原典には、「完了させる道」と「watcher に知らせる道」が別々にある場所は無い。

系の終了のときに一時的な返信アドレスを止める道は、原典には無い。`PromiseActorRef` の親は `tempContainer`（`ActorRefProvider.scala:608`、`AskSupport.scala:585`）で、これは `VirtualPathContainer`（`ActorRef.scala:735` 以降）である。子を表に持つだけで、終了で子を止める処理を持たない。止まるのは、期限が切れるか、返事が届くか、外から `stop()` されたときである。fraktor の系の終了で閉じる振る舞い（#705）は、原典に無い足し算である（§7 の D1）。

## 3. 今の fraktor の入口

一時的な返信アドレスは2種類ある。中身（返事の置き場・watcher の一覧・止める処理）を、それぞれが別に持っている。

### 3.1 ask の返信アドレス（`crates/fraktor-actor-kernel/src/kernel/pattern/ask_protocol.rs`）

| 入口 | 場所 | 終わり方 |
|---|---|---|
| 返事が届く | `start_ask_with` の handler（`:510`）から `complete_ask`（`:342`） | `AskState::complete`（`:308`）が `close_watchers`（`:232`）を呼ぶ |
| 期限が切れる | 待つ側と `complete`・`pipe`・`Watch` の中で呼ぶ `expire_if_due`（`:241`）。watcher がいれば `schedule_watch_timeout`（`:380`） | `expire_if_due` が `close_watchers` を呼ぶ |
| 外から止める（`Terminate`） | `system_route` の `SystemMessage::Terminate`（`:546-548`）。`SharedTables::stop`（`executor/executor_value.rs:5677-5680`）が送る（#775） | `complete_ask` に `Status::failure(ActorKilledException("Stopped"))` を渡す |
| 止まった後の `Watch` | `system_route` の `Watch`（`:517-541`） | `add_watcher` が真なら `notify_ask_watcher` |
| 系の終了 | （無い） | 止めない |

### 3.2 ScatterGather の返信アドレス（`crates/fraktor-actor-kernel/src/kernel/routing/scatter_gather_reply.rs`）

| 入口 | 場所 | 終わり方 |
|---|---|---|
| 返事が届く | `ShardBoundary::post`（`:202-215`）から `finish`（`:190-199`） | `PendingReply::complete`（`:98`） |
| 期限が切れる | 系のタイマー（`executor_value.rs:2870`、`:2910`）が `ScatterGatherTimeoutEnd::Expired` を渡す | `PendingReply::expire`（`:71`） |
| 外から止める（`Terminate`） | `route_system_message` の `Terminate`（`:181-185`）から `boundary.close()`、`ShardBoundary::close`（`:229-233`）から `finish` | `PendingReply::stop`（`:93`） |
| 止まった後の `Watch` | `route_system_message` の `Watch`（`:167-171`） | `notify_temporary_reply_termination` |
| 系の終了 | `stop_all`（`executor_value.rs:7653-7676`）がタイマーの表を取り出し、`ScatterGatherTimeoutEnd::Closed` を渡す（#705） | `PendingReply::close`（`:83`）から `stop` |

### 3.3 重なりと非対称

- 同じ「止める」に、ScatterGather は2つの入口を持つ。`ScatterGatherReply::close`（boundary から）と `PendingReply::close`（タイマーの表から）である。どちらも `take_watchers` で1度にしているが、片方はタイマーを外し（`finish` の `cancel_scatter_gather_timeout`）、片方は表ごと捨てる。
- ask と ScatterGather は、watcher の一覧・`Watch`・`Unwatch`・`DeathWatchNotification` の処理を、それぞれに書いている（`ask_protocol.rs:517-545` と `scatter_gather_reply.rs:165-188`）。原典ではどちらも `PromiseActorRef` の1つのコードである。
- 系の終了で、ScatterGather の返信アドレスは閉じるが、ask の返信アドレスは閉じない。原典はどちらも閉じない。
- 返事・期限切れのあとの watcher への知らせは、ask では `close_watchers`、ScatterGather では `complete`・`expire` の中で、別々に送る。原典では `stop()` が送る。

この非対称が、#772→#775 の形（直しが入口の1つにしか入らない）を生んだ。

## 4. まとめた形

### 4.1 規則

1. **一時的な返信アドレスの中身は1つにする。** `TemporaryReply` を1つ作り、ask と ScatterGather の両方がこれを持つ。違いは「返事をどこへ渡すか」（ask の待ち・pipe、ScatterGather の問い合わせ）だけにする。
2. **終わり方は `stop()` の1つにする。** 返事・期限切れ・外からの停止・（残すなら）系の終了の、どの入口も、結果を決めてから `stop()` を呼ぶ。`stop()` が完了（まだなら `Stopped`）と watcher への知らせを1度だけ行う。原典の `stop()` と `onComplete` の組み合わせに当たる。
3. **入口は委ねるだけにする。** `Terminate` の route、boundary の `close`、タイマー、`stop_all` は、`TemporaryReply` の口を呼ぶだけにして、自分では watcher に触らない。

### 4.2 型

案の段階のシグネチャで、名前は仮のものである。

```rust
// crates/fraktor-actor-kernel/src/kernel/pattern/temporary_reply.rs（新規、Apache-2.0）

/// 原典の PromiseActorRef の中身。ask と ScatterGather が共有する。
pub(crate) struct TemporaryReply<S: ReplySink> {
  state: LockCell<ReplyState>,   // Open { watchers } か Stopped
  sink: S,                       // 返事の渡し先
}

/// 返事の渡し先。完了は1度だけ受ける（原典の Promise.tryComplete）。
pub(crate) trait ReplySink: Send + Sync {
  /// 結果を置く。先に置かれていれば false。
  fn try_complete(&self, outcome: ReplyOutcome) -> bool;
}

pub(crate) enum ReplyOutcome {
  Reply(Message),
  Failed(Arc<dyn Error + Send + Sync>),   // Status::failure を含む
  TimedOut(AskTimeoutException),
  Stopped,                                // ActorKilledException("Stopped")
}

impl<S: ReplySink> TemporaryReply<S> {
  /// 返事・期限切れの入口。try_complete のあと必ず stop() を呼ぶ（原典 :742-745）。
  pub(crate) fn complete(&self, outcome: ReplyOutcome);
  /// 唯一の終わり方。Stopped で try_complete し、watcher に1度だけ知らせる（原典 :654-678）。
  /// ロックの外で知らせる。
  pub(crate) fn stop(&self);
  /// Watch・Unwatch・DeathWatchNotification・Terminate の route。Terminate は stop() に委ねる。
  pub(crate) fn route_system_message(&self, message: SystemMessage, recipient: ActorRef);
}
```

`SystemRoute` と `ShardBoundary` の実装は、ask と ScatterGather のそれぞれに残す。ただし中身は `TemporaryReply` に委ねるだけになる。

### 4.3 入口の行き先

| 今の入口 | まとめた後 |
|---|---|
| ask の handler・`complete_ask` | `reply.complete(Reply/Failed)` |
| ask の `expire_if_due` と `schedule_watch_timeout` | 期限を決めて `reply.complete(TimedOut)` |
| ask と ScatterGather の `Terminate` の route | `reply.route_system_message`、その中で `stop()` |
| ScatterGather の `post` | `reply.complete(Reply)` |
| ScatterGather の `Expired` | `reply.complete(TimedOut)` |
| ScatterGather の boundary の `close` と `PendingReply::close` | `reply.stop()` の1つにする（2つの `close` を消す） |
| `stop_all` の `Closed` | 消す（D1）。系の終了で asker から見える結果は、scheduler の close の振る舞いで決める（§7.3） |
| 止まった後の `Watch` | `route_system_message` の中で、`Stopped` なら知らせる |

## 5. 移す順

各段は検査で確かめられる状態で終わる。段ごとに PR を分ける。

| 段 | 中身 | 安全網 | 負の対照 |
|---|---|---|---|
| R0 | 原典の Spec を先に移す。`AskSpec`（`actor-tests/.../pattern/AskSpec.scala`）と `ScatterGatherFirstCompletedSpec` のうち、止める・watch・期限切れのケースの移植の状態を台帳で確かめ、残りを RED で移す | 新しい試験 | ― |
| R1 | `TemporaryReply` を入れ、ScatterGather の中身（`PendingReply`）を置き換える。2つの `close` を `stop()` の1つにする | `scatter_gather_reply.qnt` の MBT 再生、#705・#772 の試験 | `scatter_gather_reply.qnt` の bug の action（知らせずに捨てる、`Stopped` を返さない） |
| R2 | ask の中身（`AskState` の watcher と `close_watchers`）を `TemporaryReply` に置き換える | ask の仕様の MBT 再生、#775 の試験、`ask_spec` | #775 の「`stop` が届かない」形 |
| R3 | 型 3 の S2 が main に入ってから行う（D2）。`stop_all` で返信アドレスを直接閉じる処理（#705）を消し、系の終了で asker から見える結果を scheduler の close の振る舞いで決める。系の終了の asker は完了しないままにする（§7.3） | `scatter_gather_reply.qnt` の run の書き直し | 直接閉じる版 |
| R4 | `scatter_gather_reply.qnt` と ask の仕様を `temporary_reply.qnt` の1つにまとめ、MBT と 1:1 にする（D3）。2つの仕様の bug の action は負の対照として残す | 新しい MBT | 2つの仕様の bug の action と、入口の1つだけが watcher に知らせない変異 |

R1 を先にする理由は、ScatterGather の方が入口が多く（`close` が2つ）、#705・#772 の直しが散っているからである。

## 6. 過去の bug ごとの見立て

| bug | 直し（main の commit） | 直しで足したもの | この形で | 根拠 |
|---|---|---|---|---|
| #705 | 41765f889（#745） | `stop_all` でタイマーの表を取り出し、`Closed` で返信アドレスを閉じて watcher に知らせる | **形が消える**（D1 しだい） | watcher に知らせるのが `stop()` だけになるので、「完了させたが知らせない」入口は書けない。系の終了で閉じること自体は原典に無く、D1 で決める |
| #772 | df72d2ff9（#780） | 閉じるときに `Stopped` で失敗させる | **消える** | `stop()` が `Stopped` での完了を必ず行う。入口ごとに失敗を渡す必要が無い |
| #775 | 4f86d06b9（#807） | 公開の `stop` を返信アドレスに `Terminate` として届け、ask の route で `Stopped` を返す | **消える** | ask と ScatterGather の route が同じ `route_system_message` になる。`Terminate` を扱わない種類が残らない |

「消える」は、直しで入口ごとに足した処理が、`stop()` の1か所に寄って要らなくなることをいう。`SharedTables::stop` が `Terminate` を送る分岐（`executor_value.rs:5677-5680`）は、原典の `InternalActorRef.stop()` に当たるので残す。

## 7. 決めたこと（元帥 msg_485ef994c752）と R0 の読み

### 7.1 決め

- **D1：原典の観察できる振る舞いに合わせる。** 系の終了のときに asker から見える結果を、原典と同じにする。返信アドレスを `stop_all` で直接閉じる処理（#705）は消し、スケジューラーの close の振る舞いで同じ結果になるようにする。元帥の見込みは「原典は系の終了で scheduler を close し、残ったタスクをその場で走らせるので、待っている ask は期限を待たずに `AskTimeoutException` で失敗する」だった。これを R0 で原典のコードを読んで確かめることになった（§7.2）。
- **D2：型 3 の S2 を先にする。** R3 は、S2 が main に入ってから行う。
- **D3：仕様は `temporary_reply.qnt` の1つにまとめる。** MBT とは 1:1 にする。`scatter_gather_reply.qnt` と ask の仕様にある bug の action は、負の対照として残す。

### 7.2 R0 の読み：原典の scheduler の close は ask の期限のタスクを走らせない

原典のコードを読んだ結果、元帥の見込みとは違った。系の終了で待っている ask は、期限を待たずに失敗するのではない。期限が来ても完了しない。

- `ActorSystemImpl` は起動のときに `registerOnTermination(stopScheduler())` を登録する（`ActorSystem.scala:1093`）。`stopScheduler`（`:1193-1196`）は、scheduler が `Closeable` なら `close()` を呼ぶ。
- `LightArrayRevolverScheduler.close()`（`LightArrayRevolverScheduler.scala:188-210`）は、`stop()` が返した残りのタスクのうち、`Scheduler.TaskRunOnClose` のものだけを走らせる。ほかは「don't run」で捨てる。
- `TaskRunOnClose`（`Scheduler.scala:486-491`）を実装するのは、v2.0.0 の `actor/src/main/scala` では dispatcher の shutdown の処理（`dispatch/AbstractDispatcher.scala:287`）だけである。
- ask の期限は、`PromiseActorRef.apply`（`AskSupport.scala:727-741`）が `scheduler.scheduleOnce(timeout.duration) { ... }` に渡す閉包で、`TaskRunOnClose` ではない。そのため close で捨てられ、走らない。
- `PromiseActorRef` の親の `tempContainer` も、終了で子を止めない（§2）。

したがって原典では、系の終了のときに返事を待っている ask は次のようになる。

- `result` は完了しない。期限のタスクが捨てられているので、期限が来ても `AskTimeoutException` にならない。
- `stop()` も呼ばれないので、返信アドレスの watcher には `Terminated` が届かない。
- 返事が後から届けば、`!` が `tryComplete` して `stop()` に進む。

これは読んだ結果で、原典の試験で確かめてはいない。原典の Spec（`AskSpec`・`ScatterGatherFirstCompletedSpec`・`SchedulerSpec`）に、系の終了と待っている ask の組み合わせを見るケースがあるかは、移植の作業の中で確かめる。

### 7.3 実行して確かめた結果と、決め（元帥 msg_da9c7be55041）

Pekko v2.0.0（pekko-actor_3 2.0.0）で、ask を待たせたまま系を終了させる小さな試しを手元で流した。コードと出力は PR #1446 のコメントに置いた（https://github.com/ideo-plus/fraktor-rs/pull/1446#issuecomment-7449493276）。

- 系を終了させると、待っている ask の Future は完了しない。期限は 2 秒で、終了から約 6.5 秒後まで未完了のままだった。
- 返信アドレスを別の系から watch しても、`Terminated` は届かない。
- 対照：終了しない系の同じ ask は 2 秒で `AskTimeoutException` になる。返事を送れば Future は完了し、watcher に `Terminated` が届く。

§7.2 の読みと同じである。元帥の決めにより、原典どおりにする。

- `stop_all` で返信アドレスを直接閉じる処理（#705 の `ScatterGatherTimeoutEnd::Closed`）は消す（R3）。
- 系の終了で待っている ask と ScatterGather の asker は、完了しないままにする。返信アドレスの watcher にも知らせない。
- この観測を R0 の試験に加える。終了させた系の ask が、期限を過ぎても完了せず、watcher に `Terminated` が届かないことを確かめる。

今の fraktor との差は次のとおりである。

| | 原典（観測） | 今の fraktor |
|---|---|---|
| ScatterGather の asker | 完了しない | `stop_all` が `Stopped`（`ActorKilledException`）で失敗させる（#705・#772） |
| ScatterGather の返信アドレスの watcher | 知らせない | `Terminated` を送る（#705） |
| ask の asker | 完了しない | 期限のタイマーは系の外（`deadline_timer`）なので、期限で `AskTimeoutException` になる（推測。R0 の試験で確かめる） |

ask の行は、fraktor の期限が系の scheduler に載っていないことから来る差である。元帥の決め（msg_974fbef9c8a0）により、これも原典に合わせる。系の終了の後は、ask を期限で失敗させず、未完了のまま残す。そのために、ask の期限を系の終了とつなぎ、系が終わったら期限の処理を捨てる（原典の scheduler の close が、`TaskRunOnClose` でない期限のタスクを捨てるのに当たる）。

R0 の試験は、原典の観測と同じ形にする。系の中の actor へ短い期限で ask し、その返信アドレスを別の系から watch してから、系を終了させる。期限を過ぎた後も、ask は未完了のままで、watcher に `Terminated` が届かないことを確かめる。対照として、終了しない系の同じ ask は期限で `AskTimeoutException` になり、返事を送れば完了して watcher に `Terminated` が届くことも確かめる。ScatterGather の asker にも同じ形の試験を置く。

## 8. 型 4 のほかの bug

次の bug は、入口が複数ある点で同じ型だが、操作が違う。この文書の形（中身1つと、委ねるだけの入口）を当てられるかは、それぞれ別に見る。

- 生成：#1167→#1186（deployment の節を引く入口）、#1205→#1291・#1292（top-level の生成の同期と非同期）。#1205・#1291・#1292 は open。
- 子の順：#1222→#1230（子を回す順）。
- testkit：#1166→#1192（test actor の自動受信）。
- scheduler：#1176→#1211（失敗の報告と close の log）。

## 9. 手間とリスク（見積もり。測っていない）

- 製品のコード：`ask_protocol.rs` の `AskState` の watcher の部分と `system_route`、`scatter_gather_reply.rs` の全体（234 行）、`executor_value.rs` の `stop_all` のタイマーの部分（`:7653-7676`）。新しいファイルは `temporary_reply.rs` の1つ。
- リスク 1：ask の待ち（`try_await_result` の期限の扱い、`result_for_wait` の `WaitTimedOut` と `AskTimedOut` の区別）は、`TemporaryReply` に寄せない。寄せるのは watcher と止め方だけにして、待ちの意味を変えない。
- リスク 2：watcher への知らせは、今もロックの外で送っている（`notify_ask_watchers`、`PendingReply::notify_watchers`）。`stop()` も同じく、取り出してからロックの外で知らせる。lock-callback（#1266）の対象になる形を作らない。
- リスク 3：D1 で (a) を選ぶと、系の終了のあとに ScatterGather の asker が期限まで待つようになる。今の試験と `scatter_gather_reply.qnt` の run は書き直しになる。
