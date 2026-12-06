# 返信アドレスの止め方を1つにする（項目2226 の型 4、構造の案）

> **状態：未承認の案。** 元帥の決め（msg_93f62a917add）の D2 で、型 3 の設計（`docs/design/item-2226-single-termination-entry.md`）を待たずに別に出すことになった。この文書は設計だけで、製品のコードは変えない。行番号はすべて main `a7cf9ae30` のもの。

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
| `stop_all` の `Closed` | D1 で決める。残すなら `reply.stop()`、原典に合わせるなら消す |
| 止まった後の `Watch` | `route_system_message` の中で、`Stopped` なら知らせる |

## 5. 移す順

各段は検査で確かめられる状態で終わる。段ごとに PR を分ける。

| 段 | 中身 | 安全網 | 負の対照 |
|---|---|---|---|
| R0 | 原典の Spec を先に移す。`AskSpec`（`actor-tests/.../pattern/AskSpec.scala`）と `ScatterGatherFirstCompletedSpec` のうち、止める・watch・期限切れのケースの移植の状態を台帳で確かめ、残りを RED で移す | 新しい試験 | ― |
| R1 | `TemporaryReply` を入れ、ScatterGather の中身（`PendingReply`）を置き換える。2つの `close` を `stop()` の1つにする | `scatter_gather_reply.qnt` の MBT 再生、#705・#772 の試験 | `scatter_gather_reply.qnt` の bug の action（知らせずに捨てる、`Stopped` を返さない） |
| R2 | ask の中身（`AskState` の watcher と `close_watchers`）を `TemporaryReply` に置き換える | ask の仕様の MBT 再生、#775 の試験、`ask_spec` | #775 の「`stop` が届かない」形 |
| R3 | D1 の決めに合わせて、`stop_all` の `Closed` を残すか消すかを決める | `scatter_gather_reply.qnt` | ― |
| R4 | `scatter_gather_reply.qnt` と ask の仕様を、`temporary_reply.qnt` の1つにまとめるかを決める（.qnt と MBT は 1:1） | 新しい MBT | 入口の1つだけが watcher に知らせない変異 |

R1 を先にする理由は、ScatterGather の方が入口が多く（`close` が2つ）、#705・#772 の直しが散っているからである。

## 6. 過去の bug ごとの見立て

| bug | 直し（main の commit） | 直しで足したもの | この形で | 根拠 |
|---|---|---|---|---|
| #705 | 41765f889（#745） | `stop_all` でタイマーの表を取り出し、`Closed` で返信アドレスを閉じて watcher に知らせる | **形が消える**（D1 しだい） | watcher に知らせるのが `stop()` だけになるので、「完了させたが知らせない」入口は書けない。系の終了で閉じること自体は原典に無く、D1 で決める |
| #772 | df72d2ff9（#780） | 閉じるときに `Stopped` で失敗させる | **消える** | `stop()` が `Stopped` での完了を必ず行う。入口ごとに失敗を渡す必要が無い |
| #775 | 4f86d06b9（#807） | 公開の `stop` を返信アドレスに `Terminate` として届け、ask の route で `Stopped` を返す | **消える** | ask と ScatterGather の route が同じ `route_system_message` になる。`Terminate` を扱わない種類が残らない |

「消える」は、直しで入口ごとに足した処理が、`stop()` の1か所に寄って要らなくなることをいう。`SharedTables::stop` が `Terminate` を送る分岐（`executor_value.rs:5677-5680`）は、原典の `InternalActorRef.stop()` に当たるので残す。

## 7. 決めること（判断待ち）

- **D1：系の終了で返信アドレスを止めるか。** 今は ScatterGather だけを止め、ask は止めない。原典はどちらも止めない（§2）。選択肢は3つある。
  - (a) 原典どおり、どちらも止めない。#705 の `stop_all` の処理を消す。
  - (b) どちらも止める。原典より強いので、`docs/pekko-differences.md` に行を足す。
  - (c) 今のまま、非対称を残す。

  案は (a) である。理由は、型 3 の D1（`terminate()` は原典どおり、原典より強い保証を採らない）と同じ考え方に立つからである。#705 の本文が原典の振る舞いとしているのは「止まると watcher に Terminated が届く」ことで、系の終了で止まることではない（§2 の `tempContainer`）。R0 で、原典の Spec に系の終了と返信アドレスにかかわるケースが無いことも確かめてから決める。
- **D2：型 3 との順。** 型 3 の S2（`stop_all` の呼び元を1つにする）と R3 は、同じ `stop_all` を触る。どちらを先にするか。
- **D3：仕様の数。** `scatter_gather_reply.qnt` と ask の仕様を、`temporary_reply.qnt` の1つにまとめるか（R4）。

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
