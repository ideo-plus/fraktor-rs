# #1192 test actor の Kill・Identify の自動受信と、停止時の dead letters

[#1192](https://github.com/ideo-plus/fraktor-rs/issues/1192) の直し方を記録する。#1166（`docs/design/issue-1166-test-probe-poison-pill.md`）の続きで、`PoisonPill` のほかに原典の `TestActor` が持つ振る舞いを戻す。

## 原典と現行の照合

| 観測 | Pekko v2.0.0（`9fbd2283b1cf701c90a1223bf621942c191db61f`） | fraktor-rs `main`（`89827d88e`） |
| --- | --- | --- |
| `Identify` | `ActorCell.autoReceiveMessage` が `sender() ! ActorIdentity(messageId, Some(self))` を返す（`ActorCell.scala:587-599`）。`TestActor.receive` に渡らない | function ref のハンドラーが `TestActor::receive` に渡し、受信キューに積む。送り手に答えは返らない |
| `Kill` | `ActorKilledException` を投げる。親の `/system` の既定の decider が `Stop` にする（`FaultHandling.scala:218-220`、`ActorRefProvider.scala:539`） | 受信キューに積む。test actor は止まらない |
| 停止 | `TestActor.postStop` が受信キューの各要素を `DeadLetter(m.msg, m.sender, self)` として `deadLetters` に送る。キューからは取り除かない（`TestKit.scala:144-149`） | 何もしない |

## 直し方

`crates/fraktor-testkit/src/test_kit/test_kit_base.rs` の `spawn_function_ref` と、`TestActor` だけを変える。kernel の `function_ref` は変えない。原典の `FunctionRef` は自動受信を持たず、止まるときに何も送らないので、kernel の振る舞いは原典どおりである。試験専用の口も足さない。

- ハンドラーは `PoisonPill`・`Kill`・`Identify` を `TestActor` に渡さない。`PoisonPill` と `Kill` は、自分の ref を `WeakActorSystem::stop` で止める。`Identify` には、自分の ref を名乗る `ActorIdentity` を、自分の ref から送り手へ返す。自分の ref は #1166 と同じくパスで引き直す。
- 停止時の受信キューの dead letters 送りは、既存の公開の口 `WeakActorSystem::on_termination` で受ける。止まったのが自分の ref なら、`TestActor::post_stop` がキューの写しを `DeadLetter` にして dead letters へ送る。何で止まっても同じ道を通る（`PoisonPill`、`Kill`、`ActorSystem::stop`、系の終了）。

## 検証

`crates/fraktor-testkit/specs/test_actor_auto_receive.qnt` は原典だけから書いた最小の仕様である。`tests/test_actor_auto_receive_mbt_test.rs` が、その run を本物の 2 つの probe で再生する。観測する側の probe が、送り、watch し、dead letters を購読する。負の対照は修正前の振る舞いの 3 つの変異で、どれも再生が退ける。

- `identify_is_a_message`：`Identify` が受信キューに入り、答えが返らない。最初の `sendIdentify` の段で退ける。
- `kill_is_a_message`：`Kill` が受信キューに入り、target が動き続ける。`sendKill` の段で退ける。
- `queue_is_kept`：止まった target が受信キューを dead letters に送らない。止める段で退ける。

## 残る差

- 原典の `postStop` は watcher に `Terminated` を送る前に走る（`dungeon/FaultHandling.scala:247-269` の `finishTerminate`）。fraktor の `on_termination` は、kernel が watcher に知らせたあとで呼ばれる（`executor_value.rs` の `finish_function_ref`）。そのため `Terminated` を送ってから `DeadLetter` を送る。同じ probe が watch と dead letters の購読を兼ねると、受け取る順が原典と逆になりうる。kernel の function ref に止まる前の口が無いため、testkit だけでは合わせられない。
- 原典の `Kill` は、既定の監督が `Error` のログ（`Kill`）を event stream に出してから止める（`FaultHandling.scala:404-422`）。fraktor の test actor は `Kill` で止めるだけで、ログを出さない。
- `Identify`・`Kill` を受けた test actor は、自分の ref をパスで引き直すので、#1166 と同じく系が別のスレッドに貸し出されている間に届くと、`already borrowed` で panic する。
