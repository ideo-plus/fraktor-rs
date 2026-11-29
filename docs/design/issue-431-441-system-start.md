# 設計：系の起動で TerminatedUnsubscriber と DeadLetterListener を始める（#431・#441）

[#431](https://github.com/j5ik2o/fraktor-ng-rs/issues/431) と
[#441](https://github.com/j5ik2o/fraktor-ng-rs/issues/441) の設計である。
どちらも「系の起動で何を始めるか」の差なので、1 つの設計にした。
原典は Apache Pekko v2.0.0、fraktor の行は main の 5af2eb3 のものである。

この文書の状態：**未承認**。§7 の 6 件は、テストを書く前に決める必要がある。

## 0. 要点

- 原典の `ActorSystem` は、起動（`start()`）の中で 2 つを始める。`log-dead-letters > 0` なら
  DeadLetterListener を作り、そのあと event stream の unsubscriber を始める。
  既定の設定は `log-dead-letters = 10` なので、既定の系では両方が動く。
- fraktor では、どちらも明示の呼び出し（`start_dead_letter_listener`、`start_unsubscriber`）でしか始まらない。
  そのため既定の系では、止まった購読者が自動で外れず、dead letter の Info も出ない。
- 直したあとは、`ActorSystem::with_setup` の最後で、原典と同じ順に両方を始める。
  ほかの生成の口もすべて `with_setup` を通るので、どの系でも始まる。
- 試作で、unsubscriber を始めるだけでは足りないと分かった。アクターの中（`receive`・`pre_start`）から
  系の stream へ購読すると、unsubscriber の watch が executor を二重に借りて
  「already borrowed」で落ちる。原典の unsubscriber はメッセージで watch するので、この問題が無い。
  そこで、executor が空いていればその場で watch し、借りられていれば通知を境界へ post して
  executor が配送のときに watch する形にした（§3.3）。
- 公開 API は、署名を変えない。変わるのは、既定の系の振る舞いと、`start_dead_letter_listener` の意味
  （足すのではなく置き換える）、`DeadLetterSettings` を setup に入れられることの 3 点である。

## 1. 原典の振る舞い（Pekko v2.0.0）

### 1.1 起動で始めるもの、条件、順序

| 何 | 原典の行 | 中身 |
|:---|:---|:---|
| 生成と起動 | `actor/ActorSystem.scala:283` | `ActorSystem.apply` は `new ActorSystemImpl(...).start()` を返す。起動しない系は利用者に渡らない |
| stream の生成 | `ActorSystem.scala:983-985` | `new EventStream(this, DebugEventStream)` を作り、`startStdoutLogger` する（`DebugEventStream` は `pekko.actor.debug.event-stream`） |
| 起動の本体 | `ActorSystem.scala:1090-1112`（`_start`） | 次の順に行う。(1) `provider.init(this)`（既定の logger を始める）、(2) `_initialized = true`、(3) `settings.LogDeadLetters > 0` なら `systemActorOf(Props[DeadLetterListener](), "deadLetterListener")`、(4) `eventStream.startUnsubscriber()`、(5) 拡張を読み込む |
| 条件の値 | `ActorSystem.scala:440-444` | `pekko.log-dead-letters` が `off`/`false` なら 0、`on`/`true` なら `Int.MaxValue`、それ以外は整数 |
| 既定の値 | `actor/src/main/resources/reference.conf:58`・`:63`・`:68`・`:41` | `log-dead-letters = 10`、`log-dead-letters-during-shutdown = off`、`log-dead-letters-suspend-duration = 5 minutes`、`loglevel = "INFO"` |
| unsubscriber の開始 | `event/EventStream.scala:96-98`、`event/EventStreamUnsubscriber.scala:86-95` | `startUnsubscriber` は `EventStreamUnsubscriber.start` を呼ぶ。これは `systemActorOf(props, "eventStreamUnsubscriber-" + n)`（n は 1 から増える大域の数）を作り、`initUnsubscriber` で stream に入れる |
| 二度目の初期化 | `EventStream.scala:104-136` | `initUnsubscriber` は、まだ入っていなければ `true` を返し、それまでの購読者をすべて登録する。もう入っていれば `false` を返す |

順序の要点：リスナーは unsubscriber より先に作られる。リスナーの購読（`preStart`、`DeadLetterListener.scala:57-61`）は
リスナーのアクターの中で非同期に起きる。そのため、`initUnsubscriber` の「それまでの購読者を登録する」か、
そのあとの `registerWithUnsubscriber` のどちらかでリスナーが登録される。どちらの順でも、最後には
リスナーが unsubscriber に watch される。

loglevel は、リスナーを始めるかどうかに関わらない。リスナーは Info を常に event stream へ publish する。
loglevel が決めるのは、既定の logger がその Info を受けるかどうかだけである。`LoggingBus.setLogLevel` は、logger を loglevel 以下の水準の class にだけ購読させる（`event/Logging.scala:70-90`）。

### 1.2 unsubscriber の watch の手順

- 購読するたびに `registerWithUnsubscriber` が `unsubscriber ! Register(subscriber)` を送る（`EventStream.scala:142-152`）。
  unsubscriber は、自分の番で `context.watch(actor)` する（`EventStreamUnsubscriber.scala:40-47`）。
- 最後の購読を外すと `UnregisterIfNoMoreSubscribedChannels(subscriber)` が送られる（`EventStream.scala:162-172`）。
  unsubscriber は、その時点で `eventStream.hasSubscriptions(actor)` を確かめ直す。まだ購読があれば何もせず、
  無ければ `unwatch` する（`EventStreamUnsubscriber.scala:49-57`）。
- `Terminated(actor)` を受けると、`eventStream.unsubscribe(actor)` ですべての channel から外す（`:59-64`）。
- 止まっている actor を watch すると、すぐに `Terminated` が返る。そのため「止まった状態で購読した actor」も
  すぐに外れる（`EventStreamSpec.scala:349-378`）。

watch はどれもメッセージを経るので、どのスレッドから購読しても、unsubscriber の中でしか watch は起きない。

### 1.3 系の終わりでの止まり方

- `finalTerminate`（`ActorSystem.scala:1143-1147`）は、`log-dead-letters-during-shutdown` が off（既定）なら
  リスナーを先に止め、それから guardian を止める。
- v2.0.0 のリスナーは、系を終わらせる coordinated shutdown の途中も、dead letter を数えない
  （`DeadLetterListener.scala:171-197`、#3256）。
- unsubscriber は system の actor なので、system guardian と一緒に止まる。

### 1.4 利用者に見える所

- 購読者が止まると、自動で購読から外れる。止まった購読者へ publish が届き続けることは無い。
- 既定の系で dead letter が出ると、Info が出る。文面は `DeadLetterListener.scala:137-165` のとおりで、
  `Message [<型>] from <送り手> to <宛先> was not delivered. [<n>] dead letters encountered. If this is not an
  expected behavior then <宛先> may have terminated unexpectedly. This logging can be turned off or adjusted with
  configuration settings 'pekko.log-dead-letters' and 'pekko.log-dead-letters-during-shutdown'.` である。
  source は宛先の path である。
- 10 件目の Info には、`, no more dead letters will be logged in next [5.000 min]` が付く（`:111-122`）。
  `5.000 min` は `PrettyDuration.pretty` の `%.4g` と単位の略号である（`util/PrettyDuration.scala`）。
  11 件目からは、5 分たつまで出ない。
- 系の stream の `initUnsubscriber` は、起動したあとなら常に `false` を返す（`EventStreamSpec.scala:380-395`）。

### 1.5 原典のテスト

| テスト | 系の設定 | 頼っていること |
|:---|:---|:---|
| `EventStreamSpec.scala:380-395`「not allow initializing a TerminatedUnsubscriber twice」 | 既定 | 起動で unsubscriber が始まっていること（コメント「initializes an TerminatedUnsubscriber during start」） |
| `EventStreamSpec.scala:320-347`・`:349-378`・`:397-452` | `configUnhandledWithDebug`（`:34-44`。`log-dead-letters = off`、`actor.debug.event-stream = on`） | 起動で始まった unsubscriber と、その debug の文面 |
| `EventStreamSpec.scala:137-153`「be able to log unhandled messages」 | `configUnhandled`（`log-dead-letters = off`） | リスナーが動かないこと。動くと Info が `classOf[AnyRef]` の購読者に届き、`expectMsgAllOf` が崩れる |
| `event/DeadLetterListenerShutdownSpec.scala:104-184` | `log-dead-letters = on`、`loglevel = INFO` を自分で与える（`:63-72`） | 起動で始まったリスナーと、CoordinatedShutdown の途中での抑制 |
| `actor/DeadLetterSupressionSpec.scala:33-106` | `PekkoSpec` の既定 | 購読者への dead letter の届き方だけを見る。ログは見ない |

`PekkoSpec.testConf` は `loggers = ["org.apache.pekko.testkit.TestEventListener"]` と `loglevel = "WARNING"` にする（`testkit/src/test/scala/org/apache/pekko/testkit/PekkoSpec.scala` の `testConf`）。
`TestEventListener` は既定の logger の 1 つ（`testkit/src/main/scala/org/apache/pekko/testkit/TestEventListener.scala:557`、`Logging.DefaultLogger` を継ぐ）なので、
`setLogLevel` により WARNING 以下にしか購読しない。そのため原典のテストでは、`EventFilter.info` が既定の系のリスナーの Info を拾わない。
Info を見るテストは、自分で `loglevel = INFO` を与えている（`DeadLetterSuspensionSpec.scala:46-49`、`DeadLetterListenerShutdownSpec.scala:68-69`）。

## 2. fraktor の今（main 5af2eb3）

### 2.1 起動の経路

- 生成の口は `ActorSystem::new`・`with_setup`・`with_setup_and_failure_catcher`・`with_failure_catcher`・
  `without_failure_catcher`・`with_dead_letter_trampoline` で、どれも `with_setup` を通る
  （`crates/fraktor-actor/src/kernel/actor_system/actor_system_value.rs:103-200`）。
- `with_setup`（`:115-144`）は、executor を作り、`EventStream::new(system, false)` を作り（`:124`）、
  setup の `DispatchSettings`・`GuardianSupervisorStrategy`・`Dispatchers` を executor に入れ、
  dead letter の 4 つの型の親子を宣言して返す。リスナーも unsubscriber も始めない。
- stream の debug の旗は `false` に固定されている（`:124`）。`pekko.actor.debug.event-stream` に当たる口は無い。
- rustdoc（`crates/fraktor-actor/src/kernel/event/event_stream.rs:74-78`）は、「Pekko が起動で始めるものを、
  移植は求められたときに始める。ゴールが設定の文字列を読まないため」と書いている。

### 2.2 明示の開始の口

| 口 | 行 | 中身 |
|:---|:---|:---|
| `ActorSystem::start_dead_letter_listener(&mut self, DeadLetterSettings) -> ActorRef` | `actor_system_value.rs:559-583` | executor の中でリスナー（`function_ref` の `/system/DeadLetterListener`）を作る。そのあと、executor の借りを返してから `DeadLetter`・`Dropped`・`UnhandledMessage` に購読する（`Off` なら購読しない） |
| `Executor::start_dead_letter_listener` | `crates/fraktor-actor/src/kernel/executor/executor_value.rs:872-923` | 時計（`:875`、値として写す）、bus、sink（`:884`、共有の欄なので後から入れた sink も届く）、dead letters の参照を捕まえる。`self.dead_letter_listener` を上書きする（`:921`） |
| `EventStream::start_unsubscriber(&self)` | `event_stream.rs:185-213` | `function_ref` の `eventStreamUnsubscriber-<n>`（n は 0 から）を作る。2 回目は何もしない |
| `EventStream::init_unsubscriber(&self, ActorRef) -> bool` | `event_stream.rs:215-226` | 原典の `initUnsubscriber` と同じ答えを返す |
| 購読者の watch | `event_stream.rs:313-346` | `register_with_unsubscriber` は `self.system.watch(...)`（`:330`）、外すときは `self.system.unwatch(...)`（`:345`）を、その場で呼ぶ。どちらも executor を `lend` する |
| `DeadLetterSettings` | `crates/fraktor-actor/src/kernel/actor/dead_letter_settings.rs:24-76` | 上限と一時停止の期間の 2 つ。`defaults()` は 10 と 5 分。`Setup` は実装していない |

`fraktor-actor/src` の本番のコードには、`start_dead_letter_listener` も `start_unsubscriber` も呼ぶ所が無い。
呼んでいるのはテストだけである（`actor_system_value_test.rs:104`・`:109`・`:1330`、
`tests/dead_letter_suspension_spec.rs:108`、`tests/dead_letter_routing_property_test.rs:411`・`:436`・`:460`・`:501`、
`tests/event_stream_spec.rs:309`・`:647`・`:675`・`:706`・`:719`・`:738`）。

### 2.3 FraktorSpec の組み立て

`crates/fraktor-testkit/src/fraktorspec/fraktor_spec.rs:109-139` は、`ActorSystem::with_setup_and_failure_catcher`
で系を作り、そのあとで dead letter の trampoline（`:130`）と event sink（`:132`）を入れる。
setup を受け取る公開の constructor は無い。設定の文字列も持たない。

### 2.4 ロックの決まり

executor は `Executor::lend`（`executor_value.rs:3597`）で借りる。中では `try_lock` を使い、もう借りられていれば
「already borrowed: re-entrant or concurrent use」で panic する（`crates/fraktor-actor/src/kernel/sync.rs:61-63`）。
アクターの `receive`・`pre_start` は executor を借りたまま走る。そのため、その中から `system.watch` に当たる
呼び出しをすると panic する。今は unsubscriber が無いので `register_with_unsubscriber` は何もせずに戻り、
この panic は起きない。

### 2.5 系の終わり

`ActorSystem::terminate`（`actor_system_value.rs:635-640`）は `Executor::stop_all`（`executor_value.rs:3527-3570`）を呼ぶ。
境界と function ref をまず閉じ（`:3531-3537`）、そのあとですべてのセルを捨てる。止まっている途中の時間が無いので、
「終わりの途中の dead letter」は起きない。終わったあとの tell は何も publish しない
（`tests/dead_letter_routing_property_test.rs` の `telling_the_dead_letters_handle_after_terminate_publishes_nothing`）。
CoordinatedShutdown に当たるものは fraktor に無い（`crates/` を grep して 0 件）。

### 2.6 #240・#191 の設計との関係

- #191 の設計 `docs/design/issue-191-specs.md:224` は、「システム生成の経路を変えないため、明示の開始呼び出しにする」と
  決めていた。同じ文書の `:374` は「fraktor の unsubscriber は `start_unsubscriber` を呼んだときだけ動く」と書き、
  `:487` は「unsubscriber を既定で始めるかは、この issue の範囲の外の判断として残す」としていた。
  この設計は、その残した判断を「原典どおり起動で始める」に決める。
- #240 の 1 件目は、リスナーを 2 回始めると、1 つ目の止めの封筒（`StopDeadLetterListener`、`executor_value.rs:350`・`:3752-3760`）が
  2 つ目を止めるという話である。この設計では、明示の開始が「既定のリスナーを置き換える」になる（§3.2）。
  既定のリスナーは一時停止が 5 分で、自分では止まらない。だから、置き換えで古い止めの封筒が残るのは、
  一時停止の無いリスナーを明示で始め、それがまだ届いていない止めの封筒を出したあとで、もう一度明示で始めたときだけである。
  これは今の #240 と同じ条件で、この設計で広がらない。#240 はこの設計に入れない（§7 の D6）。

### 2.7 原典と違う所

| 何 | 原典 | fraktor の今 |
|:---|:---|:---|
| unsubscriber | 起動で始まる | 始まらない。系の `event_stream().init_unsubscriber(..)` が `true` を返す |
| 止まった購読者 | 自動で外れる | 外れない。止まった購読者へ publish が届き続け、dead letter になる |
| DeadLetterListener | `log-dead-letters > 0`（既定 10）なら起動で始まる | 始まらない。既定の系で dead letter の Info が 0 件 |
| 購読と watch | メッセージを経て、unsubscriber の番で watch する | その場で watch する（unsubscriber があれば） |

## 3. 直したあとの形

本番のコードは muse が書く。ここでは、直す関数と枝を、試作で通った形で示す。
試作の差分は報告に付けた（`report-431-441-design-artifacts/protoC-production.diff`）。

### 3.1 起動（`ActorSystem::with_setup`、`actor_system_value.rs:115-144`）

最後の `Self { .. }`（`:143`）を変数に置き、返す前に次を行う。どれも executor を借りていない所で行う。

```rust
let mut system = Self { name: name.to_string(), executor, event_stream, setup, extensions: BTreeMap::new() };
// Pekko ActorSystemImpl._start (ActorSystem.scala:1099-1101): the listener when
// log-dead-letters > 0, then the unsubscriber.
let settings = system.setup.get::<DeadLetterSettings>().copied().unwrap_or_else(DeadLetterSettings::defaults);
if settings.limit() != DeadLetterLogLimit::Off {
  system.start_dead_letter_listener(settings);
}
system.event_stream.start_unsubscriber();
system
```

- 順序は原典どおり、リスナーが先、unsubscriber が後である。unsubscriber を始めるときに、もう購読している
  リスナーが watch される（`activate_unsubscriber`、`event_stream.rs:313-318`）。逆の順でも最後の状態は同じだが、
  原典の順にそろえる。
- 時計は、リスナーを始めた時点の値を捕まえる（`executor_value.rs:875`）。生成のあとで `set_clock` しても、
  既定のリスナーには届かない（§7 の D5）。
- `DeadLetterSettings` に `impl Setup for DeadLetterSettings {}` を足す（§7 の D2）。
  setup に無ければ `defaults()`（10、5 分）を使う。これは原典の `reference.conf` の既定と同じである。

### 3.2 明示の開始（`ActorSystem::start_dead_letter_listener`、`actor_system_value.rs:567-583`）

意味を「もう 1 つ足す」から「動いているものを置き換える」に変える（§7 の D1）。署名は変えない。

```rust
let limit = settings.limit();
// The running listener is replaced: Pekko's listener unsubscribes itself in postStop.
let previous = Executor::lend(&self.executor, |executor| executor.take_dead_letter_listener());
if let Some(previous) = previous {
  self.event_stream.unsubscribe_all(Some(previous.clone())).ok();
  Executor::lend(&self.executor, |executor| executor.stop(&previous));
}
let listener = Executor::lend(&self.executor, |executor| executor.start_dead_letter_listener(settings));
// (ここから先は今のまま：Off でなければ 3 つの channel に購読する)
```

- `Executor` に `pub(crate) fn take_dead_letter_listener(&mut self) -> Option<ActorRef>`（`self.dead_letter_listener.take()`）を足す。
- 古いリスナーの購読を先に外すのは、原典の `postStop`（`DeadLetterListener.scala:69-70`）が止まるときに自分で外すのと同じにするためである。
  unsubscriber の `Terminated` を待つと、その間の dead letter が古いリスナーへ届く。
- `Off` で呼ぶと、既定のリスナーを止め、購読しない handle を返す。今の `Off` の振る舞い（購読しない handle を返す）と同じである。
- rustdoc（`:559-566`）の「a system that never calls this starts no listener」を、「既定の系はリスナーを始めている。
  これは置き換える」に直す。

### 3.3 unsubscriber の watch（`event_stream.rs:313-346`、`executor_value.rs:3749-3767`）

`register_with_unsubscriber` と `unregister_if_no_more_subscribed_channels` の `self.system.watch/unwatch` を、次の 3 段に替える。

1. **別の系の購読者は登録しない。** 購読者の path の address が unsubscriber の address と違えば、Register をしない（§7 の D3）。
   fraktor の `watch` は 1 つの系の中でしか効かず、別の系の actor を「もう止まっている」と見て、すぐに `Terminated` を返す
   （`executor_value.rs:3111-3121`）。そのまま登録すると、別の系の購読者が購読した直後に外れる（§6.1 の試作 A と、C からこの扱いを外した版）。
2. **executor が空いていれば、その場で watch する。** `WeakActorSystem` に `pub(crate) fn try_watch(&self, watcher, target, watch: bool) -> bool` を足す。
   中は `Executor::try_lend` を使う。`try_lend` は `lend`（`executor_value.rs:3597-3612`）と同じ後始末をするが、
   `try_lock` が取れなければ panic せずに `None` を返す。**確かめてから借りる 2 段にしない**
   （試作は `is_locked()` を見てから `lend` したが、それは確かめと借りの間に隙がある）。
   `lend` の中身を、取った guard を受ける関数に分け、`lend` と `try_lend` の両方から呼ぶ形がよい。
   系が無くなったあと（`ActorSystem` を drop したあと）も stream の handle は残りうる。今の main は unsubscriber が無いので
   系に触れずに戻るが、直したあとは購読のたびに `try_watch` を通る。`WeakActorSystem::upgrade`（`weak_actor_system.rs:68-70`）は
   系が無いと panic するので、`try_watch` は `self.executor.upgrade()` が `None` なら watch も post もせずに「済んだ」と答える。
   `terminate` したあと（系はまだある）は、境界が閉じているので post は捨てられる（`ChannelBoundary` の `posting_after_close_is_discarded`）。
   その場の watch も、終わった executor では何もしない形にする。この 2 つは試作で確かめていない（§4.2 の G4）。
3. **借りられていれば、通知を境界へ post する。** `UnsubscriberNotice { unsubscriber, subscriber, register: bool, bus: EventStreamBusWeak }`
   を `event_stream.rs` に `pub(crate)` で置く。境界は、`activate_unsubscriber`（借りていない所）で
   `WeakActorSystem::shard_boundary()`（新しい `pub(crate)`、`executor.boundary.clone()` を返す）から取り、`StreamSetup` に持つ。
   `Envelope::new(unsubscriber.clone(), Message::new(notice), unsubscriber)` を `boundary.post` する。

`Executor::deliver`（`executor_value.rs:3749-3767`）に、`StopDeadLetterListener` と同じ形の枝を足す。

```rust
if let Some(notice) = message.downcast_ref::<UnsubscriberNotice>() {
  let local = notice.subscriber.path().root().address() == self.root.root().address();
  let subscribed = notice.bus.upgrade().is_some_and(|bus| bus.has_subscriptions(&notice.subscriber));
  if notice.register {
    if local && subscribed {
      self.watch(&notice.unsubscriber, &notice.subscriber);
    }
  } else if !subscribed {
    self.unwatch(&notice.unsubscriber, &notice.subscriber);
  }
  return;
}
```

- 配送のときに購読を確かめ直すのは、その場の watch と post した watch の順が入れ替わりうるからである。
  確かめ直しを外すと、Register では「購読が無いのに watch が残る」、Unregister では「購読があるのに watch が消え、
  止まった購読者が外れない」が起きる。どちらも §5 の Quint で反例が出る。
- Unregister の確かめ直しは原典の `UnregisterIfNoMoreSubscribedChannels(actor) if eventStream.hasSubscriptions(actor)`
  （`EventStreamUnsubscriber.scala:49-50`）と同じである。Register の確かめ直しは原典に無い。原典は Register と
  Unregister が同じ mailbox を順に通るので、入れ替わりが起きないためである。
- 既存の `on_termination`（`executor_value.rs:726-731`）を使わなかった理由：(1) 止まった状態で購読した actor に答えられない。
  原典と今の `watch` は、止まっている相手にすぐ `Terminated` を返し、それで外れる（`EventStreamSpec` の 14 番）。
  (2) 系の中のすべての停止で呼ばれ、購読者でない actor の停止にも費用がかかる。(3) 原典の形は watch である。

### 3.4 直さないもの

- `EventStream::new(weak, debug)` で作った別の stream は、今のまま unsubscriber を始めない。原典の `new EventStream(system, false)`
  も、`startUnsubscriber` を呼ぶまで始まらない。
- unsubscriber の名前（`eventStreamUnsubscriber-0` から。原典は `-1` から）と、リスナーの path（`/system/DeadLetterListener`。原典は
  `/system/deadLetterListener`）の差は、この設計の範囲の外にする（報告に書いた）。
- 終わりの途中の抑制（`log-dead-letters-during-shutdown`）は、#191 の論点 8 のとおり未移植のままである。
  fraktor の `terminate` には途中の時間が無いので、既定（off）の観測は原典と同じになる（§6.1 の P7b）。

### 3.5 rustdoc とテストの注記で古くなる所

| 所 | 今の文 | 直す向き |
|:---|:---|:---|
| `event_stream.rs:74-78` | 起動で始めるものを、移植は求められたときに始める | unsubscriber は系の起動で始まる（loggers と unhandled の forwarder は今のまま） |
| `dead_letter_log_limit.rs:35-41`（`Unlimited`） | unsubscriber を始めないと循環する | 系の stream では unsubscriber が既定で動く |
| `dead_letter_settings.rs:24-40` | `start_dead_letter_listener` に直接渡す | setup に入れるか、`start_dead_letter_listener` で置き換える。時計は開始の時点の値 |
| `actor_system_value.rs:559-566` | 呼ばない系はリスナーを始めない | 既定の系は始めている。呼ぶと置き換える |
| `tests/event_stream_spec.rs:40-46`（テストの担当） | 移植の `ActorSystem::new` は unsubscriber を始めない | 15 番は系の stream を使う。13・14・16・17 番は debug の旗の口が無いので別の stream のまま（§7 の D4） |

## 4. テストの担当（Sonnet）への申し送り

### 4.1 red にするテスト（main で落ち、直したあとで通る）

どれも `FraktorSpec::new` の既定の系で、明示の開始（`start_dead_letter_listener`、`start_unsubscriber`）を呼ばない。
試作の確かめは `report-431-441-design-artifacts/tmp431_441_probe.rs` にある（使い捨て。そのまま足さない）。

| # | 原典 | 入力 | 期待 | main での結果 |
|:---|:---|:---|:---|:---|
| R1 | `EventStreamSpec.scala:380-395` | `spec.system().event_stream().init_unsubscriber(probe.ref_handle())` | `false` | `true`（落ちる） |
| R2 | `reference.conf:58`、`DeadLetterListener.scala:151-154` | 止めた echo actor に `1_i32` を tell | event stream の `Info` の購読者に 1 件。文面は `Message [i32] from <testActor の path> to <止めた actor の path> was not delivered. [1] dead letters encountered. If this is not an expected behavior then <止めた actor の path> may have terminated unexpectedly. This logging can be turned off or adjusted with configuration settings 'pekko.log-dead-letters' and 'pekko.log-dead-letters-during-shutdown'.`、source は止めた actor の path | 0 件（落ちる） |
| R3 | `DeadLetterListener.scala:111-122`、`reference.conf:58`・`:68` | 止めた actor に 11 件 tell | Info は 10 件。1〜9 件目は R2 と同じ形で `[n]`。10 件目は `[10] dead letters encountered, no more dead letters will be logged in next [5.000 min]. If this is …`。11 件目は出ない | 0 件（落ちる） |
| R4 | `EventStreamSpec.scala:320-347` の観測を debug なしで | 系の stream に actor を購読させ、止めて `Terminated` を待ち、系を回す | 同じ actor をもう一度購読すると `true`（外れていた） | `false`（落ちる） |
| R5 | `DeadLetterListener.scala:57-61`（アクターの中からの購読） | `pre_start` で系の stream に購読するアクターを作り、回してから止める | (a) 「already borrowed」の panic が起きない、(b) 止めたあと、もう一度購読すると `true` | (a) は通る、(b) は落ちる |

R5 の (a) は、試作 A（その場で watch するだけの形）を捕まえるためのものである。FraktorSpec の系は panic を catcher で
supervisor の判断に変えるので、`ok` のまま見逃しやすい。`pre_start` が 1 回だけ走ったこと、止める前に ping へ答えること、
または Error のイベントが 0 件であることを、あわせて確かめる（試作の `p4_…` は確かめが弱く、試作 A でも ok になった）。

R2・R3 は、Info を **event stream の `Info` の購読者**で確かめる。原典では、loglevel に関わらずリスナーは Info を stream へ
publish するので、この観測は原典と同じ意味になる。`EventFilter::info()` でも数えられるが、fraktor の event sink は loglevel を見ない。
`PekkoSpec` の既定（`loglevel = WARNING`）の原典では `EventFilter.info` がこの Info を拾わない。そのため、`EventFilter` で書くなら
「`reference.conf` の既定（INFO）の系」として書いたことを注記する。

順序：R3 は 1 件目から 10 件目までを順に受け、それぞれの `[n]` を確かめる。11 件目のあと `expect_no_message` で無いことを確かめる。

### 4.2 緑のまま保つもの（main で通り、直したあとも通る）

| # | 入力 | 期待 | 守るもの |
|:---|:---|:---|:---|
| G1 | 別の系の probe を、ある系の stream に購読させ、両方を回してから publish | probe に届く | §3.3 の 1（D3）。既存の `tests/dead_letters_on_sender_thread_regression_test.rs` の `a_tell_after_the_system_terminated_publishes_nothing` と `event_stream_spec.rs` の unhandled のケースが同じ所を見ている |
| G2 | mailbox に手紙を残したまま `terminate` し、そのあと tell。記録する sink を入れておく | `dead letters encountered` が 0 件 | §3.4 の終わりの扱い |
| G3 | 明示で `start_dead_letter_listener(Unlimited, None)` を呼んでから dead letter を 1 件 | Info が 1 件だけ（2 件にならない） | §3.2 の置き換え（D1） |
| G4（試作で確かめていない） | 系の `event_stream()` の handle を取っておき、(a) `terminate` のあと、(b) 系を drop したあとに、購読と購読の解除をする | panic しない。(b) は購読の表だけが変わる | §3.3 の 2 の、系が無いときの扱い。main では unsubscriber が無いので通る |

### 4.3 直したあとで落ちる既存のテスト（試作 C の全件の実行で 3 件）

どれも、リスナーか unsubscriber が動かないことを前提にした期待である。**期待をどう直すかは、テストの担当が決める**
（ここでは事実だけを書く）。

| テスト | 落ち方 | 原因 | 試作での確かめ |
|:---|:---|:---|:---|
| `tests/event_stream_spec.rs:355`（unhandled のケース） | `the unhandled message was not delivered`（`:371`） | 既定のリスナーの Info が `EventClass::any()` の購読者に届き、`receive_n(2)` の 1 枠を取る | 原典の `configUnhandled` は `log-dead-letters = off`。`other.system_mut().start_dead_letter_listener(DeadLetterSettings::new(Off, None))` を足すと通った |
| `src/kernel/executor/executor_value_test.rs:1290`（stage3 の費用の測り） | `sent.arc_clones()` が 10000（期待 4000） | 止まった actor への tell が dead letter になり、既定のリスナーが数える分の複製が増える | この mod の `system()`（`:1052`）を `ActorSystemSetup::empty().and(DeadLetterSettings::new(Off, None))` の `with_setup` にすると通った（D2 の口） |
| `tests/dead_letter_routing_property_test.rs:332`（`suppressed_event_for_a_stopped_subscriber_does_not_circulate`） | `left: []`（`:363`） | 止まった購読者が unsubscriber で外れるので、`SuppressedDeadLetter` がその購読者へ届かず、`DeadLetter` にもならない。原典どおりの観測である | 試していない。循環しないことを見る目的を残すなら、止まった購読者を購読させたままにする別の組み立てが要る |

試作 C で、ほかのテスト（fraktor-actor と fraktor-testkit の全件）は通った。明示の開始を前提にしたテスト
（`dead_letter_suspension_spec.rs:108`、`dead_letter_routing_property_test.rs:411-501`、`actor_system_value_test.rs:101-111`・`:1325-1342`、
`event_stream_spec.rs` の 13〜17 番）は、置き換え（D1）のおかげで変えずに通った。

### 4.4 原典のテストの移植の範囲

- `EventStreamSpec` の 15 番（L380）は、系の stream で書き直す（R1）。13・14・16・17 番は、原典では
  `actor.debug.event-stream = on` の系の stream を使う。fraktor には系の stream の debug の旗を入れる口が無いので、
  別の stream のまま残す（§7 の D4）。
- `DeadLetterListenerShutdownSpec` の 4 件は、どれも CoordinatedShutdown の途中で止める。fraktor に CoordinatedShutdown が無いので、
  この設計では移植できない。#414 の範囲である。
- 台帳の `actor-tests:EventStreamSpec`（`ledger/nodes.yaml:2625-2650`）の triage は、#431 のほかに #318（open）も挙げている。
  #431 を直しただけでは、このノードは green にならない。

## 5. Quint

### 5.1 判断

- 既存の `crates/fraktor-actor/specs/dead_letter_listener.qnt` と `docs/design/specs/dead_letter_listener_test.qnt` は**直さない**。
  どちらもリスナーの数え上げの状態機械だけを表している。この設計は数え上げを変えない。2 つとも、明示の開始を前提にした文を持たない
  （`start_dead_letter_listener`・`explicit`・`start-up` で grep して 0 件）。
- 起動の順そのもの（リスナー→unsubscriber）は、`with_setup` の中の一本道で、系を渡す前に終わる。入れ替わりは無いので、
  これだけならモデルは要らない。
- ただし §3.3 の watch の手順は、その場の watch と post した watch の 2 つの道を持ち、その順が入れ替わりうる。
  これは状態遷移なので、新しい小さなモデル `crates/fraktor-actor/specs/event_stream_unsubscriber.qnt` を足した。

### 5.2 モデルの中身

- 状態：`started`、`alive`、`subscribed`、`watched`、`pending`（post した通知、順に配送）、`terminatedQ`（unsubscriber 宛ての
  `Terminated`、順に配送）、`panicked`（借りている間の watch）。購読者は 0（リスナー。unsubscriber より先に購読できる唯一のもの）、1、2。
- action：`listenerSubscribesBeforeStart`、`startUnsubscriber`、`subscribe(s, inside)`、`unsubscribe(s, inside)`、`stop(s)`、
  `deliverNotice`、`deliverTerminated`。`inside` が「executor を借りている間の呼び出し」で、真なら post、偽ならその場で watch する。
- 不変条件 `invariant`：通知も `Terminated` も残っていない時点（`quiescent`）で、(1) 止まった購読者が残っていない（#431 の観測）、
  (2) 生きている購読者はすべて watch されている、(3) 購読の無い actor を watch していない。いつでも (4) watch しているのは生きている actor だけ、
  (5) 借りている間の watch が起きていない。

### 5.3 確かめたこと（quint 0.32.0）

| 確かめ | コマンド | 結果 |
|:---|:---|:---|
| 型 | `quint typecheck crates/fraktor-actor/specs/event_stream_unsubscriber.qnt` | 通った |
| run | `quint test …` | 8 件すべて通った（正しい形の 5 件、壊した形の 3 件） |
| CI と同じ模擬 | `bash scripts/quint-check-specs.sh`（全仕様） | exit 0。この仕様は `No violation found`、トレースの長さ max=21 |
| 長い模擬 | `quint run --invariant=invariant --max-steps=40 --max-samples=30000 --seed=1/2/3` | 3 回とも `No violation found` |
| (a) 壊した版で違反 | `--step=stepBugNoRegisterRecheck` / `stepBugNoUnregisterRecheck` / `stepBugSyncInside`（`--max-steps=20 --max-samples=10000 --seed=7`） | 3 つとも `[violation]`。それぞれ (3)・(1)・(5) の不変条件だけを指定しても違反した。run の `bug…Test` 3 件も、具体の手順で違反を示す |
| (b) 各 action が起きる | `--witnesses`（seed 7、1 万件） | startUnsubscriber 100%、リスナーの先の購読 49.74%、post 99.89%、通知の配送 99.58%、`Terminated` の配送 98.70%、stop 99.96%、unsubscribe 91.67%。不変条件が空振りしていない証として、「購読者がいる静かな状態」66.23%、「停止のあとの静かな状態」91.06% |

最初の版では、`startUnsubscriber` が止まった購読者に `Terminated` を返さず、正しい形でも違反が出た。本番の
`activate_unsubscriber` は既存の購読者を 1 つずつ watch し、止まっていれば `Terminated` が返る。モデルをそれに合わせて直した。

### 5.4 本番との対応（直したあとの形。muse の変更が入ったら照らし直す）

| モデル | 本番（§3 の形） |
|:---|:---|
| `listenerSubscribesBeforeStart` | `with_setup` の中の `start_dead_letter_listener`（3 つの channel への購読。まだ unsubscriber が無い） |
| `startUnsubscriber` | `with_setup` の最後の `start_unsubscriber` → `activate_unsubscriber`（既存の購読者をその場で watch） |
| `subscribe(s, false)` / `unsubscribe(s, false)` | `register_with_unsubscriber` / `unregister_if_no_more_subscribed_channels` の、`try_watch` が借りられた道 |
| `subscribe(s, true)` / `unsubscribe(s, true)` | 同じ関数の、`try_watch` が `false` を返して `UnsubscriberNotice` を post する道 |
| `deliverNotice` | `Executor::deliver` の `UnsubscriberNotice` の枝（確かめ直しのあとで watch / unwatch） |
| `stop(s)` | executor が actor を止め、watcher へ `Terminated` を出す（watch はそこで消える） |
| `deliverTerminated` | unsubscriber の handler（`start_unsubscriber` の closure）が `bus.unsubscribe_all` する |
| `watchedAfterWatch` / `terminatedAfterWatch` | `Executor::watch`（`executor_value.rs:3098-3122`。止まっている相手には `enqueue_termination`） |

### 5.5 検査の範囲と見られないもの

- 別の系の購読者（§3.3 の 1）はモデルの外である。モデルの購読者はすべて同じ系にいる。
- 系が終わったあとや drop したあとの購読（§3.3 の 2 の後半、G4）も表していない。
- 本当のスレッドの競合（#234 の複数スレッドの executor）は表していない。`inside` は「`try_lock` が取れなかった」を 1 つの旗で表すだけである。
- #240 の古い止めの封筒は表していない。
- 購読は「その actor のすべての channel」をまとめて表した。channel ごとの一部の解除は、本番では `has_subscriptions` で早く戻るので
  unregister の道に来ない。
- 状態は購読者 3 人、post の待ちは 3 件までに絞った。模擬なので、すべての状態を尽くしてはいない。

## 6. 試作で比べたもの

使い捨ての worktree（origin/main 5af2eb3 から）で 3 案を作り、`cargo test -p fraktor-actor -p fraktor-testkit --features fraktor-actor/test-support --no-fail-fast`
を全件流して比べた。worktree は消した。差分と落ちたテストの一覧は報告に付けた。

### 6.1 3 案と結果

| 案 | 形 | 全件の結果 | 探りのテスト |
|:---|:---|:---|:---|
| A | §3.1・§3.2 だけ（unsubscriber はその場で watch） | 4 件落ちた：unhandled のケース、stage3 の費用、循環のケース、`a_tell_after_the_system_terminated_publishes_nothing`（別の系の collector が購読した直後に外れた） | R1〜R3 は通った。R5 の `pre_start` の購読が「already borrowed」で panic した（catcher に呑まれて ok に見えた） |
| B | A ＋ watch をいつも境界へ post ＋ 配送のときに別の系の購読者を watch しない | 10 件落ちた：A のうち別の系の 1 件を除く 3 件に加え、`adaptor::channel_boundary` の 3 件（生成の直後に境界に封筒が残る）、stage3 の `run_one` の 2 件、`receive_timeout_clock_test` の `await_envelope` の 2 件 | R5 の panic は消えた |
| C | B ＋ 空いていればその場、借りられていれば post ＋ 配送のときの確かめ直し ＋ その場の道でも別の系の購読者を登録しない | 3 件落ちた（§4.3。どれもリスナーか unsubscriber が動かない前提の期待） | R1〜R5、G1〜G3 がすべて通った |

C の別の系の扱いは、外して確かめた（探りと event_stream_spec だけを流した）。外すと G1 と unhandled のケース（`Off` にしても）が落ち、別の系の購読者は購読の直後に外れた。
A の全件の `a_tell_after_the_system_terminated_publishes_nothing` も同じ原因で落ちた。つまりこの扱いは要る。B の全件の実行には、配送の側の扱いがもう入っていた。

### 6.2 試作の出力（C）

- R1：`init_unsubscriber on system stream = false`
- R2：`source=pekko://DeadLetterDefault/user/$0 text=Message [i32] from pekko://DeadLetterDefault/system/testActor-2 to pekko://DeadLetterDefault/user/$0 was not delivered. [1] dead letters encountered. If this is not an expected behavior then pekko://DeadLetterDefault/user/$0 may have terminated unexpectedly. This logging can be turned off or adjusted with configuration settings 'pekko.log-dead-letters' and 'pekko.log-dead-letters-during-shutdown'.`
- R3 の 10 件目：`… was not delivered. [10] dead letters encountered, no more dead letters will be logged in next [5.000 min]. If this is not …`。11 件目は来なかった
- R4：`resubscribe after termination = true`
- R5：`pre_start` の購読で panic せず、止めたあとの再購読は `true`
- G1：別の系の probe が `M(7)` を受けた
- G2：`dead-letter Info across terminate = 0`

同じ探りを main で流すと、R1 は `true`、R2 は `expected 1 event(s) … but found 0`、R3 は 3 秒の待ちで時間切れ、R4 は `false` で落ちた。
R5 の panic の無さ、G1・G2 は main でも通った。

## 7. テストの前に決めること（6 件）

それぞれ設計の担当の案と根拠を付ける。公開 API と守りの仕組みに関わるので、この文書では決めない。
参考値は Jev（TypeSafe AI、jev-latest）の確率と確信度である。Jev に渡したのは、各案とこの表の根拠を英語で要約した state だけで、リポジトリや試作は見ていない。
高い値でも証拠にはしない（決め手は §6 の試作と行つきの一次情報である）。

| # | 決めること | 設計の担当の案 | 根拠と、ほかの案 | 参考値（Jev） |
|:---|:---|:---|:---|:---|
| D1 | `start_dead_letter_listener` の意味 | 動いているリスナーを置き換える | 既存の呼び方（すべて生成の直後に 1 回）が変えずに通り、リスナーが 1 つに保たれる（G3）。ほかの案：今のまま足す（Info が 2 件になる）、口を消す（既存のテストの 7 か所と利用者の呼び方が壊れる） | 置き換え 0.82（足す 0.04、消す 0.14）、確信度 0.73 |
| D2 | 生成のときに設定を渡す口 | `impl Setup for DeadLetterSettings`。`with_setup` が読む。FraktorSpec に setup を受ける constructor は足さない | `DispatchSettings`・`GuardianSupervisorStrategy` と同じ前例。原典の「設定で `log-dead-letters = off`」に当たり、リスナーを 1 度も作らない（stage3 の費用のテストはこれで通った）。FraktorSpec の系は D1 の `Off` での置き換えで足りる（unhandled のケースはこれで通った） | setup の値 0.99、確信度 0.98 |
| D3 | 別の系の購読者 | unsubscriber に登録しない（path の address で見分ける） | fraktor の `watch` は別の系を見られず、登録すると購読の直後に外れる（試作 A・B）。原典は系をまたいで watch するので、止まった別の系の購読者が自動で外れない点が原典より弱い。同じ名前の系が 2 つあると見分けられない。原典に合わせる直しは、系をまたぐ watch（今は文書にある移植の限り）の判断になる。採るなら原典からの新しいずれなので、差の一覧の決まりのとおり、本番の PR の前に issue を立てて行を足す | 登録しない 0.89（系をまたぐ watch を先に 0.09）、確信度 0.83 |
| D4 | 系の stream の debug の旗（`pekko.actor.debug.event-stream`） | 口を足さない。`EventStreamSpec` の 13・14・16・17 番は別の stream のまま | 今の移植はその形で通っている。足すなら `with_setup` が読む setup の値（D2 と同じ形）になるが、#431 を直すのに要らない | 口を足さない 0.88、確信度 0.76 |
| D5 | 既定のリスナーの時計 | 開始の時点の時計を使う（今のまま）。rustdoc に「生成のあとの `set_clock` は既定のリスナーに届かない。手で回す時計が要るテストは、`set_clock` のあとで `start_dead_letter_listener` を呼ぶ」と書く | 既存の `dead_letter_suspension_spec.rs:106-108` はその順で通っている。ほかの案：時計を sink と同じ共有の欄にして後から入れたものも読む（一時停止の途中で時計を替えると期限がずれるので、`set_clock` の受け渡しの決まりを足すことになる）。この点は試作で確かめていない | 開始の時点 0.99、確信度 0.98 |
| D6 | #240（古い止めの封筒） | この設計に入れない。#240 のまま残す | §2.6 のとおり、置き換えでも #240 の条件は広がらない。入れるなら、止めの封筒にリスナーの参照を持たせ、今のリスナーと同じときだけ止める | 分けたまま 0.99、確信度 0.98 |

D1 と D4 は確信度が 0.8 を下回る。D1 は試作 C で既存の呼び出しがすべて通ったことで裏取りした。D4 は #431 の直しに要らないので、急がない。
決めきれなければ、D5 は共有の欄の形を試作して比べるのがよい（試作していない）。

## 8. 差の一覧で閉じる行

`docs/pekko-differences.md` の #431 と #441 の行の「fraktor の今の振る舞い」の欄を、「今の main」と「#431・#441 の設計の目標」に分けて書き直した。
状態は open のままである。本番が直ったときに、行を消すか閉じる。
