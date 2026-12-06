# `#1658` `LoggingFSM`（ローリングイベントログ・`debug.fsm` 出力）設計メモ

- 対象 issue：[#1658](https://github.com/ideo-plus/fraktor-rs/issues/1658)（FSM の `LoggingFSM` を移植し `FSMActorSpec` の 2 件を通す）
- 作成系統・モデル：`antigravity / gemini-4-neon-medium`
- 原典参照：Apache Pekko `v2.0.0`（commit `879512455865e4a81433c8c96fd11c2b95c5bd7d`）
  - `actor/src/main/scala/org/apache/pekko/actor/FSM.scala:171, 596-617, 733, 963-1026`
  - `actor-tests/src/test/scala/org/apache/pekko/actor/FSMActorSpec.scala:263-313, 315-333`
- 対象既存実装：
  - `crates/fraktor-actor-kernel/src/kernel/actor/fsm.rs`
  - `crates/fraktor-actor-kernel/src/kernel/actor/fsm_view.rs`
  - `crates/fraktor-actor-kernel/src/kernel/actor/debug_settings.rs`
  - `crates/fraktor-actor-kernel/src/kernel/actor/actor_context.rs`
  - `crates/fraktor-actor-kernel/src/kernel/executor/executor_value.rs:3140`（`publish_debug`）

---

## 1. 原典 Pekko `v2.0.0` の仕様（`file:line`）

| 機能 | 原典の場所と行 | 原典の振る舞い |
| :--- | :--- | :--- |
| `FSM.LogEntry[S, D]` | `FSM.scala:171` | `final case class LogEntry[S, D](stateName: S, stateData: D, event: Any)` |
| `LoggingFSM.logDepth` | `FSM.scala:967` | 既定 `0`。`logDepth > 0` のとき固定長リングバッファへ直近 `logDepth` 件を記録する |
| `LoggingFSM.debugEvent` | `FSM.scala:733, 969` | 既定 `FSM` は `false`、`LoggingFSM` は `context.system.settings.FsmDebugEvent`（`pekko.actor.debug.fsm`）を読む |
| `processEvent` 前後ログ＋記録 | `FSM.scala:986-1009` | (1) `debugEvent` なら `processing <event> from <srcstr> in state <stateName>`（`srcstr` は `String` / `"timer " + name` / `ActorRef.toString` / `"unknown"`）を `log.debug`。(2) `logDepth > 0` なら**状態関数を呼ぶ前**に `(stateName, stateData, event)` をリングバッファへ記録。(3) `super.processEvent` 実行後、`debugEvent && oldState != newState` なら `transition <oldState> -> <newState>` を `log.debug` |
| `startTimer` の debug ログ | `FSM.scala:596-598` | `debugEvent` なら `setting [repeating ]timer '<name>'/<timeout>: <msg>` を `log.debug` |
| `cancelTimer` の debug ログ | `FSM.scala:611-613` | `debugEvent` なら `canceling timer '<name>'` を `log.debug` |
| `getLog` | `FSM.scala:1016-1024` | 最古から最新の順（oldest-first）で `IndexedSeq[LogEntry[S, D]]` を返す。アクター再起動でリセットされる（L1014） |

---

## 2. Rust での API の形と既存 `Fsm` との統合

Scala の `trait LoggingFSM[S, D] extends FSM[S, D]` は stackable trait だが、fraktor の `Fsm<S, D>`（`fsm.rs:136`）はビルダー型の具象構造体（`start_with`・`when`・`with_state_display`・`on_transition`・`on_termination`・`initialize`）として設計されている。別構造体 `LoggingFsm<S, D>` を複製すると `Fsm` と `TestFsmRef` の二重保守になるため、**既存の `Fsm<S, D>` にオプトイン API を追加する形**を採る。

### 2.1 `DebugSettings`（`crates/fraktor-actor-kernel/src/kernel/actor/debug_settings.rs`）

既存の `receive`・`autoreceive`・`lifecycle`・`event_stream` と並べ、`pekko.actor.debug.fsm` に対応するフラグを追加する：

```rust
pub struct DebugSettings {
  receive: bool,
  autoreceive: bool,
  lifecycle: bool,
  event_stream: bool,
  fsm: bool,
}

impl DebugSettings {
  #[must_use]
  pub const fn with_fsm(mut self, enabled: bool) -> Self { ... }
  pub const fn fsm(&self) -> bool { self.fsm }
}
```

### 2.2 `FsmLogEntry<S, D>`（新ファイル `crates/fraktor-actor-kernel/src/kernel/actor/fsm_log_entry.rs`）

1 ファイル 1 型規約（`type-per-file`）に従い独立ファイルで定義する：

```rust
#[derive(Clone, Debug)]
pub struct FsmLogEntry<S, D> {
  state_name: S,
  state_data: D,
  event: Message,
}

impl<S, D> FsmLogEntry<S, D> {
  pub fn new(state_name: S, state_data: D, event: Message) -> Self { ... }
  pub fn state_name(&self) -> &S { &self.state_name }
  pub fn state_data(&self) -> &D { &self.state_data }
  pub fn event(&self) -> &Message { &self.event }
}
```

### 2.3 `FsmLogReader<S, D>`（新ファイル `crates/fraktor-actor-kernel/src/kernel/actor/fsm_log_reader.rs`）

`FSMActorSpec.scala:321` の `case Event("log", _) => stay().replying(getLog)` を既存の `FsmView<S>` の型シグネチャを一切壊さずに書くため、`with_log_depth` が共有ハンドル `FsmLogReader<S, D>` を返す設計とする：

```rust
#[derive(Clone)]
pub struct FsmLogReader<S, D> {
  entries: Arc<LockCell<VecDeque<FsmLogEntry<S, D>>>>,
}

impl<S: Clone, D: Clone> FsmLogReader<S, D> {
  /// Returns recorded entries in oldest-first order, mirroring `LoggingFSM.getLog`.
  pub fn get_log(&self) -> Vec<FsmLogEntry<S, D>> {
    self.entries.with(|buf| buf.iter().cloned().collect())
  }
}
```

- `Fsm<S, D>` 自体に `D: Clone` 制約を追加しない（既存の `Fsm::with_state_display` がメソッド側にのみ `S: Display` を付けるのと同じ方針）。
- アクター再起動時は `Props` ファクトリが新しい `Fsm` と新しい `VecDeque` を作るため、原典 `FSM.scala:1014` の「再起動でログが失われる」仕様を自然に満たす。

### 2.4 `Fsm<S, D>` への追加メソッド（`fsm.rs`）

```rust
impl<S, D> Fsm<S, D> {
  /// Enables `LoggingFSM` debug logging when `DebugSettings::fsm()` is true.
  pub fn enable_logging(&mut self) {
    self.logging_enabled = true;
  }

  /// Enables `LoggingFSM` and allocates a rolling event log of capacity `depth`.
  /// Returns a handle whose `get_log()` reads entries in oldest-first order.
  pub fn with_log_depth(&mut self, depth: usize) -> FsmLogReader<S, D>
  where
    S: Clone + Send + Sync + 'static,
    D: Clone + Send + Sync + 'static,
  {
    self.logging_enabled = true;
    self.log_depth = depth;
    ...
  }

  /// Registers a `Display` formatter for state data `D` in `processing Event(e, d)` debug logs.
  pub fn with_data_display(&mut self)
  where
    D: core::fmt::Display,
  {
    self.data_display = Some(|data: &D| alloc::format!("{data}"));
  }
}
```

### 2.5 `ActorContext` 内部接続（`actor_context.rs`）

既存の `publish_warning` / `publish_error`（`actor_context.rs:556-569`）と並べて以下を `pub(crate)` で追加し、`Executor::publish_debug`（`executor_value.rs:3140`）へ委譲する：

- `pub(crate) fn debug_fsm_enabled(&self) -> bool`
- `pub(crate) fn publish_debug(&self, message: &str)`

---

## 3. 内部状態・ロック・`no_std` との関係

- **内部状態**：
  - `logging_enabled: bool`（既定 `false`）
  - `log_depth: usize`（既定 `0`）
  - `rolling_log: Option<Arc<LockCell<VecDeque<FsmLogEntry<S, D>>>>>`（`log_depth > 0` のときのみ確保）
  - `data_display: Option<fn(&D) -> String>`（既定 `None`、未登録時は `null` または型名／`()` は `null` 相当）
- **ロック安全性**：
  - `LockCell::with` 内で `VecDeque::pop_front` / `push_back` / `iter().cloned().collect()` のみを完結させ、ロック保持中に外部コールバックや `publish_debug` を呼ばない（`AGENTS.md` の閉区間ロック規約準拠）。
- **`no_std` 互換**：
  - `alloc::collections::VecDeque`・`alloc::format!`・`alloc::vec::Vec`・`crate::kernel::sync::{Arc, LockCell}` のみを使用し、`std` および `#[cfg(feature = "std")]` を一切使わない。`thumbv7em-none-eabihf` でそのままビルド可能。
- **タイマー debug ログの時刻書式**：
  - `FSMActorSpec.scala:297` は `"setting timer 't'/1500 milliseconds: Shutdown"` を期待する（`Duration::as_millis()` を使い `"<ms> milliseconds"` 形式、または原典 `FiniteDuration.toString` 互換の整形ヘルパを `no_std` で持つ）。
  - タイマー開始・解除は `FsmView` が `FsmTimerOp::Start` / `Cancel` を積み `flush_timer_ops` で実行する経路（`fsm_view.rs:96-116`）で `logging_enabled && context.debug_fsm_enabled()` を確認して `context.publish_debug(...)` を呼ぶ。

---

## 4. 移植対象 2 ケースの Rust 試験本文（`#1658` 実装時に `crates/fraktor-actor/tests/fsm_actor_spec.rs` へ追加）

以下の 2 ケースは上記 API（`DebugSettings::with_fsm`・`Fsm::enable_logging`・`Fsm::with_log_depth`・`FsmLogEntry`）の実装前はコンパイルできないため、設計メモに本文を固定する。実装 PR で `crates/fraktor-actor/tests/fsm_actor_spec.rs` へ配置して `#[ignore]` を外して通す。

```rust
// "log events and transitions if asked to do so" (`FSMActorSpec.scala:263-313`)
#[test]
#[ignore = "https://github.com/ideo-plus/fraktor-rs/issues/1658"]
fn logs_events_and_transitions_if_asked_to_do_so() {
  let setup = ActorSystemSetup::empty()
    .with(LoggingSettings::defaults().with_log_level(LogLevel::Debug))
    .with(DebugSettings::defaults().with_fsm(true));
  let mut spec = FraktorSpec::with_setup("fsmEvent", setup);
  let test_actor = spec.test_actor();
  let filter = EventFilter::debug().with_occurrences(5);

  spec.intercept(&filter, |spec| {
    let fsm = TestFsmRef::new(spec.system_mut(), move || {
      let test_actor = test_actor.clone();
      let mut fsm: Fsm<i32, ()> = Fsm::new();
      fsm.enable_logging();
      fsm.with_state_display();
      fsm.start_with(1, ());
      fsm.when(1, |_context, view, event, _| match word(event)? {
        | "go" => {
          view.start_single_timer("t", Message::new(FsmStopReason::Shutdown), Duration::from_millis(1500));
          Some(FsmState::goto(2))
        },
        | _ => None,
      });
      fsm.when(2, |_context, view, event, _| match word(event)? {
        | "stop" => {
          view.cancel_timer("t");
          Some(FsmState::stop())
        },
        | _ => None,
      });
      fsm.on_termination(move |_context, reason, _, _| {
        test_actor.tell(Reason::of(reason), test_actor.clone());
      });
      fsm
    });

    let name = fsm.actor_ref().path().to_string();
    let mut probe = TestProbe::new(spec.system_mut());
    let _ = spec.system().event_stream().subscribe(Some(probe.ref_handle()), EventClass::of::<LoggingDebug>());

    fsm.tell("go", spec.test_actor());
    let first = probe.expect_msg_type_within::<LoggingDebug>(Duration::from_secs(1));
    assert_eq!(first.log_source(), name);
    assert!(first.message().starts_with("processing Event(go,null) from Actor["), "{}", first.message());

    let second = probe.expect_msg_type_within::<LoggingDebug>(Duration::from_secs(1));
    assert_eq!(second.log_source(), name);
    assert_eq!(second.message(), "setting timer 't'/1500 milliseconds: Shutdown");

    let third = probe.expect_msg_type_within::<LoggingDebug>(Duration::from_secs(1));
    assert_eq!(third.log_source(), name);
    assert_eq!(third.message(), "transition 1 -> 2");

    fsm.tell("stop", spec.test_actor());
    let fourth = probe.expect_msg_type_within::<LoggingDebug>(Duration::from_secs(1));
    assert_eq!(fourth.log_source(), name);
    assert!(fourth.message().starts_with("processing Event(stop,null) from Actor["), "{}", fourth.message());

    let fifth = probe.expect_msg_type_within::<LoggingDebug>(Duration::from_secs(1));
    assert_eq!(fifth.log_source(), name);
    assert_eq!(fifth.message(), "canceling timer 't'");

    spec.expect_msg_within(Duration::from_secs(1), &Reason::Normal);
    probe.expect_no_message(Duration::from_secs(1));
    let _ = spec.system().event_stream().unsubscribe(Some(probe.ref_handle()), EventClass::of::<LoggingDebug>());
  });

  spec.terminate();
}

// "fill rolling event log and hand it out" (`FSMActorSpec.scala:315-333`)
#[test]
#[ignore = "https://github.com/ideo-plus/fraktor-rs/issues/1658"]
fn fills_rolling_event_log_and_hands_it_out() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let fsm = TestFsmRef::new(spec.system_mut(), || {
    let mut fsm: Fsm<i32, i32> = Fsm::new();
    let log_reader = fsm.with_log_depth(3);
    fsm.start_with(1, 0);
    fsm.when(1, move |_context, _view, event, count| match word(event)? {
      | "count" => Some(FsmState::stay().using(*count + 1)),
      | "log" => Some(FsmState::stay().replying(log_reader.get_log())),
      | _ => None,
    });
    fsm
  });

  let sender = spec.test_actor();
  let entries_as_tuples = |entries: Vec<FsmLogEntry<i32, i32>>| -> Vec<(i32, i32, &'static str)> {
    entries
      .into_iter()
      .map(|e| (*e.state_name(), *e.state_data(), *e.event().downcast_ref::<&'static str>().expect("str event")))
      .collect()
  };

  fsm.tell("log", sender.clone());
  let first: Vec<FsmLogEntry<i32, i32>> = spec.expect_msg_type_within(Duration::from_secs(1));
  assert_eq!(entries_as_tuples(first), vec![(1, 0, "log")]);

  fsm.tell("count", sender.clone());
  fsm.tell("log", sender.clone());
  let second: Vec<FsmLogEntry<i32, i32>> = spec.expect_msg_type_within(Duration::from_secs(1));
  assert_eq!(entries_as_tuples(second), vec![(1, 0, "log"), (1, 0, "count"), (1, 1, "log")]);

  fsm.tell("count", sender.clone());
  fsm.tell("log", sender);
  let third: Vec<FsmLogEntry<i32, i32>> = spec.expect_msg_type_within(Duration::from_secs(1));
  assert_eq!(entries_as_tuples(third), vec![(1, 1, "log"), (1, 1, "count"), (1, 2, "log")]);

  spec.terminate();
}
```
