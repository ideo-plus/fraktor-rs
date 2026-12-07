# 設計メモ：#1395 `LoggingTestKit`（typed 系のログ期待値検証、T5）

- **対象 Issue**: [#1395](https://github.com/ideo-plus/fraktor-rs/issues/1395)（解けるケース数：約 14+ 件 — `StashSpec` 7 件・`DeferredSpec` 4 件・`WatchSpec` 1 件・`ActorContextSpec` 3+ 件、さらに T5 の 9 ノードの共通基盤）
- **原典（Pekko `v2.0.0`）**:
  - `pekko/actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/scaladsl/LoggingTestKit.scala:35-214`
  - `pekko/actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/LoggingTestKitImpl.scala:36-172`
  - `pekko/actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/LoggingEvent.scala`
  - `pekko/actor-testkit-typed/src/main/resources/reference.conf`（`filter-leeway = 3s`・`expect-no-message-default = 100ms`）
  - `pekko/actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/scaladsl/StashSpec.scala:460-570`
  - `pekko/actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/DeferredSpec.scala`
  - `pekko/actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/WatchSpec.scala`
- **参照した既存実装**:
  - `crates/fraktor-testkit-typed/src/test_kit_settings.rs`（`expect_no_message_default_timeout` 既存、`filter_leeway` を追加）
  - `crates/fraktor-testkit-typed/src/system_driver.rs`（`SystemDriver::run_until` でテストスレッドから系を駆動）
  - `crates/fraktor-testkit/src/event_filter/event_filter_value.rs`（classic `EventFilter` の原因型／階層照合パターン）
  - `crates/fraktor-actor-kernel/src/kernel/actor_system/actor_system_value.rs`（`event_sink` / `set_event_sink` / `event_stream`）

---

## 1. 原典の既定の振る舞い（一切弱めずそのまま保つ）

classic `EventFilter` と異なり、typed `LoggingTestKit` は以下の既定契約を持つ（`LoggingTestKitImpl.scala:37-38, 86-120`）：

| 項目 | 原典の既定値・契約 | 根拠 |
|---|---|---|
| `occurrences` | **既定 `1`**（classic `EventFilter` の `Int.MaxValue` ではない）。`usize::MAX` を明示したときのみ件数無制限 | `LoggingTestKitImpl.scala:38, 81, 88` |
| `check_excess` | **既定 `true`**。期待回数を超えて一致した場合、`"Received {-todo} excess messages on ..."` で失敗する | `LoggingTestKitImpl.scala:38, 114-115` |
| `occurrences == 0` | ブロック終了後、`settings.expect_no_message_default_timeout()`（既定 `dilated(100ms)`）の間さらに系を駆動して非同期の余剰ログが無いか確かめる | `LoggingTestKitImpl.scala:108-109` |
| 待機上限 | `settings.filter_leeway()`（既定 `dilated(3s)`）。不足時は `"Timeout (...) waiting for {todo} messages on ..."` で失敗する | `LoggingTestKitImpl.scala:111-113` |
| フィルタ解除 | `try / finally`（Rust では RAII Drop ガード）で、ブロック正常終了・panic どちらでもフィルタを確実に外し、`todo` を `occurrences` にリセットする | `LoggingTestKitImpl.scala:117-120` |
| `empty` の照合 | 条件未指定でも `matches` は全条件 `forall`（`true`）になる点に注意しつつ、ファクトリメソッド（`info` / `warn` / `error` / `dead_letters` / `custom`）で絞り込む | `LoggingTestKitImpl.scala:61-68`, `LoggingTestKit.scala:126-213` |

---

## 2. モジュール構成と型設計（`crates/fraktor-testkit-typed/src/logging_test_kit/`、1 ファイル 1 型）

`crates/fraktor-testkit-typed/src/logging_test_kit.rs` が直下の子モジュールを `pub use` で配線する（`syn-check` `module-wiring`・`type-per-file` 準拠）：

1. **`logging_event.rs` — `pub struct LoggingEvent`**:
   - 原典 `org.apache.pekko.actor.testkit.typed.LoggingEvent` に対応。
   - フィールド：`level: LogLevel`、`logger_name: String`、`message: String`、`source: String`（`pekkoSource`）、`cause_name: Option<String>`、`cause_type_id: Option<TypeId>`、`mdc: BTreeMap<String, String>`。
   - `LoggingEvent::from_log_event(event: &dyn LogEvent) -> Self` で kernel の `LogEvent` から変換する（`Error` の `cause_name` と `ErrorCause` の具体 `TypeId` も保持）。
2. **`logging_test_kit_value.rs` — `pub struct LoggingTestKit`**:
   - 保持フィールド（`LoggingTestKitImpl.scala:44-54` と 1 対 1）：
     - `occurrences: usize`（既定 `1`）
     - `log_level: Option<LogLevel>`
     - `logger_name: Option<String>`
     - `source: Option<String>`
     - `message_contains: Option<String>`
     - `message_regex: Option<Regex>`（`regex-lite`）
     - `cause_type: Option<(TypeId, &'static str)>`（および名前照合 `cause_name: Option<String>`）
     - `mdc: BTreeMap<String, String>`
     - `check_excess: bool`（既定 `true`）
     - `custom: Option<Arc<dyn Fn(&LoggingEvent) -> bool + Send + Sync>>`
   - ファクトリメソッド（`LoggingTestKit.scala:126-214`）：
     - `empty() -> Self`
     - `message_contains(str: impl Into<String>) -> Self`
     - `debug(message_includes: impl Into<String>) -> Self`
     - `info(message_includes: impl Into<String>) -> Self`
     - `warn(message_includes: impl Into<String>) -> Self`
     - `warn_cause<A: Any + 'static>() -> Self`
     - `error(message_includes: impl Into<String>) -> Self`
     - `error_cause<A: Any + 'static>() -> Self`
     - `error_cause_name(cause_name: impl Into<String>) -> Self`（kernel の名前付き例外 `IllegalStateException` 等の照合用）
     - `custom(predicate: impl Fn(&LoggingEvent) -> bool + Send + Sync + 'static) -> Self`
     - `dead_letters() -> Self`（`LogLevel::Info` + `".*was not delivered.*dead letters encountered.*"`、`LoggingTestKit.scala:213`）
   - ビルダーメソッド（`LoggingTestKit.scala:47-97`）：
     - `with_occurrences(self, occurrences: usize) -> Self`
     - `with_log_level(self, level: LogLevel) -> Self`
     - `with_logger_name(self, name: impl Into<String>) -> Self`
     - `with_source(self, source: impl Into<String>) -> Self`
     - `with_message_contains(self, text: impl Into<String>) -> Self`
     - `with_message_regex(self, pattern: &str) -> Self`
     - `with_cause<A: Any + 'static>(self) -> Self`
     - `with_mdc(self, mdc: BTreeMap<String, String>) -> Self`
     - `with_check_excess(self, check_excess: bool) -> Self`
     - `with_custom(self, predicate: impl Fn(&LoggingEvent) -> bool + Send + Sync + 'static) -> Self`
   - 実行メソッド（`LoggingTestKit.scala:102, 111`）：
     - `matches(&self, event: &LoggingEvent) -> bool`
     - `expect<T, M: Send + 'static>(&self, system: &ActorSystem<M>, code: impl FnOnce() -> T) -> T`
     - `expect_with_settings<T, M: Send + 'static>(&self, system: &ActorSystem<M>, settings: TestKitSettings, code: impl FnOnce() -> T) -> T`
3. **`log_capture_sink.rs` — `pub(crate) struct LogCaptureSink`**（内部 `EventSink` チェイン + RAII ガード）:
   - `expect` 開始時に `system.classic().event_sink()` の既存シンクを保持しつつ、`LogCaptureSink`（既存シンクへも転送するデコレータ）を `system.classic().set_event_sink(...)` で差し込む。
   - **ネスト対応**：`LoggingTestKit::expect` を入れ子で呼んでも、外側の `LogCaptureSink` へイベントを転送し、Drop ガードが内側のシンクだけを外して元に戻す（`EventSink` のスタック構造）。
   - **ロック安全性**：`LogCaptureSink::publish` は `AtomicIsize`（`todo`）とマッチ判定のみを行い、ロック保持中に外部シンクや `custom` 述語を呼ばない（`AGENTS.md` `lock-callback` 準拠）。
   - **駆動ループ**：`SystemDriver::new(system.classic().downgrade()).run_until(...)` で `occurrences == 0` のときは `expect_no_message_default_timeout()`、`occurrences > 0` のときは `filter_leeway()` まで駆動しながら `todo` を監視する。
4. **`crates/fraktor-testkit-typed/src/test_kit_settings.rs`**:
   - `pub fn filter_leeway(&self) -> Duration { self.dilated(Duration::from_secs(3)) }` を追加（原典 `reference.conf`: `pekko.actor.testkit.typed.filter-leeway = 3s`）。

---

## 3. 解けるケースの本文（`#[ignore = "https://github.com/ideo-plus/fraktor-rs/issues/1395"]` 付き）

### 3.1 `LoggingTestKit` 自身の契約テスト＋負の対照（`crates/fraktor-testkit-typed/tests/testkit/logging_test_kit_spec.rs`）

```rust
use std::panic::{self, AssertUnwindSafe};

use fraktor_actor_kernel::kernel::actor::logging::{Error, Info, LogLevel};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, logging_test_kit::LoggingTestKit};

#[test]
#[ignore = "https://github.com/ideo-plus/fraktor-rs/issues/1395"]
fn logging_test_kit_must_match_expected_info_log_once_by_default() {
  let kit = ActorTestKit::new("LoggingTestKitInfo");
  LoggingTestKit::info("hello-typed").expect(kit.system(), || {
    kit.system().classic().event_stream().publish(Info::new(
      String::from("test-source"),
      0,
      "hello-typed world",
    ));
  });
  kit.shutdown();
}

#[test]
#[ignore = "https://github.com/ideo-plus/fraktor-rs/issues/1395"]
fn logging_test_kit_must_fail_when_expected_log_is_missing() {
  let kit = ActorTestKit::new("LoggingTestKitMissing");
  let result = panic::catch_unwind(AssertUnwindSafe(|| {
    LoggingTestKit::error("never-logged").expect(kit.system(), || {});
  }));
  assert!(result.is_err(), "missing expected log must fail (LoggingTestKitImpl.scala:112-113)");
  kit.shutdown();
}

#[test]
#[ignore = "https://github.com/ideo-plus/fraktor-rs/issues/1395"]
fn logging_test_kit_must_fail_on_excess_messages_when_check_excess_is_default_true() {
  let kit = ActorTestKit::new("LoggingTestKitExcess");
  let result = panic::catch_unwind(AssertUnwindSafe(|| {
    LoggingTestKit::info("dup").expect(kit.system(), || {
      let stream = kit.system().classic().event_stream();
      stream.publish(Info::new(String::from("src"), 0, "dup 1"));
      stream.publish(Info::new(String::from("src"), 0, "dup 2"));
    });
  }));
  assert!(result.is_err(), "excess messages must fail when checkExcess=true (LoggingTestKitImpl.scala:114-115)");
  kit.shutdown();
}

#[test]
#[ignore = "https://github.com/ideo-plus/fraktor-rs/issues/1395"]
fn logging_test_kit_must_accept_occurrences_zero_when_no_matching_log_is_emitted() {
  let kit = ActorTestKit::new("LoggingTestKitZero");
  LoggingTestKit::error("absent").with_occurrences(0).expect(kit.system(), || {
    kit.system().classic().event_stream().publish(Info::new(String::from("src"), 0, "other"));
  });
  kit.shutdown();
}

#[test]
#[ignore = "https://github.com/ideo-plus/fraktor-rs/issues/1395"]
fn logging_test_kit_must_fail_occurrences_zero_when_matching_log_is_emitted() {
  let kit = ActorTestKit::new("LoggingTestKitZeroFail");
  let result = panic::catch_unwind(AssertUnwindSafe(|| {
    LoggingTestKit::error("unexpected").with_occurrences(0).expect(kit.system(), || {
      kit.system().classic().event_stream().publish(Error::new(String::from("src"), 0, "unexpected error"));
    });
  }));
  assert!(result.is_err(), "occurrences=0 must fail when a matching log arrives (LoggingTestKitImpl.scala:108-115)");
  kit.shutdown();
}
```

### 3.2 `StashSpec.scala:477`（`#1395` 単体で解ける失敗ログ検証ケース）

原典: `actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/scaladsl/StashSpec.scala:477`（`testPostStop` 経由）

```rust
// StashSpec.scala:477 — "signal PostStop to the latest unstashed behavior on failure"
#[test]
#[ignore = "https://github.com/ideo-plus/fraktor-rs/issues/1395"]
fn stash_must_signal_post_stop_to_the_latest_unstashed_behavior_on_failure() {
  let kit = ActorTestKit::new("StashFailurePostStop");
  let probe = kit.create_test_probe::<String>();
  let probe_ref = probe.ref_handle().clone();
  let behavior = Behaviors::with_stash(10, move |buffer| {
    let p = probe_ref.clone();
    Behaviors::receive_message(move |msg: String| {
      if msg == "unstash" {
        let p2 = p.clone();
        buffer.unstash_all(Behaviors::receive_message(move |m: String| {
          if m == "fail" {
            panic!("unstash failure");
          }
          let p3 = p2.clone();
          Behaviors::receive_message(|m2: String| {
            if m2 == "fail" {
              panic!("unstash failure");
            }
            Behaviors::same()
          })
          .receive_signal(move |_ctx, signal| {
            if matches!(signal, Signal::PostStop) {
              p3.tell(String::from("post-stop-received"));
            }
            Behaviors::same()
          })
        }))
      } else {
        buffer.stash(msg);
        Behaviors::same()
      }
    })
  });

  let actor = kit.spawn(behavior);
  LoggingTestKit::error("unstash failure").expect(kit.system(), || {
    actor.tell(String::from("step1"));
    actor.tell(String::from("fail"));
    actor.tell(String::from("unstash"));
    assert_eq!(probe.expect_message(String::from("post-stop-received")), "post-stop-received");
  });
  kit.shutdown();
}
```

### 3.3 `DeferredSpec.scala`（`#1395` で解ける 2 ケース：`must stop when exception from factory`・`must not allow setup(same)` 等）

```rust
// DeferredSpec — factory failure logs error and stops actor
#[test]
#[ignore = "https://github.com/ideo-plus/fraktor-rs/issues/1395"]
fn deferred_must_stop_when_exception_from_factory() {
  let kit = ActorTestKit::new("DeferredFactoryFailure");
  let probe = kit.create_test_probe::<()>();
  LoggingTestKit::error("factory boom").expect(kit.system(), || {
    let actor = kit.spawn(Behaviors::setup(|_ctx| -> Behavior<()> {
      panic!("factory boom");
    }));
    probe.expect_terminated(&actor);
  });
  kit.shutdown();
}
```

---

## 4. 検証コマンド

```sh
heavy-queue run -- cargo test -p fraktor-testkit-typed --test logging_test_kit_spec
heavy-queue run -- cargo test -p fraktor-testkit-typed --test stash_spec
heavy-queue run -- cargo test -p fraktor-testkit-typed --test deferred_spec
bash scripts/check_pr.sh
```
