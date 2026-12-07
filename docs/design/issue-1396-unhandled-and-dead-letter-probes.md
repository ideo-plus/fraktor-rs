# `ActorTestKit::create_unhandled_message_probe` と `create_dead_letter_probe`（#1396 / T7）

- 対象 issue: [#1396](https://github.com/ideo-plus/fraktor-rs/issues/1396)（計画 T7 の一部、typed `ActorContext` への変更なし）
- 根拠の原典版: Apache Pekko `v2.0.0` (`9fbd2283b1cf`)
- 解けるケース数: **2 件**（`StashSpec.scala:636` `deal with unhandled the same way as normal unhandled`、`StashSpec.scala:688` `deal with stop`）
- 前提: T1（`#1394` の `ActorTestKit` / `TestProbe`）と `#209`（kernel の `DeadLetter` / `UnhandledMessage` の `EventStream` 発行）は `origin/main` に投入済み。
- スコープ外: `Receptionist`（`#1338`）、`createDroppedMessageProbe`（必要になれば同一ヘルパで 3 行で追加可能）。

---

## 1. Pekko `v2.0.0` の根拠（`file:line`）

| 項目 | 原典 `file:line` | 既定の振る舞い・不変条件 |
|---|---|---|
| `ActorTestKit.createUnhandledMessageProbe` | `actor-testkit-typed/.../scaladsl/ActorTestKit.scala:291-293` | `TestProbe[pekko.actor.UnhandledMessage]` を作り、系の `eventStream` に購読したうえで、購読完了が確定してから返す。 |
| `ActorTestKit.createDeadLetterProbe` | `actor-testkit-typed/.../scaladsl/ActorTestKit.scala:299-301` | `TestProbe[pekko.actor.DeadLetter]` を作り、系の `eventStream` に購読したうえで、購読完了が確定してから返す。 |
| 購読完了の保証 | `actor-testkit-typed/.../scaladsl/ActorTestKit.scala:311-323` | 原典では非同期の `EventStream.Subscribe` のためダミーイベントを流して受信確認する。fraktor では kernel の `EventStream::subscribe` が共有バスへの同期登録なので、登録呼び出しが `true` を返した時点で購読完了が確定する（ダミーイベントを流して他購読者を汚す必要がない）。 |
| `StashSpec` L636 | `actor-typed-tests/.../scaladsl/StashSpec.scala:636-671` | `stash` から `unstashAll` した結果が `Behaviors.unhandled` を返すと、通常の未処理メッセージと同様に `UnhandledMessage` が `eventStream` に 2 回発行される。 |
| `StashSpec` L688 | `actor-typed-tests/.../scaladsl/StashSpec.scala:688-710` | `unstashAll` の途中で 1 件目（`"one"`）を処理して `Behaviors.stopped` を返すと、残った 2 件目（`"two"`）が dead letters に送られ、`deadLetterProbe.receiveMessage().message == "two"`、さらに `probe.expectTerminated(ref)` が成立する。 |

---

## 2. `fraktor-actor-typed` と `fraktor-testkit-typed` の設計

### 2.1 `CarriedMessage<T>` の中身を安全に読む補助（`fraktor-actor-typed`）

`crates/fraktor-actor-typed/src/adapter/actor_context_adapter.rs:79-87` では、typed actor が `on_unhandled` / `send_to_dead_letters` を呼ぶとき、メッセージ `T: Send + 'static` を `CarriedMessage<T>`（`Mutex<Option<T>>`、`crates/fraktor-actor-typed/src/adapter/carried_message.rs:34-65`）に包んで kernel の `Message` へ載せる。これは typed のメッセージが `Sync` を要求しないためである。

そのため、kernel の `DeadLetter::message()` / `UnhandledMessage::message()` を `downcast_ref::<String>()` してもそのままでは `None` になる（実際の型は `CarriedMessage<String>`）。

そこで `crates/fraktor-actor-typed/src/adapter/` に、`LentMessage` を使って **ロックを保持せずに** 中身を読む公開ヘルパを追加する（`AGENTS.md` の `lock-callback` 規約に準拠）：

```rust
/// Borrows the typed message `T` stored in a kernel [`Message`] — whether
/// stored directly as `T` or wrapped in `CarriedMessage<T>` — and invokes `f`
/// with no lock held.
pub fn with_carried_message<T: 'static, R>(message: &Message, f: impl FnOnce(&T) -> R) -> Option<R> {
  if let Some(direct) = message.downcast_ref::<T>() {
    return Some(f(direct));
  }
  let carried = message.downcast_ref::<CarriedMessage<T>>()?;
  let lent = LentMessage::lend(carried);
  lent.message().map(f)
}
```

### 2.2 `ActorTestKit` への 2 メソッド追加（`crates/fraktor-testkit-typed/src/actor_test_kit/actor_test_kit_value.rs`）

kernel の `EventStream` は classic の `ActorRef`（`function_ref`）へ `UnhandledMessage` / `DeadLetter` を配信し、typed の `TestProbe<M>` は typed の `ActorRef<M>` で受ける。そこで `ActorTestKit` に内部ヘルパ `subscribe_event_stream_probe<M>` を置き、classic `function_ref` から `probe.actor_ref().tell(event)` へ橋渡しする：

```rust
impl ActorTestKit {
  /// Creates a probe subscribed to [`UnhandledMessage`] events of the system's
  /// event stream.
  ///
  /// Mirrors `ActorTestKit.createUnhandledMessageProbe`
  /// (`ActorTestKit.scala:291-293`).
  pub fn create_unhandled_message_probe(&self) -> TestProbe<UnhandledMessage> {
    self.subscribe_event_stream_probe::<UnhandledMessage>("unhandledMessageProbe")
  }

  /// Creates a probe subscribed to [`DeadLetter`] events of the system's
  /// event stream.
  ///
  /// Mirrors `ActorTestKit.createDeadLetterProbe`
  /// (`ActorTestKit.scala:299-301`).
  pub fn create_dead_letter_probe(&self) -> TestProbe<DeadLetter> {
    self.subscribe_event_stream_probe::<DeadLetter>("deadLetterProbe")
  }

  fn subscribe_event_stream_probe<M: Clone + Debug + Send + Sync + 'static>(&self, name: &str) -> TestProbe<M> {
    let probe = self.create_test_probe::<M>();
    let target = probe.actor_ref().clone();
    let bridge = self.system.classic().function_ref(name, move |_: &ClassicActorRef, message: Message| {
      if let Some(event) = message.downcast_ref::<M>() {
        target.tell(event.clone());
      }
    });
    assert!(
      self.system.classic().event_stream().subscribe(Some(bridge), EventClass::of::<M>()),
      "event stream subscription for {name} must succeed while the test kit is running"
    );
    probe
  }
}
```

- **同期購読の保証**: `EventStream::subscribe` は即座に購読表へ反映されるため、`create_*_probe()` が返った直後に発行された `UnhandledMessage` / `DeadLetter` を取りこぼさない。
- **循環参照なし**: `bridge` は `probe.actor_ref()`（`ClassicRef`）を保持するだけで、システム終了時に `EventStream` とともに解放される。

---

## 3. 解ける 2 ケースの Rust テスト本文（`#[ignore = "https://github.com/ideo-plus/fraktor-rs/issues/1396"]` 付き）

配置先: `crates/fraktor-testkit-typed/tests/typed/stash_spec.rs`

```rust
// 1. StashSpec.scala:636-671
// "Unstashing" must "deal with unhandled the same way as normal unhandled"
#[test]
#[ignore = "https://github.com/ideo-plus/fraktor-rs/issues/1396"]
fn unstashing_must_deal_with_unhandled_the_same_way_as_normal_unhandled() {
  let kit = ActorTestKit::new("StashSpec");
  let probe = kit.create_test_probe::<String>();
  let unhandled_probe = kit.create_unhandled_message_probe();
  let reply = probe.actor_ref().clone();

  fn unstashing(reply: ActorRef<String>, n: usize) -> Behavior<String> {
    Behaviors::receive_message_partial(move |message: String| match message.as_str() {
      | "unhandled" => Some(Behaviors::unhandled()),
      | "handled" => {
        reply.tell(format!("handled {n}"));
        Some(unstashing(reply.clone(), n + 1))
      },
      | _ => None,
    })
  }

  let actor = kit.spawn(Behaviors::with_stash::<String>(10, move |stash| {
    stash.stash("unhandled".to_owned());
    stash.stash("handled".to_owned());
    stash.stash("handled".to_owned());
    stash.stash("unhandled".to_owned());
    stash.stash("handled".to_owned());

    let reply = reply.clone();
    let stash = stash.clone();
    Behaviors::receive_partial(move |context, message: String| {
      if message == "unstash" {
        Some(stash.unstash_all(context, unstashing(reply.clone(), 1)))
      } else {
        None
      }
    })
  }));

  actor.tell("unstash".to_owned());

  let _ = unhandled_probe.receive_message();
  probe.expect_message("handled 1".to_owned());
  probe.expect_message("handled 2".to_owned());
  let _ = unhandled_probe.receive_message();
  probe.expect_message("handled 3".to_owned());

  actor.tell("handled".to_owned());
  probe.expect_message("handled 4".to_owned());
}

// 2. StashSpec.scala:688-710
// "Unstashing" must "deal with stop"
#[test]
#[ignore = "https://github.com/ideo-plus/fraktor-rs/issues/1396"]
fn unstashing_must_deal_with_stop() {
  let kit = ActorTestKit::new("StashSpec");
  let probe = kit.create_test_probe::<String>();
  let dead_letter_probe = kit.create_dead_letter_probe();
  let reply = probe.actor_ref().clone();

  let actor = kit.spawn(Behaviors::with_stash::<String>(10, move |stash| {
    stash.stash("one".to_owned());
    stash.stash("two".to_owned());

    let reply = reply.clone();
    let stash = stash.clone();
    Behaviors::receive_partial(move |context, message: String| {
      if message == "unstash" {
        let reply = reply.clone();
        Some(stash.unstash_all(
          context,
          Behaviors::receive_message(move |unstashed: String| {
            reply.tell(unstashed);
            Behaviors::stopped()
          }),
        ))
      } else {
        Some(Behaviors::same())
      }
    })
  }));

  actor.tell("unstash".to_owned());
  probe.expect_message("one".to_owned());
  let dead_letter = dead_letter_probe.receive_message();
  assert_eq!(with_carried_message::<String, _>(dead_letter.message(), |m| m == "two"), Some(true));
  probe.expect_terminated(&actor);
}
```
