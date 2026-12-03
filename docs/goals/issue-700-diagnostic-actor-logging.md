# #700・#701：DiagnosticActorLogging と MDC の値の型

差の一覧の一時的なずれ2行（#700、#701）を、原典 Pekko v2.0.0 どおりに戻す。戻したら、LoggerSpec の Ticket 3671 を移植済みに数え直し、2行を閉じる。[Issue #700](https://github.com/j5ik2o/fraktor-ng-rs/issues/700) · [Issue #701](https://github.com/j5ik2o/fraktor-ng-rs/issues/701)

## 原典の振る舞い

`DiagnosticActorLogging`（`actor/src/main/scala/org/apache/pekko/actor/Actor.scala:372-384`）は次のとおりである。

```scala
trait DiagnosticActorLogging extends Actor {
  val log = pekko.event.Logging(this)
  def mdc(currentMessage: Any): MDC = emptyMDC
  override protected[pekko] def aroundReceive(receive: Actor.Receive, msg: Any): Unit =
    try {
      log.mdc(mdc(msg))
      super.aroundReceive(receive, msg)
    } finally {
      log.clearMDC()
    }
}
```

ここから読み取れる約束は次の4つである。

1. 受信のたびに、`mdc(msg)` の結果をアクターのロガーに入れてから振る舞いを走らせる。
2. 振る舞いを抜けたら、正常に戻ったときも例外のときも MDC を消す（`finally`）。`mdc(msg)` が投げたときも消す。
3. 包むのは `aroundReceive` に渡された `receive` で、これは振る舞いのスタックの先頭である。`context.become` で積んだ振る舞いにも MDC が付く。
4. 包むのは受信だけである。`preStart`・`postStop`・`preRestart` は包まないので、そこで出すログは空の MDC を運ぶ。

`MDC` の型は `Map[String, Any]`（`event/Logging.scala:1176`）で、値は任意の型である。LoggerSpec の Ticket 3671（`LoggerSpec.scala:241-281`）は `w.mdc("requestId") == 1`、`w.mdc("currentMsgLength") == 22` と、整数として照合する。消費側の `Slf4jLogger.withMdc`（`slf4j/.../Slf4jLogger.scala:135-140`）は `String.valueOf(v)` で文字列にしてから slf4j の MDC へ渡す。

## #700 の設計（追加だけ）

### 公開面

- `kernel::actor::DiagnosticActorLogging`（トレイト、`Actor` を親に持つ）。
  - `fn log(&mut self) -> &mut LogPublisher`：原典の `val log` に当たる。
  - `fn mdc(&mut self, current_message: &Message) -> Mdc`：原典の `mdc(currentMessage)` に当たる。既定は `empty_mdc()`。
- `Props::diagnostic(factory)`：`DiagnosticActorLogging` を実装したアクターの Props を作る。原典はクラスが mixin を持てば `Props[A]` で効く。Rust には mixin の上書きがないので、「このアクターは DiagnosticActorLogging である」ことを Props を作るときに型で示す。

公開の `around_receive` は足さない。原典の `aroundReceive` は `protected[pekko]` で、利用者の上書き点ではないからである。

### 仕組み

- `Actor` に、利用者が名前を書けないトークンを取る内部フックを2つ足す（`initialize_before_install` の `BeforeInstallToken` と同じ先例）。`before_receive` は受信の前に MDC を入れ、`after_receive` は受信の後に消す。既定はどちらも何もしない。既存の `Actor` の実装は変わらない。
- `Props::diagnostic` が作るアクターは、crate 内の包み（`DiagnosticActorAdapter<A>`）である。`Actor` の各メソッドを中の `A` に渡し、2つの内部フックだけを上書きして `A::mdc` と `A::log` を使う。
- `ActorContext::run_behavior` は、スタックの先頭のフレームを走らせるときも、最初の `receive` を走らせるときも、前後で2つのフックを呼ぶ（約束 3）。`after_receive` は、既存の `RunningRestore` と同じく、panic の巻き戻しでも走るガードに置く（約束 2）。ガードは `before_receive` を呼ぶ前に作る。`mdc` が panic したときも消すためである。
- ライフサイクルのフック（`pre_start`、`post_stop`、`pre_restart`、`post_restart`）は包まない（約束 4）。

### 原典との差として残るもの

- `log` の出どころ。原典は `Logging(this)` で、log source はアクターのパス、log class はアクターのクラスになる。fraktor のアクターは文脈から event stream を取れないので、`LogPublisher` は作る側が渡す（今の `logging_adapter_test.rs` と同じ）。source と class は渡した値のままである。Ticket 3671 はこの2つを照合しないので、数え直しには響かない。この差は #700 の行を閉じるときの扱いを Home に確かめる。

## #701 の選択肢（既存の公開シグネチャが変わるので Home に上げる）

`Mdc` は `BTreeMap<String, String>` の別名で、次の公開面がこの型を通る。`LogEvent::mdc`、`Warning::with_cause` の引数、`LogPublisher::set_mdc`、`empty_mdc`。値の型を変えると、`Mdc` を組み立てる既存の呼び出し（`log_publisher_format_test.rs:104`、`logging_adapter_test.rs:242-243`）が書き換えになる。src の中で `Mdc` の値を文字列として読む箇所はない。

| 案 | 内容 | 原典との対応 | 既存への影響 |
|:---|:---|:---|:---|
| A（推し） | `Mdc = BTreeMap<String, MdcValue>`。`MdcValue` は `Arc<dyn Any + Send + Sync>` を包み、作るときに型ごとの比較と `Debug` を覚える。`MdcValue::new<T: Any + PartialEq + Debug + Send + Sync>`、`downcast_ref::<T>()`、`From<&str>`・`From<String>`・整数と真偽値の `From` を持つ。`Clone`・`PartialEq`（型も値も同じとき等しい）・`Debug` を満たす。`no_std` で使える | `Any` に最も近い。`mdc("requestId") == 1` を `downcast_ref::<i32>() == Some(&1)` で書ける | `Mdc` を組み立てる呼び出しに `.into()` が要る。値を文字列として読む呼び出しは `downcast_ref::<String>()` になる |
| B | `MdcValue` を閉じた列挙（文字列、整数、浮動小数、真偽値）にする | 任意の型は持てない。数値と文字列の区別だけは戻る | A と同じ書き換え。利用者の型は値にできない |
| C | 直さない。差の一覧の区分を「環境の違い」にして閉じる（119 行目と同じ扱い） | 値の型の区別は戻らない。消費側の slf4j は文字列にして渡すので、出力は変わらない | なし |

案 A を選ぶ理由は、原典の `Any` と同じく利用者の型を値にでき、既存の `assert_eq!(event.mdc(), &map)` が使う等価性も保てることである。決めるのはオーナーである。

## 確かめ方

- RED を先に書く。#700 は `logger_spec.rs` の Ticket 3671 を、テスト側の set と clear を外して `Props::diagnostic` で作る形に直す。補助テスト（`tests_not_counted` の auxiliary）で次を固定する。
  - become で積んだ振る舞いでも MDC が付く。
  - 受信の外（`post_stop`）と、受信が panic した後に出すログは空の MDC を運ぶ。
- 負の対照：`after_receive` を呼ばない、フレームの側でフックを呼ばない、の2つの変異でそれぞれの補助テストが落ちることを確かめる。
- 全ゲート（`scripts/check_pr.sh`）を通す。
