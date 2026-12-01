# デッドレターの Info から読めるメタデータ（#458）

既定のリスナーが生成する型付き `Info` で、マーカー名、末端のメッセージ型、外側の宛先参照の種別を読める。Pekko v2.0.0 と一致するのは、マーカー名と属性キー、およびどのメッセージと宛先を参照するかである。

| 項目 | Pekko v2.0.0 | fraktor |
|---|---|---|
| マーカー | Info に付いた LogMarker の名前が `pekkoDeadLetter` | `Info::marker_name()` が `Some("pekkoDeadLetter")` を返す |
| 属性 `pekkoMessageClass` | WrappedMessage を再帰的に外し、末端の JVM クラスの `getName` を入れる | `Info::marker_property("pekkoMessageClass")` が既知の通知を外した末端の Rust 型名（例 `i32`）を返す。SystemMessage は種別ごとの名前になる。未知のキーは None |
| log class | 外側の宛先参照の `getClass` | 外側の宛先参照に記録された種別の既存の整数値。deadLetters は −1、トップレベルは −2、子は −3、root guardian は −4、router head は −5、test-support の TestActor は −6、未分類は 0 |

原典の基点は `9fbd2283b1cf701c90a1223bf621942c191db61f`。マーカーの生成と属性キー、メッセージと宛先の選び方は次の行で確認できる。[ActorLogMarker.scala 19–32](https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/actor/ActorLogMarker.scala#L19-L32)・[DeadLetterListener.scala 137–164](https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/event/DeadLetterListener.scala#L137-L164)・[Logging.scala 1738](https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/event/Logging.scala#L1738)

## 公開 API と互換差

追加した公開 API は型付き Info の上記2メソッド。デッドレターの `Info::marker()` は従来どおり None を返す。公開 enum の LogMarker は従来どおり Security のみで、利用者の網羅 match は成立する。Security の Info は旧 getter で Some(Security)、新 getter で名前 SECURITY、属性なし。通常の Info は名前も属性もない。EventSink の引数は従来どおり `&dyn LogEvent` である。sink から log class は読めるが、この引数から新しいマーカー名と属性は読めない。

Rust 側の根拠は製品コミット `ee60169` の `kernel/actor/Logging/info.rs:35–108`、`kernel/event/dead_letter_listener.rs:214–224,236–260`、`kernel/actor_ref/actor_ref_value.rs:46–70`、`kernel/actor/Logging/event_sink.rs:30–33`（いずれも crates/fraktor-actor/src 配下）。旧 main の `kernel/executor/executor_value.rs:1106` は全宛先に class 0 を与えていた。

完全互換には数えず、差一覧は open、issue は Refs #458 として追跡することを推奨する。型名と宛先クラスの表現が異なり、旧 getter や共通ログインターフェースからマーカーを取得する利用者には、新 getter と同じ情報が届かないためである。

## 固定回帰

main `6e6d9a856bf073417fb5ea41146ec9f82a3e5412` に試験 `5ed26502e46d7869ae2daf0cc5fc25170e47e36e`、製品 `ee60169fa506cc4327d6ae6341a7dc85d0b6bfff` の順に積んだ。固定試験は公開 API で通常の payload と入れ子、異なる外側の宛先、未分類の 0、通常および Security の Info を照合する。内部試験は SystemMessage の末端種別名と宛先種別ごとの値を検査する。固定試験のみの時点では新 getter がなく E0599 となる。[公開 API の試験](../../crates/fraktor-actor/tests/dead_letter_log_metadata_test.rs)・[内部試験](../../crates/fraktor-actor/src/kernel/event/dead_letter_listener_test.rs)
