# 移行注記

## kernel の10モジュールを kernel::util へ移設（項目919）

`fraktor_actor::kernel` 直下の次の10モジュールを `fraktor_actor::kernel::util` 配下へ移しました。

`byte_iterator`、`byte_string`、`double_linked_list`、`frequency_list`、`frequency_sketch`、`immutable_int_map`、`message_buffer`、`pretty_duration`、`recency_list`、`segmented_recency_list`

Rust の import は旧パス `fraktor_actor::kernel::<module>::...` のまま使えます。`kernel.rs` の単一再公開が同じ型を指すため、`TypeId`、ダウンキャスト、`EventClass` の購読判定は変わりません。新しい正規パスは `fraktor_actor::kernel::util::<module>::...` です。

### rustdoc の URL

- 公開旧モジュール `kernel/<module>/index.html` と、その直下の公開項目ページ（10モジュール合計35ページ）は `#[doc(inline)]` により旧 URL でも生成されます。
- 旧 private 子モジュールのページ25件（例: `kernel/byte_string/byte_string_value/struct.ByteString.html`）は生成されません。これらは公開 API ではない内部ページで、新 URL `kernel/util/...` 側にだけ残ります。
- 旧 URL と新 URL の両方にページが残るため、同じ項目が2つの経路で見えます。`kernel/index.html` は旧 URL を指し、新 `kernel/util/<module>/index.html` の一部リンクは旧項目ページを指します。`all.html` にも重複が出ます。

### 型名と診断ログ

- 移設型の `core::any::type_name()` は `fraktor_actor::kernel::util::<module>::...` を返します。旧名に `::util` が入るだけで、それ以外は同じです。
- `Message::payload_type_name()` も移設型では新しい名前を返します。dead letter の `Message [fraktor_actor::kernel::util::<module>::...] ...` と、失敗時の `class {message_type}` 診断ログも同じ名前になります。
- `Message` 自身の型名、`TypeId`、`EventClass` の等値・ハッシュは変わりません。

### 外部フィルターの更新

旧ログ名を完全一致で照合する外部のフィルターやテストは、`fraktor_actor::kernel::byte_string::...` のような旧名から `fraktor_actor::kernel::util::byte_string::...` へ更新してください。dead letter の行全体を `with_message` で完全一致させている場合は特に必要です。前方一致・部分一致で型名を固定していないフィルターはそのまま使えます。

## fraktor-testkit の操作数が既知のタイマー（#337）

`KnownOpsInTimespanTimer` は、停止前から `elapsed() -> i64`（ns）、`avg_duration_nanos() -> i64`（ns/op）、`ops_per_second() -> f64`（op/s）を直接返します。各呼び出しの `unwrap()` を外してください。たとえば、停止済みタイマーの経過時間は `let ns = timer.elapsed();` で取得し、必要なら `Duration::from_nanos(u64::try_from(ns)?)` で変換できます。

旧 API の `Some` / `None` で停止を判定していた箇所では、呼び出し側で停止状態を管理してください。未停止値は構築時に固定され、通常は負ですが、開始時計が Unix epoch 以前なら 0 です。停止済みでも同一 tick なら 0 です。符号やゼロだけでは停止状態を判定できません。

各 getter は呼び出しごとに値を読みます。別のクローンが途中で停止すると、連続した getter は異なる状態を読みえます。コンソールは1回の報告につき同じタイマーの件数と経過値を一度だけ採取し、その値から各行を表示します。

## fraktor-testkit のファイル記述子ゲージ（#454）

`FileDescriptorGauge::value()` は `io::Result<FileDescriptorValue>` を返します。`fraktor_testkit::metrics_kit::FileDescriptorValue` をインポートし、`match gauge.value()?` で `Open(count)`、`Max(limit)`、`Ratio(ratio)` を取り出してください。開数と上限は `u64`、比率は `f64` です。非対応プラットフォームの開数・上限は `io::ErrorKind::Unsupported` のエラーになります。非対応プラットフォームまたは上限0の比率は成功値で、`ratio.is_nan()` が真になります。

`kit.report_metrics()?` と書くと、報告中のゲージ取得失敗を呼び出し元へ伝えられます。その場で対応する場合は `kit.report_metrics()` の `Err(error)` を処理してください。writer や整形の失敗で報告が途中終了した場合、手動報告の戻り値は `Ok(())` です。

### MetricsKit の報告失敗時の挙動（#530）

`MetricsKit` の報告と消去では、writer の失敗とゲージ取得の失敗の扱いが Pekko v2.0.0 と fraktor で異なります。次は、Rust を `be0cf867cfcbc75e05eb3df657f709e8fb6bbd75`（[commit](https://github.com/j5ik2o/fraktor-ng-rs/commit/be0cf867cfcbc75e05eb3df657f709e8fb6bbd75)）、Pekko を v2.0.0（commit `9fbd2283b1cf701c90a1223bf621942c191db61f`、[commit](https://github.com/apache/pekko/commit/9fbd2283b1cf701c90a1223bf621942c191db61f)）に固定し、Pekko は `PekkoConsoleReporter` と `reportAndClearMetrics` の消去の2段だけを動かした最小経路の実測です（各条件5回、すべて同じ）。Pekko のフル sbt テストではありません。次の実測は、報告中に同じキーを再登録していない条件での結果です。

- **成功**: 平均ゲージ1つ・定期報告無効・同期の消去付き報告では、Pekko と Rust の出力は 231 バイトで一致し、どちらも登録を消し、次の報告にキーを出しませんでした。
- **単独の write 失敗**: Pekko は `PrintStream` が write の `IOException` を吸収するため、報告は正常に戻り、`checkError()` が真になり、`reportAndClearMetrics` は登録を消します。正常な出力先での次の報告にキーは出ません。出力は失敗した最初のチャンク（17 バイト）だけが欠け、残りは出力されます。Rust の直接 `ConsoleReporter::report` は write の `Err` を返し、出力はその write で止まります。手動 `MetricsKit::report_metrics` は write を `Ok(())` に畳みますが、出力は同じ位置で止まります。`report_and_clear_metrics` は登録を復元し、正常な出力先での次の報告に同じキーが出ます。
- **単独の flush 失敗**: Pekko は flush の `IOException` を吸収して `checkError()` が真になり、報告は正常に戻り、登録を消します。正常な出力先での次の報告にキーは出ません。Rust の直接報告は flush の `Err`、手動報告は `Ok(())` で、`report_and_clear_metrics` は登録を復元し、正常な出力先での次の報告に同じキーが出ます。出力本文はどちらも全部出ます。
- **先行 write 失敗と後続ゲージ取得失敗**: Pekko は write の失敗を `checkError()` に記録したままゲージの `getValue` を呼び、そこで投げたゲージ取得例外が `report()` から出ます。`reportAndClearMetrics` は `clearMetrics` に進まないため、登録は残ります。Rust の実装は最初の write より前に全ゲージを読むため、後続の取得失敗はその読み取り段階で起きています。単独対照の実測でも同じ入力で `Err(TooManyOpenFiles)` を確認しました。ただし write が先に失敗すると write のエラーが優先され、直接報告は write の `Err`、手動報告は `Ok(())` になります。`report_and_clear_metrics` は登録を復元し、今回の実測では limit を戻した次の報告に3キーが出ました。Pekko のゲージ取得失敗（単独・同時）の次回報告は今回測っていません。

復元には例外があります。実装の復元処理（`fail_report` の `or_insert_with`。`restore_metrics_for_report` に相当）は、報告のスナップショットのキーが復元時点の現在登録に無ければ元の計測を戻し、既にあれば現在の登録を優先します。たとえば元の値が42の平均ゲージを報告中に明示消去して99で再登録した場合、次の報告に同じキーが出ても値は99で、元の42の再報告ではありません。この再登録時の規則は競合なしの実測とは別に、実装の `or_insert_with` と既存試験 `failed_clear_restores_old_values_and_keeps_an_explicit_replacement` から確認できます。

`report_metrics` が `Err` を返すのはゲージ取得失敗のときだけで、write/flush の失敗は `Ok(())` です。`report_and_clear_metrics` は戻り値を持たず、失敗時は現在登録にないキーについて元の登録を復元します。これらは #528 の既存試験が固定している現行契約であり、この節は既知の互換差として現行挙動を記録するだけで、原典準拠への変更や恒久受容を決めるものではありません。#530 は open のままです。公式原典は [Pekko v2.0.0 の MetricsKit.scala](https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/testkit/src/test/scala/org/apache/pekko/testkit/metrics/MetricsKit.scala#L96-L111) と [PekkoConsoleReporter.scala](https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/testkit/src/test/scala/org/apache/pekko/testkit/metrics/reporter/PekkoConsoleReporter.scala#L58-L59)、issue は [#530](https://github.com/j5ik2o/fraktor-ng-rs/issues/530) です。

## fraktor-actor の監督失敗区分（#301）

親のカスタム decider には、失敗の区分として `FailureKind::PostRestart` が渡ります。これは再起動時の構築や `post_restart` の失敗を表します。初回開始の失敗は引き続き `FailureKind::Initialization` です。

`FailureKind` を網羅的に `match` するコードには、新しい分岐が必要です。既定の判断に合わせる場合は、既存の各分岐を保ち、次の分岐を追加してください。

```rust
FailureKind::PostRestart => Directive::Stop,
```

再起動失敗も再試行する方針では、この分岐から `Directive::Restart` を返します。その場合も監督戦略の再試行枠が適用されます。`one_for_one_restarting_initialization_failures` が対象にするのは初回開始の失敗です。

## fraktor-actor の dead letter listener の登録パス（#460）

dead letter listener の登録名を Pekko v2.0.0 と同じ `deadLetterListener` に変えました。既定の起動でも `start_dead_letter_listener` による明示の置き換えでも、パスは `/system/deadLetterListener` です。型名の `DeadLetterListener` と設定の `DeadLetterSettings` は変わりません。

旧パス `/system/DeadLetterListener` を直接指定しているコードは、`resolve_actor_ref` と `actor_selection` の宛先を新しいパスへ置き換えてください。未登録のローカルパスを解決しても、指定したパスを持つ新しい参照が返るだけでエラーにはなりません。そのため旧パスのままでも参照は得られますが、リスナーの実体には届きません。`path().name()`、アドレスを除いた全パス、完全な URI を比較する箇所も同じく更新が必要です。

EventStream の debug を有効にしている場合、購読・購読解除・watch の診断文には購読者や対象のパスが入るため、リスナーのパスを条件にした抽出やフィルターは新しい綴りに合わせてください。通常の dead letter の `Info` の `log_source` はイベントの宛先パスであり、リスナーの登録パスではありません。

自前の `function_ref` に `deadLetterListener` という名前を付けている場合は、リスナーと同じ `/system/deadLetterListener` を指す参照が2つ登録されます。解決は先に登録された参照を返すため、どちらが引かれるかは起動順に依存します。この衝突を避けるには、自前の参照を別名に変えてください。旧名 `DeadLetterListener` を使っていた自前の参照は、改名後はリスナーと衝突しません。
