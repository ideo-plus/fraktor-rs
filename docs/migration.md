# 移行注記

## fraktor-testkit のファイル記述子ゲージ（#454）

`FileDescriptorGauge::value()` は `io::Result<FileDescriptorValue>` を返します。`fraktor_testkit::metrics_kit::FileDescriptorValue` をインポートし、`match gauge.value()?` で `Open(count)`、`Max(limit)`、`Ratio(ratio)` を取り出してください。開数と上限は `u64`、比率は `f64` です。非対応プラットフォームの開数・上限は `io::ErrorKind::Unsupported` のエラーになります。非対応プラットフォームまたは上限0の比率は成功値で、`ratio.is_nan()` が真になります。

`kit.report_metrics()?` と書くと、報告中のゲージ取得失敗を呼び出し元へ伝えられます。その場で対応する場合は `kit.report_metrics()` の `Err(error)` を処理してください。writer や整形の失敗で報告が途中終了した場合、手動報告の戻り値は `Ok(())` です。

## fraktor-actor の監督失敗区分（#301）

親のカスタム decider には、失敗の区分として `FailureKind::PostRestart` が渡ります。これは再起動時の構築や `post_restart` の失敗を表します。初回開始の失敗は引き続き `FailureKind::Initialization` です。

`FailureKind` を網羅的に `match` するコードには、新しい分岐が必要です。既定の判断に合わせる場合は、既存の各分岐を保ち、次の分岐を追加してください。

```rust
FailureKind::PostRestart => Directive::Stop,
```

再起動失敗も再試行する方針では、この分岐から `Directive::Restart` を返します。その場合も監督戦略の再試行枠が適用されます。`one_for_one_restarting_initialization_failures` が対象にするのは初回開始の失敗です。
