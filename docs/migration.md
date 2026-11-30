# 移行注記

## fraktor-testkit のファイル記述子ゲージ（#454）

`FileDescriptorGauge::value()` は `io::Result<FileDescriptorValue>` を返します。`fraktor_testkit::metrics_kit::FileDescriptorValue` をインポートし、`match gauge.value()?` で `Open(count)`、`Max(limit)`、`Ratio(ratio)` を取り出してください。開数と上限は `u64`、比率は `f64` です。非対応プラットフォームの開数・上限は `io::ErrorKind::Unsupported` のエラーになります。非対応プラットフォームまたは上限0の比率は成功値で、`ratio.is_nan()` が真になります。

`kit.report_metrics()?` と書くと、報告中のゲージ取得失敗を呼び出し元へ伝えられます。その場で対応する場合は `kit.report_metrics()` の `Err(error)` を処理してください。writer や整形の失敗で報告が途中終了した場合、手動報告の戻り値は `Ok(())` です。
