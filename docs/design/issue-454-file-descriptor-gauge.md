# #454　ファイル記述子の公開値と手動報告のエラー

既存の `FileDescriptorGauge::value()` で、開数と上限を正確な整数として受け取り、取得失敗を `Result` で判別できるようにする。既存の `MetricsKit::report_metrics()` も、報告中にファイル記述子の取得失敗に達したら呼び手に返す。前者で #353 と #338 の公開ゲージ部分、後者で #338 の報告部分を満たす。両方を独立に検査する。[#454](https://github.com/j5ik2o/fraktor-ng-rs/issues/454)・[#353](https://github.com/j5ik2o/fraktor-ng-rs/issues/353)・[#338 の決定](https://github.com/j5ik2o/fraktor-ng-rs/issues/338#issuecomment-7234004713)

**手動報告の範囲は確定している。** 2026-11-30 の元帥回答（Orca `msg_4e4b8a1af987` への回答、伝達 `msg_3a7ec4d89f0f`）に従い、手動報告が返すエラーはゲージ取得失敗に限る。writer の write・flush の失敗は従来どおり呼び手に通知しない。直接の `ConsoleReporter::report` は引き続き writer の失敗を返す。これは Pekko の手動報告がゲージの例外を通し、出力先の Java PrintStream は通常の IOException を内部に記録することにも対応する。[MetricsKit.scala](https://github.com/apache/pekko/blob/v2.0.0/testkit/src/test/scala/org/apache/pekko/testkit/metrics/MetricsKit.scala#L96-L111)・[PrintStream](https://docs.oracle.com/en/java/javase/25/docs/api/java.base/java/io/PrintStream.html)

## 指定版の再現と原典

Rust の基点は `bf10297f898268bb2f68f97a158f8404e79cfd51`、Pekko は v2.0.0（`9fbd2283`）、Dropwizard は Pekko の依存版 4.2.40。公開ゲージと直接報告・手動報告を別々に呼んだ結果を示す。非 Unix 相当の試験は macOS で取得関数に欠損を注入し、JVM には Unix インターフェースを持たない bean を渡した。

| 入力・入口 | 指定版 Rust | 原典 |
|---|---|---|
| macOS 子プロセスの soft limit が 9223372036854775807。max を直接読む | f64 として 9223372036854775808。ビット列は 0x43e0000000000000 | 同値を与えた bean で Long 9223372036854775807 |
| 同じ上限をコンソールへ出す | 十進の 9223372036854775807 | 同じ整数 |
| 非 Unix 相当、open / max / ratio を直接読む | いずれも f64 の NaN | open と max はそれぞれ ClassCastException。ratio は Double の NaN |
| 非 Unix 相当、3件を報告 | 直接は max のキーまで出して Err(Unsupported)。手動は同じ位置で出力が止まり、戻り値は () | 実行した reporter は同じ位置で例外。手動の reportMetrics はこれを呼び手に通す |
| 正常な読み、writer だけが失敗 | 直接は write の BrokenPipe、flush の TimedOut をそれぞれ返す。手動は双方とも () | PrintStream は通常の書込・flush の IOException を呼び手に投げない |

Pekko は open/max の getter を UnixOperatingSystemMXBean に対するメソッドハンドルで呼ぶ。Dropwizard の ratio は非 Unix bean を識別して NaN を返す。Unix bean なら getter を順に直接呼ぶため、その例外は呼び手に届く。分母 0 は RatioGauge 自身が NaN にする。[Pekko のゲージ](https://github.com/apache/pekko/blob/v2.0.0/testkit/src/test/scala/org/apache/pekko/testkit/metrics/FileDescriptorMetricSet.scala#L34-L64)・[Dropwizard の OS 分岐](https://github.com/dropwizard/metrics/blob/v4.2.40/metrics-jvm/src/main/java/com/codahale/metrics/jvm/FileDescriptorRatioGauge.java#L41-L48)・[分母の扱い](https://github.com/dropwizard/metrics/blob/v4.2.40/metrics-core/src/main/java/com/codahale/metrics/RatioGauge.java#L41-L48)

## 公開ゲージの契約

提案する新しい公開型は、整数と浮動小数の成功値を表す enum 一つ。既存の同種配列と登録済みゲージのどちらからも、キーを解析せずに値を扱える。`fraktor_testkit::metrics_kit` からゲージと一緒に公開する。

```rust
pub enum FileDescriptorValue {
    Open(u64),
    Max(u64),
    Ratio(f64),
}

// FileDescriptorGauge
pub fn value(&self) -> std::io::Result<FileDescriptorValue>;

// MetricsKit
pub fn report_metrics(&self) -> std::io::Result<()>;
```

`FileDescriptorMetricSet::gauges() -> [(&'static str, FileDescriptorGauge); 3]` は、従来の名前と順番（file-descriptors.open、.max、.ratio）でハンドルを返す。`measure_file_descriptors` は従来の3キーをまとめて登録し、登録の成否を `Result<(), MetricsError>` で返す。非 Unix でも登録は可能で、読みは後から行う。`registered_metrics()` の `BTreeMap<String, Metric>` と `Metric::FileDescriptorGauge(FileDescriptorGauge)` からも同じ value を呼べる。既存公開 enum の Metric と MetricsError の列挙子はそのままなので、これらに対する網羅 match に影響はない。新しい公開エラー型も要らない。[ゲージ配列](../../crates/fraktor-testkit/src/metrics_kit/file_descriptor_metric_set.rs)・[登録と手動報告](../../crates/fraktor-testkit/src/metrics_kit/metrics_kit_value.rs)

| OS と読み | open または max | ratio |
|---|---|---|
| Unix で両方成功 | 該当する u64 をそのまま返す。0 も成功値 | 上限が正なら浮動小数の商。上限 0 なら Ok(Ratio(NaN)) |
| プラットフォームが非対応 | Err(Unsupported) | Ok(Ratio(NaN)) |
| Unix の実際の読み取りが失敗 | 要求した値の読みが失敗したときに、その io::Error を返す | open、max の順に必要な値を読み、最初の取得エラーを返す |

プラットフォームの識別は OS 境界で行う。Unix で実際の getter が Unsupported 相当のエラーを返した場合も取得失敗である。比率の分母ゼロ判定は二つの読みが成功した後に行う。整数から f64 への変換は比率の計算時だけとする。上限は getrlimit の soft 値を u64 で受け、無制限を負数に変換しない。open は現行のディレクトリ探索順と列挙用の1本の控除を保つ。両方のディレクトリを開けなければ最後の open エラー、選んだディレクトリで各エントリの列挙に失敗したらそのエラーを返す。getrlimit の失敗時は直後の OS エラーを取得する。[現行の読み](../../crates/fraktor-testkit/src/metrics_kit/file_descriptor_gauge.rs)

## 報告でどこまで出力し、誰にエラーを返すか

現行の report_snapshot は直接報告の結果を is_ok() で bool にし、手動の report_metrics はその bool を捨てる。内部の report_once と report_snapshot には、最初に報告を止めた原因を渡す。ゲージ取得・writer の write/flush・その他の既存の整形失敗を、それぞれの発生箇所で識別する。公開境界では下表の通り変換する。同じ Unsupported という種類やエラー文字列から発生源を推測すると、書き込み失敗がゲージ取得失敗に見えてしまう。[現行のキット](../../crates/fraktor-testkit/src/metrics_kit/metrics_kit_value.rs)・[コンソールの出力処理](../../crates/fraktor-testkit/src/metrics_kit/console_reporter.rs)

| 入口 | ゲージ取得失敗 | write / flush 失敗 | 成功時 |
|---|---|---|---|
| ConsoleReporter::report | io::Result の Err。非 Unix の open/max は Unsupported | 元の io::Error を返す | Ok(()) |
| MetricsKit::report_metrics | Err。Unix の実エラーも取得元の情報を保持する | Ok(())。その回の出力は最初の失敗位置で終了する | Ok(())。レポーターなしは読みも出力も行わない |
| MetricsKit::report_and_clear_metrics | 取り出した計測を復元する | 同じく復元する | 取り出した分の消去が確定する |
| 定期報告 | その回を終え、次の周期で再度報告する | 同じく次の周期へ進む | 従来の周期を続ける |

公開の直接報告は引き続き io::Result<()> で、Unix の open/max が従来 None に畳まれて Unsupported になった箇所は、実際の OS 障害を識別できるようになる。Unix で ratio 単独を出すときも、実際の取得障害は Err、非対応と分母 0 は成功した NaN として出力する。その他の既存の整形失敗は、直接報告では従来のエラー、手動報告では Ok(()) とする。手動報告はどの経路でも登録内容を保つ。

出力前のスナップショットでは FD の種類と一度読んだ値またはエラーを保持する。種類は失敗時の見出しにも必要になる。値を集める段階でエラーを返すと、すでに出るはずの見出しとキーを欠く。既存のセクション順・UTF-16 キー順で書き、該当キーの行を書き終えた直後に取得結果を取り出す。そこで失敗なら値の行と後続行は書かず、最後の flush にも進まない。writer がそれ以前に失敗すれば、その書き込み失敗が先に報告を止める。出力済みのバイトは残り、再試行では同じ行が二度出ることがある。[Pekko の出力順](https://github.com/apache/pekko/blob/v2.0.0/testkit/src/test/scala/org/apache/pekko/testkit/metrics/reporter/PekkoConsoleReporter.scala#L62-L87)

clear は、原因を手動報告向けの Ok/Err に変換する前の成否を使う。失敗時は既存の restore_metrics が、報告中に同じキーで登録された新しい値を優先して元の計測を戻す。定期報告にも内部の結果を渡し、1回の失敗でスレッドを終了させない。ロックを取る順序、停止・join の手順、並行登録の扱いは既存のままである。[Dropwizard の定期実行](https://github.com/dropwizard/metrics/blob/v4.2.40/metrics-core/src/main/java/com/codahale/metrics/ScheduledReporter.java#L203-L210)

## 既存の呼び手と移行注記

指定版で FD の value() を内部から使うのは報告用 reading の ratio 分岐。公開ゲージと報告が同じ読み取り結果の契約を使うようにし、再帰と二重取得を避ける。手動 report_metrics のクレート内の利用は metrics_kit_edge_case_test.rs の5か所と metrics_kit_spec.rs の1か所で、いずれも文として呼んでいる。正常系では返った Result の成功も検査する。外部で f64 の代入・演算をしていたコードは value()? の後に列挙子を照合する。従来の unit を要求する末尾式やコールバック、関数ポインタの型も更新が必要で、Result を文として捨てるだけでは unused_must_use の対象になる。

**移行注記案（実装時に1行掲載）**　`FileDescriptorGauge::value()` は `io::Result<FileDescriptorValue>` になりました。開数・上限は u64、比率は f64 として取り出し、取得失敗は Err で処理してください。`MetricsKit::report_metrics()` もゲージ取得失敗を `io::Result<()>` で返します。

## 実装を受け入れるための回帰条件

| 独立に与える入力 | 外から確認する結果 |
|---|---|
| 配列と登録済み Metric の両入口で open=2^53+1、max=2^63−1 | 元のキーと型付き列挙子が対応する。それぞれの整数リテラルと直接一致し、直接報告にも同じ十進文字列が出る |
| 非 Unix 相当。open のみ、max のみ、ratio のみ、3個すべてを順に別試行 | 登録は成功。open/max の公開値は各 Err(Unsupported)。ratio 単独は成功値の is_nan() が真で、直接報告も NaN を出して成功。3個の報告では直接・手動とも max キーの後で Err(Unsupported)、後続行なし |
| Unix 正常 42/1024、42/0、別々に open または max の実エラー | 比率は順に 0.041015625 と NaN。取得エラーは正常に読めた側の整数を損なわず、ratio と失敗した側の公開値に伝わる。max 正常・open 失敗の報告は max の値を出し open のキーで止まる |
| 正常 writer、FD の読みにだけ Unsupported | 直接と手動の両方が Err。手動報告後に同じ3キーが残る |
| 正常 FD、writer の write だけに同じ Unsupported | 直接は writer の Err、手動は Ok(())。失敗後の行と flush はなく、部分出力はそのまま。キーを書く段で writer が先に失敗し、そのキーの読みにも失敗がある場合も同じ判定 |
| 正常 FD、本文を書き切った writer の flush だけに Unsupported | 本文が残り、直接は writer の Err、手動は Ok(())。write の失敗とは別のケースで呼び出し回数も確認 |
| レポーターなし、または報告中の並行再登録 | 前者は手動 Ok(()) で出力・取得とも0回。clear は成功時に取り出した分を消去し、取得・write・flush のどの失敗でも復元する。同一キーの並行再登録は新しい値を保つ |
| 定期報告の初回だけ取得または出力を失敗させ、次回は成功 | 次の周期の正常な出力が確認できる。shutdown 完了後の出力は増えない |

既存の R6/R7 は render に与えた読みを、R6w は直接報告を検査する。公開ゲージの精度と失敗、手動報告のエラー伝播にはそれぞれ専用の観測が要る。固定入力は試験ごとに隔離し、ホストの soft limit や実行中の他スレッドの FD 数に依存させない。[既存の render 試験](../../crates/fraktor-testkit/src/metrics_kit/console_reporter_test.rs)・[既存の出力試験](../../crates/fraktor-testkit/tests/console_reporter_output_test.rs)
