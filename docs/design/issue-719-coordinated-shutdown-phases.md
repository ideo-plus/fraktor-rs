# #719 CoordinatedShutdown の phase グラフと型付き設定

[#203](https://github.com/ideo-plus/fraktor-rs/issues/203) の子 [#719](https://github.com/ideo-plus/fraktor-rs/issues/719)。原典は Pekko v2.0.0 の `CoordinatedShutdown.scala` と `CoordinatedShutdownSpec.scala` で、ケース 1〜3・15〜17・21 の7件を移す。状態遷移を持たない静的な設定とソートなので、Quint の仕様は書かない。

## 置き場所と形

すべて no_std の kernel の `kernel::actor_system::coordinated_shutdown` に置く。

- 入力は `CoordinatedShutdownConfig`（公開フィールド）。`Default` が `reference.conf` の `pekko.coordinated-shutdown` を写す。phase ごとの入力は `ShutdownPhaseConfig`、理由ごとの上書きは `ShutdownReasonOverride` で、省いた値は `None` にする。
- `CoordinatedShutdownSettings::try_from(config)` が検証して作る。phase の既定値（全体の期限、`recover = true`、`enabled = true`）を補い、期限をミリ秒に切り捨て、原典と同じ深さ優先でソートする。`run-by-actor-system-terminate=on` と `terminate-actor-system=off` の組み合わせ（ケース 21）と phase の循環を `ConfigurationException` で拒む。既存の `defaults()`・`with_close_actor_system_timeout`・`Setup` はそのまま残す。
- 検証済みの値は公開の読み出しで返す。`ordered_phases()`、`phases()`（`ShutdownPhase` の `depends_on`・`timeout`・`recover`・`enabled`）、理由を受け取る `terminate_actor_system`・`exit_process`・`exit_code`、`run_by_shutdown_hook`・`run_by_actor_system_terminate`・`close_actor_system_timeout`。子 B・C で phase を進める処理と系の終了がこの値を読む。
- 理由は `Reason` トレイト（`Any + Send + Sync + Debug`）。上書きの鍵は理由の `TypeId` で、原典のクラス名にあたる。この PR で足す理由は、既定の上書きが名指しする `ClusterDowningReason` と `ClusterJoinUnsuccessfulReason` だけにした。

## 試験の観測

試験は公開の口だけを使う（試験専用の口は製品コードに置かない）。ケース 1・2 は phase のグラフを `CoordinatedShutdownConfig::phases` に入れ、`ordered_phases()` の順序と `try_from` の失敗を見る。原典の `topologicalSort` を直接呼ぶ代わりに、同じソートを設定の検証から通す。ケース 3・16・17 は既定の設定、ケース 15 は `phases()` の各値、ケース 21 は `try_from` の `Err(ConfigurationException)` を見る。

## 採らなかったもの

- 前の設計の `test_support` の観測口は、オーナーの裁定（製品コードに試験専用の処理を置かない）により採らない。
- phase の名前の型（`PhaseName`）は置かない。原典は名前を検証せず、範囲や書式の決まりが無いので、文字列のままにした。
- 内部の `CoordinatedShutdown` と `init` は、この段では呼ぶ製品のコードが無いので置かない。子 B で足す。
