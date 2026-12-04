# #951 adaptor-tokio の crate（#931 S11）

- 状態：S11 の前半。port だけに依存する crate と、port の契約の試験を入れる。バンドルへの配線は、S10 の確定に合わせて別の PR で入れ、その PR で #951 を閉じる（副元帥 msg_95f5d71eead2、中将 msg_871914dad90b）。
- 元の設計：`docs/design/issue-931-crate-split.md` の §7、§9.3、決定 D8。

## 入れるもの

`crates/fraktor-actor-adaptor-tokio` は、fraktor の crate では `fraktor-actor-port` だけに依存する。外部の依存は tokio（`rt`、`sync`、`time`）だけである。kernel を知らず、kernel を駆動しない。

| モジュール | 型 | 実装する port |
|:---|:---|:---|
| `boundary` | `TokioChannel<E>` | `Transport<E>`。tokio の unbounded の mpsc と `Notify` で運ぶ。`wake_signal()` は、post が上げる `TokioSignal` を返す |
| `dispatch` | `TokioSignal` | `WakeSignal`。旗と `Notify` |
| `time` | `TokioClock` | `Clock`。渡された runtime の時計で測る。読むときに runtime に入るので、runtime の外のスレッド（系を駆動する呼び手）も同じ時計を読む。試験が止めた時計は、試験が進めた分だけ進む。系の時計にだけ使い、待ちの期限には使わない |
| `scheduler` | `TokioTickDriver` | `SchedulerTick` を回す入力の adaptor。渡された runtime の task で `next_tick` を呼び、`Sleep` の間は runtime の timer で眠る |
| `wait`（crate の中だけ） | なし | `Notify` の future を、runtime なしで期限まで待つ。`Instant` で表せない長い `max` は、期限なしとして待つ |

モジュールの名前は、port と adaptor-std の S6c のまとまりにそろえた。型が1つのまとまりは末端のモジュールのままで、crate の根から再公開する。

D8 のとおり、port は同期のままである。`poll_within` と `wait` は呼んだスレッドを止める。runtime がなくても動くが、runtime の worker のスレッドから呼ぶと、その worker の task が止まる。async の駆動は S12 で判断する。

## 契約の試験

port の trait ごとに、契約の1項目を1つの汎用の関数にし、std と tokio の実装でそれぞれ実体化する（§7）。試験の名前は `<port>::adaptor_std::<項目>` と `<port>::adaptor_tokio::<項目>` になる。

| port | 項目の数 | 元にした試験 |
|:---|---:|:---|
| `Transport<E>` | 8 | adaptor-std の `boundary_test.rs`（#1015 の2本を含む）。2つの待ちが2つの post を1つずつ取る項目を足した |
| `WakeSignal` | 3 | adaptor-std の `dispatch_test.rs` |
| `Clock` | 2 | 新規 |
| `SchedulerTick` の driver | 3 | adaptor-std の `scheduler_test.rs`。driver を止めた後に wheel を進めない項目を足した |

adaptor-std の単体の試験は、そのまま残す。

## S10 までの仮の置き場所と、S10 での移し方

ルートの Cargo.toml とバンドルは、S10 の確定まで触らない。そのため次の3つは仮の形である。

1. `crates/fraktor-actor-adaptor-tokio` は、単独の workspace として立つ。Cargo.toml に空の `[workspace]` とルートの lint の写しを持ち、Cargo.lock も crate の中に持つ。S10 でルートの workspace のメンバーにし、`[workspace]`、lint の写し、crate の Cargo.lock を消す。
2. 契約の試験は `tools/port-contract-verify`（単独の workspace）に置く。S10 でバンドルの `tests/port_contract/` へ移し、この crate を消す。
3. CI は ci.yml の job `adaptor-tokio` で流す。依存の向きは、この job が `cargo metadata` で確かめる。S10 で `scripts/check_crate_dependencies.py` の `ALLOWED` に adaptor-tokio の行を足し、この job を消す。ルートの `cargo test --workspace`、clippy、fmt が adaptor-tokio を覆うようになるためである。

## この PR に入れないもの

- バンドルの feature `tokio`（§4.2）。
- 新しい公開のパス（`fraktor_actor::tokio::…`。§4.2 の `TokioBoundary` の newtype を含む）。再エクスポートの定義は、オーナーが後で決める。
- `check_crate_dependencies.py` への行（上の 3）。
