# #931 S10 の前に決める3つの固定案（元帥の項目1985 向け）

状態：案。S10（kernel を別の crate にする段）の前に、元帥がオーナーに上げる。S8（#948）は案 C'、S9（#949）は ask の protocol の中身を kernel の crate 内部の口へ移す形で進めている。

## 前提：S10 で必ず起きること

- 別の crate の型に固有メソッドは足せない。`ActorRef::ask`、`ask_with_timeout`、`ask_with_status`、`ActorSelection::ask`、`ask_with_timeout`、`resolve_one` の6つは、kernel の crate に移る必要がある。
- その戻り値と誤りの型9つ（`AskFuture`、`AskError`、`StatusAskFuture`、`StatusAskError`、`ResolveOneFuture`、`ActorNotFound`、`StatusReply`、`StatusReplyAck`、`ErrorMessage`）の定義も、kernel の crate に移る。
- ask の protocol（S9 で kernel の `pattern` に移した中身）は、watcher の期限を実時間で撃つ時計を、kernel の crate から呼べなければならない。S8 の C' の時計（バンドルの `adaptor/ask_timer.rs`）は、依存の向きから kernel の crate は呼べない。

## 1. 実時間の期限の口（`ExecutionHost` のメソッドの形）

`fraktor-actor-port` の `ExecutionHost` に、次の2つを足す。

```rust
/// `delay` の後に、host の待ちの時計で、host の文脈で `job` を1回走らせ、
/// まだ走っていない job を止める関数を返す。job は期限の判定だけをし、
/// 利用者のコードを長く待たない。
fn schedule_after(&self, delay: Duration, job: Box<dyn FnOnce() + Send>) -> Option<Box<dyn FnOnce() + Send>>;

/// 呼び手とも時計の文脈とも違う host の文脈で、`job` をすぐ走らせる。job は
/// 利用者のコードを呼んでよい。そういう文脈が無い host は、job を返す。
fn run_detached(&self, job: Box<dyn FnOnce() + Send>) -> Result<(), Box<dyn FnOnce() + Send>>;
```

- 形は、S9 で kernel の ask の protocol が受け取る `AskTimer`（2つの関数）と同じにしてある。S10 では、`AskTimer` を host の2つのメソッドから組むだけに差し替える。
- 止める口に新しい型を足さず、`Box<dyn FnOnce() + Send>` にする。port の `host` のまとまりは型が1つなので、型を足すと S6c の形で `fraktor_actor_port::ExecutionHost` のパスが変わるためである。
- 取り消しと実行は排他にする（S8 の Cursor Bugbot の指摘で直した、待ち・取り消し・実行の3つの状態）。止める関数が job を止めたら、job は走らない。
- std の実装は、S8 の `adaptor/ask_timer.rs`（時計のスレッド1本、配達のスレッド2本）を adaptor-std に移して、`StdExecutionHost` の2つのメソッドにする。

## 2. 既存の host のときの既定の値と、期限に対応しないときの結果

推奨：既定つき。

| メソッド | 既定 | 既定のときの呼び出し側の結果 |
|:--|:--|:--|
| `schedule_after` | job を捨てて `None` | 期限つきの ask の一時的な返事先を watch した時点で、kernel が panic する（「この host は実時間の期限を持たない」という文）。黙って通知を捨てない。boundary の時計で代わりに撃たない |
| `run_detached` | `Err(job)` | 呼び手がその場で job を走らせる。通知は遅れるだけで消えない |

- 既存の host：std の `StdExecutionHost` は両方を実装する。no_std の noop の host は既定のまま（ask は std のときだけ組まれるので、既定には届かない）。`tools/execution-host-link-check` の fixture は既定のまま組める。
- 届くのは、std で自前の host を定める利用者だけである。その扱いは #953 の範囲である。
- 既定なしにする案：すべての host が対応するかを明示する。既存の実装は2つのメソッドを書くまで組めなくなる（fixture と、利用者の自前の host）。互換を保つ #931 の条件から、既定つきを推す。

## 3. ask の9つの型の旧いパスを保つ方法

| 案 | 中身 | 旧いパス | 型の同一性 | 呼び方 | 判定 |
|:--|:--|:--|:--|:--|:--|
| a（推奨） | 定義を kernel の crate に置き、バンドルの `src/adaptor.rs` が9つを再公開する | 保つ | 保つ | 変わらない | module-wiring の例外が9件要る（オーナーの承認） |
| b | 型をバンドルに残す | 保つ | 保つ | — | 固有メソッドが kernel の crate に移るので、戻り値の型をバンドルに置けない。成り立たない |
| c | バンドルに拡張 trait（`AskExt` など）を置く | 保つ | 保つ | 変わる | 利用者が trait を import しないと `actor_ref.ask(…)` を呼べない。互換が崩れる |
| d | バンドルに newtype を置く | 保つ | 崩れる | 変わらない | 固有メソッドの戻り値は kernel の型なので、`fraktor_actor::adaptor::AskFuture` と別の型になる |
| e | 旧いパスを廃止し、移行の文書を書く | 失う | — | — | #931 の完了の条件（既存の公開のパスを保つ）に反する |

- オーナーの方針「再エクスポートは利用者向けの機能であって、ライブラリ開発者自身が使う機能ではない」との関係：案 a の9件は、利用者の旧いパスを保つためだけのものである。ライブラリの中（kernel、バンドルの中の試験）は、定義の元のパス（kernel の crate の `pattern` など）を使い、再公開のパスは使わない（S7 の `TerminationWaitError` と同じ扱い）。再公開の定義をいつ決めるかはオーナーの判断で、S10 の前に、この9件を1つずつ承認するか、まとめて扱うかを決めてもらう。
- 案 a の9件は、S7 の1件と同じく、ファイルとパスの全体の完全一致で通し、拒否の対照を付ける。例外を外すことは #1045 で追う。
- 決まらないまま S10 に入る場合は、S10 のうち、この6つのメソッドと9つの型の移動だけを後回しにし、ほかの移動（kernel の crate の分割の残り）を先に進める。
