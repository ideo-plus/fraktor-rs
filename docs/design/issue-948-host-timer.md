# #948（#931 S8）：ask の期限を、実行のホストの実時間の口で撃つ（案 C の試作）

状態：試作。採否は元帥経由でオーナーに伺っている（中将への問い msg_a2583526d95e、案 A・B・C）。答えが出るまで、main に向けたコードにはしない。

## 何を直すか

- C8：`adaptor/ask_future.rs` の `schedule_watch_timeout` が持つ、プロセスに1つの `static SCHEDULER`（kernel の `LightArrayRevolverScheduler` と、それを回す `RevolverSchedulerDriver` のスレッド）。
- C9：同じファイルの `watch_timeout_delivery` が持つ、`static DELIVERY` と常駐スレッド2本（`fraktor-ask-death-watch`）。

どちらも、ask の一時的な返事先を watch した actor（watcher）に、ask の期限の時刻で終了の通知を配るためにある。

## 系の scheduler に移せない理由（案 A を採らない理由）

- 系の scheduler は boundary の時計で進む（`executor_value.rs:1402`）。手で進める時計の boundary では、ask の期限（実時間）と食い違う。`ClocklessBoundary` は時計を読むと panic する。
- 系の scheduler は、系を回すときにだけ撃つ。今は、誰も系を回していなくても、実時間の期限で通知を配る。
- 試験 `adaptor/ask_future_test.rs:148`（`a_blocked_ask_watcher_does_not_delay_another_ask_deadline`）が、この振る舞いを固定している。
- Pekko v2.0.0（`9fbd2283b`）の `pattern/AskSupport.scala:714-742` は、期限を系の scheduler に積むが（`:725`、`:728`）、Pekko の scheduler は自分のスレッドで実時間で進む。期限で promise を失敗で終え（`:729-737`）、`stop()`（`:742`）が watcher に `DeathWatchNotification`（`:663`）を送る。利用者から見ると、期限の時刻に通知が送られる。今の port の形が、これに合っている。

## 案 C の形

### port（`fraktor-actor-port` の `ExecutionHost`）

2つのメソッドを、既定つきで足す。既定は「持たない」で、既存の実装はそのまま組める。

```rust
/// `delay` の後に、host の待ちの時計で、host の文脈で `job` を1回走らせる。job は
/// 利用者のコードを長く待たない。まだ走っていない job を止める関数を返す。
/// host が時計の仕事を持たないときは `None`（job は捨てる）。
fn schedule_after(&self, delay: Duration, job: Box<dyn FnOnce() + Send>) -> Option<Box<dyn FnOnce() + Send>>;

/// 呼び手とも、時計の文脈とも違う host の文脈で、`job` をすぐ走らせる。job は
/// 利用者のコードを呼んでよい。host がそういう文脈を持たないときは、job を返す
/// （呼び手がその場で走らせる）。
fn run_detached(&self, job: Box<dyn FnOnce() + Send>) -> Result<(), Box<dyn FnOnce() + Send>>;
```

- 止める口は、新しい型を足さずに `Box<dyn FnOnce() + Send>` にした。port の `host` のまとまりは型が1つ（`ExecutionHost`）なので、型を足すと S6c の形で3つの区切りのパスになり、`fraktor_actor_port::ExecutionHost` のパスが変わるためである。
- 時計と、利用者のコードを呼ぶ文脈を分けるのは、今の形（scheduler のスレッドは期限の判定だけ、通知の配達は別のスレッド）を保つためである。watcher が止まっても、別の ask の期限は遅れない（上の試験）。

### adaptor-std（`StdExecutionHost`）

- 私的なモジュール `host_timer.rs` に、実時間の時計のスレッド1本（`fraktor-host-timer`）と、配達のスレッド2本（`fraktor-host-detached`）を置く。最初に使われたときに起動する。
- 時計のスレッドは、期限の順の列を持ち、`Condvar` で次の期限まで眠る。止める関数は印を立てるだけで、列からは期限に取り出したときに捨てる。
- job の panic は、時計のスレッドでも配達のスレッドでも `catch_unwind` で閉じ込める。
- adaptor-std は kernel を知らないままである（kernel の scheduler は使わず、`std` の `Instant` と `Condvar` で組む）。

### バンドル（`adaptor/ask_future.rs`）

- `schedule_watch_timeout` は、`execution_host().schedule_after(…)` に期限の job を渡す。job は今と同じく、期限の判定と次の予約だけを行い、配る通知は `run_detached` に渡す（`Err` なら、その場で配る）。
- `static SCHEDULER`、`static DELIVERY`、kernel の scheduler への依存を消す。止める関数は、kernel の `Cancellable` を実装する小さな私的な型で包む。

### no_std と `ClocklessBoundary`

- no_std の noop の host は、どちらも持たない（既定）。ask は std のときだけ組まれるので、今は影響しない。S9 で ask を kernel に移したとき、時計を持たない host では、watcher への期限の通知は、ask が答えを受けたときか、待ちが期限を見たときにだけ出る。
- 時計は host のものなので、boundary の時計を読まない。`ClocklessBoundary` の系でも、手で進める時計の系でも、期限は実時間で撃たれる。

## 確かめること

- `ask_future_test.rs` の watch の試験（上の試験を含む）が、変えずに通ること。
- `fraktor-ask-death-watch` のスレッドと、kernel の scheduler の static が無くなること。
- 承認の10のコマンドの範囲で、check、ask の単体と結合の試験、clippy、syn-check を流す。adaptor-std の単体試験はこの範囲に無いので、ブランチの CI で流す。
