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

## 補足（元帥の確認 msg_18f8d12fa8eb）

### 4. 既定に届く host の構成

前提：#953 の公開の本文が対象にするのは、no_std の自前の host である。今の std のバンドルは、adaptor-std の `StdExecutionHost` をリンクする（記号を定めるのはバンドルだけで、`links` が版の違うバンドルの併用を拒む。#999）。

| 構成 | host | ask と watch の期限 | 既定に届くか | 確かめ |
|:--|:--|:--|:--|:--|
| 今：std のバンドル（既定） | adaptor-std の `StdExecutionHost` | 組まれる。S10 では host の2つのメソッドを使う | 届かない（両方を実装する） | 今の ask の試験（受け入れの試験5本、止まった watcher）が通る。S10 では同じ試験を host の口で流す |
| 今：`--no-default-features` のバンドル | バンドルの noop の host | 組まれない（ask は std のときだけ） | 届かない | `tools/no-test-support-verify` の `--no-default-features` で、ask の公開の口が無いことを compile_fail（エラーコードつき）で確かめる（S10 で足す） |
| 今：no_std の自前の host（#953） | 利用者の host | 組まれない | 届かない | 同上 |
| S10 で足す：kernel の crate を直に使い、feature `blocking-api` を有効にして、自前の host を定める | 利用者の host | 組まれる | 届く（2つのメソッドを書かなければ） | S10 の段で、既定の host の試験で、watch の時点の結果（下の5）を確かめる |

- 今の利用者が選べる構成では、既定には届かない。届くのは S10 で足す構成（kernel の crate を直に使う利用者）だけである。
- S10 の構成の確かめは、kernel の crate ができてからでないと組めない。承認の範囲のコマンド（kernel の crate の単体試験）で、S10 の段で流す。

### 5. 既定のときの振る舞いと、今の期限の振る舞いとの照合

| 場合 | 今の振る舞い（std） | 既定のときの振る舞い | 照らし合わせ |
|:--|:--|:--|:--|
| `schedule_after` に対応しない host で、期限つきの ask の返事先を watch する | 期限の時刻に、watcher へ通知が出る | watch を処理する時点で kernel が panic する | watcher の系の駆動の中で panic が起きるので、同じ駆動の中の別の watcher の処理も止まる。黙って通知が消えることと、boundary の時計で代わりに撃つことは避けられるが、別の watcher に影響する |
| `schedule_after` だけを実装し、`run_detached` が既定（`Err(job)`）の host | 期限の判定は時計のスレッドで、通知の配達は別のスレッドで行う。止まった watcher があっても、別の ask の期限は遅れない | 配達が、時計の文脈でその場で走る | 止まった watcher が時計の文脈を止め、別の ask の期限の判定と通知が遅れる。`a_blocked_ask_watcher_does_not_delay_another_ask_deadline` が守る性質に反する |

この照合から、2の推奨を次のように改める。

- 2つのメソッドは、片方だけを実装できない形にする。案：`schedule_after` の既定だけを持ち、`run_detached` は「`schedule_after` を実装する host は必ず実装する」ことを契約に書き、kernel は `schedule_after` が `Some` を返したのに `run_detached` が `Err` を返したら、その場で配達せずに panic する。または、1つのメソッドにまとめる（`schedule_after(delay, decide, deliver)` のように、判定の job と配達の job を一緒に渡し、host が配達を時計の文脈の外で行うことを契約にする）。
- `schedule_after` に対応しない host で watch するときの panic は、別の watcher に影響する。代わりに、watch を受けた時点では panic せず、その ask の期限の通知を「答えを受けたとき、または待ちが期限を見たとき」に出す（期限の時刻には出ない）形もある。これは通知が遅れるが消えない形で、今の振る舞い（期限の時刻に出る）とは違う。どちらを採るかは、オーナーの判断にする。

### 6. ask の9つの型：再公開の元の完全なパスと feature（案 a のとき）

S10 では、kernel の crate の根に `pub mod kernel` を置く（設計 D5）。定義の置き場所は、S7〜S9 の表（s7-s9-reexports）と Pekko の名前空間に合わせる。

| 型 | 旧いパス（保つ） | 再公開の元（kernel の crate） | feature |
|:--|:--|:--|:--|
| `AskFuture` | `fraktor_actor::adaptor::AskFuture` | `fraktor_actor_kernel::kernel::pattern::AskFuture` | kernel の crate の `blocking-api`（バンドルの `std` が有効にする） |
| `AskError` | `fraktor_actor::adaptor::AskError` | `fraktor_actor_kernel::kernel::pattern::AskError` | 同上 |
| `StatusAskFuture` | `fraktor_actor::adaptor::StatusAskFuture` | `fraktor_actor_kernel::kernel::pattern::StatusAskFuture` | 同上 |
| `StatusAskError` | `fraktor_actor::adaptor::StatusAskError` | `fraktor_actor_kernel::kernel::pattern::StatusAskError` | 同上 |
| `StatusReply` | `fraktor_actor::adaptor::StatusReply` | `fraktor_actor_kernel::kernel::pattern::StatusReply` | 同上 |
| `StatusReplyAck` | `fraktor_actor::adaptor::StatusReplyAck` | `fraktor_actor_kernel::kernel::pattern::StatusReplyAck` | 同上 |
| `ErrorMessage` | `fraktor_actor::adaptor::ErrorMessage` | `fraktor_actor_kernel::kernel::pattern::ErrorMessage` | 同上 |
| `ResolveOneFuture` | `fraktor_actor::adaptor::ResolveOneFuture` | `fraktor_actor_kernel::kernel::actor::ResolveOneFuture` | 同上 |
| `ActorNotFound` | `fraktor_actor::adaptor::ActorNotFound` | `fraktor_actor_kernel::kernel::actor::ActorNotFound` | 同上 |

- `pattern` は Pekko の `org.apache.pekko.pattern`（`ask`、`StatusReply`、`AskTimeoutException`）に、`actor` は `org.apache.pekko.actor`（`ActorSelection.resolveOne`、`ActorNotFound`）に合わせた。
- `StatusReply`、`StatusReplyAck`、`ErrorMessage` は no_std でも成り立つ値の型だが、今は std のときだけ公開されている。公開の範囲を広げないために、同じく `blocking-api` の下に置く（広げるなら別に判断する）。
- 9件とも、再公開はバンドルの `src/adaptor.rs` のトップレベルで、ファイルとパスの全体の完全一致で許す（S7 の1件と同じ）。ライブラリの中は、再公開のパスでなく、上の定義の元を使う。

## 補足2（元帥の確認 msg_2f9ef6cee41b）

### 7. 第一候補：期限の判定と配達を1つのメソッドで受ける

```rust
/// `delay` の後に、host の待ちの時計で、host の時計の文脈で `decide` を1回走らせる。
/// `decide` は期限の判定だけをし、配る仕事があれば返す。host は返された仕事を、
/// 時計の文脈の外の、host の配達の文脈で走らせる。まだ走っていない `decide` を
/// 止める関数を返す。host が実時間の期限を持たないときは `None`（`decide` は捨てる）。
fn schedule_after(
  &self,
  delay: Duration,
  decide: Box<dyn FnOnce() -> Option<Box<dyn FnOnce() + Send>> + Send>,
) -> Option<Box<dyn FnOnce() + Send>>;
```

- 公開する型：新しい名前の型は足さない。引数と戻り値は `Box<dyn FnOnce…>` だけである（port の `host` のまとまりは型が1つで、型を足すと `fraktor_actor_port::ExecutionHost` のパスが変わるため）。前の案の `run_detached` は無くなり、片方だけを実装する host は生じない。
- 取り消しが成り立つ条件：止める関数と、時計が `decide` を走らせることは、待ちからの1回の遷移（`compare_exchange`）だけで決まる（S8 の Bugbot の指摘で直した、待ち・取り消し・実行の3つの状態）。止める関数が `decide` を止めたら、`decide` も配達も走らない。`decide` が走った後は、止める関数は何もせず、その `decide` が返した配達は止まらない（配達は判定の結果で、判定の後に止める理由は無い）。
- watcher が止まっても別の期限を止めないこと：`decide` は時計の文脈で走り、利用者のコードを呼ばない。利用者のコードを呼ぶ配達は、時計の文脈の外で走る。止まった配達は時計の文脈を止めないので、別の ask の `decide` は期限の時刻に走る。
  - 対照：std の実装で、返された配達を時計の文脈でその場で走らせる版を作り、`a_blocked_ask_watcher_does_not_delay_another_ask_deadline` が落ちることを示す（S8 の C' の時計で同じ形の対照を取れる。S10 の段で、host の口の実装に対して流す）。
- std の実装：S8 の `adaptor/ask_timer.rs` を adaptor-std に移す。時計のスレッドが `decide` を走らせ、返された配達を配達のスレッド2本に渡す。

### 8. 対応しない host：遅らせる案と panic の案

| | 遅らせる案 | panic の案 |
|:--|:--|:--|
| `schedule_after` が `None`（実時間の期限が無い） | watch を受けても期限の仕事を積まない。watcher への通知は、ask が答えを受けたとき、または待ち（`try_await_result`、`is_completed`）が期限を見たときに出る。期限の時刻には出ない | 期限つきの ask の返事先を watch した時点で panic する |
| 別の watcher への影響 | 無い（各 watcher の通知が遅れるだけ） | watcher の系の駆動の中で panic するので、同じ駆動の別の watcher の処理も止まる |
| 通知が消えるか | 誰も ask を見ず、答えも来なければ、通知は出ない（消えたのと同じに見える） | 消えない（その前に止まる） |
| `wait_time` も `None`（単調な実時間も無い） | ask の期限は、その host では「すぐ過ぎた」とみなす（S7 の `WaitDeadline::NoClock` と同じ）。期限つきの ask は、最初に見たときに期限切れになり、そのときに通知が出る | `ask_with_timeout` を呼んだ時点で panic する（期限を測れないので） |
| 今の振る舞いとの差 | 期限の時刻に通知が出る、という Pekko の振る舞いからずれる | 対応しない構成では ask の期限そのものが使えない |

- どちらも、今の利用者が選べる構成では起きない（4）。起きるのは、S10 で足す「kernel の crate を直に使い、自前の host を定める」構成だけである。
- 推奨：panic の案。対応しない host で、Pekko と違う時刻に黙って通知が出るより、その構成では期限つきの ask の watch を使えないことを、最初の利用で示すほうが、利用者が気づける。panic の文は「この execution host は実時間の期限を持たない（`ExecutionHost::schedule_after`）」とする。

### 9. 9つの型を実際に確かめた結果（fb14591bf、`tests/ask_type_names.rs`）

`cargo test -j 4 -p fraktor-actor --test ask_type_names -- --nocapture`：終了値 0、3 passed。

- 旧いパスからの構築：9つとも、利用者と同じく `fraktor_actor::adaptor::<型>` で組めた。`ErrorMessage` と `ActorNotFound` は公開の構築子が無いので、`StatusReply::error_message` の誤りと、`resolve_one` の失敗から得た。
- 型の同一性：今は定義が1つ（バンドルの adaptor）なので、kernel の crate ができる前は確かめられない。S10 で定義を移すとき、`tools/no-test-support-verify` に、旧いパスの型を新しい定義の型として受ける const を置いて確かめる（S6b、S7 と同じ形）。
- 型名の表示（今と、S10 の案 a の後の見込み）：

| 型 | 今の `type_name`（実測） | S10 の後（見込み） |
|:--|:--|:--|
| `AskFuture` | `fraktor_actor::adaptor::ask_future::AskFuture` | `fraktor_actor_kernel::kernel::pattern::ask_future::AskFuture` |
| `AskError` | `fraktor_actor::adaptor::ask_error::AskError` | `fraktor_actor_kernel::kernel::pattern::ask_error::AskError` |
| `StatusAskFuture` | `fraktor_actor::adaptor::status_ask_future::StatusAskFuture` | `fraktor_actor_kernel::kernel::pattern::status_ask_future::StatusAskFuture` |
| `StatusAskError` | `fraktor_actor::adaptor::status_ask_error::StatusAskError` | `fraktor_actor_kernel::kernel::pattern::status_ask_error::StatusAskError` |
| `StatusReply` | `fraktor_actor::adaptor::status_reply::StatusReply` | `fraktor_actor_kernel::kernel::pattern::status_reply::StatusReply` |
| `StatusReplyAck` | `fraktor_actor::adaptor::status_reply_ack::StatusReplyAck` | `fraktor_actor_kernel::kernel::pattern::status_reply_ack::StatusReplyAck` |
| `ErrorMessage` | `fraktor_actor::adaptor::error_message::ErrorMessage` | `fraktor_actor_kernel::kernel::pattern::error_message::ErrorMessage` |
| `ResolveOneFuture` | `fraktor_actor::adaptor::resolve_one_future::ResolveOneFuture` | `fraktor_actor_kernel::kernel::actor::resolve_one_future::ResolveOneFuture` |
| `ActorNotFound` | `fraktor_actor::adaptor::actor_not_found::ActorNotFound` | `fraktor_actor_kernel::kernel::actor::actor_not_found::ActorNotFound` |

- `payload_type_name`（実測）：`StatusReply` は `fraktor_actor::adaptor::status_reply::StatusReply`、`StatusReplyAck` は `fraktor_actor::adaptor::status_reply_ack::StatusReplyAck`。どちらも `type_name` と一致した。
- dead letter の実際の行（実測）：`Message [fraktor_actor::adaptor::status_reply::StatusReply] from Actor[pekko://AskTypeDeadLetter/system/testActor-0#7] to Actor[pekko://AskTypeDeadLetter/user/$0#9] was not delivered. [1] dead letters encountered`
- 案 a で再公開しても、型名の表示は定義の元の名前に変わる（`kernel::util` を解いたときと逆向きの変化）。ログの型名を完全一致で照合する外部のフィルターに影響するので、S10 で `docs/migration.md` に書く。表示を今のまま保つ方法は、定義をバンドルに残すことだけで、それは固有メソッドの移動と両立しない（3 の案 b）。

## 補足3（元帥の確認 msg_2e5a673524c4）：未対応の host を、期限つきの ask を使う前に示す形

前提：host は型の引数ではなく、最終のバイナリがリンクする記号である（H4、設計 §2.8）。kernel は `execution_host()` で `&'static dyn ExecutionHost` を得るだけで、host の具体の型を知らない。だから、host が期限に対応するかを `ActorSystem` や `ActorRef` の型で表すことはできない。示す場所は、host を定める側か、リンクか、系を組み立てるときである。

### 10. 比べる形

| 形 | 中身 | 未対応が分かる時点 | std のバンドル | no_std | 既存の自前の host |
|:--|:--|:--|:--|:--|:--|
| A1：必須のメソッド | 7 の `schedule_after` を既定なしにする | 自前の host を定める crate のコンパイル | adaptor-std の host が実装する。変わらない | noop の host も実装が要る（「対応しない」を返す実装を書く）。返した後の扱いは実行時に残る | すべてが組めなくなり、メソッドを書く必要がある（#953 の no_std の利用者を含む） |
| A2（推奨）：期限の記号を別に定める | port に、期限の時計の口の trait と、その記号の宣言を置く（H4 と同じ形）。host を定めるマクロに「期限にも対応する」を書くと、2つ目の記号も定まる。kernel の期限つきの ask（`blocking-api`）だけが、2つ目の記号を参照する | 期限つきの ask を使うバイナリのリンク。記号の名前つきのリンクの誤りになる（#999 で、記号の欠落はどの OS とどの profile でもリンクの誤りになると測った） | バンドルが2つとも定める。変わらない | `blocking-api` が無いので2つ目の記号を参照しない。変わらない | 変わらない（`blocking-api` を使わない限り）。kernel の crate を直に使い、`blocking-api` を有効にする自前の host だけが、2つ目を定める必要がある |
| B：系を組み立てるときのエラー | host に「期限に対応するか」を答えるメソッド（既定は対応しない）を足し、`blocking-api` のとき、系を作る時点で確かめる | 系を作る時点（実行時） | 対応すると答える。変わらない | `blocking-api` が無いので確かめない。変わらない | 変わらない（`blocking-api` を使わない限り）。使う自前の host は、系を作る時点で失敗する |

- A2 の公開の型：port に期限の時計の口の trait を1つ足す。port の `host` のまとまりが型2つになるので、S6c の形では `fraktor_actor_port::ExecutionHost` が `fraktor_actor_port::host::ExecutionHost` に変わる。port は `publish = false` で、使うのは repo の中だけである（S6c と同じ判断になる）。trait をまとまりの外（たとえば `scheduler` のまとまり）に置けば、パスは変わらない。
- A2 の対照：`tools/execution-host-link-check` に、期限の記号を定めない host で期限つきの ask を使う構成を足し、記号の名前つきのリンクの誤りになることを示す（#999 の欠落の行と同じ形）。
- B の制約：`ActorSystem::new` などは `Self` を返すので、エラーを返すには新しい組み立ての口が要る。今の口のままでは、系を作る時点の panic になる（watch の途中よりは早いが、実行時である）。
- 推奨は A2：未対応が実行の前（リンク）に分かり、今の利用者が選べる構成も、既存の自前の host も変わらず、H4 と同じ仕組みで足せる。B は API を足すか、組み立ての時点の panic になる。A1 は既存の host をすべて壊す。

## 補足4（元帥の確認 msg_0e8367dbd1ac）：A2 を次の設計の候補として詰める

### 11. 固定の候補

- 2つの記号を1つのマクロで提供する：host を定める `define_execution_host!` が、期限の記号も一緒に定める形にする。`define_execution_host!(Host)` は今と同じく host の記号だけを定める。`define_execution_host!(Host, deadlines)` は、同じ `Host` の値で、host の記号と期限の記号の両方を定める。期限の記号を単独で定めるマクロは置かない。だから、2つの記号は必ず同じ呼び出し（同じ提供元）から定まり、別々の提供元から選ばれることは無い。
- 公開名：
  - trait `fraktor_actor_port::DeadlineTimer`（新しいまとまり `deadline` の、型が1つの末端のモジュールに置き、根から再公開する。port の `host` のまとまりは型が1つのままなので、`fraktor_actor_port::ExecutionHost` のパスは変わらない）。
  - 関数 `fraktor_actor_port::deadline_timer() -> &'static dyn DeadlineTimer`（`execution_host()` と同じく、リンクされた記号を返す）。
  - メソッド（7 の1つの口）：`fn schedule_after(&self, delay: Duration, decide: Box<dyn FnOnce() -> Option<Box<dyn FnOnce() + Send>> + Send>) -> Box<dyn FnOnce() + Send>`。記号があることがリンクで保証されるので、戻り値は `Option` にしない。返す関数は、まだ走っていない `decide` を止める。
- 記号と port の版：`__fraktor_actor_port_deadline_timer_v<版>`。host の記号と同じく port の版を名前に持たせ、版の違う port が混ざると欠落のリンクの誤りになる（#999 の版の不一致の行と同じ）。
- feature の境界：kernel の中で `deadline_timer()` を呼ぶのは、期限つきの ask の watch の期限を積むコードだけで、`blocking-api`（S7〜S9 は cfg `fraktor_blocking_api`）の下にある。`blocking-api` が無い組み立ては、期限の記号を参照しない。
- 1つの口の契約：`decide` は host の時計の文脈で走り、期限の判定だけをして、利用者のコードを呼ばない。返された配達の仕事は、host が時計の文脈の外で走らせる。止める関数と `decide` を走らせることは、待ちからの1回の遷移だけで決まる（S8 の3つの状態）。
- 既存の `ExecutionHost` の公開のパス（`fraktor_actor_port::ExecutionHost`、`execution_host`、`define_execution_host!`）は保つ。`define_execution_host!` の1つの引数の呼び方も今のまま使える。

### 12. 既存のリンクの対照（`tools/execution-host-link-check`）で確かめること

| 対照 | 構成 | 期待 |
|:--|:--|:--|
| 標準の std | バンドルの std（`define_execution_host!(StdExecutionHost, deadlines)`）で、期限つきの ask の watch を使う | リンクし、期限の時刻に通知が出る |
| 既存の no_std と自前の host | no_std の noop の host、利用者の自前の host（`define_execution_host!(Host)`、期限なし）。`blocking-api` なし | 今と同じくリンクし、動く |
| 期限の記号の欠落 | `blocking-api` ありで、期限なしの host（`define_execution_host!(Host)`）で、期限つきの ask の watch を使う | 期限の記号の名前つきのリンクの誤り（ubuntu、macOS の debug と release） |
| 2つの提供元が混ざる | 期限の記号だけを、別の crate が `#[export_name]` で手書きで定める（マクロを使わない） | 期待：記号の重複か欠落のどちらかでリンクの誤り。#999 で、重複はリンカが黙って片方を選びうると分かっているので、実測して記録する。マクロの外で記号を定めることは、#953 と同じくサポートの外とする |
| feature を有効にして、期限つきの ask を呼ばない | `blocking-api` ありで、期限なしの host、ask を1度も呼ばない | 実測する。リンカが未使用の関数の参照を捨てればリンクし、捨てなければ欠落の誤りになる（debug と release、ubuntu と macOS で違いうる）。結果によって、「期限なしの host では `blocking-api` を有効にできない」と契約に書くか、参照を ask の watch の経路だけに閉じ込めるかを決める |

- 期限の公開の契約は、この候補と対照の結果がそろってから判断される。対照は S10 の段で、承認の範囲のコマンド（`execution-host-link-check` のジョブ）で流す。

## 補足5（元帥の確認 msg_9b255df7c360）：A2 の提供元の唯一性

### 13. 同じマクロの呼び出しと、最終のリンクで選ばれる提供元の差

- `define_execution_host!(Host, deadlines)` の1つの呼び出しは、2つの記号の定義を揃える。しかし、別の crate が `define_execution_host!(HostA)`（host の記号だけ）を定め、さらに別の crate が `define_execution_host!(HostB, deadlines)`（host と期限の2つ）を定めると、最終のバイナリには host の記号の定義が2つ（HostA と HostB）、期限の記号の定義が1つ（HostB）ある。#999 で測ったとおり、host の記号の重複は、リンカが黙って片方を選びうる（Linux の release、macOS）。HostA の host と HostB の期限の時計が組み合わさることがありうる。
- だから、マクロで揃えるだけでは、最終のリンクで2つが同じ提供元から選ばれることは保証できない。

### 14. 値で提供元を識別する

- 2つの記号の値に、提供元の印を持たせる。案：`define_execution_host!` が、呼び出しごとに1つの印を作り、host の記号と期限の記号の両方の値に同じ印を持たせる。印は、呼び出しが定める `static` のアドレス（`static PROVIDER: u8 = 0;` の `&PROVIDER`）とし、kernel は `core::ptr::eq` で比べる。別の `static` は別のアドレスを持つので、同じ名前の crate の別の版が同じモジュールと行で呼んでも、印は一致しない。呼び出しの場所から作る文字列（`concat!(module_path!(), ":", line!())`）は、この場合に一致してしまうので使わない（#1065 のレビュー）。`ExecutionHost` と `DeadlineTimer` に印を返す隠しメソッドを足すのではなく、記号が返す値を「印と trait object の組」にする。
- kernel は、期限つきの ask の watch の期限を最初に積むとき、`execution_host()` と `deadline_timer()` の印を比べ、違えば「host と期限の時計の提供元が違う（記号の重複）」という文で panic する。
- 印は、記号の値の型を変えるので、port の版を上げて記号の名前を変える（`_v0_0_0` から次の版へ）。版の違う port が混ざると、欠落のリンクの誤りになる（#999）。

### 15. 提供元の唯一性を保証できる構成

| 構成 | host の記号を定める crate | 唯一か | 根拠 |
|:--|:--|:--|:--|
| バンドルだけ（std、no_std） | バンドル `fraktor-actor`（`links = "fraktor_actor_execution_host"`） | 唯一 | 定めるのはバンドルの `lib.rs` だけで、feature の cfg で排他。版の違うバンドルの併用は `links` で Cargo が拒否する（#999 の試作 B） |
| バンドルと、自前の host を定める利用者の crate | バンドルと利用者 | 唯一でない | 利用者の自前の定義は `links` では防げず、リンカが黙って選びうる（#953） |
| kernel の crate を直に使い、自前の host を1つ定める | 利用者の crate 1つ | 唯一（利用者が1つだけ定める限り） | 利用者の crate に `links = "fraktor_actor_execution_host"` を付けることを契約にすれば、バンドルとの併用を Cargo が拒否する |
| kernel の crate を直に使い、複数の crate が定める | 複数 | 唯一でない | 14 の印で、期限つきの ask の最初の watch で検出する |

- 唯一性を構造で保証できるのは、バンドルだけが定める構成と、`links` を付けた利用者の crate が1つだけ定める構成である。それ以外は 14 の印で、実行の時点に検出する。

### 16. 対照（§12 に足す）

| 対照 | 構成 | 期待 |
|:--|:--|:--|
| 2つの提供元が混ざる（マクロどうし） | crate A が `define_execution_host!(HostA)`、crate B が `define_execution_host!(HostB, deadlines)` を定め、利用側が両方に依存して、期限つきの ask の watch を使う | host の記号の重複がリンクの誤りになる（Linux の debug）か、黙って片方が選ばれる（Linux の release、macOS）。後者のとき、14 の印の比べで panic し、文が「提供元が違う」を示す。どの OS と profile で、どちらになったかを記録する |
| `blocking-api` ありで ask を呼ばない | 期限なしの host、ask を1度も呼ばない | §12 の5行目のとおり実測し、その結果で公開の契約を決める |
