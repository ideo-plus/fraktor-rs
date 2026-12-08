# 移行注記

## `address`/`extension`/`scheduler`/`setup`/`actor_path` を `kernel::actor` 配下へ統合した（#2121、Refs #2117）

案 A1（段階 4/5）として、`fraktor_actor_kernel::kernel` 直下の 5 モジュール（`actor_path`・`address`・`extension`・`scheduler`・`setup`）を `fraktor_actor_kernel::kernel::actor::*` 配下へ統合しました。旧パスの再エクスポートや互換エイリアスは残していません。

| 旧パス | 新パス |
|---|---|
| `fraktor_actor_kernel::kernel::actor_path::...` | `fraktor_actor_kernel::kernel::actor::actor_path::...` |
| `fraktor_actor_kernel::kernel::address::...` | `fraktor_actor_kernel::kernel::actor::address::...` |
| `fraktor_actor_kernel::kernel::extension::...` | `fraktor_actor_kernel::kernel::actor::extension::...` |
| `fraktor_actor_kernel::kernel::scheduler::...` | `fraktor_actor_kernel::kernel::actor::scheduler::...` |
| `fraktor_actor_kernel::kernel::setup::...` | `fraktor_actor_kernel::kernel::actor::setup::...` |

- 移設型の `core::any::type_name()`・`Message::payload_type_name()`・dead letter の型名表示も新パスへ変わります（例: `Address` は `fraktor_actor_kernel::kernel::actor::address::address_value::Address`、`ActorSystemSetup` は `fraktor_actor_kernel::kernel::actor::setup::actor_system_setup::ActorSystemSetup`）。型名を文字列で完全一致させているフィルターや試験は新しい名前へ更新してください。

## `pekko.util` コレクション群 10 モジュールを `kernel::collections` 配下へ集約した（#2120、Refs #2117）

案 A1（段階 3/5）として、`fraktor_actor_kernel::kernel` 直下のコレクション系 10 モジュールを `fraktor_actor_kernel::kernel::collections::*` 配下へ移設しました。旧パスの再エクスポートや互換エイリアスは残していません。

| 旧パス | 新パス |
|---|---|
| `fraktor_actor_kernel::kernel::bounded_blocking_queue::...` | `fraktor_actor_kernel::kernel::collections::bounded_blocking_queue::...` |
| `fraktor_actor_kernel::kernel::double_linked_list::...` | `fraktor_actor_kernel::kernel::collections::double_linked_list::...` |
| `fraktor_actor_kernel::kernel::frequency_list::...` | `fraktor_actor_kernel::kernel::collections::frequency_list::...` |
| `fraktor_actor_kernel::kernel::frequency_sketch::...` | `fraktor_actor_kernel::kernel::collections::frequency_sketch::...` |
| `fraktor_actor_kernel::kernel::immutable_int_map::...` | `fraktor_actor_kernel::kernel::collections::immutable_int_map::...` |
| `fraktor_actor_kernel::kernel::index::...` | `fraktor_actor_kernel::kernel::collections::index::...` |
| `fraktor_actor_kernel::kernel::message_buffer::...` | `fraktor_actor_kernel::kernel::collections::message_buffer::...` |
| `fraktor_actor_kernel::kernel::recency_list::...` | `fraktor_actor_kernel::kernel::collections::recency_list::...` |
| `fraktor_actor_kernel::kernel::segmented_recency_list::...` | `fraktor_actor_kernel::kernel::collections::segmented_recency_list::...` |
| `fraktor_actor_kernel::kernel::wildcard_index::...` | `fraktor_actor_kernel::kernel::collections::wildcard_index::...` |

- 移設型の `core::any::type_name()`・`Message::payload_type_name()`・dead letter の型名表示も新パスへ変わります（例: `DoubleLinkedList<u8>` は `fraktor_actor_kernel::kernel::collections::double_linked_list::double_linked_list_value::DoubleLinkedList<u8>`、`FrequencySketch<str>` は `fraktor_actor_kernel::kernel::collections::frequency_sketch::frequency_sketch_value::FrequencySketch<str>`）。型名を文字列で完全一致させているフィルターや試験は新しい名前へ更新してください。

## `pekko.util` 前半（`bytes`/`timing`/`text`/`sync::switch`）と `routing::broadcast` を高凝集再配置した（#2119、Refs #2117）

案 A1（段階 2/5）として、`fraktor_actor_kernel::kernel` 直下の 10 モジュールを責務別の高凝集モジュールへ移設しました。旧パスの再エクスポートや互換エイリアスは残していません。

| 旧パス | 新パス |
|---|---|
| `fraktor_actor_kernel::kernel::byte_string::...` | `fraktor_actor_kernel::kernel::bytes::byte_string::...` |
| `fraktor_actor_kernel::kernel::byte_iterator::...` | `fraktor_actor_kernel::kernel::bytes::byte_iterator::...` |
| `fraktor_actor_kernel::kernel::timeout::...` | `fraktor_actor_kernel::kernel::timing::timeout::...` |
| `fraktor_actor_kernel::kernel::pretty_duration::...` | `fraktor_actor_kernel::kernel::timing::pretty_duration::...` |
| `fraktor_actor_kernel::kernel::token_bucket::...` | `fraktor_actor_kernel::kernel::timing::token_bucket::...` |
| `fraktor_actor_kernel::kernel::glob::...` | `fraktor_actor_kernel::kernel::text::glob::...` |
| `fraktor_actor_kernel::kernel::version::...` | `fraktor_actor_kernel::kernel::text::version::...` |
| `fraktor_actor_kernel::kernel::helpers::...` | `fraktor_actor_kernel::kernel::text::helpers::...` |
| `fraktor_actor_kernel::kernel::switch::...` | `fraktor_actor_kernel::kernel::sync::switch::...` |
| `fraktor_actor_kernel::kernel::broadcast::...` | `fraktor_actor_kernel::kernel::routing::broadcast::...` |

- 移設型の `core::any::type_name()`・`Message::payload_type_name()`・dead letter の型名表示も新パスへ変わります（例: `Timeout` は `fraktor_actor_kernel::kernel::timing::timeout::timeout_value::Timeout`、`ByteString` は `fraktor_actor_kernel::kernel::bytes::byte_string::byte_string_value::ByteString`）。型名を文字列で完全一致させているフィルターや試験は新しい名前へ更新してください。
- `fraktor_actor_kernel::kernel::routing::Broadcast` の公開パスは変わりません（内部の葉ファイル名のみ `broadcast_envelope.rs` へ変更しました）。

## fraktor-actor-typed のモジュール再配置（#2123・#2124・#2125・#2126）

`fraktor-actor-typed` を Apache Pekko v2.0.0 のパッケージ階層に合わせて整理し、内部 SPI を `internal::*` へ分離するとともに、`system` を `actor_system`、`event` を `eventstream` へ改名しました。旧パスの再エクスポートや互換エイリアスは残していません。

### 公開パスの新旧対照

| 旧パス | 新パス |
|---|---|
| `fraktor_actor_typed::actor_ref::ActorRefImpl` | `fraktor_actor_typed::internal::actor_ref::ActorRefImpl` |
| `fraktor_actor_typed::context::ErasedActorContext` | `fraktor_actor_typed::internal::context::ErasedActorContext` |
| `fraktor_actor_typed::timer::TimerSchedulerImpl` | `fraktor_actor_typed::internal::timer::TimerSchedulerImpl` |
| `fraktor_actor_typed::system::ActorSystem` | `fraktor_actor_typed::actor_system::ActorSystem` |
| `fraktor_actor_typed::system::Settings` | `fraktor_actor_typed::actor_system::Settings` |
| `fraktor_actor_typed::event::DeadLetter` | `fraktor_actor_typed::eventstream::DeadLetter` |
| `fraktor_actor_typed::event::UnhandledMessage` | `fraktor_actor_typed::eventstream::UnhandledMessage` |

`actor_ref::ActorRef`、`behavior::*`、`context::*`（`ErasedActorContext` を除く）、`logging::*`、`props::*`、`stash::*`、`timer::*`（`TimerSchedulerImpl` を除く）の公開パスは変わりません。

### 型の表示（`core::any::type_name`）

改名・移設した型の `core::any::type_name` は新しいモジュールパスを返します。

- `ActorSystem`・`Settings`：`fraktor_actor_typed::system::...` → `fraktor_actor_typed::actor_system::...`
- `DeadLetter`・`UnhandledMessage`：`fraktor_actor_typed::event::...` → `fraktor_actor_typed::eventstream::...`
- `ActorRefImpl`・`ErasedActorContext`・`TimerSchedulerImpl`：`fraktor_actor_typed::<module>::...` → `fraktor_actor_typed::internal::<module>::...`

型名を文字列で完全一致させているログフィルターやテストは、新しいパスへ更新してください。

## `kernel::actor_system` を `kernel::actor::actor_system` へ移設した（#2118、Refs #2117）

案 A1（段階 1/5）として、`fraktor_actor_kernel::kernel::actor_system` を `fraktor_actor_kernel::kernel::actor::actor_system` へ移設しました。旧パスの再エクスポートや互換エイリアスは残していません。

- `fraktor_actor_kernel::kernel::actor_system::...` で import している箇所は、すべて `fraktor_actor_kernel::kernel::actor::actor_system::...` へ更新してください（`ActorSystem`、`WeakActorSystem`、`Settings`、`TerminationFuture`、`TerminationFailure`、`TerminationWaitError`、`coordinated_shutdown::*` 等）。
- 移設型の `core::any::type_name()`・`Message::payload_type_name()`・dead letter の型名表示も `fraktor_actor_kernel::kernel::actor::actor_system::...` へ変わります（例: `TerminationWaitError` は `fraktor_actor_kernel::kernel::actor::actor_system::termination_wait_error::TerminationWaitError`）。型名を文字列で完全一致させているフィルターや試験は新しい名前へ更新してください。
## fraktor-actor-port を 0.2.0 にした（#304、項目2132）

`ExecutionHost` に、ログの事象が作られたときの壁時計・スレッド名・時間帯を読む3つのメソッドを足しました。どれも既定の実装が `None` を返すので、自前の host はそのまま組み立てられます。

- `wall_clock_millis()`：Unix 紀元からのミリ秒（Java の `System.currentTimeMillis`）。
- `current_thread_name()`：呼び出したスレッドの名前（`Thread.currentThread().getName`）。
- `utc_offset_seconds(epoch_millis)`：その時刻の host の時間帯の UTC からのずれ（秒）。夏時間の切り替えは host の側で追う。

`StdExecutionHost` は、`SystemTime`、`std::thread::current()` の名前（名前の無いスレッドは `ThreadId(N)`）、chrono の `Local` で3つとも返します。`no_std` の host は `None` のままで、ログの行の時刻とスレッド名は空になり、時刻は UTC で書きます。

リンクの記号の名前は版を持つので、`__fraktor_actor_port_execution_host_v0_2_0` と `__fraktor_actor_port_deadline_timer_v0_2_0` に変わりました。0.1.0 の port で定義した host は、この kernel とはリンクしません。`define_execution_host!` で host を定義している crate は、port を 0.2.0 にして組み立て直してください。

## crate をまたぐ再エクスポートを消した（#1045）

crate をまたいで型を出していた再エクスポートを、すべて消しました。型は、定義の元の crate のパスで import してください。利用者向けの再エクスポートは、リリース前に改めて定義します。

使う定義の元の crate は、`Cargo.toml` の `[dependencies]` に足してください。`fraktor-actor` だけに依存していると、`fraktor_actor_kernel` などの名前は解決できません。

```toml
[dependencies]
fraktor-actor = { path = "…/crates/fraktor-actor" }
fraktor-actor-kernel = { path = "…/crates/fraktor-actor-kernel" }        # kernel の型
fraktor-actor-port = { path = "…/crates/fraktor-actor-port" }            # port の型
fraktor-actor-adaptor-std = { path = "…/crates/fraktor-actor-adaptor-std" }  # adaptor-std の型
```

| 消したパス | 定義の元のパス |
|---|---|
| `fraktor_actor::kernel::...`（下の port の型を除く） | `fraktor_actor_kernel::kernel::...` |
| `fraktor_actor::library_extension!` | `fraktor_actor_kernel::library_extension!` |
| `fraktor_actor::adaptor::{AskFuture, AskError, StatusAskFuture, StatusAskError, StatusReply, StatusReplyAck, ErrorMessage}` | `fraktor_actor_kernel::kernel::pattern::...` |
| `fraktor_actor::adaptor::{ResolveOneFuture, ActorNotFound}` | `fraktor_actor_kernel::kernel::actor::...` |
| `fraktor_actor::adaptor::TerminationWaitError` | `fraktor_actor_kernel::kernel::actor_system::TerminationWaitError` |
| `fraktor_actor::adaptor::{CondvarSignal, RevolverSchedulerDriver, SenderThreadTrampoline, StdLockFactory, SystemClock, UnwindCatcher}` | `fraktor_actor_adaptor_std::...` |
| `fraktor_actor::adaptor::{RandomIdGenerator, UnsupportedIdGeneratorPolicyError}` | `fraktor_actor_adaptor_std::id::...` |
| `fraktor_actor::adaptor::{SystemHostDnsConfiguration, UnsupportedHostDnsPlatformError}` | `fraktor_actor_adaptor_std::dns::...` |
| `fraktor_actor::kernel::` と `fraktor_actor_kernel::kernel::` の下の port の型。`Clock`、`actor::{DeadLetterJob, DeadLetterTrampoline}`、`dispatch::WakeSignal` | crate の根の `fraktor_actor_port::{Clock, DeadLetterJob, DeadLetterTrampoline, WakeSignal}`（`actor::`・`dispatch::` は付けない） |
| `fraktor_actor_kernel::kernel::io::dns::{HostDnsConfiguration, NameserverAddressError, ResolvConf, ResolvConfParseError, ResolvConfParser}` | `fraktor_actor_port::dns::...` |
| `fraktor_actor_kernel::kernel::io::dns::{IdGenerationError, IdGenerator, IdGeneratorPolicy}` | `fraktor_actor_port::id::...` |
| `fraktor_actor_kernel::kernel::scheduler::TickOutcome`（`test-support` のとき） | `fraktor_actor_port::scheduler::TickOutcome` |
| `fraktor_actor_kernel::kernel::supervision::{FailureCatcher, RunOutcome}` | `fraktor_actor_port::supervision::...` |
| `fraktor_actor_kernel::kernel::sync::{LockFactory, RawLock}` | `fraktor_actor_port::sync::...` |

port の型の行（`fraktor_actor_port::...` へ移る行）は、`fraktor_actor::kernel::` の下の同じパスにも当てはまります。たとえば `fraktor_actor::kernel::sync::LockFactory` は `fraktor_actor_port::sync::LockFactory` へ直します。`fraktor_actor_kernel::kernel::sync::LockFactory` は残っていません。

`fraktor_actor::adaptor` の `ChannelBoundary`、`attach_wait_driver`、`SpawnedActorSystem` などは、`fraktor-actor` が定義する型なので、パスは変わりません。

バンドル（`fraktor-actor`）の execution host を使うバイナリで、kernel の型だけを使い、`fraktor_actor` の項目を何も名指ししないものは、`extern crate fraktor_actor as _;` を書いて `fraktor-actor` をリンクの対象に入れてください。バンドルを使わず、`define_execution_host!` で自前の host を登録するバイナリには要りません。書くと、バンドルの host と記号が重なります。型の表示（`core::any::type_name` など）は変わりません。

## kernel を crate fraktor-actor-kernel に分けた（#931 S10-3、#950。A2 はオーナーの承認 e38910、公開の仕様 e38904）

`fraktor_actor::kernel` は、新しい crate `fraktor-actor-kernel` の `kernel` モジュールを再公開するようになりました。ask の一族の型と固有メソッドも kernel の crate に移りました。

### パス

- `fraktor_actor::kernel::...` のパスは、そのまま使えます。`fraktor_actor_kernel::kernel::...` でも同じ型に届きます。
- ask の一族の9つの型（`AskFuture`、`AskError`、`StatusAskFuture`、`StatusAskError`、`StatusReply`、`StatusReplyAck`、`ErrorMessage`、`ResolveOneFuture`、`ActorNotFound`）と `TerminationWaitError` は、今までどおり `fraktor_actor::adaptor::...` で使えます（`std` のときだけ。今までと同じ条件です）。旧いパスと定義元のパスは同じ型です（`TypeId` が等しく、そのまま受け渡せます）。
- `ActorRef::ask`、`ask_with_timeout`、`ask_with_status`、`ActorSelection::ask`、`ask_with_timeout`、`resolve_one` は、今までどおり呼べます。

### 型の表示

型の表示は、定義の crate の名前で始まります。`core::any::type_name`、`Message::payload_type_name()`、dead letter の行（`Message [<型名>] from ... was not delivered`）、診断のログに出ます。型名を文字列で完全一致させているフィルターは、新しい名前に直してください。port の型（`fraktor_actor_port::...`）と adaptor-std の型（`fraktor_actor_adaptor_std::...`）の表示は変わりません。

| 型 | 旧い表示 | 新しい表示 |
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
| `TerminationWaitError` | `fraktor_actor::kernel::actor_system::termination_wait_error::TerminationWaitError` | `fraktor_actor_kernel::kernel::actor_system::termination_wait_error::TerminationWaitError` |
| `Identify` | `fraktor_actor::kernel::actor::identify::Identify` | `fraktor_actor_kernel::kernel::actor::identify::Identify` |
| `Timeout` | `fraktor_actor::kernel::timeout::timeout_value::Timeout` | `fraktor_actor_kernel::kernel::timeout::timeout_value::Timeout` |
| `ByteString` | `fraktor_actor::kernel::byte_string::byte_string_value::ByteString` | `fraktor_actor_kernel::kernel::byte_string::byte_string_value::ByteString` |
| ほかの kernel の型 | `fraktor_actor::kernel::<module>::...` | `fraktor_actor_kernel::kernel::<module>::...` |
| 系のメッセージの種類（dead letter の行の `[...]`、マーカー `pekkoMessageClass`） | `fraktor_actor::kernel::dispatch::system_message::Create` など | `fraktor_actor_kernel::kernel::dispatch::system_message::Create` など（未測） |

- 新しい表示は、分けた版（edd73b493）の `tests/ask_type_names.rs`、`tests/kernel_type_names.rs`、`tests/kernel_util_compatibility.rs` の完全一致の試験で実測しました（macOS）。`StatusReply` と `Timeout` は、dead letter の行の中の名前も実測しました。
- 旧い表示は、分ける前の版で実測しました。ask の9つの型は fb14591bf の `tests/ask_type_names.rs`（`docs/design/issue-931-s10-proposals.md` §9）、`TerminationWaitError`、`Identify`、`Timeout` は 42f681615 の `tests/kernel_type_names.rs`、`ByteString` は 2f49791f4 の dead letter の行です。
- 系のメッセージの種類は `concat!(module_path!(), "::Create")` から作るので、定義のモジュールのパスに従って変わる見込みですが、分けた版の dead letter の行では測っていません（未測）。

### 自前の execution host（A2）

- `fraktor-actor-port` の版が 0.1.0 になり、リンクの記号の名前が `__fraktor_actor_port_execution_host_v0_1_0` に変わりました。期限の時計の記号 `__fraktor_actor_port_deadline_timer_v0_1_0` が増えました。記号の名前が版を持つので、版の違う port の定義どうしが、同じ名前で組み合わさることはありません。
- 旧い版（0.1.0 より前）の host との同居だけでは、リンクは失敗しません。同じバイナリに 0.1.0 の期限の時計つきの host があれば、新しい kernel はその記号を求めるので、それが選ばれて動きます（旧い host の目的のファイルを先にリンクに取らせても同じです）。
- リンクが失敗するのは、次のときです。どちらも、欠けた記号（`…execution_host_v0_1_0` か `…deadline_timer_v0_1_0`）の名前つきの誤りになります。
  - バイナリにある host が、旧い版のものだけのとき。
  - 新しい kernel が求める版（0.1.0）の記号が欠けるとき。たとえば、別の版の port で登録した host しか無いときや、`blocking-api` を有効にしたのに、期限の時計を登録していないときです。
- この扱いは、Linux（rust-lld）、macOS（ld64）、Windows（MSVC）の debug と release で同じでした（`docs/design/issue-931-s10-proposals.md` §28 の、旧い host と期限つきの host の行、旧い host だけの行、port の版の違いの行）。
- 新しい公開名：`fraktor_actor_port::{DeadlineTimer, deadline_timer, DeadlineDecision, DeadlineJob}`。
- host を登録するマクロ `fraktor_actor_port::define_execution_host!` は、公開の API になりました（今までは doc から隠していました）。形は2つです。
  - `define_execution_host!(Host)`：host だけを登録します。kernel（`fraktor-actor-kernel`）の `blocking-api` を有効にしないビルドで使います。新しい port でも、今までの1つの引数の登録がそのまま使えます。
  - `define_execution_host!(Host, deadlines)`：同じ値から期限の時計も登録します。`Host` は `ExecutionHost` と `DeadlineTimer` の両方を実装します。`blocking-api` を有効にして `ActorSystem` を使うときは、ask を一度も呼ばなくても、この形が要ります。系の開始が期限の時計を読むので、1つ目の形では、期限の記号（`__fraktor_actor_port_deadline_timer_v0_1_0`）の名前つきのリンクの誤りになります。
- 1つのバイナリにリンクする host は、ちょうど1つです。マクロを呼ぶのは、バイナリの中の1つの crate が1回だけです。2つの crate が呼ぶと、重複した記号でリンクが落ちるか、どちらか一方がリンクされます。後者では、host と期限の時計の呼び出しが食い違うと、期限の時計を読んだところで panic します。
- バンドル（`fraktor-actor`）は自分でマクロを呼びます。`std` では adaptor-std の `StdExecutionHost` を期限の時計つきで、`std` なしでは自前の host を登録します。バンドルに依存するバイナリでは、利用者はマクロを呼びません。バンドルを使わずに kernel を組むときだけ、host を選ぶ crate で1回呼びます。
- 2つの形の例は、`define_execution_host!` の doc にあります。例はそれぞれ別のバイナリの doctest として動くので、1つのバイナリに host が2つになることはありません。

## kernel::util を解き、10モジュールを kernel 直下へ戻す（#931 S9、オーナーの承認 e37933）

項目919 で `fraktor_actor::kernel::util` の下へ移した次の10モジュールの定義を、`fraktor_actor::kernel` の直下へ戻しました。

`byte_iterator`、`byte_string`、`double_linked_list`、`frequency_list`、`frequency_sketch`、`immutable_int_map`、`message_buffer`、`pretty_duration`、`recency_list`、`segmented_recency_list`

- `fraktor_actor::kernel::<module>::...` のパスは、今までどおり使えます。型と trait の契約、`TypeId`、ダウンキャスト、`EventClass` の購読判定は変わりません。
- `fraktor_actor::kernel::util::<module>::...` のパスは廃止しました。このパスで import している場合は、`fraktor_actor::kernel::<module>::...` に直してください。
- 型の表示から `::util::` が消えます。`core::any::type_name()`、`Message::payload_type_name()`、dead letter の `Message [fraktor_actor::kernel::<module>::...] ...`、失敗時の `class {message_type}` 診断ログは、`fraktor_actor::kernel::<module>::...` の名前を返します（項目919 より前と同じ）。
- 項目919 のときに、ログの型名を `fraktor_actor::kernel::util::<module>::...` へ更新した外部のフィルターやテストは、`fraktor_actor::kernel::<module>::...` へ戻してください。
- rustdoc の `kernel/util/...` のページは無くなり、`kernel/<module>/...` のページだけになります。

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

#530 の修正後、`MetricsKit::report_and_clear_metrics` は、write または flush だけが失敗した場合も登録を消去します。消去は報告中に追加・置換した登録にも及びます。次に正常な出力先へ報告しても、消去したキーは出ません。直接報告の `ConsoleReporter::report` は元の出力エラーを返し、手動報告の `MetricsKit::report_metrics` は `Ok(())` を返します。

先に write が失敗し、スナップショットに後続のファイル記述子ゲージの取得失敗もある場合、`report_and_clear_metrics` は元の登録を復元します。復元時に同じキーが既に登録されていれば、その登録を優先します。報告の戻り値には先行した write エラーが優先され、直接報告はそのエラー、手動報告は `Ok(())` を返します。write に成功してゲージ取得だけが失敗した場合、直接報告と手動報告はゲージの取得エラーを返します。

#### 修正前の比較実測（Rust `be0cf867`）

[Rust の旧版](https://github.com/ideo-plus/fraktor-rs/commit/be0cf867cfcbc75e05eb3df657f709e8fb6bbd75) と [Pekko v2.0.0](https://github.com/apache/pekko/commit/9fbd2283b1cf701c90a1223bf621942c191db61f) を比較しました。Pekko は `PekkoConsoleReporter` と `reportAndClearMetrics` の消去処理だけを動かしました。各条件で報告中の同一キーの再登録を避け、5回ずつ実行して同じ結果を得ました。

- **成功**　平均ゲージ1つで定期報告を無効にして同期の消去付き報告を行うと、出力は両者とも231バイトで一致しました。どちらも登録を消去し、次の報告にキーは出ませんでした。
- **単独の write 失敗**　Pekko の `PrintStream` は `IOException` を吸収し、`checkError()` は真になりました。失敗した最初の17バイト以外は出力され、報告は正常に戻り、登録は消去されました。旧版の Rust では、直接報告は write エラーを返し、手動報告は `Ok(())` を返しました。いずれも失敗した write で出力が止まりました。消去付き報告は登録を復元し、次に正常な出力先へ報告すると同じキーが出ました。
- **単独の flush 失敗**　出力本文は両者ともすべて出ました。Pekko は flush の `IOException` を吸収し、`checkError()` は真になり、報告は正常に戻って登録を消去しました。旧版の Rust では、直接報告は flush エラー、手動報告は `Ok(())` を返しました。消去付き報告は登録を復元し、次に正常な出力先へ報告すると同じキーが出ました。
- **先行 write 失敗と後続ゲージ取得失敗**　Pekko は write の失敗を記録した後でゲージの `getValue` を呼びました。取得例外が `report()` から出たため、`clearMetrics` に進まず登録が残りました。旧版の Rust は最初の write より前に全ゲージを読み、同じ入力でゲージ取得だけを失敗させると `Err(TooManyOpenFiles)` を返しました。write も失敗した場合、直接報告は先行した write エラー、手動報告は `Ok(())` を返しました。消去付き報告は登録を復元し、ファイル記述子の上限を戻した次の報告に3キーが出ました。Pekko ではゲージ取得失敗後の次回報告は測定していません。

旧版でも復元時には再登録した値を優先しました。当時の試験 `failed_clear_restores_old_values_and_keeps_an_explicit_replacement` では、値42の平均ゲージを報告中に明示的に消去して同じキーに99を登録すると、次の報告に出た値は99でした。

公式原典は [Pekko v2.0.0 の MetricsKit.scala](https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/testkit/src/test/scala/org/apache/pekko/testkit/metrics/MetricsKit.scala#L96-L111) と [PekkoConsoleReporter.scala](https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/testkit/src/test/scala/org/apache/pekko/testkit/metrics/reporter/PekkoConsoleReporter.scala#L58-L59)、issue は [#530](https://github.com/ideo-plus/fraktor-rs/issues/530) です。

## fraktor-actor の監督失敗区分（#301）

親のカスタム decider には、失敗の区分として `FailureKind::PostRestart` が渡ります。これは再起動時の構築や `post_restart` の失敗を表します。初回開始の失敗は引き続き `FailureKind::Initialization` です。

`FailureKind` を網羅的に `match` するコードには、新しい分岐が必要です。既定の判断に合わせる場合は、既存の各分岐を保ち、次の分岐を追加してください。

```rust
FailureKind::PostRestart => Directive::Stop,
```

再起動失敗も再試行する方針では、この分岐から `Directive::Restart` を返します。その場合も監督戦略の再試行枠が適用されます。`one_for_one_restarting_initialization_failures` が対象にするのは初回開始の失敗です。

## fraktor-actor の Exception でない失敗の区分（#1150）

`FailureKind::NonException` を足しました。Pekko の `Exception` でない失敗（`NonFatal` の `java.lang.Error`）に当たる区分です。今は、停止していないアクターに再起動が届いたときに使います。原典の `faultRecreate` の `assert` が `AssertionError` を投げる所（`dungeon/FaultHandling.scala:113`）で、そのアクター自身の失敗として親へ報告されます。

`FailureKind` を網羅的に `match` するコードには、新しい分岐が必要です。原典の既定の decider に合わせる場合は、次の分岐を足してください。`default_decider`、`stopping_strategy`、`all_for_one` の既定の判断も Escalate です。

```rust
FailureKind::NonException => Directive::Escalate,
```

## fraktor-actor の decider が受け取る失敗の値（#714）

decider の2つ目の引数を、`FailureKind` から `&FailureCause` に変えました。Pekko の `Decider`（`PartialFunction[Throwable, Directive]`）が投げられた値そのものを受け取るのに合わせたものです。`SupervisorStrategy::with_decider` に渡すクロージャと、`SupervisorStrategy::default_decider` の引数が変わります。

区分で判断していたコードは、`cause.kind()` で同じ判断ができます。

```rust
// 旧
SupervisorStrategy::one_for_one(3).with_decider(|_, kind| match kind {
  FailureKind::Initialization => Directive::Stop,
  _ => Directive::Restart,
})
// 新
SupervisorStrategy::one_for_one(3).with_decider(|_, cause| match cause.kind() {
  FailureKind::Initialization => Directive::Stop,
  _ => Directive::Restart,
})
```

`default_decider` に委ねるコードは、受け取った `cause` をそのまま渡してください。値で判断するときは、`cause.is::<T>()` と `cause.with_ref::<T, _>(|value| ...)` で、アクターが `panic_any` で投げた値を読めます。初期化の失敗と再起動の失敗は、原典の `ActorInitializationException` と `PostRestartException` に当たる包みで、中の値は `cause.cause()`、再起動の元の原因は `cause.original_cause()` で読めます。

## fraktor-actor の post_restart が受け取る再起動の原因（#714）

`Actor::post_restart` に3つ目の引数 `reason: &FailureCause` を足しました。Pekko の `postRestart(reason: Throwable)` に合わせたもので、再起動が答えた原因、つまり親の decider が受け取ったものと同じ値が渡ります。再起動そのものが失敗した後の再起動では、原典の `PostRestartException` に当たる包みが渡り、`reason.original_cause()` で元の原因を読めます。再起動の失敗には、新しい個体を作るとき（`Props` の工場、原典の構築子）の panic と、`post_restart` の panic の両方が入ります（原典の `finishRecreate` が `newActor()` と `aroundPostRestart` を同じ `try` で包むのと同じ、`dungeon/FaultHandling.scala:286-301`）。このとき `reason.cause()` は、そのどちらかで投げられた値を持つ原因を返します。ただし、`post_restart` の後に受信のタイムアウトの検査が設定を拒んだとき（#451、原典の `checkMaxDelay`）も、再起動の失敗として扱われ、その原因には投げられた値がありません。`reason.cause()` は拒否の文言（`message()`）だけを持ち、`is::<T>()` は偽、`with_ref` は `Ok(None)` を返します。値が必ずあるとは考えないでください。なお、panic を受け止める catcher の無い系では、この拒否は再起動の中で panic します。

`post_restart` を上書きしている実装は、引数を足してください。原因を使わない場合は `_reason` で受けます。

```rust
// 旧
fn post_restart(&mut self, context: &mut ActorContext<'_>) { ... }
// 新
fn post_restart(&mut self, context: &mut ActorContext<'_>, _reason: &FailureCause) { ... }
```

既定の実装は、これまでどおり `pre_start` を呼びます。`pre_restart` の `reason` の型は変えていません。

`reason` を受け取るのは、失敗したアクターだけではありません。`AllForOne` の戦略で一緒に再起動される兄弟や、親の再起動で再起動される子も、同じ原因（失敗したアクターが投げた値とその文言、包んだ原因の鎖）を受け取ります。原典の `finishRecreate` が生き残りの子を同じ `cause` で再起動するのと同じです（`dungeon/FaultHandling.scala:278-302`）。再起動の組の中で共有したくない情報は、失敗の値に入れないでください。

## fraktor-actor の dead letter listener の登録パス（#460）

dead letter listener の登録名を Pekko v2.0.0 と同じ `deadLetterListener` に変えました。既定の起動でも `start_dead_letter_listener` による明示の置き換えでも、パスは `/system/deadLetterListener` です。型名の `DeadLetterListener` と設定の `DeadLetterSettings` は変わりません。

旧パス `/system/DeadLetterListener` を直接指定しているコードは、`resolve_actor_ref` と `actor_selection` の宛先を新しいパスへ置き換えてください。未登録のローカルパスを解決しても、指定したパスを持つ新しい参照が返るだけでエラーにはなりません。そのため旧パスのままでも参照は得られますが、リスナーの実体には届きません。`path().name()`、アドレスを除いた全パス、完全な URI を比較する箇所も同じく更新が必要です。

EventStream の debug を有効にしている場合、購読・購読解除・watch の診断文には購読者や対象のパスが入るため、リスナーのパスを条件にした抽出やフィルターは新しい綴りに合わせてください。通常の dead letter の `Info` の `log_source` はイベントの宛先パスであり、リスナーの登録パスではありません。

自前の `function_ref` に `deadLetterListener` という名前を付けている場合は、リスナーと同じ `/system/deadLetterListener` を指す参照が2つ登録されます。解決は先に登録された参照を返すため、どちらが引かれるかは起動順に依存します。この衝突を避けるには、自前の参照を別名に変えてください。旧名 `DeadLetterListener` を使っていた自前の参照は、改名後はリスナーと衝突しません。
