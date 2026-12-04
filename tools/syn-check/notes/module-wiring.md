# module-wiring（旧 module-wiring-lint、`no_parent_reexport`）

旧 lint は HIR のモジュール木と名前解決を使っていた。新チェッカーは `mod foo;` を rustc と同じ規則でファイルに解決し、
子モジュールがあるかどうかを、そのファイルの構文から判定する。旧 UI の 28 ケースのうち 27 ケースが一致し、残る 1 ケースは抑制を写さないことによる意図した差異である。

## 旧 lint から写したもの

判定の順序は旧 `evaluate_mod` と `evaluate_use` のままである。最初に当たった規則で報告し、その宣言の判定を終える。

### モジュール宣言（旧 `evaluate_mod`）

インラインの `mod m { ... }`、ファイルの `mod m;`、関数本体の中の `mod` のすべてを見る。

1. **`#[path]`**：`#[path = "..."]` が付いた宣言は違反。報告位置は属性の行である。
   旧 lint の `Attribute::Parsed(AttributeKind::Path)` に当たるのは、syn の `#[path = "<文字列>"]` 属性である
2. **sibling test hook**：次の条件をすべて満たす `#[path]` は許す。許した宣言は、`include!` と可視性も判定しない。
   旧 `is_allowed_sibling_test_path_attr` を写した
   - モジュール名が `tests`
   - `#[path` の直前にある空でない行が、空白を除くと `#[cfg(...)]` になり、その述語が test を必須とする。
     test を必須とする述語は `test` と、どれかの引数が test を必須とする `all(...)` である（旧 `cfg_expr_requires_test`）。
     旧 lint と同じくテキストで判定する
   - パスに `/` も `\` も含まない
   - パスが「宣言しているファイルの stem」に `_test.rs` を付けたもの
3. **`include!`**：宣言のテキスト（属性を除き、`mod` から最後のトークンまで）に `include!(` があれば違反。報告位置は `include!` である。
   旧 `find_include_invocation_span` のテキスト走査を写した。空白を除いた直前の文字が英数字、`_`、`#`、`/` のどれかなら、その出現は飛ばす
4. **prelude**：モジュール名が `prelude` なら、ここで判定を終える
5. **末端モジュール**：子モジュールを持たないモジュールを末端と呼ぶ。末端でなければ、ここで判定を終える。
   旧 `is_leaf` は `hir_module_items(module).free_items()` に `ItemKind::Mod` があるかを見ていた。この一覧にはモジュール直下のアイテムに加えて、
   関数本体など、アイテムの中に入れ子になったアイテムも入る。入れ子のモジュールの中身は入らない。syn でも同じ範囲を走査する
   （`module_items::declared_modules`）。インラインモジュールは本体を見る。`mod foo;` は解決したファイルを見る
6. **可視性**：末端モジュールの宣言に可視性が書かれていれば違反。`pub`、`pub(crate)`、`pub(super)`、`pub(self)`、`pub(in ...)` のすべてが当たる。
   旧 lint の条件（`Public` なら違反、`Restricted(scope)` なら `scope != 親` か可視性が書かれていれば違反）は、可視性が書かれているかどうかと同値である。
   報告位置は可視性の位置で、属性を含まない

### 再エクスポート（旧 `evaluate_use`）

- **公開の判定**：可視性が書かれた `use` だけを見る。旧 `is_public_use` は、親モジュールに限定された可視性でも、書かれていれば再エクスポートとみなした。
  したがって、これも可視性が書かれているかどうかと同値である
- **prelude**：`use` を含むモジュールの名前が `prelude` なら見ない。旧 `is_prelude_module` は def path の最後のセグメントを見ていた。
  インラインモジュールの名前は識別子で決める。ファイルのモジュールの名前は、下の「クレートのルートの判定」で決める
- **use 木の分解**：rustc は `use a::{b, c::*};` を葉ごとの import（`a::b` と glob の `a::c`）とリストの幹に分ける。旧 lint は幹を飛ばし、葉ごとに判定した。
  新チェッカーも葉ごとに分ける（`import::lower`）。`a::{self}` は `a` の import になる（rustc の lowering と同じ）。
  先頭の `::` は、rustc の `{{root}}` に当たるセグメント `::` として扱う。
  報告位置は、木の一番外側なら `use` アイテムの可視性、`{...}` の中なら葉の先頭である（旧 UI の `11:18` と同じ列になる）

葉ごとの判定（この順に見る）：

1. セグメントが 1 つの単一 import は違反。例：`pub use Thing;`、`pub use child::{self};`
2. **special segment**：先頭のセグメントが `self`、`super`、`crate` のどれかなら違反
3. **`as`**：束縛名が最後のセグメントと違えば違反。`as _` も当たる
4. **直属親**：先頭のセグメントが、`use` を含むモジュールの子モジュールの名前でなければ違反。子モジュールは末端判定と同じ範囲
   （関数本体の中を含む）から探し、名前が一致する最初の `mod` を使う。外部クレートや enum から始まるパスも、旧 lint と同じく違反になる
5. **末端モジュール**：その子モジュールが末端でなければ違反

## 一覧ごとの、再公開してよい crate（#931 の S10-3、#950）

`src/rules/module_wiring/port_reexport.rs` は、出所ごとに一覧（`Source`）を持つ。一覧は、`use` の最初の区切り（出所）、再公開してよい crate のディレクトリの名前（`reexporters`）、出所への届き方（`Origin`）、許すファイルとモジュールの道と名前の組（`allowed`）を持つ。届き方は2つある。`SameCrate` は `crate` を通る自分の crate で、manifest を読まない。`Sibling` は同じ workspace の隣のディレクトリの crate で、依存の値と、feature が含むべき項目を持つ。判定は、`use` の道を `[出所, モジュールの道…, 名前]` に分け、出所が同じで、ファイルの crate のディレクトリが `reexporters` にある一覧だけを照らす。モジュールの道は一覧のとおりに完全一致で比べる。

S10-3 で kernel を crate `fraktor-actor-kernel` に分けるため、再公開する crate を、規則全体の1つ（`fraktor-actor`）から一覧ごとに持たせる形に変えた。この変更は、crates を動かす PR より前に、規則だけの PR で入れる。抑制が無く（#1044）、CI は PR の crates に base の規則も流すためである。承認の範囲は、元帥の項目1985 の回答 `e38154` と項目2000 の回答 `e38169` で決まった（`docs/design/issue-950-kernel-split-plan.md` の「S10-3 の固定（承認の後）」）。

| 一覧 | 出所 | 再公開してよい crate | 届き方 | 件数 |
|:--|:--|:--|:--|:--|
| `PORT` | `fraktor_actor_port` | `fraktor-actor-kernel`。移る間は `fraktor-actor` も | `{path="../fraktor-actor-port"}` | 17（変えない） |
| `ADAPTOR_STD` | `fraktor_actor_adaptor_std` | `fraktor-actor` | `{path="../fraktor-actor-adaptor-std",optional=true}`、`std` が `dep:fraktor-actor-adaptor-std` を含む | 10（変えない） |
| `KERNEL_CRATE` | `fraktor_actor_kernel` | `fraktor-actor` | `{path="../fraktor-actor-kernel"}`、`std` が `fraktor-actor-kernel/blocking-api` を含む | 12 |
| `KERNEL` | `crate` | `fraktor-actor` | 自分の crate（manifest を読まない） | 1。移る間だけ |

`KERNEL_CRATE` の12件は、どれもファイルのトップレベルの `use` だけが通る。

- `src/lib.rs`：`pub use fraktor_actor_kernel::kernel;`（`fraktor_actor::kernel::...` のパスを保つ）と、`pub use fraktor_actor_kernel::library_extension;`（`fraktor_actor::library_extension!` のパスを保つ。kernel の crate の根の `#[macro_export]` の macro。オーナーの承認 e38934、元帥の項目2000）
- `src/adaptor.rs`：`fraktor_actor_kernel::kernel::actor_system::TerminationWaitError`、`fraktor_actor_kernel::kernel::pattern::{AskFuture, AskError, StatusAskFuture, StatusAskError, StatusReply, StatusReplyAck, ErrorMessage}`、`fraktor_actor_kernel::kernel::actor::{ResolveOneFuture, ActorNotFound}`（`fraktor_actor::adaptor::...` のパスを保つ）

`fraktor-actor` の `Cargo.toml` では、kernel の crate を指す宣言が `[dependencies]` の `fraktor-actor-kernel = { path = "../fraktor-actor-kernel" }` の1つだけで、`[features]` の `std` が `"fraktor-actor-kernel/blocking-api"` を含むこと。`TerminationWaitError` の定義は kernel の crate の feature `blocking-api` の下にあり、再公開は `std` のときだけ組まれる `adaptor` にあるので、`std` が `blocking-api` を有効にすれば両者がそろう。隣のディレクトリの package の名前、workspace の `members` の条件は、ほかの `Sibling` の一覧と同じである。

移る間の許可：この規則の PR がマージされた時点の main は、まだ分けていない。今の形（`fraktor-actor` が17件と `crate::kernel` の1件を再公開する）も、分けた後の形も、同じ規則で通す。crates を動かす PR で、`PORT` の `reexporters` の `fraktor-actor` と、一覧 `KERNEL` を消す。規則を厳しくする変更は、crates と同じ PR でよい（base の規則でも、その PR の規則でも通る）。

試験は `tests/module_wiring.rs` の次の7本である。

- `todays_layout_passes_while_the_kernel_is_part_of_the_bundle`（`today_allowed`）、`the_layout_after_the_kernel_split_passes`（`split_allowed`、`kernel_dependency_allowed`）：今の形と分けた後の形が通る
- `a_crate_that_is_neither_the_bundle_nor_the_kernel_crate_cannot_reexport_the_port`（`third_crate`）：kernel の crate と同じ manifest の3つ目の crate（`fraktor-testkit`）の17件
- `the_kernel_crate_cannot_reexport_what_only_the_bundle_may`（`kernel_crate_rejected`）：kernel の crate が adaptor-std の名前、`fraktor_actor_kernel` の名前、`crate::kernel` の `TerminationWaitError` を再公開する。manifest はバンドルの条件を満たす形にしてあり、落ちる理由は crate だけ
- `reexports_from_the_kernel_crate_outside_the_approved_ones_fail`（`bundle_kernel_rejected`）：`pattern` の9件のほかの名前（`AskHandle`）、根で kernel のほかのモジュール（`actor`、`pattern`）、誤った出所（`ResolveOneFuture` を `pattern` から、`AskFuture` と `TerminationWaitError` を `actor` から）、一覧に無い kernel の型、別名、ワイルドカード、葉のモジュールを通る道、モジュールを欠いた道、一覧に無いファイル、インラインのモジュールの中、関数本体の中
- `the_bundle_must_depend_on_the_kernel_crate_by_the_one_listed_path_dependency`：kernel の依存が registry の版（`kernel_registry`）、`package =` の付け替え（`kernel_renamed`）、`optional = true`（`kernel_optional`）、`std` が `blocking-api` を有効にしない（`kernel_blocking_api_not_enabled`）、`[dev-dependencies]` にだけある（`kernel_dev_only`）、2つの表に重ねて宣言（`kernel_declared_twice`）、一覧に無いキーを足す（`kernel_extra_key`）。どれも `kernel_dependency_allowed` から manifest を1か所だけ変えたもの
- `the_kernel_crate_must_declare_the_port_once`（`kernel_port_declared_twice`）：kernel の crate が port を2つの表に重ねて宣言する

## kernel からの再公開（#931 の S7、#947）

一覧 `KERNEL` は、`fraktor-actor` が自分の kernel から再公開する1件だけを許す。`src/adaptor.rs` のトップレベルの `pub use crate::kernel::actor_system::TerminationWaitError;` である。S10-3 で kernel を crate に分けるまでの許可で、crates を動かす PR で消し、`KERNEL_CRATE` の同じ名前の1件に替わる。S7 で型を adaptor から kernel に移し、`fraktor_actor::adaptor::TerminationWaitError` のパスを保つためのもので、オーナーが元帥の項目1955 の回答 `e37300` で承認した。

- 設計上の根拠：終了の判断（上限、終わったか、回すか、待つか）と、その結果の誤りの型は、kernel が持つ。`close` の戻り値の型なので、kernel が知る必要がある。外側のバンドルだけが、同じ型を今までの std 向けの公開面（`fraktor_actor::adaptor`）へ渡す。adaptor の側に型を残すと、kernel が adaptor を知ることになり、依存の向きが逆になる。型を port に置けば例外は要らないが、終了の待ちは port の契約ではない。この形なら adaptor から kernel への依存も増やさず、`adaptor` のモジュールが std のときだけ組まれるので、no_std には公開しない。「再公開したいから」ではなく、この依存の向きと公開の範囲を両立させるための例外である。
- この例外は、#1045（module-wiring の個別の例外を、構造の規則でなくす）で外すことを追う。
- ファイルと、`use` のパスの全体（`crate`、`kernel`、`actor_system`、`TerminationWaitError`）が完全に一致し、`as` で付け替えていないときだけ通る。ほかの一覧と違い、別の crate への依存は無いので、manifest は読まない（届き方は `SameCrate`）。
- std の条件：`adaptor` のモジュールは `std` の feature のときだけ組まれるので、この再公開もそのときだけある。チェッカーは cfg を読まない。std を外した組み立てに旧いパス、新しいパス、`close` が無いことは、`tools/no-test-support-verify` の compile_fail の doc test（`E0432`、`E0599`）で確かめる。
- 試験は `tests/module_wiring.rs` の `the_listed_reexport_from_the_kernel_passes` と `reexports_from_the_kernel_outside_the_listed_one_fail` で、出所の違い、名前の違い、別名、ワイルドカード、`self`・`super` から、葉を通る道、インラインのモジュールの中、一覧に無いファイルが、どれも落ちることを確かめる。

## 責務ごとのまとまり（#931 の S6c、#1010）

S6c で、`fraktor-actor-port` と `fraktor-actor-adaptor-std` を責務ごとのまとまりに分けた。型が1つのまとまり（port の `time`、`dispatch`、`dead_letter`、`boundary`、`host`。adaptor-std は `id` と `dns` を除く8つ）は末端のモジュールのままで、crate の根から再公開するので、根のパスは変わらない。型が2つ以上のまとまり（port の `sync`、`supervision`、`scheduler`、`id`、`dns`、adaptor-std の `id`、`dns`）は `pub mod` になり、型のパスは `<crate>::<まとまり>::<型>` の3つの区切りになる。今の判定5（末端でないモジュールからの再公開の禁止）では、枝のモジュールの型を根から再公開できないためである。規則は変えず、出所を変えた（オーナーの裁定、元帥の項目1953 の回答 `e37245`、案 ii）。

この形で出所が変わったのは、port の一覧の13件と、adaptor-std の一覧の4件の、17件である。一覧の各行は出所のまとまりを持ち、判定は `[crate, 名前]`（まとまりが空のとき）か `[crate, まとまり, 名前]` を一覧のとおりに照らす。27件の数は変わらない。

試験は `tests/module_wiring.rs` の `reexports_of_the_grouped_names_fail_outside_their_listed_group` で、17件の2つの区切りの旧い出所、別のまとまり、まとまりの中の葉を通る道、4つの区切り、ワイルドカード、別名、一覧に無いファイル、根に残る名前にまとまりを付けた道、別の crate の同じ名前のまとまりが、どれも落ちることを確かめる。

## fraktor-actor-adaptor-std からの再公開（#931 の S6b、#946）

一覧 `ADAPTOR_STD` は、`fraktor-actor` の `src/adaptor.rs` のトップレベルにある、`fraktor-actor-adaptor-std` からの10件の再公開だけを許す。`CondvarSignal`、`RandomIdGenerator`、`RevolverSchedulerDriver`、`SenderThreadTrampoline`、`StdLockFactory`、`SystemClock`、`SystemHostDnsConfiguration`、`UnsupportedHostDnsPlatformError`、`UnsupportedIdGeneratorPolicyError`、`UnwindCatcher` である。S6c から、`RandomIdGenerator` と `UnsupportedIdGeneratorPolicyError` は `id`、`SystemHostDnsConfiguration` と `UnsupportedHostDnsPlatformError` は `dns` のまとまりを通る。オーナーが元帥の項目1946 の回答 `e37173` で承認した。条件は port の一覧と同じで、加えて、`fraktor-actor` の `Cargo.toml` の依存が `fraktor-actor-adaptor-std = { path = "../fraktor-actor-adaptor-std", optional = true }` の1つだけで、`[features]` の `std` が `"dep:fraktor-actor-adaptor-std"` を含むこと。この形を許すのは、この10件だけである。

試験は `tests/module_wiring.rs` の `reexports_from_the_adaptor_outside_its_list_fail`（出所、ファイル、名前、別名、階層、ワイルドカードの6つ）と `the_adaptor_dependency_must_be_optional_and_enabled_by_std` である。

## fraktor-actor-port からの再公開（#931 の S1、S4、S6b）

一覧 `PORT` は、`fraktor-actor-port` に移した型の公開パスを保つために、一覧の7ファイル17件の再公開だけを許す。再公開する crate は、S10-3（#950）で kernel のファイルとともに `fraktor-actor-kernel` に移る。移る間は `fraktor-actor` も許す（上の「一覧ごとの、再公開してよい crate」）。S1（#940）は11件、S4（#943）は `src/kernel/io/dns.rs` の5件、S6b（#942）は `src/kernel/scheduler.rs` の `TickOutcome` の1件である。S6b の1件はオーナーが元帥の項目1910 の回答 `e36713` で承認した。test-support を付けたときだけ `#[doc(hidden)]` で公開し、付けないときは crate の中だけで見える（`pub(crate) use`）。どちらの形も、この1件として扱う。名前は完全一致で判定する（副元帥の条件）。

次のすべてを満たす葉だけが通る（元帥の裁定、msg_b9b0538b8417）。

- ファイルのトップレベルの `use` である。同じファイルの中のインラインのモジュールや、関数の本体の中の `use` は通らない
- `pub use fraktor_actor_port::<名前>;` か `pub use fraktor_actor_port::<まとまり>::<名前>;` の形で、`as` で付け替えていない。まとまりは一覧の各行が決める。根に残る名前（`Clock`、`DeadLetterJob`、`DeadLetterTrampoline`、`WakeSignal`）は2つの区切りだけ、ほかの名前は一覧のまとまりを通る3つの区切りだけが通る。1つの `use` に許す葉と許さない葉を混ぜた場合は、許さない葉だけが落ちる
- ファイルが `fraktor-actor-kernel` の crate（移る間は `fraktor-actor` の crate も）の中にあり、crate の中のパスと名前の組が一覧にある。crate はディレクトリの名前で決める
  - `src/kernel.rs`：`Clock`
  - `src/kernel/actor.rs`：`DeadLetterJob`、`DeadLetterTrampoline`
  - `src/kernel/dispatch.rs`：`WakeSignal`
  - `src/kernel/io/dns.rs`：`id` の `IdGenerationError`、`IdGenerator`、`IdGeneratorPolicy`、`dns` の `HostDnsConfiguration`、`NameserverAddressError`、`ResolvConf`、`ResolvConfParseError`、`ResolvConfParser`
  - `src/kernel/scheduler.rs`：`scheduler` の `TickOutcome`
  - `src/kernel/supervision.rs`：`supervision` の `FailureCatcher`、`RunOutcome`
  - `src/kernel/sync.rs`：`sync` の `LockFactory`、`RawLock`
- 再公開する crate の `Cargo.toml` の依存の表（`[dependencies]`、`[dev-dependencies]`、`[build-dependencies]`、`[target.….dependencies]`）の中で、port を指す宣言が1つだけで、それが `[dependencies]` の `fraktor-actor-port = { path = "../fraktor-actor-port" }` である。port を指す宣言とは、キーが `fraktor-actor-port` のもの、`package = "fraktor-actor-port"` を持つもの、表の名前に `fraktor-actor-port` を含むものである。コメントや、依存の表の外のキーにある同じ文字列は数えない
- 隣のディレクトリ `fraktor-actor-port` の `Cargo.toml` の `[package]` の `name` が `"fraktor-actor-port"` である
- 上にたどって最初に見つかる `[workspace]` の `members` に、再公開する crate（`crates/fraktor-actor-kernel` か `crates/fraktor-actor`）と `crates/fraktor-actor-port` が、そのままの文字列で両方ある

`Cargo.toml` は、小さな読み取りで読む。複数行の文字列（`"""`、`'''`）、点で区切ったキー、読めない表の見出し、閉じない括弧のどれかがあれば、その manifest は読めないものとして扱い、例外を許さない（安全側に落とす）。`toml` の crate は使っていない。チェッカーに依存を増やさないためである。

外部の crate（`linkme` など）、名前の似た crate（`fraktor_actor_portx`、別の package を `fraktor-actor-port` という名前で入れたもの、registry のもの、隣の package の名前が違うもの）、workspace の外の同じ名前の crate、一覧に無い葉は落ちる。DNS の型と同名の葉を別の crate から再公開した場合や、`parse_nameserver_address` を `src/kernel/io/dns.rs` から再公開した場合も落ちる。試験は `tests/module_wiring.rs` の `port_reexport` の fixture を使う。

一覧や、再公開してよい crate を広げるのは、規則の変更で、人間の承認が要る。S10-3 のバンドルの再公開は、上の「一覧ごとの、再公開してよい crate」の承認の範囲に限る。

## 写せなかったもの、変えたもの

- **モジュール木をファイル配置から作る。** rustc（`rustc_expand::module`）と同じ規則でファイルを探す
  - クレートのルート、`mod.rs`、`#[path]` で読み込まれたファイルでは、`mod foo;` は同じディレクトリの `foo.rs` か `foo/mod.rs` を指す。
    それ以外のファイル `bar.rs` では、`bar/foo.rs` か `bar/foo/mod.rs` を指す
  - 両方の候補があるとき、rustc はエラーにする。新チェッカーは、そのモジュールが末端かどうかを判定しない
  - インラインモジュール `mod m { ... }` の中では、ディレクトリに `m` を足す。インラインモジュールの `#[path = "d"]` は、ディレクトリとして連結する
  - `#[path = "p"]` 付きの `mod foo;` は、そのモジュールのディレクトリからの相対パスとして解決する
- **クレートのルートの判定（近似）。** 名前解決が無いので、どのファイルがクレートのルートかを、ファイル配置から決める
  - `lib.rs` と `main.rs` はクレートのルートとみなす
  - `mod.rs` は、ディレクトリ名のモジュールとみなす
  - それ以外の `<dir>/<stem>.rs` は、親になりうるファイルが `mod <stem>;` を `#[path]` なしで宣言していれば、モジュール `<stem>` とみなす。
    どれも宣言していなければ、クレートのルートとみなす
  - 親になりうるファイルは、`<dir>` とその祖先のディレクトリ `A` ごとに、`A/lib.rs`、`A/main.rs`、`A/mod.rs`、`A` と同名の `A.rs` である。
    `A` が `<dir>` より上なら、間のディレクトリ名と同じ名前のインラインモジュールを順にたどった先で宣言を探す
  - この規則では、`tests/it.rs`、`src/bin/x.rs`、`examples/x.rs`、旧 UI のケースファイル、宣言されていない孤立したファイルが、クレートのルートになる
- **cfg を評価しない（近似）。** 旧 lint は cfg を適用した後の木を見ていた。新チェッカーは、すべての cfg 分岐のアイテムを判定する。
  ただし、末端判定で子モジュールを数えるときだけ、test を必須とする `cfg` が付いた `mod` は数えない（要判断 1）
- **`#[cfg_attr(..., path = "...")]` も `#[path]` とみなして違反にする。** cfg_attr の条件は評価しない（要判断 4）。
  報告位置は宣言の位置である。旧 lint の `#[path` の文字列探索はこの形を見つけられず、宣言の位置で報告したので、それに合わせた。
  sibling test hook として許すことはない。旧 lint でも、直前の行が `#[cfg(` で始まらないので許されなかった
- **同じ位置の `include!` を 1 件にまとめた。** 外側のインラインモジュールも、内側のモジュールにある `include!` を見つける。
  旧 lint はどちらの宣言でも報告したが、rustc は同じ診断を 1 度しか出さない。新チェッカーも 1 件にした
- **子モジュールのファイルが無い、候補が 2 つある、パースできない場合**は、そのモジュールが末端かどうかを判定しない。
  `pub mod` も `pub use` も報告しない（要判断 3）。旧 lint ではコンパイルエラーになる状態である
- **マクロが生成したモジュールと `use` は見えない。** 末端判定と子モジュールの検索については、旧 lint も `from_expansion()` で除外していたので、結果は同じである。
  一方、ローカルの `macro_rules!` が生成した `pub mod` や `pub use` そのものは、旧 lint では報告されたが、新チェッカーでは報告できない
- **名前解決をしない。** `pub use child::X` の `child` がその子モジュールを指すかどうかは、名前の一致で決める。
  旧 `find_direct_child_module` も名前で探していたので、同じ結果になる。2015 edition のパス規則は扱わない
- **メッセージ**：旧 lint の primary、note、help を 1 行にまとめた。可視性違反の詳細は、宣言全体ではなく `pub mod name` までを引用する

## 例外規定と抑制

- 旧 lint の例外規定は prelude（宣言と `use` の両方）と sibling test hook の 2 つで、どちらもそのまま写した
- 旧 lint の `// allow module_wiring::no_parent_reexport`（直前の行か同じ行）は写さない。抑制の手段は無い（#1044）。`syn-check:` のコメントは、それ自体が違反になり、何も抑制しない。ルールは `#[allow]` 属性も読まない
- 旧 UI の `allow_comment_ok.rs` は、旧コメントで許可していた 13 行目と 15 行目も違反になる。意図した差異として `SPEC.differences` に書いた

## 既知の限界

- テキスト走査の癖を旧 lint からそのまま受け継いでいる
  - `include!` は、文字列リテラルやブロックコメントの中でも、直前の文字によっては拾う。`// include!(...)` は拾わない
  - ファイルの最上位に書いた `include!` は、どの `mod` 宣言のテキストにも入らないので拾わない
  - sibling test hook の `#[cfg(test)]` は、`#[path]` のすぐ前の行に限る。属性の順序が逆の場合、間にコメントや別の属性がある場合、
    同じ行の末尾にコメントがある場合は許さない
- cfg の分岐で同名のモジュールが複数あるとき、子モジュールの検索は最初の 1 つを使う
- 関数本体の中の `mod foo;` は、rustc では `#[path]` が無いとエラーになる。新チェッカーは、モジュールのディレクトリから解決する
- 配置（`--layout`）は使わない。どちらの配置でも述語は変わらない。合成テストで、同じ結果になることを確かめている

## 要判断

1. **`cfg(test)` だけの子モジュールを末端判定で数えない近似を採った。** 旧 lint の結果は、lint を走らせたビルドで変わった。
   テストビルドでは、sibling test hook（`#[cfg(test)] #[path = "foo_test.rs"] mod tests;`）を持つモジュールはすべて末端でなくなる。
   すると、親の `pub use foo::Foo;` がすべて違反になる。テストを sibling の `*_test.rs` に置く規約では、ほぼすべての末端モジュールが当てはまるが、
   旧 lint にこの組み合わせの例外は無い。一方で、sibling test hook の例外と `--test` 付きの UI ケースがあるので、
   テストビルドでも lint を通す意図はあったと読める。両方と矛盾しない読み方は、「末端判定は非テストビルドの木で行い、宣言はすべてのビルドで判定する」である。
   新チェッカーはこの読み方を採った。
   取り込み時に、旧 fraktor-rs（`fea328f`）の `scripts/ci-check.sh` で確かめた。dylint を走らせる箇所に、
   「`#[cfg(test)]` モジュール（兄弟 `tests.rs` を含む）はどの lint からも visit されない」というコメントがあり、
   `--tests` 付きで走らせ直すのは redundant-fqcn-lint だけだった。旧 CI の末端判定は非テストビルドの木で行われていた。
   旧コーパス全体（2,689 ファイル）に走らせても、この近似による偽陽性は出ていない（README の「旧コーパスでの件数」）。
   すべての cfg を数える方式（旧 lint のテストビルドと同じ結果）に変えると、`tests/module_wiring.rs` の `test_only_child_modules_do_not_make_a_branch` が落ちる
2. **クレートのルートを判定する近似規則**（宣言している親が見つからなければルートとみなす）を採った。
   Cargo.toml を読んで target の path を知る方法もあるが、toml パーサーの依存が要るので採らなかった。次の場合は判定を誤る
   - `tests/it.rs` が `mod common;` で `tests/common.rs` を宣言する場合。`common.rs` はルートとみなされ、その子を `tests/common/` ではなく
     `tests/` から探す。cargo はこの `common.rs` 自体も別のテストクレートとしてビルドするので、実際には `tests/common/mod.rs` の形が使われる
   - `lib.rs` や `main.rs` という名前の、ルートではないモジュール
   - `#[path]` で読み込まれたファイル。ルートとして扱われる。子モジュールの探し方は rustc と同じになるが、モジュール名は失われる。
     モジュール名は prelude の判定にしか使わない
3. **子モジュールのファイルが見つからないときは報告しない方を採った。** 判定できない状態を違反にしないためである。
   別案は「モジュールのファイルが見つからない」違反を新しく足すことだが、旧 lint には無い規則なので入れていない
4. **`#[cfg_attr(..., path = "...")]` を `#[path]` とみなす方を採った。** 旧 lint は、条件が成り立つビルドでだけ `#[path]` として扱った。
   条件を評価できないので、`#[path]` の禁止を cfg_attr ですり抜けられない方を選んだ
