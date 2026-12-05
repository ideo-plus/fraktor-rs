# #1045：module-wiring の個別の例外を構造の規則に置き換える設計

## 目的

`tools/syn-check` の module-wiring は、crate をまたぐ再公開を、出所ごとの一覧（`PORT`、`ADAPTOR_STD`、`KERNEL_CRATE`）で1件ずつ通している。この一覧をなくし、どの再公開が通るかを構造の規則だけで決める。あわせて、crate の中のコード（kernel、port、adaptor、バンドルの内部、試験）が再公開のパスを使っている箇所を、定義の元のパスに直す。

オーナーの方針（2026-12-04）：

- syn-check の allow は割れ窓で、承認があっても外すことを検討する。
- 「再エクスポートしたいから」は理由にならない。旧いパスを保ちたい、だけでも理由にならない。
- 再エクスポートは利用者向けの機能で、crate の中のコードは使わない。どれを残すかはオーナーが後で決める。

## 1. 今の例外の数え直し（main 97007e2fa）

`tools/syn-check/src/rules/module_wiring/port_reexport.rs` の一覧を、出所と葉の組で数えた。同じ組は二重に数えていない。

| 一覧 | 出所 | 再公開する crate | 件数 | 置き場所 |
|:--|:--|:--|--:|:--|
| `PORT` | `fraktor_actor_port` | `fraktor-actor-kernel` | 17 | `src/kernel.rs`（1）、`src/kernel/actor.rs`（2）、`src/kernel/dispatch.rs`（1）、`src/kernel/io/dns.rs`（8）、`src/kernel/scheduler.rs`（1）、`src/kernel/supervision.rs`（2）、`src/kernel/sync.rs`（2） |
| `ADAPTOR_STD` | `fraktor_actor_adaptor_std` | `fraktor-actor` | 10 | `src/adaptor.rs` |
| `KERNEL_CRATE` | `fraktor_actor_kernel` | `fraktor-actor` | 12 | `src/lib.rs` の `kernel` と `library_extension`、`src/adaptor.rs` の10件（`TerminationWaitError`、ask の9件） |
| 計 | | | 39 | |

issue の本文の表は `KERNEL_CRATE` を1件としているが、S10-3（#1122）で12件になった。module-wiring の `prelude` の扱いと sibling test hook は、ファイル名や型名で個別に通すものではないので、数えていない。

## 2. 案の比較

各案を述語としてスクリプトに書き、39件と負の対照に当てた。下の表はその実行の結果である。負の対照は issue が挙げるもの（別の crate、別の名前、別名、ワイルドカード、新しい公開、kernel が adaptor を知る向き）と、案 B の穴を突くもの（port の最上位モジュールや macro のマウント）である。

- **A 向き＋形**：葉が1つ、`as` が無い、ワイルドカードでない、ファイルのトップレベルにある。そのうえで、出所の crate が再公開する crate の直接のパス依存であり、層の順（port < kernel、adaptor < バンドル）で下から上への向きである。項目は選ばない。
- **A' 向き＋形＋模写**：A に加えて、再公開の置き場所のモジュールのパスが、出所の中の定義のモジュールのパスと同じである（kernel の crate は `kernel` の下に port を写す、など）。
- **B マウント**：crate をまたぐ再公開は、バンドルの crate の根（`src/lib.rs`）でだけ許す。許す形は2つある。1つは、依存先の crate の根に `pub mod` がちょうど1つあるときの、そのモジュールを同じ名前で再公開する形である。もう1つは、その crate が `#[macro_export]` で出す macro を同じ名前で再公開する形である。依存先の公開面を丸ごと載せるだけで、項目は選べない。
- **C 再公開なし**：crate をまたぐ再公開を一切許さない。
- **D 定義を旧いパスに置く**：再公開に頼らず、旧いパスを定義の場所にして利用者を満たす。モジュールの置き方とバンドルの責務の定義で解く案である（オーナーの補足のコメント）。

| 一覧 | 件数 | A | A' | B | C |
|:--|--:|--:|--:|--:|--:|
| `PORT` | 17 | 17 | 6 | 0 | 0 |
| `ADAPTOR_STD` | 10 | 10 | 6 | 0 | 0 |
| `KERNEL_CRATE` | 12 | 12 | 2 | 2 | 0 |
| 通る数 | 39 | 39 | 14 | 2 | 0 |

| 負の対照 | A | A' | B | C |
|:--|:--|:--|:--|:--|
| 別の crate（testkit が port を再公開） | 落ちる | 落ちる | 落ちる | 落ちる |
| 別の名前（`RawLock` を `LockFactory` の名前で） | 落ちる | 落ちる | 落ちる | 落ちる |
| 別名（`as PortClock`） | 落ちる | 落ちる | 落ちる | 落ちる |
| ワイルドカード | 落ちる | 落ちる | 落ちる | 落ちる |
| 新しい公開（kernel が port の `Transport` を再公開） | **通る** | **通る** | 落ちる | 落ちる |
| 新しい公開（模写の位置に新しい型） | **通る** | **通る** | 落ちる | 落ちる |
| 新しい公開（バンドルの根に port の型） | **通る** | 落ちる | 落ちる | 落ちる |
| port の最上位モジュール `sync` をバンドルの根にマウント | **通る** | 落ちる | 落ちる | 落ちる |
| port の macro `define_execution_host` をバンドルの根に | **通る** | 落ちる | 落ちる | 落ちる |
| kernel が adaptor を知る向き | 落ちる | 落ちる | 落ちる | 落ちる |

読み取れること：

- **A は公開のパスを全部保つが、許す範囲を広げる。** 依存の向きが合えば、どの項目でもどこへでも再公開できる。「新しい公開」を止めない。一覧を広げないという決まりに反するので採らない。
- **A' も「新しい公開」を止めない。** 模写の位置に新しい型を置けば通る。しかも今の39件のうち25件が模写の位置にないので、パスの移行が要る。移行が要るうえに穴が残るので採らない。
- **項目を選ばずに今の39件をすべて通し、かつ「新しい公開」を止める規則は、調べた範囲には無い。** 39件は、#931 で型が動いた跡という履歴の事実でしか他と区別できない。それを判定に使うには、何らかの一覧が要る。一覧を別のファイルに移すのは是正に数えない（issue の条件）。
- **B は項目を選べない形にすることで「新しい公開」を構造的に止める。** バンドルが出せるのは、依存先の役目の名前の名前空間を丸ごと、だけである。公開面が増えるのは、定義の元の crate が `pub` の項目を足したときだけで、それは通常の API の変更として PR の `pub_api_diff` に出る。ただし B は旧いパスを保たない。37件の利用者を移行させる（3.2）。issue の本文の「fraktor_actor の公開のパスを保つ」とは両立しないので、オーナーの承認が要る。
- **C は規則がいちばん単純だが、`fraktor_actor::kernel::…` の名前空間ごと公開のパスが消える。** バンドルを1つの依存として使う利用者の入口がなくなる。オーナーは再公開を利用者向けの機能として残す前提なので、C は推奨しない。

D を依存の向きで群ごとに判定した。

| 群 | 旧いパス | 定義をそこに置くと | 判定 |
|:--|:--|:--|:--|
| `PORT` 17件 | `fraktor_actor::kernel::…` | port の型を kernel（かバンドル）で定義することになる。adaptor は port の型を実装するので、adaptor が kernel（かバンドル）を知る向きになる | 不可（adaptor は kernel を知らない、に反する） |
| `ADAPTOR_STD` 10件 | `fraktor_actor::adaptor::…` | adaptor-std の型をバンドルで定義する。向きはバンドル → port で合う。ただし #931 S6b（#946）で分けた adaptor-std の crate をバンドルへ戻すことになり、port の契約の試験（`port_contract`）の相手も変わる | 向きは可。crate の分割を戻すので、別の設計の判断になる |
| `KERNEL_CRATE` の `kernel` と `library_extension` | `fraktor_actor::kernel`、`fraktor_actor::library_extension!` | kernel をバンドルへ戻す（S10-3 を戻す） | 不可（分割そのものを戻す） |
| `KERNEL_CRATE` の10件 | `fraktor_actor::adaptor::…` | ask の型と `TerminationWaitError` をバンドルで定義する。S10-3 で kernel へ移したのは kernel が使うからで、戻すと kernel がバンドルを知る向きになる | 不可 |

D は、`ADAPTOR_STD` の分割を戻す場合を除いて、依存の向きと両立しない。

## 3. 推奨：B（バンドルの根でのマウントだけを許す）

### 3.1 規則

crate をまたぐ `pub use`（先頭のセグメントが外部の crate の名前）は、次のすべてを満たすときだけ通る。満たさないものは、今の module-wiring の判定（直属の子の末端モジュールからだけ再公開できる）のまま違反になる。

1. **バンドルであること。** 再公開する crate の `Cargo.toml` の `[package]` に `links = "fraktor_actor_execution_host"` がある。実行ホストの記号を定める crate は1つで、`links` を持つことは CI がすでに確かめている（#999、#1133）。名前の一覧ではなく、この役目を持つことで決める。
2. **置き場所。** その crate の根のファイル（`src/lib.rs`）のトップレベルにある。インラインモジュールや関数の本体の中は通らない。
3. **形。** パスはちょうど `S::x` の2つのセグメントで、束縛名が `x` と同じ（`as` もワイルドカードも無い）。
4. **依存。** `S` は、同じ workspace の隣の crate への `[dependencies]` のパス依存として、1度だけ宣言されている。今の `Dependency::is_declared_by` と manifest の読み取りを使い回す。ただし、値は一覧から取らず、`S` のディレクトリ名から決める。
5. **載せるもの。** `S` の根のファイルに `pub mod` がちょうど1つあり、その名前が `S` の package 名の `fraktor-actor-` より後ろ（`-` を `_` に替えたもの）と同じである。`fraktor-actor-kernel` なら `kernel` である。このとき `x` は、そのモジュールか、`S` の中で `#[macro_export]` が付いた `macro_rules!` の名前である。2つの枝は同じ前提を共有する。マウントできない crate（port、adaptor-std など）の macro は通らない。
6. **feature。** 依存が `optional = true` のときは、その `pub use` に `#[cfg(feature = "f")]` が付き、`f` の一覧が `dep:S` を含む。

この規則で `port_reexport.rs` の3つの一覧と、`KERNEL_CRATE` の `blocking-api` の条件はなくなる。規則の側に残るのは、`links` の値と、上の6つの条件だけである。

今の依存先でこの前提を満たすのは kernel の crate だけである（根の `pub mod` の数は、port 5、adaptor-std 2、adaptor-tokio 0、kernel 1）。`pub mod` が1つでも名前が役目と違うもの（たとえば adaptor-std が `dns` だけを残した場合）は通らない。規則の限界として、ある crate が自分の役目の名前のモジュール1つに公開面をまとめれば、バンドルはそれを丸ごと載せられる。これは「依存先の公開面を丸ごと載せる」という規則どおりの振る舞いで、項目を選んで足す公開にはならない。

今の main では、2件（`pub use fraktor_actor_kernel::kernel;` と `pub use fraktor_actor_kernel::library_extension;`）だけがこの規則で通る。

### 3.2 公開のパスの移行（オーナーの承認が要る）

B を入れるには、37件の再公開を外す。B は旧いパスを保たず、利用者を移行させる案である。外した後の利用者のパスは、どれも今すでに存在する。新しい公開は足さない。

代わりに利用者が負うもの：port と adaptor-std の27件を名前で使う利用者は、`fraktor-actor-port` と `fraktor-actor-adaptor-std` に直接依存する。バンドル1つへの依存では足りなくなる。これは C の欠点と同じ種類で、範囲が27件に限られる。ask の型など kernel の10件は、バンドルの `kernel` のマウントを通るので、依存は増えない。

| 外す再公開 | 件数 | 移行先（今すでにあるパス） |
|:--|--:|:--|
| `fraktor_actor::kernel::…` に載っている port の型（`PORT`） | 17 | `fraktor_actor_port::…`（例：`fraktor_actor::kernel::sync::LockFactory` → `fraktor_actor_port::sync::LockFactory`、`fraktor_actor::kernel::io::dns::IdGenerator` → `fraktor_actor_port::id::IdGenerator`） |
| `fraktor_actor::adaptor::…` に載っている adaptor-std の型（`ADAPTOR_STD`） | 10 | `fraktor_actor_adaptor_std::…`（例：`fraktor_actor::adaptor::SystemClock` → `fraktor_actor_adaptor_std::SystemClock`） |
| `fraktor_actor::adaptor::…` に載っている kernel の型（`KERNEL_CRATE` の10件） | 10 | `fraktor_actor::kernel::{actor_system, pattern, actor}::…`（マウントを通る。例：`fraktor_actor::adaptor::AskFuture` → `fraktor_actor::kernel::pattern::AskFuture`） |

- **影響先。** crate の中の利用は段3で定義の元へ移すので、移行の後に残る利用者は次のとおり。
  - パスそのものを確かめる試験：`crates/fraktor-actor/tests/kernel_type_names.rs`（`fraktor_actor::adaptor::TerminationWaitError`）と `crates/fraktor-actor/tests/ask_type_names.rs`（ask の9件）。どちらも「旧いパスが同じ型を指す」ことを確かめるためにある。外した後は、移行先のパスで同じ型の同一性を確かめる形に書き換える。
  - 利用者向けの文書：`docs/migration.md` の「今までどおり `fraktor_actor::adaptor::...` で使えます」の段と表。
  - 規約の記述：`AGENTS.md` の Rust 構造規約の行と、`tools/syn-check/notes/module-wiring.md`。
  - `tools/no-test-support-verify`：旧いパスの契約を利用者の立場で確かめる試験がある。`tests/port_paths.rs`（`use fraktor_actor::kernel as old;` で port の型）、`tests/tick_outcome.rs`、`tests/dns_port_compatibility.rs`、`tests/adaptor_std_paths.rs`（`use fraktor_actor::adaptor as old;`）、`tests/termination_wait_paths.rs`、`src/lib.rs` の doctest（`TickOutcome` と `TerminationWaitError` の旧いパス）。外すなら、移行先のパスの試験に置き換えるか、試験ごと外す。どちらにするかは承認と合わせて決める。
  - `tools/` のほかの利用者（`execution-host-link-check`、`no-std-reentry-verify`、`embedded-link-check`）：`use` の木を葉に分けて見た範囲では、使うのは `fraktor_actor::kernel::…`（マウントで残る）と、バンドルが定義する `fraktor_actor::adaptor::ChannelBoundary` だけで、37件には当たらない。
  - workspace の外の利用者：6つの crate のどれも `publish = false` で、版は `0.0.0`。crates.io の利用者はいない。
- **互換の期間。** 置かない。rustc は `use` に付けた `#[deprecated]` で利用者に警告を出さないので、期間を置いても警告で知らせる手段がない（既知の制約。ビルドの停止中のため未実測）。利用者は workspace と `tools/` の中だけで、段3で先に移す。
- **導入する版。** 未公開の `0.0.0` のまま、`CHANGELOG.md` の未リリースの節に、外したパスと移行先を書く。

B を承認しない場合（39件のパスを全部保つ場合）、調べた範囲では一覧なしで「新しい公開」を止める規則が無い（2章）。その場合は、どの公開のパスを保つかをオーナーが決めるまで、一覧を残すことになる。

### 3.3 試験の形（`tools/syn-check/tests/module_wiring.rs`）

fixture は今の `today_allowed`、`split_allowed` と同じく、`tests/ui/` の下に workspace の形で置く。

- 通る：移行の後のバンドル（`links` あり、根に `pub use fraktor_actor_kernel::kernel;` と `pub use fraktor_actor_kernel::library_extension;`）。
- 通る：optional の依存の crate が `pub mod` を1つだけ持ち、`#[cfg(feature = "std")]` と、`dep:` を含む `std` で載せる形。
- 落ちる（負の対照、それぞれ違反の位置を1つだけ期待する）：
  - 今の main の形（39件）：37件が落ち、2件が通る。
  - 別の crate：`links` の無い crate（testkit の形）が同じ `pub use` を書く。
  - 別の名前・別名：`pub use fraktor_actor_kernel::kernel as k;`。
  - 役目の名前と違う唯一の `pub mod`：依存先の根に `pub mod dns;` だけがある crate を、`pub use S::dns;` で載せる。
  - ワイルドカード：`pub use fraktor_actor_kernel::*;`。
  - 新しい公開：バンドルの根で、依存先の型を1つ選ぶ（`pub use fraktor_actor_port::Transport;`）。
  - `pub mod` が2つ以上ある crate のモジュールのマウント（`pub use fraktor_actor_port::sync;`）。
  - マウントしない crate の macro（`pub use fraktor_actor_port::define_execution_host;`）。
  - 根の外：バンドルの `src/adaptor.rs` で、マウントと同じ形を書く。
  - kernel が adaptor を知る向き：kernel の crate（`links` 無し）が adaptor-std を再公開する。
  - optional の依存を、`cfg` 無し、または `dep:` を含まない feature の `cfg` で載せる。
  - 依存の宣言が無い、パス依存でない、workspace の外の crate。今の試験（`a_port_crate_outside_the_workspace_fails` など）を移す。

## 4. 段3：crate の中の再公開のパスの棚卸し（main 97007e2fa）

数え方：`crates/**/*.rs` のコメントを除き、`use` の木を葉に分けた。各葉を、kernel の下のモジュールのパスと名前の組で、port の17件と照合した。葉の名前だけでは照合しない。たとえば `crate::kernel::dispatch::RunOutcome` は kernel が定義する別の型で、port の `supervision::RunOutcome` ではない。`use` の外に書いたパスも数えた。

| 再公開のパス | 移行先 | 参照 | ファイル | 置き場所 |
|:--|:--|--:|--:|:--|
| `fraktor_actor::kernel::…`（port の17件以外） | `fraktor_actor_kernel::kernel::…` | 2,320（`use`）＋31（式の中） | 266（`use` のあるもの） | `fraktor-actor/tests` 2,049、`fraktor-testkit/src` 134、`fraktor-testkit/tests` 168 |
| `fraktor_actor::kernel::…` の port の17件 | `fraktor_actor_port::…` | 68 | 51 | `fraktor-actor/tests` 63、`fraktor-testkit/src` 2、`fraktor-testkit/tests` 3 |
| `fraktor_actor::adaptor::…` の adaptor-std の10件 | `fraktor_actor_adaptor_std::…` | 28 | 26 | `fraktor-actor/tests` 24、`fraktor-testkit/src` 2、`fraktor-testkit/tests` 2 |
| `fraktor_actor::adaptor::…` の kernel の10件 | `fraktor_actor_kernel::kernel::…` | 31 | 12 | `fraktor-actor/tests` |
| `fraktor_actor::library_extension!` | `fraktor_actor_kernel::library_extension!` | 3 | 2 | `fraktor-actor/tests` 2、`fraktor-testkit/tests` 1 |
| kernel の crate の中で、port の17件を kernel のパス（`crate::`、`super::`、`fraktor_actor_kernel::kernel::`）で使うもの | `fraktor_actor_port::…` | 0（下限） | 0 | kernel はすでに `fraktor_actor_port::…` を直接使っている（104か所）。`use super::*` と、同じファイルの中での名前の利用は数えていないので、書き換えのときに確かめる |

- ワイルドカードの import は無かった。`as` の別名は6か所ある（`Logging::Error as LogError` など5か所と、`kernel_util_compatibility.rs` の macro の中の `fraktor_actor::kernel::$module as imported`）。どれも定義の元のパスに替えても別名はそのまま使える。数え方は `///` と `//!` の doctest を含まない。doctest の中のパスは、crates で8行ある。モジュールの import（`use fraktor_actor::kernel::sync;` のあと `sync::X`）が7か所ある（`fraktor-actor/tests` 6、`fraktor-testkit/src` 1）。書き換えの後に、葉を手で確かめる。
- `fraktor_actor::adaptor::{ChannelBoundary, attach_wait_driver}` はバンドルが定義するので、定義の元のパスのまま残す。
- **パスそのものを確かめる試験は書き換えない。** `kernel_type_names.rs`、`ask_type_names.rs`、`kernel_util_compatibility.rs` は、利用者のパスが同じ型を指すことを確かめる試験である。段3の一括の書き換えから外す。扱いは 3.2 の承認と合わせて決める（中将への question）。
- **依存の追加。** `fraktor-testkit` は、今は `fraktor-actor` だけに依存している。定義の元のパスを使うには、`fraktor-actor-kernel`（`test-support`）、`fraktor-actor-port`、`fraktor-actor-adaptor-std` へのパス依存を足す。向きは testkit → 各 crate なので、kernel → port だけ、adaptor は kernel を知らない、という決まりには触れない。Rust のビルドが止まっている間は `Cargo.lock` を手で書き、CI の generate-lockfile の差分で確かめる。
- **リンクの確認。** 実行ホストの記号はバンドルが定める。`fraktor_actor` の名前を1つも使わなくなった統合試験はバンドルをリンクせず、記号が見つからない恐れがある。今の試験の多くは `fraktor_testkit` を通してバンドルをリンクしている。書き換えの後、ブランチの CI のリンクの結果で確かめる。
- **順序と分け方。** #1139（#981、Logging の改名）と #1135（#931 S12）のマージの後の main で書き換える。書き換えは機械的に行い、rustfmt をかける。PR は crate ごとに分ける。① `fraktor-testkit`（src と tests、依存の追加を含む）。② `fraktor-actor/tests` の前半。③ 同じく後半。各 PR は Refs #1045。

## 5. 全体の順序

module-wiring は、PR の crates に base の規則も流す（`notes/module-wiring.md`）。そのため次の順にする。

1. 段3の書き換え（上の①〜③）。今の一覧の規則のままで通る。
2. 公開のパスを外すことの承認。issue の本文は、公開のパスの削除や移行が要るなら、別の設計の issue を立てて、実施の前にオーナーの承認を取ると決めている。3.2 の4つの項目（影響先、移行先、互換の期間、導入する版）をその issue に書く。
3. 承認の後、37件の再公開を外し、規則を B に置き換える。外す側は base の規則（一覧）でも通り、置き換えた規則は外した後の crates で通る。パスの試験、`docs/migration.md`、`AGENTS.md`、notes をここで直す。

承認を待つ間に 1 を進める。承認が得られない場合、#1045 を閉じる PR の形は中将と決め直す。

## 6. 状態を持たない変更であること

構造の検査とパスの書き換えだけで、状態遷移、順序、ロック、再入には触れない。MBT は対象外とし、PR の本文に理由を1行書く。
