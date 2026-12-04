# #950（#931 S10）：kernel の crate を分ける順（ask 以外）

状態：案。ask の固有メソッド6つと型9つの移動、実時間の期限の口（A2）は、元帥の項目1985 のオーナーの判断を待つ。ここでは、それ以外の移動の順と、判断が要る点を並べる。

## 前提

- kernel の crate を本当に分ける（`src/kernel` を `crates/fraktor-actor-kernel` へ動かす）のは、ask の固有メソッドの移動と同じ PR でないと組めない。バンドルの adaptor が、kernel の型（`ActorRef`、`ActorSelection`）に固有メソッドを足しているためである。
- だから、分ける前に、ask に依らない下ごしらえを、別の PR として先に入れる。

## 段の順

### S10-1（この PR）：kernel のソースを単独で組んで試験する（#964、#1021）

- `tools/kernel-source-tests`（T1'）、`tools/kernel-test-host`、`kernel-no-std` のジョブ、manifest の一致の検査。kernel のソースが、バンドルの根なしで組めることを、ここで常に確かめる。

### S10-2：kernel のソースから、バンドルの根に頼る所を消す（ask に依らない）

1. `library_extension!` を、`linkme` の macro に直に展開する形にする（#1044 の試作 C1、`probe/1044-linkme-slice-macro`）。kernel のソースは `$crate::linkme` を使わなくなり、バンドルの `lib.rs:16` の `pub use linkme` と、その抑制を消せる。最後の抑制なので、抑制を禁止する検出（`j5ik2o/issue-1044-suppression-ban`）を同じ PR に同梱する（抑制の撤去の段取りのとおり）。外の crate での登録と収集、誤った要素の型の拒否、対応するリンカ、linkme の固定を上げたときの対照を示してから採否を決める。
2. 型名を書き込んだ文字列を消す。`kernel/dispatch/system_message.rs` の `"fraktor_actor::kernel::dispatch::system_message::Create"` などは、crate が変わると実際の型名と食い違う。`core::any::type_name` から作るか、crate の名前を含めない形にする（表示が変わるなら `docs/migration.md`）。
3. kernel のソースの doc の例（`use fraktor_actor::kernel::…`）は、S10-3 で crate の名前と一緒に直す。

### S10-3：kernel の crate を分ける（ask の判断の後）

1. `crates/fraktor-actor-kernel` を作り、`src/kernel.rs` と `src/kernel/**` を `git mv` で動かす。crate の根は `pub mod kernel;`（設計 D5。型のパスは `fraktor_actor_kernel::kernel::<module>::<型>`）。
2. cfg `fraktor_blocking_api` を、kernel の crate の feature `blocking-api` に置き換える。バンドルの `std` が `fraktor-actor-kernel/blocking-api` を有効にし、バンドルの `build.rs` から cfg を出す2行を消す（S7 の案 α の、S10 での形）。
3. `test-support` は、バンドルの `test-support` が `fraktor-actor-kernel/test-support` を有効にする。
4. バンドルの `fraktor_actor::kernel::…` のパスを保つ（判断が要る。下の表の1）。
5. ask の固有メソッド6つと型9つを kernel の crate に移す（項目1985 の判断の形で）。
6. `tools/kernel-source-tests` の `[lib] path` を `crates/fraktor-actor-kernel/src/lib.rs` に向け、`#[path]` のインラインのモジュールを消す（kernel の crate の根を、そのまま試験の crate の根にする）。root の kernel の crate は、試験用の host を dev 依存に置かない（links の衝突。#1021 の補足）。
7. 依存の向きの検査（`scripts/check_crate_dependencies.py`）に kernel を足す。kernel は port だけに依存する（normal、dev、build）。adaptor-std は kernel を知らない。
8. パスを書いたもの（設計 §9.5）：ライセンスの線引きの一覧（`issue-206-file-origin.tsv`）、動かした試験の対応表（`[fraktor_actor]::kernel::` → `[fraktor_actor_kernel]::kernel::`）、CI の cargo-mutants の対象のパス、`scripts/issue-263/irq-model` の `#[path]`、`check_fast_gates` などのパス。

## 判断が要る点

| # | 点 | 案 | 判断する人 |
|:--|:--|:--|:--|
| 1 | `fraktor_actor::kernel::…` のパスを保つ方法 | バンドルの `lib.rs` の `pub use fraktor_actor_kernel::kernel;`（別の crate からの再公開1件。module-wiring の例外） | オーナー（再公開は利用者向けの機能。後で決める方針との関係） |
| 2 | port の再公開の17件の置き場所 | 17件のファイルは kernel の crate に移る。一覧の「再公開する crate」を `fraktor-actor` から `fraktor-actor-kernel` に変える（件数、名前、出所は変えない） | 例外の一覧の変更なので、許可が要る |
| 3 | `TerminationWaitError` の1件 | 出所が `crate::kernel::actor_system::TerminationWaitError` から `fraktor_actor_kernel::kernel::actor_system::TerminationWaitError` に変わる（別の crate からの再公開になる） | 例外の一覧の変更なので、許可が要る |
| 4 | ask の9つの型と6つのメソッド | S10 の固定案（`issue-931-s10-proposals.md`）の3と9 | 元帥の項目1985 |
| 5 | 型の表示の変化 | kernel のすべての型の名前が `fraktor_actor::kernel::…` から `fraktor_actor_kernel::kernel::…` に変わる。dead letter の行やログの型名に出る | `docs/migration.md` に書く。表示を保つ方法は無い（定義の crate の名前が出る） |

- 5 は、ask の9つの型だけでなく、kernel のすべての型に及ぶ。`kernel::util` を解いたときと同じ種類の変化で、外部のフィルターに影響する。S10-3 の前に、オーナーに上げる。
