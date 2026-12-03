# ゴール G0issue277：ExtensionSpec のケース5・6（library-extensions の自動の読み込み）

**状態：途中（2026-12-03 に中断）。** オーナーの「バグ修正を優先」の指示で、Home（fraktor-ng-rs中将）が作業を止めた。この文書は設計の案であり、独立レビューは受けていない。RED（ケース5・6のテスト）はコミット済みで、実装はまだ無い。公開面の4つの問い（§6）は Home に上げてあり、答えは再開のときに出る。Home の答えの前の傾きは、問1が案A、問2が推奨の案、問3がマクロの案である。

## 目的

[Issue #277](https://github.com/j5ik2o/fraktor-ng-rs/issues/277) は、Pekko v2.0.0 の `actor-tests/src/test/scala/org/apache/pekko/actor/ExtensionSpec.scala` のうち、#193 から分けた2件を移す。

- ケース5「allow for auto-loading of library-extensions from reference.conf」：ライブラリが申し出た拡張が、利用者が何も渡さないシステムでも作られる。
- ケース6「not create duplicate instances when auto-loading of library-extensions」：同じ拡張が何度申し出されても、作られるのは1回だけである。

台帳では、ケース6は #193 で、`ExtensionStartup::library_extension` に同じ識別子を3回並べる形で移植済み（`ported: 5` の1件）である。この issue では、ケース6を自動の登録を含む形に直し、ケース5を足す。完了の見込みは `ported: 6`、`passing: 6`、作らない区分2件（承認済み）であり、ノードは green になる。

## 1. 登録と収集の仕組み

原典の `reference.conf` は、ライブラリの jar が自分の設定ファイルで `pekko.library-extensions += "..."` を申し出る仕組みである。Rust には相当するものが無いため、リンク時に集める [linkme](https://docs.rs/linkme) の分散スライスで写す。

- fraktor-actor が `LIBRARY_EXTENSIONS: [LibraryExtension]` という分散スライスを1つ持つ。要素 `LibraryExtension` は、印（定数の `u32`）と、登録の関数 `fn(&mut ActorSystem) -> Result<(), ExtensionError>` を持つ。
- ライブラリの crate は `fraktor_actor::library_extension!(識別子の式);` と書く。マクロは `const _: () = { ... };` の中に、`#[linkme(crate = $crate::…)]` を付けた静的な要素を1つ置く。第三者の crate は linkme に直接依存しない（試作で、マクロの内側からの `crate =` 指定と入れ子の `const _` が通ることを macOS で確かめた）。
- システムの開始時の順序は、自動で集めた列、`ExtensionStartup` のライブラリの列、通常の列の順である。#193 で API の契約にした「ライブラリの列が先」を、自動の列を含めて保つ。自動の列の中の順序はリンクの順序で決まり、保証しない（原典の `library-extensions` の並びも、設定の合成の順に依る）。
- 第三者の crate の登録は、その crate が最終のバイナリにリンクされたときだけ入る。どの記号も使われない crate は丸ごと落ちるため、利用者は `use その_crate as _;` を書く必要がある。これを `library_extension!` と `ExtensionStartup` の rustdoc に書く。

## 2. no_std と組み込みでの扱い

linkme は `no_std` で動き、kernel の制約（`std` を使わない）に合う。thumbv7em の `cargo check -p fraktor-actor --no-default-features --target thumbv7em-none-eabihf` が通ることを、実装の段で確かめる。

中将の実験（issue #277 の本文）のとおり、cortex-m-rt の既定の link.x では、linkme の節が RAM の LOAD 区画に置かれ、起動時の `.data` の写しに入らない。件数は正しく見えるのに、中身は電源投入時の RAM の値になる。対応は次の3点である。

1. fraktor-actor に `build.rs` を足し、`OUT_DIR` にリンカの断片 `fraktor-ext.x` を書いて `cargo:rustc-link-search` で出す。断片は節 `linkme_LIBRARY_EXTENSIONS`（と `linkm2_LIBRARY_EXTENSIONS`）を `> FLASH` に置き、`INSERT AFTER .rodata;` で既定の link.x に差し込む。節の名前はスライスの識別子から決まるため、名前を変えたら断片も変える。名前の食い違いは黙った故障になるので、断片の文字列をスライスの名前から組み立てるか、両者が合うことを試験で縛る。
2. 利用者は最終のバイナリの側で `-Tfraktor-ext.x` を1行足す。ライブラリの build.rs からは最終のバイナリのリンク引数を足せないため、この1行はゼロにできない（cortex-m-rt の `-Tlink.x`、defmt の `-Tdefmt.x` と同じ）。
3. 1行を忘れたことを起動時に検出する。fraktor-actor 自身が印の入った登録（番兵）を1件入れ、開始時に、どの登録の関数も呼ぶ前に、番兵の印を `read_volatile` で読む。静的な初期値からの定数畳み込みで検査が消えないよう、揮発の読みにする。番兵は検査の関数と同じモジュールに置き、検査が番兵の静的な値を直接参照することで、リンカが番兵を落とせないようにする。

検査は、要素の列と番兵の位置を受け取る純粋な関数にする。実機でしか起きない故障（印が読めない）を、印を壊した要素の列でホストの単体テストから負の対照として確かめられる。

ESP32 と RISC-V の link.x は確かめていない。実装の段では、thumbv7em で断片を使ったリンクを1回試し、`objdump` で節が FLASH の番地に入ることを確かめる。

## 3. 重複したときに1回だけ作る不変条件

不変条件は既存の登録表がすでに持っている。`register_extension` は `TypeId::of::<E>()` を鍵にし、`Created` はその値を、`Failed` は保存した失敗を返し、生成をやり直さない（#193 の設計 §2 の2・3・6）。自動の列、ライブラリの列、通常の列は、どれも同じ `register_extension` を通るため、同じ識別子の型が何度申し出されても生成は1回である。この issue で新しい仕組みは足さない。

テストの数え方は変える。リンク時の登録は静的な値しか持てず、識別子の値に `Arc` の数え手を持たせられない。そのため、生成の回数をシステムの名前ごとに数える静的な表を置き、ケース5・6は他のテストが使わない名前でシステムを作る。テストバイナリの中のどのシステムも自動の拡張を作るため、名前で分けないと並列のテストで数が混ざる。

## 4. 公開 API への影響

- 足すもの：`library_extension!` マクロ（crate の根に出る）、`LibraryExtension` 型（マクロが使う。構築子は隠す）、マクロの内部用の linkme の再公開（`#[doc(hidden)]`）。
- 変えるもの：問1の答えによって、`ActorSystem::new` などの失敗しない構築子が、自動の列を読み込むようになる（案A）。案Aでは、自動の拡張の生成の失敗と番兵の検査の失敗は、`with_extensions` では `Err`、失敗しない構築子では panic になる。`with_extensions` が `new` を呼ぶ今の形は、読み込みの前の段を分けて組み直す。
- `scripts/pub_api_diff.py` で差分を確かめ、PR 本文に載せる。

## 5. RED

`crates/fraktor-actor/tests/extension_spec.rs` に入れた。

| 原典のケース | テスト | 形 |
|:---|:---|:---|
| 5 allow for auto-loading of library-extensions from reference.conf | `allows_auto_loading_of_library_extensions` | `ActorSystem::new` だけで作ったシステムで、生成が1回、`has_extension` が真（問1の案Aを前提にした形） |
| 6 not create duplicate instances when auto-loading of library-extensions | `does_not_create_duplicate_instances_when_auto_loading_library_extensions` | リンク時の登録2件、ライブラリの列1件、通常の列1件で、生成が1回 |

原典の設定の読み戻し（`listedExtensions.count(...)` が1／3）は、#193 と同じ理由で移さない。いまはマクロが無いため、コンパイルエラー（`cannot find library_extension in fraktor_actor`）で落ちる。

## 6. Home に上げた問い（答えは再開のとき）

1. どの構築子で自動の列を読み込むか。案A（推奨）はすべての構築子、案Bは `with_extensions` だけ。
2. 「有効な feature から決まる期待の数と登録数の突き合わせ」。fraktor 自身の拡張の crate も入口の crate もまだ無い。推奨は、fraktor 由来の非公開の区別を登録に持たせ、期待の数（いまは番兵の1件）と突き合わせる仕組みをいま入れて Closes #277 にする案。別案は突き合わせを最初の拡張の crate に回し、Refs #277 にする案。
3. 登録の書き方。推奨はマクロで linkme を隠す案、別案は linkme を再公開して属性を直接書かせる案。
4. 設計の独立レビューの手配。

## 7. 再開のときの残り

- 問いの答えを受けて §4 を確定し、独立レビューを通す。
- 実装、番兵の検査の単体テスト（負の対照を含む）、thumbv7em の check と断片を使ったリンクの確認。
- 新しい `build.rs` のライセンスヘッダーと `docs/design/issue-206-file-origin.tsv` の行、`docs/pekko-differences.md` の行（リンク時の登録、自動の列の順序の不保証）。
- 台帳 `ledger/nodes.yaml` の ExtensionSpec を `ported: 6` にし、`triage.reason` を更新する。全ゲート（`bash scripts/check_pr.sh`）。
