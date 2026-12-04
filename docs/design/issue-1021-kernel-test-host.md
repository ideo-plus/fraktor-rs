# #1021・#964：std の feature 無しの kernel の単体試験を、どの実行の host で流すか

状態：案（#931 S10 の前提）。試験用の host を製品のコードに置かない形を比べる。

## 何が起きているか

- #1012 で、試験用の host（`kernel/tests/std_execution_host.rs`）と、`not(test)` の切り替え（#990）を消した。製品のコードに試験専用の切り替えを置かない、というオーナーの裁定による。
- そのため、`cargo test -p fraktor-actor --lib --no-default-features --features test-support` の試験のバイナリには、バンドルの no_std の枝の `NoopExecutionHost` がリンクされる。この host は panic を捕まえず、実行の文脈も名乗らない。
- actor の panic を捕まえることや、文脈で再入を見分けることを前提にした kernel の試験が、再入の検査で panic し、片付けで止まる（#1021、run 47319968458）。

## なぜ今の crate の形では直せないか

- kernel の単体試験のバイナリは、`fraktor-actor` の lib そのもの（`cfg(test)` で組んだもの）と、その依存と dev-dependency をリンクする。
- 記号を定めるのはバンドルの `lib.rs` だけで、feature で std の host と noop の host を選ぶ（設計 §2.8）。試験のときだけ別の host を選ぶには、`cfg(test)` の切り替えが製品のコードに要る。これは裁定で禁じられている。
- dev-dependency で別の host を足すと、同じ記号が2つになり、リンクの誤りか、黙ってどちらかが選ばれる（#999）。

## 案

| 案 | 中身 | 製品のコードへの影響 | 依存の向き | 段 |
|:--|:--|:--|:--|:--|
| T1（推奨） | S10 で kernel を別の crate（`fraktor-actor-kernel`）にすると、kernel の crate は記号を定めない。kernel の単体試験は、dev-dependency の試験用の host の crate（`tools/kernel-test-host`、`publish = false`、製品ではない）が定める記号をリンクする。この crate は port だけに依存し、std の `catch_unwind` とスレッドごとの文脈の名前で host を組む | 無い | kernel →（dev）kernel-test-host → port。kernel は adaptor を知らないまま（dev のグラフにも adaptor-std は入らない） | S10 |
| T2 | T1 と同じだが、試験用の host の crate が adaptor-std の `StdExecutionHost` を使う | 無い | kernel の dev のグラフに adaptor-std が入る。依存の向きの検査（normal、dev、build）に反する | 採らない |
| T3 | 今のまま、std の feature 無しでは、panic の捕捉や文脈の名前に頼る試験を、試験の側の cfg で外す | 無い（試験のコードだけ） | 変わらない | 今すぐできるが、試験が流れない範囲が残り、#964 の「std 無しで kernel の試験が流れる」を満たさない |

## T1 の形

- `tools/kernel-test-host`：`fraktor-actor-port` だけに依存する。`define_execution_host!(KernelTestHost)` で記号を定める。`KernelTestHost` は `catch` を `std::panic::catch_unwind`、`resume` を `resume_unwind`、`context_id` をスレッドごとの連番で実装する（adaptor-std の `StdExecutionHost` と同じ振る舞いを、port だけで組む）。
- `fraktor-actor-kernel` の `[dev-dependencies]` に `kernel-test-host` を置く。kernel の crate の通常の依存には置かない。
- バンドル（`fraktor-actor`）の試験は、今と同じく、バンドルが定める host（std なら adaptor-std、no_std なら noop）で流れる。バンドルは `kernel-test-host` を知らない。
- `links`：`kernel-test-host` にも、バンドルと同じ `links = "fraktor_actor_execution_host"` を付ける。バンドルと同じ依存のグラフに入ったら、Cargo が解決の時点で拒否する（#999 の試作 B と同じ）。
- #964 のジョブ：`cargo test -p fraktor-actor-kernel --lib --no-default-features --features test-support`。kernel の crate の feature に std は無いので、試験のバイナリだけが std を使い、kernel のコードは no_std のまま組まれる。

## 確かめること（S10 の段で、承認の範囲のコマンドで）

- 試験用の host が、kernel の通常の依存のグラフに入らないこと（`cargo tree -e normal -p fraktor-actor-kernel`）。
- 依存の向きの検査（`scripts/check_crate_dependencies.py`）に kernel の crate を足し、許す依存を port と（dev）kernel-test-host に限る。
- #1021 で落ちた試験（`death_watch_delivery_order` の2本など）が、kernel の crate の std 無しの試験で通ること。
- バンドルと kernel-test-host が同じグラフに入る対照で、Cargo が `links` で拒否すること。

## S10 の前にできること

- T1 の `tools/kernel-test-host` の crate だけを、今のうちに作り、port だけで組めること（`cargo check --manifest-path tools/kernel-test-host/Cargo.toml`）を確かめておける。kernel の crate ができるまで、どの試験のバイナリにもリンクしない。
- #964 のジョブは、kernel の crate ができる S10 で入れる。今の `fraktor-actor` の lib の試験を std 無しで流すジョブは、T3 にしない限り緑にならない。
