# fraktor-rs

[Apache Pekko](https://pekko.apache.org/)（と、その元になった Akka）の設計と意味論を Rust に写したプロジェクトです。Pekko v2.0.0 の振る舞いを基準にし、アクターの kernel は標準ライブラリなし（no_std）でも動きます。

[English](README.md) | 日本語

[![CI](https://github.com/ideo-plus/fraktor-rs/actions/workflows/ci.yml/badge.svg?branch=main&event=push)](https://github.com/ideo-plus/fraktor-rs/actions/workflows/ci.yml)
[![License: Apache-2.0](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](LICENSE-APACHE)
[![Rust: stable](https://img.shields.io/badge/rust-stable-orange.svg)](rust-toolchain.toml)
[![no_std](https://img.shields.io/badge/no__std-kernel-lightgrey.svg)](https://doc.rust-lang.org/reference/names/preludes.html#the-no_std-attribute)

> **開発中です。** crate はまだ crates.io に公開していません（すべての crate が `publish = false`）。Pekko との互換を進めている途中で、残っている差は [docs/pekko-differences/](docs/pekko-differences/README.md) に1件1ファイルで記録してあります。kernel は `std` なしで組めます（CI で `thumbv7em-none-eabihf` 向けのビルドを確かめています）。

## Highlights

- **Pekko v2.0.0 の意味論を基準にしている。** 振る舞いは Pekko v2.0.0 の原典と1つずつ突き合わせて決め、まだ原典とずれている点はすべて [docs/pekko-differences/](docs/pekko-differences/README.md) に記録している。
- **アクターの kernel は `no_std`。** kernel は標準ライブラリなしで組むことができ、外とのやり取りはポートだけを通す。同じコードを標準ライブラリのある環境でも、組み込みのターゲットでも動かせる。
- **Port & Adaptor に分かれている。** kernel は `fraktor-actor-port` の trait を通してだけ外と話す。標準ライブラリと Tokio がそれぞれアダプターを用意し、最終的なバイナリはそのうち1つだけをリンクする。
- **進み具合を台帳で追っている。** Pekko のテストクラスを1つずつ [ledger/nodes.yaml](ledger/nodes.yaml) のノードにしてあり、移植済みと未移植は1か所で確かめられる。

## Quickstart

### 必要なもの

- Rust（stable。版は [rust-toolchain.toml](rust-toolchain.toml) の `stable` に合わせる）
- Git

### 導入

crate は crates.io に公開していないので、`Cargo.toml` に Git の依存として追加する。

```toml
[dependencies]
fraktor-actor = { git = "https://github.com/ideo-plus/fraktor-rs" }
fraktor-actor-kernel = { git = "https://github.com/ideo-plus/fraktor-rs" }
```

### 動かす

```sh
cargo run
```

下の「使い方」のプログラムを `cargo new` で作ったバイナリ crate に置き、上の依存を `Cargo.toml` に足すと、`Hello, pekko!` と表示される。

## 使い方

アクターはメッセージを `Message` で受け取り、`ActorContext` を通して送り手に返事をする。下のコードは、受け取ったメッセージをそのまま送り手に返すアクターを作り、1つ送って届いた返事を表示する。このコードは CI で [crates/fraktor-actor/tests/readme_hello_echo.rs](crates/fraktor-actor/tests/readme_hello_echo.rs) として確かめており、返事が `Hello, pekko!` であることを assert で見ている。

```rust
struct Echo;

impl Actor for Echo {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) {
    let sender = context.sender();
    context.tell(&sender, message);
  }
}

fn main() {
  let mut system = ActorSystem::new("hello", Arc::new(ChannelBoundary::new()));
  attach_wait_driver(&system);

  let echo = system.actor_of_named(Props::new(|| Echo), "echo").expect("echo を起こす");
  let reply = system.actor_selection(&echo.path()).ask("Hello, pekko!").await_result(Duration::from_secs(1));
  println!("{}", reply.downcast_ref::<&str>().expect("返ってきた文字列"));

  system.close().expect("系を閉じる");
}
```

ファイル全体で使う import は次のとおり。

```rust
use std::sync::Arc;
use std::time::Duration;

use fraktor_actor::adaptor::{attach_wait_driver, ChannelBoundary};
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props};
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::message::Message;
```

系は呼び出したスレッドが動かす。`ActorSystem::new` で系を作り、`actor_of_named` でアクターを起こす。`actor_selection(..).ask(..)` はメッセージを送り、返事を待つ。`attach_wait_driver` を付けると、`await_result` の内側でスレッドを待たせられる。

## crate の構成

| crate | 役割 | `std` |
|:---|:---|:---|
| `fraktor-actor-port` | kernel が外の環境に触れるための trait 群（実行の host、時計、タスクの起動など）。 | `no_std` |
| `fraktor-actor-kernel-domain` | kernel から切り出した純粋なドメインモデルと判定ロジック（Lean 4 / Aeneas の証明対象）。 | `no_std` |
| `fraktor-actor-kernel` | アクターの kernel 本体。port の trait だけを見て書いてある。 | `no_std` |
| `fraktor-actor-adaptor-std` | 標準ライブラリの上で port を実装する。 | `std` |
| `fraktor-actor-adaptor-tokio` | Tokio の上で port を実装する。 | Tokio |
| `fraktor-actor` | `std` の上で系を組み立てるバンドル。`adaptor` のモジュールを持ち、`std` と `tokio` の feature を出す。 | 任意 |
| `fraktor-actor-typed` | `fraktor-actor-kernel` と `fraktor-actor-port` の上に載る型付きアクター層（`Behavior`・`ActorContext`・監督・タイマー・stash）。 | `no_std` |
| `fraktor-testkit` | classic の kernel の上に作ったコードを試験するための、テスト用のアクターとプローブ。 | `std` |
| `fraktor-testkit-typed` | 型付きアクターを試験するための `BehaviorTestKit`・`ActorTestKit`・`TestProbe`・`LoggingTestKit`。 | `std` |

**Port & Adaptor の考え方。** kernel は標準ライブラリや実行環境を直接は呼ばない。外とのやり取りは `fraktor-actor-port` の trait だけを通し、その実装を `fraktor-actor-adaptor-std` か `fraktor-actor-adaptor-tokio` が環境ごとに渡す。最終的なバイナリがリンクする実行の host は1つだけである。kernel は port にしか依存しないので、同じ kernel のコードが標準ライブラリのある環境でも、`thumbv7em-none-eabihf` のような組み込みのターゲットでも組める。実行の host は各アクター系が UID を生成するための乱数源（`ExecutionHost::random_u64`）も担うため、`std` なしの環境ではプラットフォームの乱数源を提供するアダプターが必要になる。そのアダプターは未整備であり、現状 `std` なしで組んだバンドルは系を生成した時点で panic する仮の host をリンクする。

バンドルの `fraktor-actor` は既定で `std` の feature を有効にし、`tokio` も選べる。利用者向けの便利な入口はこれから定義し、最初のリリースの前に決める。それまでは上の例のように、元の crate のパスで使う。

## ドキュメント

- 開発ガイド（移植・試験・Quint/MBT・Lean 4/Aeneas・GitHub 運用）: [docs/guides/README.md](docs/guides/README.md)
- 設計判断: [docs/decisions/](docs/decisions/)
- Pekko v2.0.0 との差: [docs/pekko-differences/](docs/pekko-differences/README.md)
- actor-typed の移植の計画: [docs/design/actor-typed-plan.md](docs/design/actor-typed-plan.md)
- stream の移植の計画: [docs/design/stream-port-plan.md](docs/design/stream-port-plan.md)
- 進み具合の台帳: [ledger/README.md](ledger/README.md)
- このリポジトリの作り方と検査の流れ: [AGENTS.md](AGENTS.md)

## 困ったときは

- Issue: https://github.com/ideo-plus/fraktor-rs/issues
- Pekko と違う振る舞いを見つけたら、まず [docs/pekko-differences/](docs/pekko-differences/README.md) を見る。すでに一覧にあれば、原典どおりに戻す段と issue がそこに書いてある。

## 参加する

[AGENTS.md](AGENTS.md) に、変更が従う規則をまとめてある。規則ごとに、それを確かめるローカルのコマンドを同じ表で対応させている。Pekko v2.0.0 の意味論を先に置き、各ケースは移植より前にテストを書く。

## 謝辞

このプロジェクトは、[Apache Pekko](https://pekko.apache.org/) と、その元になった Akka がなければ成り立ちませんでした。Apache Pekko のコミュニティと貢献者の皆さん、そして移植の手本としている設計とコードの書き手の皆さんに、感謝します。

Pekko は [Apache License, Version 2.0](https://www.apache.org/licenses/LICENSE-2.0) のもとで使い、ライセンスが求める表示をそのまま残しています。Pekko 自身がその上に築いているプロジェクトの表示も含めた全文は、[NOTICE](NOTICE) にあります。

fraktor-rs は独立したプロジェクトです。Apache Software Foundation のプロジェクトではなく、Apache Pekko のコミュニティから承認を受けたものでもありません。Apache Pekko の名前とロゴはその所有者のものであり、このプロジェクトの名前としては使いません。

## ライセンス

Apache-2.0。[LICENSE-APACHE](LICENSE-APACHE) を参照。各ファイルのライセンスは、ファイル先頭の `SPDX-License-Identifier` ヘッダーで確認できます。Apache Pekko（および Akka）に由来するファイルに必要な表示は [NOTICE](NOTICE) にあります。
