# 拡張レジストリの検証（#1549）

Pekko v2.0.0 では、同じ拡張 ID の登録が重なっても、生成を始めるのは 1 呼び出しだけである。後続の登録と照会は、公開されたインスタンスまたはキャッシュされた例外を受け取る。起動時はライブラリ列を先に処理する。解決できた ID の生成が失敗すると、後続の ID を処理せずに終了を始め、初期化の例外を返す。[ActorSystem.scala:1090–1112](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala#L1090-L1112)・[1199–1290](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala#L1199-L1290)・[ExtensionSpec.scala:71–162](https://github.com/apache/pekko/blob/v2.0.0/actor-tests/src/test/scala/org/apache/pekko/actor/ExtensionSpec.scala#L71-L162)

## Quint と Rust の対応

`extension_registry.qnt` の 9 本の run がすべての遷移を通る。モデルは遅延登録を 1 ID・2 呼び出し、起動を 4 ID・2 列に絞る。生成結果には試行番号を持たせ、値が等しくても生成をやり直せば検出する。リンク時登録は、原典の `reference.conf` の申し出として扱う。

| Quint の遷移 | Rust の操作と観測 |
|---|---|
| `init`、`open` | 起動前の状態を用意し、`ActorSystem::new` で空の遅延登録用システムを起動する。 |
| `begin`、`queue` | 1 本目のスレッドが `register_extension` でファクトリに入り、完了の合図を待つ。2 本目はシステムへの排他的アクセスを試みる。ファクトリが待っている各段で両方の応答が未着であることを確かめる。 |
| `complete`、`resolve` | 1 本目を解放し、各スレッドから公開 API の戻り値を受け取る。生成回数、登録状態、応答を各段で照合する。成功時は `Arc::ptr_eq` で同一性も確かめる。 |
| `call` | `register_extension`、`extension`、`has_extension` を呼ぶ。成功、未登録、初期化失敗を区別する。 |
| `boot`、`bootLinked` | トレースの 2 列を `ExtensionStartup` に渡す。`bootLinked` は `library_extension!` の登録を 2 件持つバイナリで `ActorSystem::new` を呼ぶ。生成回数と順序を記録する。 |
| `observeStartup` | ファクトリが起動中に取得した `when_terminated()` を読み、起動の戻り値と終了結果を照合する。 |

実装の対応箇所は [`actor_system_extensions.rs:52–128`](../../crates/fraktor-actor-kernel/src/kernel/actor/actor_system/actor_system_extensions.rs#L52-L128)、[`extension_startup.rs:65–90`](../../crates/fraktor-actor-kernel/src/kernel/actor/extension/extension_startup.rs#L65-L90)、[`library_extension.rs:140–150`](../../crates/fraktor-actor-kernel/src/kernel/actor/extension/library_extension.rs#L140-L150)。

## 負の対照

| 変異 | Rust MBT が最初に検出する差 |
|---|---|
| 初期化を重ねる | `resolve` で生成回数が 1 回から 2 回に増える。 |
| キャッシュ済みの失敗を再試行する | 再登録で生成回数とエラーの試行番号が 1 から 2 に変わる。 |
| 起動時の重複を生成する | 重複を含む `boot` で生成の履歴が `[1, 3, 4]` から `[1, 1, 3, 1, 4]` に変わる。 |
| 起動に失敗しても終了しない | ライブラリ列と明示登録の列の両方で、失敗を返す `boot` から終了の通知が消える。 |

`python3 scripts/extension_registry_mutants.py quint` を実行すると、Apalache で正仕様を 10 手、4 変異をそれぞれ 8 手まで検査する。Apalache 0.62.4 のローカル検証では、正仕様が 6.82 秒で `[ok]`、4 変異が 4.70〜5.79 秒で `[violation]` を返した。実行時間に待ち行列の時間は含めていない。

`scripts/quint_run_fixtures.py extension_registry` が正負の ITF トレースを再生成する。負のトレースは、最初に違う遷移と観測値が表のとおりだった場合に棄却したと判定する。

PBT は固定シードで遅延登録と起動を 200 試行ずつ検査する。失敗用のファクトリは初回だけ `Err` を返す。再試行が起きると生成回数が増え、誤って成功する実装も検出できる。`heavy-queue run -- env FRAKTOR_TEST_TIME_FACTOR=2.0 python3 scripts/extension_registry_mutants.py rust` は Git インデックスを一時ディレクトリにコピーし、キャッシュの無効化と終了の省略を本番コードへ適用して同じ PBT を再実行する。変異はコピーの中でだけコンパイルされる。

## 原典と Rust の差

- Pekko の `registerExtension`、`extension`、`hasExtension` は、別スレッドの生成中に同じ ID が必要になると `CreationTimeout` まで待つ。Rust の登録は `&mut ActorSystem` が必要なので、MBT では 2 本のスレッドがテストの `Mutex` を取り合う。ファクトリ自身が同じ ID に再入すると、Pekko では待機が期限切れになり、Rust では `ExtensionInProgress` が直ちに返る。今回のトレースは生成中の待機と完了を扱う。期限切れ、循環初期化、panic 後の残留マーカーは既存の API 差で、Rust の同じ ID への再入と panic は既存試験が扱う。[ActorSystem.scala:1208–1248](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala#L1208-L1248)・[actor_system_extensions.rs:73–90](../../crates/fraktor-actor-kernel/src/kernel/actor/actor_system/actor_system_extensions.rs#L73-L90)・[extension_test.rs:64–107](../../crates/fraktor-actor-kernel/src/kernel/actor/extension_test.rs#L64-L107)
- 失敗した ID で Pekko の `hasExtension` を呼ぶとキャッシュ済み例外が出る。Rust では `false` が返り、`extension` から同じ内容の `ExtensionError` を取得する。未登録 ID の `extension` について、原典の API コメントは `IllegalStateException` と記す。実装は `IllegalArgumentException` を投げる。今回のモデルは実装の「未登録」を結果として扱い、Rust の再生は `ExtensionNotRegistered` を照合する。[ActorSystem.scala:729–741](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala#L729-L741)・[1208–1222](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala#L1208-L1222)・[1254–1259](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala#L1254-L1259)・[actor_system_extensions.rs:110–127](../../crates/fraktor-actor-kernel/src/kernel/actor/actor_system/actor_system_extensions.rs#L110-L127)
- Pekko は名前の解決に失敗した `pekko.extensions` の項目を飛ばすが、解決済み ID の生成例外は呼び出し元へ返す。Rust の起動列は型付き ID を直接受け取る。失敗した ID の後に置いたファクトリは呼ばれず、Rust では起動エラーの返却時点で破棄も進む。明示的な `terminate` 呼び出しだけを消しても `ActorSystem::drop` が終了を進めるため、終了の負の対照では両方を迂回して終了結果が残らないことを観測する。[ActorSystem.scala:1268–1290](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala#L1268-L1290)・[extension_startup.rs:29–52](../../crates/fraktor-actor-kernel/src/kernel/actor/extension/extension_startup.rs#L29-L52)・[actor_system_value.rs:940–955](../../crates/fraktor-actor-kernel/src/kernel/actor/actor_system/actor_system_value.rs#L940-L955)
