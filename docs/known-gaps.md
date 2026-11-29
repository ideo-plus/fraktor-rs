# 見つけた穴の台帳

issue を開かずに1行で足す穴の台帳である（重さが中と軽のもの）。このファイルの決まりは2つである。

- Pekko とのずれは入れない（それは `docs/pekko-differences.md`）。
- 直すのは、その箇所を次に触る PR の中で。

## 一覧

| 重さ | 穴 | 見つけた所 | 直す候補 |
|:---|:---|:---|:---|
| 中 | kernel が test-support のときに `adaptor` を参照し、no_std + test-support の作りが成り立たない（`executor_value.rs:3581`・`:3601` で E0433）。本番の std の作り（test-support なし）を CI が `-D warnings` で作っていない | 項目722 | `LentRegistration` を kernel の port にする。CI に2つの作りを足す（`cargo clippy -p fraktor-actor --lib -- -D warnings` と `cargo check -p fraktor-actor --lib --no-default-features --features test-support`） |
