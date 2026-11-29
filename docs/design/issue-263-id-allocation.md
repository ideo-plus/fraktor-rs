# #263　割り込みからも使える ID の採番

64 ビットの原子操作を持たないターゲットでは、採番する間だけ critical section に入る。カウンターは用途ごとに独立したまま、各用途の中では ActorSystem をまたいで一意にする。採番のために actor、ref、リストに Arc を足す必要はない。

## 1. 今の形と、割り込みが戻れなくなる条件

以下の行は main `0ca2c2f`。表のファイルは `crates/fraktor-actor/src/` 以下にある。3 本とも初期値は 0 で、更新前の値を返す。

| 用途 | 採番する箇所 | 呼び手と番号の使い道 |
|---|---|---|
| 無名の子の名前 | `kernel/executor/executor_value.rs:68,97–99` の NEXT_SPAWN を relaxed の fetch_add で進める | 同ファイル 1772、1819、2139、2201、2944 行で番号の前に `$` を付ける |
| ActorRef の識別 | `kernel/actor_ref/actor_ref_value.rs:215,218–225` の NEXT_ID も同じ加算。next_actor_ref は generation を 0 にして ref を作る | executor_value.rs の 513–515 行のガーディアン、787、932、1568、1852、2948、3696 行の ref、`adaptor/ask_future.rs:285` の返信先。ActorRef の等価判定は id と generation の組を見る（actor_ref_value.rs:242–245） |
| NodeId の所属リスト | `kernel/double_linked_list/double_linked_list_value.rs:31,85–90` の NEXT_LIST を fetch_update と checked_add で進める | 公開の DoubleLinkedList::new と、これを呼ぶ Default（376 行）。同じリスト内のノード番号は別に 312 行で進める |

#234 段 0 の `662c851`（PR #262）で core の AtomicU64 を portable-atomic に替えた。`crates/fraktor-actor/Cargo.toml:16` は fallback と critical-section を有効にする。`Cargo.lock:98–101` の版は 1.15.0。thumbv7em-none-eabihf の rustc cfg は atomic 幅 8、16、32、ptr を持つ。portable-atomic の `src/imp/mod.rs:344–381` では ptr CAS があるため 64 ビットには lock-based fallback が選ばれる。critical-section feature を有効にするだけではこの選択は変わらない。

同版の `src/imp/fallback/seq_lock_common.rs:14–42` では、書き手が swap で LOCKED を取り、後続の書き手は解放を待ってスピンする。割り込みを先に止める経路には privileged cfg が要る。現行の通常ビルドで、単一コアのスレッドが取得直後に中断され、割り込みハンドラが同じ採番をすると、ハンドラが戻るまで元の書き手は解放できない。Relaxed を強めても進行順は変わらない。

embassy adaptor は今後の実装である。現行 CI（`.github/workflows/ci.yml:98–103`）も thumbv7em では型検査までで、上記は依存のコードから導いた停止条件である。

## 2. 三案の比較

| 案 | 一意性と割り込み時の進行 | std の費用、公開 API と #234 の所有 |
|---|---|---|
| 32 ビットの CAS | 1 語に世代と番号を詰めれば割り込み側が更新できるが、組の数は合計でも 2^32 個。上位と下位を別々の語にすると、桁上がりの途中で再入して旧世代の番号を再発行しうる | native 64 の std は現状のままにできる。公開型を u64 に保っても実用上の上限が下がる。Arc は不要 |
| **64 ビット非対応のときだけ critical section** | u64 全体を一度に読み替える。対象の割り込みは更新後に処理する。割り込みを止める時間は読み取り、検査、書き込みまで | native 64 は relaxed の原子更新。非対応時は採番ごとに区間へ 1 回入る。公開シグネチャも Arc の置き場所も保てる。最終バイナリが環境に合う排他実装を選ぶ |
| ActorSystem に移す | 各 system が 0 から採番すると別 system の ref が等しくなる。system 番号の一意な割当てが別に要り、同じ system への割り込みにはなお排他が要る | std の system 間の競合は減る。単独で作れるリストに system を渡すと API が変わる。採番器を各 ref に Arc で配ると #234 の境界外に共有所有が広がる |

## 3. 採る案と muse への申し送り

kernel 内の非公開の採番器に初期値を渡し、3 本の static からそれぞれ使う。`cfg(target_has_atomic = "64")` では portable_atomic::AtomicU64 の relaxed な fetch_update と checked_add を使う。その他では critical-section 1.2 を直接の依存にし、`critical_section::Mutex<core::cell::Cell<u64>>` を使う。区間内で旧値を読み、checked_add が成功したときだけ新値を書き、旧値を返す。文字列化、ref の構築、あふれの panic は区間の外で行う。

最後に払い出す値は u64::MAX − 1。次回以降は値を変えず panic にする。NEXT_LIST の既存の上限と文言を保ち、NEXT_SPAWN と NEXT_ID は一巡後の再利用を防ぐ。後二者では native 64 でも fetch_add から CAS に変わり、競合時に再試行がありうる。採番回数に比例する処理で、メッセージ配送ごとの費用は増えない。

区間の実装はリンクするバイナリで一つだけ選ぶ。単一コア Cortex-M なら採番を呼びうる通常割り込みをすべてマスクして元の状態に戻せる HAL 実装を使う。NMI や HardFault からの採番は対象外。複数コアなら同じ区間がコア間も排他する実装を要する。64 ビット非対応の std ビルドでは critical-section の std 実装を選べるよう、crate の std feature から依存側へつなぐ。kernel の分岐は atomic 幅だけに置く。#234 §3.7 の embassy の表にはこの選択と HAL の責任を反映し、adaptor の受け入れ条件に §4 の割り込み入力を入れる。

同じ調査で FSM の NEXT_INSTANCE（`kernel/actor/fsm.rs:68,161`、初期値 1）にも同じ停止条件が見つかる。embassy 上で FSM を使う段にはこの採番も初期値を保って移す。arrival_notice.rs の count は通知の計数で、別の利用経路として adaptor 導入時に確認する。3 本の修正だけで kernel 全体の割り込み安全性を保証することはできない。

## 4. テストの書き手への申し送り

- **std の red**　共有 static を書き換えず、同じ更新操作をするテスト専用の個体を MAX − 1 で初期化する。NEXT_ID と NEXT_SPAWN の現行の fetch_add なら 2 回目も成功する。期待は 1 回目が MAX − 1、2 回目と 3 回目は panic、状態は MAX のまま。NEXT_LIST でも同じ境界を確認する。ホストで critical section 版もテスト対象に入れ、同じ入力を両実装に通す。
- 32 ビットの桁上がりには初期値 0xffff_ffff を使い、次の 2 回が 0xffff_ffff、0x1_0000_0000 になることを確かめる。複数スレッドで 1 個体から採った値を集め、ソートすると初期値からの連番が過不足なく並ぶことも見る。別 system の ref が衝突しないことと、別リストの NodeId を受理しないことは各公開入口から確かめる。
- std のスレッド競合だけでは単一コアの割り込みによる停止を再現できない。割り込み要求を更新中に保留し、区間を出た直後に処理する模型では発行順を検査できる。HAL のマスクの有効性は実機で確認する。embassy adaptor の試験ではスレッド側の採番区間中に対象 IRQ を pending にし、復帰後に同じカウンターから採番させ、両方の完了と異なる番号を外部タイムアウト付きで観測する。
- `cargo check -p fraktor-actor --no-default-features --target thumbv7em-none-eabihf` を通す。実装時には採番だけを呼ぶ小さいバイナリも HAL の実装とリンクし、採番経路の生成コードが critical section の acquire/release を通ることを確認する。旧実装も cargo check は通る。

## 5. Pekko との差の一覧

環境の違いとして一覧に 1 行要る。Pekko v2.0.0 の `actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala:389–396` では個体を識別する uid に ThreadLocalRandom の Int を使い、0 だけを引き直す。過去の uid との衝突検査はない。fraktor のカウンターには、別々に作った ref を区別する役割がある。JVM には Cortex-M の割り込みマスクに対応する原典の行がない。実装時に加える行の文案を示す。

| 区分 | 話題 | 原典の行 | fraktor の振る舞い | issue | 戻す段・入る PR | 状態 |
|---|---|---|---|---|---|---|
| 環境の違い（no_std の割り込み） | 64 ビット原子操作のないターゲットでの ID 採番 | 割り込み排他の対応箇所なし。uid の用途は ActorCell.scala:389–396 | 対象の割り込みを短時間保留し、用途別の u64 を更新する。排他実装は実行環境が提供する | #263 | 環境固有のため維持 | — |
