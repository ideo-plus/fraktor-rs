# #392　receive 中にも ActorSystem を使えるようにする

**採用案 B**。生成の受理、送信、購読、停止要求、終了状態の読み取りを、メッセージを配送中の `&mut Executor` から切り離す。さらに配送の所有単位をメールボックスにする。前半だけで #430 の停止後の応答は通った。#384 のプローブは前半だけではタイムアウトした。このため実装と受け入れを二段に分ける。

## 現在の経路

行番号は fraktor `e3baaaf`（#271 取り込み後）。kernel の行は `crates/fraktor-actor/src/kernel` 以下、actor の統合試験は `crates/fraktor-actor/tests` 以下を指す。

| 呼び出し元 | 実際に通る道 |
|---|---|
| #392 の再入 | `tests/actor_system_send_stage1.rs:62–79` は weak の `run_one` を receive 中に呼ぶ。外側の `ActorSystem::run_until_idle`（`actor_system_value.rs:645`）が executor を借り、`Executor::run_task → run_mailbox → invoke`（`executor_value.rs:3555–3590,3608,3693`）から `ActorCell::receive` に入る。`ActorContext` 自身も `&mut Executor` を持つ（`actor_context.rs:59–74`）。内側は `weak_actor_system.rs:311–324` の初回の lend を通る。 |
| 同時使用 | 上の receive が返る前に別スレッドで `ActorSystem::actor_of → try_actor_of`（299,359–365 行）、または `WeakActorSystem::stop`（251–253 行）を呼ぶと、どちらも同じ executor を借りる。 |
| #384 | `fraktor-testkit/src/test_actor_ref/test_actor_ref_value.rs:380–382` の `is_terminated` は直接 weak に問い合わせる。`underlying_snapshot`・`receive_timeout` は `sync_with_probe`（495–515 行）の `actor_gone`（522–524 行）で handle が生存中なら同じ問い合わせ。weak 側 262–264 行から lend へ入る。プローブを実際に配送する 508 行にも別の借用がある。 |
| #430 | `ActorContext::system` で得た weak を保持し、対象の停止後、別のアクターの配送中に別スレッドから `dead_letters`（weak 側 194–196 行）を読む。`lend_or_reuse`（4175 行）の登録は呼出スレッド内に限られ、他スレッドでは lend に戻る。系はその間も生存している。 |

いずれも `Executor::lend`（4124–4125 行）から `sync.rs:61–62` の `try_lock` に達し、`already borrowed: re-entrant or concurrent use` になる。これは #234 の 743 行と D5（1003 行）で段1に固定した挙動である。通常の `ActorRef::tell`（`actor_ref_value.rs:114–116,135–144`）は mailbox に直接積む。`ActorSystem::event_stream`（555 行）はハンドルを返し、`EventStream::subscribe`（157–167 行）は購読表を更新して unsubscriber に知らせる（418–421 行）。この二つは現行でも今回の入力を通した。

## 同じ入力で比較した結果

基点の写し、使い捨て枝 A（`proto-392-reuse`）、B（`proto-392-ports`）で同一の Rust 統合テストを実行した。1 条件ごとに新しい系を用意し、弱いハンドルで配送を駆動した。強いハンドルは生成の呼び出し元だけが使用する。各欄は **receive の中 / その receive が join を待つ別スレッド** の順。P は上記の panic、T は 5 秒の probe timeout、○ は右端の出力を確認したもの。

| 入力 | main | A | B | ○の出力 |
|---|---|---|---|---|
| 生存中の宛先に tell | ○/○ | ○/○ | ○/○ | 1 通受信 |
| 無名 actor_of、返った子へ直ちに tell | P/P | ○/P | ○/○ | 子が中継し、宛先で 1 通受信 |
| 同じ型を2回 subscribe、publish | ○/○ | ○/○ | ○/○ | true、false、1 通受信 |
| weak.stop | P/P | ○/P | ○/○ | 配送後に対象の mailbox が閉じる |
| #384 生存中の TestActorRef.is_terminated | P/P | ○/P | ○/○ | false |
| #384 生存中の TestActorRef.receive_timeout | P/P | T/P | T/T | 戻ることを要求。両案とも未達 |
| #430 別の停止済みアクターから保存した weak.dead_letters | ○/P | ○/P | ○/○ | 既知の deadLetters と同じ参照 |
| 他の配送可能な仕事がない状態で weak.run_one | P/P | ○/○ | ○/○ | false。外側の receive は完了 |

A は test-support の `lend_or_reuse` を生成・停止・終了判定にも適用した。両案とも weak.run_one の初回取得を試し、取得失敗で false を返す比較用実装を使った。A の同一スレッドの成功例は生ポインタからの再借用の健全性を証明しない。スレッド間で同じポインタを渡すと、同時に二つの可変参照が成立する。待つロックに替えると、この試験では親が join 中なので進まない。

B は入口で実物の mailbox と pending cell を作り、executor に登録処理を渡した。stop は同じ列に置き、deadLetters は構築時に取り置き、終了判定は対象の mailbox を読んだ。初回の試作では `actor_gone` だけを替えたため `is_terminated` が依然 panic した。上表は独立したこの入口も替えた結果である。#430 では原典に沿った既存の再現台本（停止を watch → ラッチを開く → 保存した weak を別スレッドで実際に読む → pong）も実行し、main と A は失敗、B は成功した。

B の生成試作が受け付ける競合時の入力は無名・既定設定である。空き確認後に通常の lend に戻る競合、登録前の run 取得、名前と停止の競合を残すため、試作の分岐は移植しない。B の追加実験では、実物の `MailboxRun::run` とテスト用 `MailboxCell`（関連型 `Env = ()`） を使った。A の cell がスロットの外にある間、B の mailbox で先行メッセージと読取り用印を順に処理し、A の cell が返る前に結果を得られた。同一スレッド・別スレッドとも成功した。これは下記の配送単位の試験であり、製品の `ActorContext` での snapshot の成功はまだ実装で確かめる必要がある。

### 回帰試験・no_std・単一スレッドの実測

| 試験 | main | A | B |
|---|---:|---:|---:|
| fraktor-actor の lib | 751/751 | 751/751 | 752/752（追加したセル単位の実験1件を含む） |
| actor_system_send_stage1 | 2/2 | 1/2 | 1/2 |
| actor_life_cycle_spec、event_stream_spec、system_termination_test | 7+18+20 | 7+18+20 | 7+18+20 |
| test_actor_ref_spec、g0f_review_f_terminated_subscription | 20+1 | 20+1 | 20+1 |
| no-default-features、thumbv7em-none-eabihf | 成功 | 成功 | 成功 |
| 同、thumbv6m-none-eabi | 56診断で失敗 | 56診断で失敗 | 当初58、修正後56で失敗 |

A/B の stage1 の失敗は「期待した panic が発生しなかった」1件。既存の actor_life_cycle_spec は固定 pong を許すので原典相当の判定には上記の再現も要る。thumbv6m では B が追加した2件は、queue と生成 closure の Arc を trait object に暗黙変換できない E0308 だった。ポインタ CAS のない側で型を明示した Box から Arc に変換すると、残る診断は基点と件数・種類別内訳が一致した。実装時は #234 の 0b の変換規則を使用する。

release、test-support 有効、既存の actor_system_send_stage1_bench の S1–S4。各条件20万通を7回、中央値。単位は ns/通。

| 単一スレッドの入力 | main | A | B |
|---|---:|---:|---:|
| S1 外から1 actor に連送 | 110.247 | 109.435 | 112.374 |
| S2 自己送信を run_until_idle | 130.025 | 129.789 | 131.482 |
| S3 自己送信を weak.run_one | 213.683 | 188.463 | 204.558 |
| S4 2 actor が交互に返信 | 250.597 | 206.514 | 211.760 |

この比較は部分実装の数値である。CONTROL は順に 0.791、1.229、0.791 ns/反復だった。配送時の所有を移した本番実装でも S1–S4 と既存の Arc 回数試験を測り直す。

## muse への申し送り

1. **強い口と弱い口を同じ受付に通す。** `ActorSystem::try_actor_of`、`WeakActorSystem::try_spawn_child`、`ActorContext::actor_of` の名前予約と生成を一か所に寄せる。強い口は共有可能な操作を `&self` で受け、既存の `&mut` 呼び出しを保つ。weak にもトップレベル生成・event_stream の同じ入口を用意し、親付き child と区別する。系自身が受付の寿命を所有し、weak の逆辺から使用時だけ upgrade する。event stream → weak → event stream の強い循環を作らない。アクターが停止しても系の所有者がいる間は deadLetters を取得でき、最後の系を drop した後の weak は従来の gone を返す経路を維持する。通常コードでの `ActorContext::system` の公開条件は別件 #440 と同期する。
2. **生成は同期的に受理し、非同期に起動する。** `Executor::try_spawn_user`（1945–1978 行）の検査順、dispatcher/router の検証、`spawn_at`（2012–2077 行）の容量・継承・監督戦略を共通化する。系と親の受理状態、名前の所有、停止時の解放は同じ登録表で直列化する。拒否で予約を残さず、再生成時の古い終了通知は actor key が一致したときだけ予約を解く。受理が停止に先行すれば、停止側の子一覧に予約済みの子も含む。停止が先なら同期的に拒否する。名前の解決も同じ予約を読む。
3. `ActorRef::for_mailbox` が指す実物を1個だけ作る。`ActorCell::pending`、`ActorEntry`、初回の `SystemMessage::Create` と親からの Suspend を、参照を公開する前に準備する。登録完了までは mailbox を配送可能にしない。具体的には `ManualExecutor` への初回 submit を登録後に解禁し、その時点で溜まった仕事を再検査して一度予約する。先着した tell・Terminate を失わず、Create はそれらに先行する。表の臨界区間から出て wake する。idle に入る側は準備済みの仕事と wake の世代を再検査する。通常 tell は現行の `Envelope::without_recipient` と借りた mailbox 宛ての送信を保ち、1 通ごとの mailbox Arc 複製を増やさない。
4. **照会と通知を区別する。** `ActorSystem::dead_letters` と weak 版は同じ構築済みの宛先を読む。mailbox 参照には `mailbox_is_closed`、他系と function ref には `Executor::owns` と終了表の従来の意味を適用する。stop は所有元を確認し、ローカル mailbox へ `SystemMessage::Terminate`、function ref は `stop_function_ref` に相当する専用通知とする。二重 stop と閉じた宛先の処理は `Executor::stop`（2664–2676 行）に合わせる。watch/unwatch と終了は対象の登録単位で順序を決め、遅い watch にも Terminated を返す。timer は `schedule_fsm_named_timer`・取消・期限到達の登録状態を短く借り、`fire_due_timers` の配送を外に出す。Pekko の scheduler を使うための新しい汎用 API はこの試作の対象外。
5. **プローブを進められる配送にする。** `Executor::run_task → run_mailbox → MailboxRun::run` の貸出を、仕事の取得、セル単位の実行、終了処理に分ける。`ActorCell` の `MailboxCell::Env` と `ActorContext::new` が渡す `&mut Executor` を取り除く。sender・behavior stack・現在のメッセージは実行中のセルが単独所有し、系の操作は上記の受付に渡す。監督・timer・DeathWatch の変更は対象の actor key で適用する。複数 run を表すため、現在の executor 全体の `in_run: bool` は実行中の登録数にし、系の終端処理は登録済みセルの返却と照合する。fatal の回収、通常の失敗の監督、unwind 時の cell の返却を別々に保つ。
6. `run_one` は空なら false、別の ready mailbox に通常メッセージがあれば1件配送して true を返す。実行中のセルの mailbox は scheduled のままなので同じアクターを再帰実行しない。`TestActorRef::sync_with_probe` は先行メッセージの後ろで `ActorControl` を処理し、要求した sequence の完了、または対象の終了を観測する。単に `try_lend` が失敗したことを「仕事が空」と扱うと上表の T が再現する。外側が join 中でも、他の ready mailbox を呼んだ側で実行できるようにする。`wait_for_start`、`receive_directly`、watch/unwatch も同じセル排他・登録の規則へ移す。別アクターから生存中の対象を読むケースを受け入れの基準にする。
7. #472 の `Executor::try_lend`（4135 行）と unsubscriber のレーンは、同じ購読者への登録と解除の順を保ち、Debug の発行で呼ばれる利用者コードを借用の外に出す前例である。`run_one_without_poll`、`take_unsubscriber_debug`、`complete_debug` の「再開のためだけの仕事は1配送に数えない」という契約を保つ。公開操作の受理を、この任意取得の失敗で捨ててはならない。

共有表は #234 §3.2 の LockCell の規則に従う。セルのスロット、共有表、mailbox の門、購読表をまたいで同時にロックを持たない。ロック中に利用者の factory、hook、handler、Drop、tell を呼ばない。no_std の kernel は alloc、既存のロック port、portable-atomic を使い、スレッド局所・OS スレッド・待機用チャネルを必要としない。配送の並列度を上げるスレッドプールの導入は不要である。

## テストの書き手への申し送り

- `actor_system_send_stage1.rs:27–31,62–79` の旧説明と should_panic を置き換える。Send + Sync のコンパイル検査は維持する。catcher の有無にかかわらず呼び出し後に印を記録し、監督の restart で panic が隠れた場合も失敗させる。空の再入と、別の ready actor が1通を処理して true になる再入の両方を試す。
- Pekko v2.0.0 の `ActorSystemSpec.scala:43–58,291–296` の Waves は receive の中でトップレベル actorOf を行い watch する。`ActorSystem.scala:944–978` は attachChild と非同期 stop、`ActorRef.scala:139` は tell、`EventStream.scala:60` は購読、`FSM.scala:901–904` は処理中の scheduler 使用の参照元。上表をラッチで重ね、生成直後の送信、同名同時生成（成功1・衝突1）、不正設定拒否後の同名生成、生成中の系終了、初回 Create より早い stop、受信回数、watch の通知数まで検査する。publish と再購読が Debug ハンドラーから行われる既存ケースも回す。
- #384 は `TestActorRef.scala:124–132` の生存判定と取得、`dungeon/Dispatch.scala:71` の mailbox.isClosed に合わせる。生存中の `is_terminated`、停止後の true、停止後の取得エラーを別々に確認する。生存中の別 actor に更新を1通積み、`underlying_snapshot` と `receive_timeout` を receive 内と別スレッドで呼んで最新の処理順を検査する。古い snapshot の即時返却ではこの試験を通せない。直接配送の例外伝播・restart 後の世代、watch/unwatch も既存 test_actor_ref_spec に重ねる。
- #430 の `actor_life_cycle_spec.rs:259–279,555–565` の固定 pong を置き換える。`ActorLifeCycleSpec.scala:193–230` の Future は停止後に dispatcher を使う。移植では `context.system()` を保存し、Terminated の到着後にゲートを開け、他の receive と重ねた別スレッドで dead_letters を取得して返信する。期待する送信者・宛先を照合し、受信側は pong を1回得る。時間待ちの長さに競合の再現を依存させない。

## Quint

`crates/fraktor-actor/specs/reentrant_system.qnt` は、実行中の呼出元1個、競合する生成元2個、名前1個、最大3通を扱う。

- (a) 別々の生成元が同名を予約できるようにした使い捨て変異で、初期状態から reserve(2)、reserve(1) の2手で所有者数が2になり invariant 違反。さらに「外側の receive 中は reserve 不可」に戻した変異では nestedDeliveryTest が落ち、shutdownDuringAdmissionTest は通った。元のモデルは Quint 0.32.0、seed 0x1、20手×1万本で違反なし。
- (b) `nestedDeliveryTest` は外側が receive 中に予約・tell・登録・Create・子の配送・両方の返却を通す。`shutdownDuringAdmissionTest` は予約後、登録前の shutdown、登録と Create、close で残信を dead letter に移す枝と、閉鎖後の tell を通す。typecheck と2本の run が成功した。
- (c) reserve は名前を取って参照を返す操作、install は ActorEntry の登録、create は Create 処理。enter/leave は外側の receive 区間、beginDelivery/endDelivery は別の MailboxRun のセル所有、stop/close は停止要求と実際の閉鎖。sent、received、dead は配送の欠落と重複を検出する観測値である。
- (d) 同一名の再利用・子孫の終了・公平性・スレッドのメモリ順序はこの有界モデルの外。shutdown は受理の門を閉じ、各セルの close に先行し得る。Mailbox の scheduled bit と再予約は既存の `mailbox_scheduling.qnt`、終了時の子・監督は `actor_termination.qnt`、プローブの順は `test_actor_ref.qnt` を引き続き使う。Rust の同期実装との対応は上記の競合試験で確かめる。

## 差の一覧と台帳

`docs/pekko-differences.md` の #392（75 行）、#384（71 行）、#430（98 行）は設計段階では open。#392 は公開操作の両経路と配送の再入、#384 は終了判定と生存中のプローブ・watch・直接配送、#430 は固定応答を外した停止後の実読と返信、それぞれの製品テストが通った変更で個別に解消を記録する。#430 の `ledger/nodes.yaml:740–765` はそれまで 7 件中 6 件移植のまま。該当ケースを通した段で7件目を数え直す。
