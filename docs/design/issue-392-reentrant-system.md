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
- #384 は `TestActorRef.scala:124–132` の生存判定と取得、`dungeon/Dispatch.scala:71` の mailbox.isClosed に合わせる。生存中の `is_terminated`、停止後の true、停止後の取得エラーを別々に確認する。更新が配送済みの別 actor から、現在の世代の値と receive_timeout を読めることを receive 内と join 中の別スレッドで確かめる。直接配送の例外伝播・restart 後の世代、watch/unwatch も既存 test_actor_ref_spec に重ねる。
- #430 の `actor_life_cycle_spec.rs:259–279,555–565` の固定 pong を置き換える。`ActorLifeCycleSpec.scala:193–230` の Future は停止後に dispatcher を使う。移植では `context.system()` を保存し、Terminated の到着後にゲートを開け、他の receive と重ねた別スレッドで dead_letters を取得して返信する。期待する送信者・宛先を照合し、受信側は pong を1回得る。時間待ちの長さに競合の再現を依存させない。

### 所有と Arc の計測

系の既存の共有所有物に受付表を値として置き、executor の可変借用とは独立に短くロックする。配送中の context はこの所有物を借りる。外へ渡す系ハンドルには既存の executor と boundary の Weak だけを持たせる。`weak_system`、`context.system()`、weak の clone は受付・deadLetters を強く所有しない。weak の公開操作では呼び出しの間だけ系を upgrade し、同じ呼び出しで処理する各通には借用を渡す。

| 配送側の強参照 | 作る場所 | 複製の予算 |
|---|---|---|
| 既存の `Arc<Mailbox>` | 子の受理時に実物を一度確保し、登録用と外向き ActorRef 用を準備 | idle→scheduled で新規タスクを作る側が予約用に1回複製する。Again が同じビットを取り直したときは既存参照を move する。予約から run、返却までは move。セルは同じ mailbox のスロットから取り出して戻す |
| 受付・実行中登録・context | 受付表に actor key、run に借用と key | 追加する Arc は0。factory の所有は生成処理内に限る |

11/26 の例外が許す入れ物は上表の mailbox だけで、配送1件あたりの追加複製は0。テストではidle から新規タスクを作った回数 S（Again を除く）と予約用 clone 回数を突き合わせる。次に複数通を先に積み、予約済みの1 run 内で取得・context 構築・各 invoke・返却を含めて、型と呼び出し箇所別に clone、upgrade、drop（弱参照操作も別欄）を数える。通数を増やし、既存の送信者等の操作を基点と照合し、配送分割による強参照操作の増分が各通で0、最終解放数が S と一致することを確認する。context から weak を毎回取得・複製する枝も測る。停止して残信を処理し外向き参照を落とすと mailbox の Weak は upgrade できず、系の最終 drop 後は保存した weak と event stream からも系を保持しない。

### 終了と run の返却

#### 通常終了の受理と配送

`terminate(&self)` は名前・系操作の受付表で Open から Drain へ一度だけ移る。外からの新規生成と新規の利用者仕事の投入を止める。既に返した ActorRef の宛先の寿命は個別の停止に従う。Drain 中でも、停止する親アクターは post_stop の context から自分が所有する function ref を新規作成できる。既存の参照にもその場で作った参照にも同期 tell が届き、handler は post_stop が戻る前に実行される。フックが戻ると、その間に作った参照も含めて親とともに閉じ、以後の tell は handler を呼ばない（system_termination_test.rs:342–364,381–386,394–428、executor_value.rs:2727–2735）。同じ参照をどのスレッドが持つかで送信元を推定しない。外部境界への新規投入、既存のローカル参照への直接配送、runtime が発行する停止・監視通知を別の入口にする。終了処理自身が必要とする enqueue・手動キューの pop・セル取得・Again は Drain 中も可能とする。停止待ちの actor に通常の receive を再開させない。

1. 受理時に key、名前と pending mailbox を表に入れてから参照を返す。Drain より先に受理した子は親の枝に含め、install/Create と停止を処理する。fatal が先なら pending のまま回収する。名前の取消・解放には世代込みの key を照合する。
2. dead letter listener の停止後、user の枝を止める。親は未終了の子（function ref が残した子も含む）がなくなるまで待つ。子の post_stop → 親への終了通知 → 親の post_stop を各1回実行する。手動 executor は boundary の取込み・timer・mailbox run を進める。取得済みセルが残る間の空キューは枝の完了を意味しない。最後の返却・通知で再駆動する。Pekko は guardian.stop を起点に子を止め、子の終了待ちの間は通常配送を抑え、postStop の後に function refs を止めて親と watcher に知らせる。Rust の対応は executor_value.rs:3866–3899,3954–4007、試験は system_termination_test.rs:163–177,292–324。[ActorSystem.scala:1120–1148](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala#L1120-L1148)・[FaultHandling.scala:180–211,254–274](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala#L180-L274)
3. user 枝の完了時に guardian の通知を積む。受領を待つ対象には recipient key と通知の対応を残し、実セルがその Terminated を処理してガードを返すか、既に停止したことを確認してから次の枝へ進む。通知をキューから pop しただけでは先に進めない。system 枝も停止・通知・配送し、最後に root の残った子と root の通知を処理する。Rust の tell_guardian / deliver_pending_notices は executor_value.rs:3880–3899,4010–4035。system_termination_test.rs:256–277,481–498 は枝と通知の順を、549–568 は worker の post_stop → /system の実セルで observed:user → 同セルの post_stop を検査する。原典では system guardian が user guardian を、root guardian が system guardian を watch する。[ActorRefProvider.scala:338–364](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/scala/org/apache/pekko/actor/ActorRefProvider.scala#L338-L364)・[同623–625行](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/scala/org/apache/pekko/actor/ActorRefProvider.scala#L623-L625)

進められる仕事は terminate の呼出側でも実行する。自分または join 相手の run の返却待ちになれば制御を返し、返却側が継続を予約する。利用者の hook と通常停止に伴う個別セルの解放はこの段階で起こる。fatal unwind は Open / Drain のどちらからも次の一括閉鎖に移り、追加の actor hook や receive は呼ばない。監督可能な失敗は従来の監督経路に残す。

#### 一括閉鎖・返却・完了

受付表を Closing にすると、未登録分も含む全所有者が確定し、新しい run の取得と Again の公開が止まる。予約用タスクは submit 前から表に数え、queue → pop したガード → 実行ガードへ同じ所有参照を move する。pop と取得中登録の間にも所有者がいる。新規 submit または Again が閉鎖と交差するときは表内で queue への所有移転か回収リストへの移転を決める。閉じた queue からタスクを呼出側に返し、submit の失敗でその場で drop しない。

既存の mailbox_run.rs の RunGuard::drop にある is_closed → drop(cell) と check → put_back の二段操作は置き換える。fatal 中の run は開始済みの利用者呼出しが戻った境界で以後の invoke を打ち切る。unwind 中のガードは fatal の記録と引き渡しを済ませ、閉鎖側の許可なく再予約しない。セルの返却と Closing の判定を同じ key の表内で直列化する。返却先スロットへの所有移転までを表の操作として完了させる（表内の Option を move し、別ロックを取らない）。返却が先なら closer が slot から取り、Closing が先なら guard がセルを回収リストへ渡す。取得登録後・実セル取り出し前に閉じた場合も登録済み guard が返却を担当する。どの経路でも回収側が所有を記録してから run 登録を消す。

全 mailbox（pending を含む）、boundary、function ref、debug の遅延配送先、manual queue の順不同の閉鎖作業では値を移すだけにする。全宛先で以後の user code 呼出しと再投入を拒否できるようになった点で Sealed を公開する。それまで回収値を保持し、以後に戻る guard も同じ回収へ渡す。ロック外で残信を元の sender/recipient 付きで dead letter 化し、監視通知・保留値・cell・タスクを片付ける。閉じた同系の宛先で actor を再実行しない。試験では外部 watcher で観測する。個々の Drop・通知が実際に戻るまで回収中と数える。完了は Sealed かつ pending、登録、取得中、run、回収中、予約タスク（pop 済みも含む）がすべて空のときだけ、表内で未完了→完了に移す。勝者がロック外で完了を通知する。is_terminated の読取先を routes_closed からこの完了に移す。現行の一括破棄の順序は executor_value.rs:4037–4081。

**Rust の内部試験**。公開試験 3abc3a2 のラッチに加え、test-only の入口で (1) 受理から install、(2) queue の pop 前後、(3) key の取得登録前後、(4) ガードによるスロット返却の直前・直後を一か所ずつ止める。ラッチ待ちは本番のロック外に置く。通常終了と fatal の各順序で、スロットと回収リストの所有者数、残信・watch・Drop の各1回を観測する。fatal で payload の Drop が別 mailbox と function ref に送るケースでは全ルートで拒否される。解放中の予約タスクをラッチで保持した間は完了数0、最後の解放後に競合する terminate を重ねても1。別試験で同名再生成後に古い key の終了通知を表の handler に直接渡し、新所有者への配送を検査する。これらは実装時の試験である。既存の終了回帰も維持する。user guardian への PoisonPill 単独で worker、system 側の子の順に post_stop が走り、系が終了する。root の終了通知で watcher が panic すると最初の terminate は呼び手まで unwind し、再度 terminate を呼ぶと系の終了が完了する（system_termination_test.rs:507–520,577–603）。

**Arc 実測**。manual_executor.rs の submit/pop と mailbox_run.rs:73–92、executor_value.rs:3585 の Again に同じ予約 ID を通し、生成・clone 箇所、move、解放を別々に数える。throughput 超過で Again を強制し、同一 ID の queue→run→queue が2回以上でも予約用 clone と最終解放は各1回。1 run に1通と複数通を先積みした条件、直前 pop と実行中に閉じる条件を分けて上節の基点差を採る。strong_count の瞬間値では move と clone/drop の対を区別できない。

### プローブ、直接 receive と FSM の互換性

#392 の必須経路は、外側の receive が返る前に idle の別セルに対する照会・直接 receive・FSM の状態変更とタイマの開始取消が呼出側で完了すること。join 中の別スレッドでも状態、sender、例外、タイマの発行済み効果を検査する。受信済みの状態と timeout を世代付きで公開し、停止済みの取得は従来の終了エラーとする。別セルへの従来成功した直接操作を維持する。FSM の制御は呼出側が取得した実行権で直接配送し、発行済みタイマの flush までを同じ所有区間に置く。遷移ハンドラの panic でも既発行分を flush し、旧状態と元の例外伝播を既存試験と照合する。

| 入力 | Pekko v2.0.0 | 現行 Rust と提案、利用者への影響 |
|---|---|---|
| 初期化した actor に未配送の更新がある時の underlyingActor / timeout | actor 自身を返し、その時点の値を読める。初期化前だけ InternalGetActor を待つ | 現行は probe を送って先行更新まで配送する (test_actor_ref_value.rs:432–458,495–515)。提案では timeout は最後に配送した設定を読む。snapshot は既存の sequence 付き probe を残し、処理した世代と値を応答に保持する。直接参照と probe の間で値が変わる差は追跡対象とし、処理済み更新・停止・再起動世代を検査する。未配送の更新を必ず先に処理するという原典要件は置かない |
| idle の別 FSM を receive 内から set_state / timer 操作 | fsm.applyState や timer メソッドを呼んで戻る | 現行は番兵と executor の貸出で失敗し得る。別セルを取得して呼出側で直接実行し、戻った時の状態とタイマの効果を #392 で回復する。先行メッセージとの関係は原典の合格条件に追加しない |
| 実行中の actor への自己直接 receive、または別スレッドからの同時直接制御 | receiveMessage に直接入る。TestActorRef は単一スレッドのテストを想定し、別スレッド間の順序保証は示さない | 自己セルの実測は下記。同時操作は main で別スレッドの executor 貸出が衝突する。セル単独所有を保つ提案でも所有中の同期操作は未解決。busy の時刻・例外・FIFO 読みを契約化しない。利用者は呼出直後の変更や副作用に依存し得る |

**同じ入力での実測**。公開の TestActorRef を起動後に保存し、初期値0で `target.receive(true)`。外側の true 分岐は同じ参照に `receive(false)` を直接呼び、戻った次の行で自分の数値を出力する。false 分岐は1加算し inner を出力する。Pekko v2.0.0（9fbd2283b1cf701c90a1223bf621942c191db61f、公開 testkit_2.13:2.0.0）では inner → after=1。比較時の GitHub main e3baaaf9cee8e0d34a6d4892b03d1b552a2ec204 の写しでは inner も after も出ず、executor_value.rs:2426 の `take_cell(target).expect(...)` が「the actor that receives directly is in its mailbox」で panic し、test_actor_ref_value.rs:414 から呼出側へ伝播した。公開経路は同ファイル395–415行 → weak_actor_system.rs:166–168 → executor_value.rs:2421–2452。同一スレッドの lend_or_reuse は通るが、外側の直接 receive がセルを取り出した後である。[TestActorRef.scala:112–132](https://github.com/apache/pekko/blob/v2.0.0/testkit/src/main/scala/org/apache/pekko/testkit/TestActorRef.scala#L112-L132)・[TestFSMRef.scala:44–105](https://github.com/apache/pekko/blob/v2.0.0/testkit/src/main/scala/org/apache/pekko/testkit/TestFSMRef.scala#L44-L105)

この失敗は main に既存である。内側が通知を発行する入力でも、内側に入れなければその発行は起きない（実測はカウンタと inner / after の印。通知例はコードからの推論）。現 API で外側が再び使う任意の &mut self を、別ハンドル経由で内側にも独立に渡せない。待機は自己待ちとなり、enqueue は外側の直後の読取りを変える。同期効果を保つ API の再設計は判断待ち。追跡 issue と docs/pekko-differences.md の候補は「所有中の TestActorRef の同期直接受信と TestFSMRef の直接制御」「初期化済み actor の直接読取りとプローブの時点差」。#384 の生存判定、#392 の別セル再入、新たに生じる退行は今回解決する。該当する台帳は互換差が残る間は未達とする。

### 公開操作の契約

強は ActorSystem、弱は WeakActorSystem。表の gone は既存の弱参照の upgrade 失敗時の panic を指す。強い系を持つ間はこの失敗は起こらない。weak の test-support 限定 API と context.system() の #440 の公開条件を維持する。

| 操作・公開範囲 | 戻り | 受理点 | 効果を観測する点 | 系が無いとき |
|---|---|---|---|---|
| トップレベル actor_of / named / try（強・弱の共通入口） | ActorRef、named・try は Result | 検証・名前予約 | 返った参照への tell は直ちに可能、Create 後に配送 | 弱は gone |
| 親付き生成（弱・context、test actor は test-support） | ActorRef または Result | 親と名前を検査し同じ表に予約 | child で解決、登録後に起動 | 弱は gone |
| resolve_actor_ref（強、弱は test-support） | ActorRef | 登録表を読む | 戻り時に対象を特定 | 弱は gone |
| tell（ActorRef） | () | mailbox へ enqueue | receive または dead letter | 保持した参照の閉鎖時の送信規約 |
| event_stream（強・弱の共通入口） | EventStream | 構築済みハンドルの取得 | 返却時 | 弱は gone |
| subscribe / unsubscribe、publish（EventStream） | 登録・解除は Result<bool, NullSubscriber>、発行は () | 購読表を更新、発行は宛先を確定 | 後続の発行で新しい購読集合を使用し、ロック外で送信 | 保持した stream の購読表を使用 |
| stop（強・弱・context） | () | 所有元確認後に停止要求を渡す | 個別の閉鎖・Terminated | 弱は gone |
| watch（強・弱・context）、unwatch（弱・context） | context は対象参照、系は () | 対象 key の監視登録変更 | 終了と直列化し遅着 watch にも通知 | 弱は gone |
| is_actor_terminated / context.is_terminated | bool | 対象の閉鎖状態を読む | 戻り値 | 弱は gone |
| dead_letters（強・context、弱は test-support） | ActorRef | 系の既存宛先を読む | 戻った参照による送信 | 弱は gone |
| try_spawn_test_actor / register_supervisor_strategy（弱、test-support） | Result<ActorRef, ActorCreationError> / () | 親付き予約・戦略の登録 | 起動時・次の子の監督時 | gone |
| timer 登録・取消（context 内部） | 登録は Result、取消は () | key・世代で登録表を更新 | 期限到達で有効な世代だけ配送 | 生存中の context 内 |
| run_one / run_until_idle（強・弱） | bool / () | ready な run の取得 | 配送後に返却、空なら false / () | 弱は gone |
| receive_directly（弱、test-support） | RunOutcome | 対象の実行権取得 | 呼んだ側で処理して返却 | gone |
| terminate / is_terminated（強） | () / bool | terminate(&self) が受理の門を閉じる。再呼び出しは同じ終了を参照 | terminate の戻りは閉門済み。実行中なら最後の返却・全回収後に is_terminated が true、実行中の run がなければ呼んだ側で回収し、従来どおり完了して戻る | 強い系が必要 |

ActorContext の sender・現在の envelope・behavior・stash と容量判定はセルが所有する。unstash_all は元の順で自分の mailbox の先頭へ戻す。通常の reply・forward はセルから sender を取り出して送る。子の生成・child・stop_children は親 key の予約表、stop_and_reply_after_termination は終了表の保留返信、監督戦略の登録と子への適用は親子の登録表を使う。終了後の返信と監督の hook はロック外で行う。

## Quint

Quint 0.32.0 の二つの射影を使う。

| 状態・action | Rust の対応 |
|---|---|
| reentrant_system の owners / installed / created、reserve / install / create | 2生成元、1名の予約、登録、Create。enter / leave は外側の貸出、beginDelivery / endDelivery は子の取得・返却 |
| queued / received / dead、tell / stop / close / fatal / finish | 最大3通の保存、個別 stop、fatal 時の未登録分を含む回収。この射影では全ルート閉鎖とタスク解放を抽象化する |
| shutdown_runs の mode / admissions、admit / terminate / fatalClose / normalClose / seal | 受付表、外部受理、通常終了開始、fatal または root 通知後の一括閉鎖、全ルート閉鎖済みの公開 |
| due、internal / deliver | 下位の hook から親、user 通知、実セル受信、system の hook、system と root 通知までの次の仕事。ReceiveUser の消費には observer の実行権が必要。受信後は AwaitObserverReturn で待ち、giveBack または again がガードを返すと SystemHook に進める |
| task、schedule / pop / take / invoke / again / giveBack / cancel / release | 新規予約、取り出し、セル貸出、各通の配送、Again による move、返却、未実行予約の回収、最後の Arc 解放。fresh / clones / moves / invokes / releases は各箇所の計数 |
| cell、collect / dispose / finish | slot から回収側への引渡し、全ルート閉鎖後の一括 Drop、タスク解放後の完了回数。完了後は同じ結果を読む |

各ファイルを typecheck し、rust backend の test と run を実行した。前者の3場面は nestedDelivery、fatalDuringAdmission、fatalDuringDelivery。後者では normal が外部受理後の通常終了中に新規予約・2通の invoke・Again・通知と実セルの受信・最後の返却と完了を通す。closeFirst / returnFirst は返却の両順、queued / popped は pop の両側、admissionClosed / noEarlyDrop / noEarlyFinish は禁止した操作を実行できないことを検査する。noSystemHookWhileLent は受信直後に観測セルを貸し出したまま次の hook を実行できないことを、giveBackBeforeSystemHook / againBeforeSystemHook は各返却経路から hook を実行できることを検査する。両モデルとも seed 引数 0x1、最大40手×10,000本の sampled run で invariant 違反0。場面試験の集合で全 action を少なくとも一度実行した。

一時コピーで ReceiveUser から直接 SystemHook に進めると noSystemHookWhileLentTest が失敗した。また shutdown_runs で別々にガードを緩めるか狭めた。schedule を Open 限定にすると normalTest が Drain 中の予約で停止した。dispose を Closing で許すと noEarlyDropTest、finish から task == Empty を外すと noEarlyFinishTest が失敗した。後二者は、解体済みセルだけを見て完了させたり、全ルート閉鎖前に user Drop を走らせたりする変更を識別する。

終了モデルの対象は代表セル・予約各1個、一つの親子と guardian の順序。別の枝の通知は1手にまとめ、実セルの ReceiveUser は実行権を要する。公平性や無限実行での終了、個別ルート閉鎖の全順列、複数同時 run、メモリ順、unwind の Rust destructor 順、実際の Arc 操作、weak の寿命、世代間の通知、Pekko API の同値性を証明していない。独立照合では上の内部ラッチ試験と実測を突き合わせる。

## 差の一覧と台帳

`docs/pekko-differences.md` の #392（75 行）、#384（71 行）、#430（98 行）は設計段階では open。#392 は公開操作の両経路と配送の再入、#384 は終了判定と生存中のプローブ・watch・直接配送、#430 は固定応答を外した停止後の実読と返信、それぞれの製品テストが通った変更で個別に解消を記録する。#430 の `ledger/nodes.yaml:740–765` はそれまで 7 件中 6 件移植のまま。該当ケースを通した段で7件目を数え直す。

#392 の解消には TestFsmRef の呼出側の書き込み経路も含める。Waves と TestActorRefSpec は原典ケースと Rust 試験を1対1で示せた時点で再計上し、縮小した回帰試験だけの段階では現行件数を維持する。

## 設計レビューとの対応

| 指摘 | 反映した節 |
|---|---|
| 1 | 所有と Arc の計測 |
| 2 | プローブと FSM（対象の所有者、値の鮮度、原典との観測差） |
| 3 | 終了と run の返却 |
| 4 | プローブと FSM（set_state とタイマ）、差の一覧と台帳 |
| 5 | 公開操作の契約 |
| 6 | Quint |
