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
- #384 は `TestActorRef.scala:124–132` の生存判定と取得、`dungeon/Dispatch.scala:71` の mailbox.isClosed に合わせる。生存中の `is_terminated`、停止後の true、停止後の取得エラーを別々に確認する。生存中の別 actor に更新を1通積み、`underlying_snapshot` を receive 内と別スレッドで呼び、印までの処理順を検査する。`receive_timeout` の鮮度は下記「プローブと FSM」の契約で検査する。古い snapshot の即時返却ではこの試験を通せない。直接配送の例外伝播・restart 後の世代、watch/unwatch も既存 test_actor_ref_spec に重ねる。
- #430 の `actor_life_cycle_spec.rs:259–279,555–565` の固定 pong を置き換える。`ActorLifeCycleSpec.scala:193–230` の Future は停止後に dispatcher を使う。移植では `context.system()` を保存し、Terminated の到着後にゲートを開け、他の receive と重ねた別スレッドで dead_letters を取得して返信する。期待する送信者・宛先を照合し、受信側は pong を1回得る。時間待ちの長さに競合の再現を依存させない。

### 所有と Arc の計測

系の既存の共有所有物に受付表を値として置き、executor の可変借用とは独立に短くロックする。配送中の context はこの所有物を借りる。外へ渡す系ハンドルには既存の executor と boundary の Weak だけを持たせる。`weak_system`、`context.system()`、weak の clone は受付・deadLetters を強く所有しない。weak の公開操作では呼び出しの間だけ系を upgrade し、同じ呼び出しで処理する各通には借用を渡す。

| 配送側の強参照 | 作る場所 | 複製の予算 |
|---|---|---|
| 既存の `Arc<Mailbox>` | 子の受理時に実物を一度確保し、登録用と外向き ActorRef 用を準備 | idle→scheduled を獲得した側だけが予約用に1回複製する。予約から run、返却までは move。セルは同じ mailbox のスロットから取り出して戻す |
| 受付・実行中登録・context | 受付表に actor key、run に借用と key | 追加する Arc は0。factory の所有は生成処理内に限る |

11/26 の例外が許す入れ物は上表の mailbox だけで、配送1件あたりの追加複製は0。テストでは予約を獲得した回数 S と予約用 clone 回数を突き合わせる。次に複数通を先に積み、予約済みの1 run 内で取得・context 構築・各 invoke・返却を含めて、型と呼び出し箇所別に clone、upgrade、drop（弱参照操作も別欄）を数える。通数を増やし、既存の送信者等の操作を基点と照合し、配送分割による強参照操作の増分が各通で0、予約の解放が予約数と一致することを確認する。context から weak を毎回取得・複製する枝も測る。停止して残信を処理し外向き参照を落とすと mailbox の Weak は upgrade できず、系の最終 drop 後は保存した weak と event stream からも系を保持しない。

### 終了と run の返却

名前予約と同じ臨界区間で、受付表に key と未登録 mailbox の所有を記録してから参照を返す。install は同じ表で所有を登録済みに移す。先に門が閉じれば終了側が予約を引き取り、未起動のセルを起動せずに閉じる。取得側は受付表で門と key を調べ、実行中に key を登録してからスロットを取り出す。この登録から返却まで run ガードが責任を持つ。門が先なら取得を取り消し、終了側が mailbox を回収する。取得途中の失敗もガードの返却経路を通る。

系終了と fatal は同じ門を一度閉じ、新規予約・新規 run を止める。終了側は予約済み・登録済みの全ルートを送信に対して閉じてから、残信の dead letter 化と利用者値の Drop をロック外で行う。配送中のセルは所有者が返す。通常の失敗は監督に渡し、ガードは正常帰還でも unwind でもセルを戻すか終了側へ引き渡す。引き渡した値の回収が済むまで key を回収中として数える。最後の回収者が表内で「門が閉じ、未処理の予約・登録・取得中・実行中・回収中がすべて空」を確認し、完了を一度だけ記録してからロック外で系終了を通知する。自分や join 相手の run の返却を同期的に待たない。

テストは取得登録の直前・直後と返却直前をラッチで止め、別スレッドの強い系から terminate を呼ぶ。閉門後の生成拒否、最後の返却まで未完了、完了通知1回を確認する。fatal の再現では catcher を外し、weak.run_one の receive 中に無名生成し、子自身を sender に1通積み、子の参照を保存し、監視を登録した直後に panic する。外で terminate を重ね、未登録の子の mailbox も閉じ、残信が元の sender で1回 dead letter になり、値の Drop と登録済み watch の Terminated が各1回であることを確認する。正常帰還・通常の監督・個別 stop の各枝も別に実行する。

### プローブと FSM

dispatcher の種別・クラス名は構築時の公開値、生存中の receive_timeout は最後に設定・公開した値をその場で読む。未配送の変更は含めない。期限を読む試験では更新配送をラッチで完了させてから新値を確かめる。順序を要求する underlying_snapshot は、対象の世代と印の sequence に対応した値を印の処理時に保存する。

| 呼出時の対象 | 公開済み値の読み | 順序付きスナップショット・直接制御 |
|---|---|---|
| idle の別セル | 即時 | 対象の実行権を予約し、呼んだ側で先行更新から印まで FIFO で処理。外側 receive が同じスレッドでも、呼んだ側を join 中でも、外側の返却前に完了 |
| 他の run が所有する別セル | 即時 | 所有中なら取得時に busy として直ちに失敗。join の循環を作らず、制御要求も残さない |
| 自分のセル | 即時 | 自分の run が所有中なので同じ busy で即時失敗。セルに再入しない |

busy は戻り型のない失敗経路では対象の使用中を示す panic とする。判定と取得を同じ登録で決める。対象が停止済みなら従来の終了エラー。印の処理より停止が先なら待ち手に終了を届け、印が先なら直後に停止・同名再生成されてもその印が保存した世代・値を返す。Rust の試験で更新を異なる値にして、両順序、旧世代の通知、実行中の2行の即時応答をラッチで確認する。

Pekko v2.0.0 の `TestFSMRef.scala:60–95` は呼んだ側で applyState とタイマ操作を実行する。#390 の受け入れでは idle の別セルに対する従来の already borrowed 期待を成功に替える。同一・別スレッドで先行メッセージ→番兵→呼出スレッドの receive_directly→発行済みタイマの flush→戻りの順を検査する。番兵から直接操作・flush まで実行権を引き継ぎ、別の run の割込みを防ぐ。状態・データと名前付きタイマの開始・取消は戻った直後に読める。遷移ハンドラが panic しても既発行分を flush して旧状態を保ち、元の panic を呼出側に返す。通常 FSM のタイマ発火・取消・送信者も既存試験で確認する。所有中なら上表の即時失敗で、約5秒の番兵 timeout は退行とする。CallingThread 化に伴う番兵待ち自体の撤去は差の一覧どおり #420 に残す。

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
| terminate / is_terminated（強） | () / bool | terminate(&self) が受理の門を閉じる。再呼び出しは同じ終了を参照 | terminate の戻りは閉門済み。実行中なら最後の返却後に is_terminated が true、実行中の run がなければ呼んだ側で回収し、従来どおり完了して戻る | 強い系が必要 |

ActorContext の sender・現在の envelope・behavior・stash と容量判定はセルが所有する。unstash_all は元の順で自分の mailbox の先頭へ戻す。通常の reply・forward はセルから sender を取り出して送る。子の生成・child・stop_children は親 key の予約表、stop_and_reply_after_termination は終了表の保留返信、監督戦略の登録と子への適用は親子の登録表を使う。終了後の返信と監督の hook はロック外で行う。

## Quint

Quint 0.32.0 で `reentrant_system.qnt` を検査した。

- (a) 使い捨てコピーで finish の条件に「未登録なら完了可」を加えた。同じ seed で invariant が違反し、生成元2の未登録の予約1件、未処理3通、closed=false のまま complete=true になった。
- (b) typecheck と3本の決定的な run が成功した。nestedDeliveryTest が enter・reserve(1)・tell・install・create・beginDelivery・endDelivery・leave、shutdownDuringAdmissionTest が reserve(2)・shutdown・未登録の close・閉鎖後の tell・finish、shutdownDuringDeliveryTest が stop と取得中の終了から最後の返却までを通す。これで step の全選択肢を少なくとも1回実行した。
- (c) 本番との対応は下表のとおり。gateClosed から complete までの間は新しい run を取れず、取得済み run は返却できる。
- (d) 外側のセル1個、名前1個、生成元2個、最大3通。rust backend、seed 0x1、最大20手×10,000本のランダム実行で invariant 違反はなかった。保存式が検査するのは総数。個々の識別子・FIFO・印の前後・restart 世代は上記プローブ試験、名前解放は Rust で「停止→同名生成→旧 key の終了通知→新しい所有者が残る」を検査する。公平性、unwind、実際の wake とメモリ順も Rust の競合試験で扱う。

| モデルの操作・条件 | 本番で対応する操作 |
|---|---|
| reserve / install / create | 名前と mailbox の受理、ActorEntry 登録、Create |
| enter / leave、beginDelivery / endDelivery | 外側の run、子の run の取得登録から返却まで |
| tell、sent = queued + received + dead | enqueue と close 時の残信回収 |
| stop / close | 個別停止要求と回収。閉門時には未登録の予約も回収 |
| shutdown / finish | 閉門、全予約の回収・全 run の返却後の一度限りの完了。owners はこの1世代の予約履歴を表し、closed で回収済みとする |

## 差の一覧と台帳

`docs/pekko-differences.md` の #392（75 行）、#384（71 行）、#430（98 行）は設計段階では open。#392 は公開操作の両経路と配送の再入、#384 は終了判定と生存中のプローブ・watch・直接配送、#430 は固定応答を外した停止後の実読と返信、それぞれの製品テストが通った変更で個別に解消を記録する。#430 の `ledger/nodes.yaml:740–765` はそれまで 7 件中 6 件移植のまま。該当ケースを通した段で7件目を数え直す。

#392 の解消には TestFsmRef の呼出側の書き込み経路も含める。Waves と TestActorRefSpec は原典ケースと Rust 試験を1対1で示せた時点で再計上し、縮小した回帰試験だけの段階では現行件数を維持する。

## 設計レビューとの対応

| 指摘 | 反映した節 |
|---|---|
| 1 | 所有と Arc の計測 |
| 2 | プローブと FSM（対象の所有者、値の鮮度、停止と印の順） |
| 3 | 終了と run の返却 |
| 4 | プローブと FSM（set_state とタイマ）、差の一覧と台帳 |
| 5 | 公開操作の契約 |
| 6 | Quint |
