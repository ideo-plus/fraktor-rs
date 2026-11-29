# 受理した参照、配送中のセル、終了完了を結ぶ設計（#392・#501）

対象は main `eff2391d92fb3e3ab60454894db04076a715a393`。本稿は次の実装候補の仕様である。公開操作ごとの引数・戻り値・weak 消滅時の扱い、親子と guardian の順序は `b304fa24e375fe2c735d41e3ce30ff62af0d67e3:docs/design/issue-392-reentrant-system.md` の「公開操作の契約」「通常終了の受理と配送」を引き継ぐ。同 SHA の reentrant_system.qnt と shutdown_runs.qnt は名前・通知順の射影、本稿の integrated_retirement.qnt は予約から解放までの射影である。失敗例の参照先は `0132d17531ed78a1b68e9751ff6631afe08074fa`。

## 受付と呼出スレッド

ActorSystem が既に強所有する共有オブジェクトの内側を、短時間ロックする親子・受付表と、手動 dispatcher への既存所有に分ける。共有オブジェクト全体を Mutex で貸さない。強い系は &self から、弱い系は公開操作冒頭の既存 upgrade から、呼び出しの末尾まで同じ共有物を借りる。run を駆動する関数はこの借用を引数に取り、その場で次の仕事を取り出す。呼出側に返すのは配送結果。任意の深さの nested run も同じ FIFO から未所有のセルを駆動でき、空なら false。

生成前に設定・名前・親系を検査し、ロック外で pending mailbox を用意する。受付ロックで Open、親の世代・停止状態、同名の占有を再確認し、親 key・名前・新世代の key・実 mailbox と未起動状態を一度に登録する。strong named と weak.try_spawn_child はこの一点を共有し、一方だけが子を得て他方は現行の名前衝突 Result を得る。閉門と競合した try 系も既存エラーで返す。予約に負けた値の破棄は unlock 後。登録直後から lookup、tell、watch、stop がこの世代を対象とする。install は key を照合し Create を一回だけ配送する。先着 stop は予約上に記録し通常受信より先に適用、未起動の fatal は factory を呼ばず残信と watcher を回収する。解放・失敗 rollback・遅着 ChildTerminated は同じ世代だけを外す。利用者の factory、pre_start、supervisor、post_stop、通知、値の Drop はどの表のロックも所有せず呼ぶ。

ActorContext<'a> は、実行者が所有する Box<ActorCell> から必要なセル内状態への排他借用と、共有操作面への &'a（Sync）を持つ。利用者 actor 本体と context 用フィールドを分割して借りる。設定・親表・監視・タイマは各表の短い同期操作だけで触る。公開 Send は構成フィールドから導出し、unsafe impl、整数アドレス、LentRegistration の TLS 経由の &mut 復元を通常配送・直接配送・全 hook ともに廃する。scope.spawn に context を移せば、元スレッドは返却までその排他借用を使えない。保存した weak は元スレッドから並行利用可能で、子生成と戦略変更も同じ親表で直列化する。weak から所有中のセルを二重取得できない。strong_count の維持や join だけに排他を頼らない。

#384 は世代付き mailbox の閉鎖と handle の世代を読む。idle な別セルの直接 receive、FSM 操作、必要な probe は呼出側がそのセルだけを借り、sender・元例外・既発行タイマの flush を含めて外側 receive が返る前に完了する。timeout の設定・解除・restart 初期化の各書込点で同世代の handle の読み元を更新する（cell に属する既存 handle を借用）。呼出側直後の観測は最新の配送済み設定、未配送分は見えない。古い世代からの返却で上書きしない。#430 は保存した weak が停止した本人のセルに触れず系の deadLetters を取得できる。#499 の自己セル同期直接再入は外側が &mut self を所有する間の既存差。別セルでの同期効果、timeout、通常停止は今回の受入条件に含む。

## FIFO の所有と実予約の返却

main の ManualExecutor.tasks は Option<VecDeque<ManualTask>>。この既存所有物に未返却件数、終了段階、回収中件数を値で置く。独立した予約表・予約用 Arc は不要。全体の完了判定もここで直列化する。FIFO 内の Run が持つのは既存の Arc<Mailbox> 一本。FIFO 外では private な Ticket<'a> が同じ Run と &'a ManualExecutor を持つ。所有権を裸で取り出せるのは dispatcher の内部だけ。actor 表から entry を外しても借用元は次の三箇所に残る。

| 境界 | 所有者と処理 |
|---|---|
| 新規予約から enqueue | mailbox の gate 内で動ける仕事、closed、scheduled を判定。勝者だけが既存 hand_over の Weak<ManualExecutor>::upgrade をここへ移し、呼び出し末尾まで保持する。失敗なら予約を作らない。mailbox → manual の順で両 gate を持ち、受付を再確認して scheduled、予約用 clone 1回、未返却 +1 を一緒に確定。以後はこの upgrade を借りた Ticket。 |
| submit / prepend | gate 下で閉鎖と受理条件を確認する。成功なら Ticket から Arc を move して push、失敗なら Ticket を戻しロック外で retire。個別 close との競合は mailbox → manual の順で直列化し、両端の挿入に同じ判定を適用。wake は所有移動後、ロック外で呼ぶ。 |
| pop / drive | 呼出側が既に持つ強い系、または weak 操作の upgrade が、内包する manual を最後まで所有。pop_front で Arc を手元の Ticket に移す。FIFO ロックを解放してから mailbox gate に入る。close が先なら取消、take が先ならセルを guard へ move。direct receive も同じセル貸出状態を使い、タスクのない貸出も別に完了条件に数える。 |
| 実行・Again | セル貸出中でも各 invoke の開始は閉門と直列化する。短い区間で「開始済み」にしてロックを外す。先着した一通だけは実行中として返却を待ち、次の通常通には再検査。返却は mailbox gate 内で open/drain なら slot、closed なら回収待ちへ move。再実行が要れば同じ Ticket を submit に渡し、他の mailbox の後ろへ置く。各通では共有物とセルを借りるだけ。 |
| unwind / キュー撤去 | 監督できる失敗は既存の監督・system flag・再スケジュールに従い、Again に同じ Ticket を使う。未捕捉 unwind は outer driver が fatal を記録。巻戻し guard は貸出終了、値の退避、必要な後続仕事の記録のみ。二重 panic の原因になる callback・再 lend を呼ばない。close が取り外した FIFO も同じ manual を借りた回収バッチに move し、各 Run を Ticket として回収する。 |
| retire / 完了 | Ticket の Arc を Option::take しロック外で drop、**その後** manual の未返却を減らす。ack のスコープガードを先に装着する。解体に利用者 Drop が混ざらないよう終了対象の mailbox 所有は既存 actor entry を世代単位で回収側へ移して保つ。個別停止でもその世代の配送物を抜き終えるまで同じ扱い。最後の manual 自体を破棄する経路では &mut self で FIFO を取り出す。外に Ticket があれば、その借用元によりこの destructor には入れない。 |

manual ロックから mailbox や受付表を逆順で取りに行かない。全閉鎖は段階を先に変更し、表を凍結してから mailbox を個別に処理する。close と take/put は同じ mailbox gate 内で slot 状態（格納中・貸出中・回収待ち）も変える。closed + 貸出中の返却は、全閉鎖前後どちらでも回収待ちへ渡し、その処理分を登録してから貸出分を減らす。全閉鎖前にセルの Drop を走らせない。モデルの ack は同じ key の次の新規予約を抽象的に待たせている。実装で世代内に複数の retire が重なれば件数の加減で扱い、旧 ack は新しい scheduled を変更しない。

## 通常終了と fatal

Open → Drain は名前・外部境界の受理を閉じる。枝ごとの停止要求を即時に記録し、貸出中のセルにも次の利用者通を選ぶ前に見えるようにする。終了中の既存参照への tell と backlog は通常の拒否・残信規約に従い、停止待ちの通常 receive は再開しない。Terminate、watch の Terminated、EventStream の UnsubscriberNotice は runtime 内部専用の enqueue で boundary の外部 post と区別する。同じスレッドから来たことを権限に使わない。post_stop の context は自分が所有する function ref を作成でき、その場の同期 handler は hook が戻るまで有効。子の post_stop と親への通知、親の post_stop、user guardian 通知、system の観測セルによる受信の順に進める。通知識別子と観測先世代を貸出 guard に結び、giveBack と Again の slot 返却点で確認してから system 枝を始める。続いて system、root の通知を済ませる。terminate は自分を含む実行中セルを待って同期ブロックしない。最後の返却が残りを駆動し、待つものがなければその場で終了する。

Open / Drain → Closing は fatal の最初の一人が獲得する。root 通知後の通常最終処理も同じ回収器に渡す。入口で生成、install、利用者・内部配送、function ref、timer、boundary、deadLetters の通常発行を論理閉鎖する。予約・pop 済みも invoke 開始時の gate を通す。閉鎖を判定する権限は既存系の受付に置く。系を強所有しない既存 endpoint は、外部参照側の局所 gate を順に閉じてから全閉鎖済みを公開する。入口通過済みの外部操作は in-flight として回収条件に残す。全 gate 閉鎖までは回収 callback を起動しない。カスタム ShardBoundary への post/close にも系側 wrapper を通し、任意コードを呼ばずに論理閉鎖できるようにする。すでに入った post の終了後、下流 close を一度実行する。close 中の再入で終了状態が読めることを試す。

外向き入口が共通の閉門点を読む配線には既存の DeadLettersShared を使う。main の Executor::dead_letter_route が各 mailbox の refused_route に捕捉する共有物を、内部の「閉門を照会できる拒否経路」にする。function ref は作成時に保持する系の deadLetters endpoint から、boundary wrapper は構築時に配線した同じ門から借りる。系自身の deadLetters は create_dead_letters がすでに捕捉する shared を借りる。通常の enqueue でも shares_queue の直通分岐を含め、共通門から短い入場許可を得て局所 gate へ入る。各通の shared の clone/upgrade は不要。名前受付との入れ子順は共通門 → 名前または mailbox → manual。Closing に入った後の旧許可の返却は処理済みか回収待ちかを確定してから行う。新規の外部入力拒否で同系 handler を起動しない。Closing 中に引き受けた拒否値の解体も退避し、Sealed 以後に進める。完了後に外から新たに持ち込まれた値は呼出側でロック外に破棄する。

閉じた世代の actor 表、未 install、残信、監視・保留返信、function refs、境界の後処理、古い FIFO を move で回収側へ引き渡す。Sealed で外向き専用の回収仕事を一個 claim し、in-flight を先に増やして unlock。内部 route に通常の tell を戻さず、元 sender/recipient の残信公開、外部 watcher 通知、payload の解体を個別の仕事として実行する。配送済み印は呼出前に付ける。再入 terminate は同じ段階を観測して戻り、再入側が同じ仕事を奪わない。別の observer が is_terminated を読む間は false。各 callback と利用者 Drop は unwind 境界を個別に張り、一つが投げても別の watcher、別の境界、残りの値を処理する。バッチを丸ごとスタック上の Vec の Drop に任せない。元の panic は最初の原因として保持し、後続仕事を退避したまま、二重 unwind せず外側で必要時に再送出する。panic payload 自身の破棄もユーザーコードを含み得るため巻戻し中に破棄しない。

panic 隔離は監督設定と独立させる。std の without_failure_catcher でも回収器の各項目に catch_unwind を使える adaptor が必要。no_std の unwind 環境で catcher がなければ RAII で未処理列と未完了印を既存所有物に残し、次の外側 drive で継続する。そこで自動継続まで保証するにはホストに捕捉境界が要る。panic=abort や callback が戻らない場合の完了は保証できない。全 gate が Sealed、全仕事・in-flight・直接貸出・実予約の未返却がゼロなら manual の短区間で Done へ一度だけ遷移する。完了通知もロック外。単なる FIFO の空、閉鎖 flag、root 通知回数から完了を推定しない。

## 実経路での合否

main の手動計数は kernel/sync/counts.rs のスレッドローカルの paths + mailbox_endpoints + boundary_endpoints + runs が arc_clones、さらに upgrades を足したものが atomic_ops。locks は別。これだけでは全型の clone/drop/weak は数えられない。台帳の ActorSystemSpec は20件中1、ActorLifeCycleSpec は7件中6、TestActorRefSpec は23件中20、TestFSMRefSpec は6件中5。今回は計上を変えない。

次の試験名と件数は二種類ある。3abc3a27d5b430ece8082cd5eef7840b8a054b92 の外部回帰は、元の7ターゲットで102成功・14失敗。6da42d8699fe3fba5e4de49f431bdcf57db38a1e の内部ラッチは別の14件である。0132d175 の内部14成功と、最後の判定の後にラッチを移した同版の12成功・2失敗は同時に成立する。過去の実走値は 392-red-report.md、392-recheck-review-report.md、392-recheck-latch-report.md、501-mailbox-foundation/report.md（いずれも ~/.orca/bots/fraktor-ng-rs/work 以下）による。

| 外部回帰14件の内訳 | 統合版に対する観測点 |
|---|---|
| actor_life_cycle_spec 1 | have_a_non_null_context_after_termination。watch 到着後に別 actor の receive と別スレッドの weak.dead_letters をラッチで重ね、その値を sender とした pong を1回確認。 |
| actor_system_send_stage1 6 | 同名予約の勝者1・衝突1、early stop 通知1。admit〜install 間 fatal で未起動、残信1、payload Drop1、外部 watch1。名前付き生成直後の FIFO 41→23 と置換世代の生存。nested run の ready 1通と empty false を別々に検査。外側 receive を保持して terminate、閉門・未完了・返却後完了を確認。 |
| test_actor_ref_spec 5 | idle な別セルの直接 receive の panic が join した呼出側に同じ値で戻る。restart 後の新世代状態を同スレッドと join 先の2件で読む。stop 前後の終了表示と停止後の取得エラー。最後に配送した設定だけが timeout に見える。 |
| test_fsm_ref_regression_test 2 | idle な別セルの set_state・タイマ開始取消を receive 内と join 先で同期実行。外側に戻った時点の状態、発行済み効果、sender を確認。 |

内部ラッチは executor_value_test::shutdown_interleavings の次の位置に対応させる。①② pop 前後、③④ take 前後、⑤⑥ put 前後、⑦⑧ frame 登録前後、⑨ install 前、⑩ Again 予約後 submit 前、⑪ payload Drop で両 peer 経路を呼ぶ、⑫ popped run を保持して Drain、⑬ receive 中の外部 boundary post 拒否、⑭旧世代 ChildTerminated。各ラッチで別スレッドの close を確定し、解放後の invoke 数、slot、残信、予約数、完了遷移数を記録する。⑦⑧は frame 登録と invoke 許可を別に扱い、許可前なら受信0。⑫は Terminate 優先、post_stop 1、残る通常通の受信0。さらに③⑤の旧「最後の is_closed 後」の2入力を残す。新実装では gate の直前で close を先着させ、取得取消・閉 slot へ返却なしを確認し、gate 保持中に相手の close 完了を join しない。逆順は取得/返却が確定してから close させ、セルの行先を照合する。

| 追加の境界試験 | 観測と棄却条件 |
|---|---|
| scope に渡した公開 ActorContext | 外部クレートで ActorContext<'static>: Send を型検査。TestActorRef の receive 内で scope に context を移し子側 ctx.actor_of、元側は保存した weak.register_supervisor_strategy。barrier の両側から進め、双方が完了し一貫した親と戦略を観測。全 callback 経路を Miri でも確認し、整数ポインタ・TLS 回復がないことをコード照合する。旧版の UB 候補は実行しない。 |
| pre_start と名前表 | audit_hook_name_reentry を期限付き別プロセスで実行し、pre_start → weak.try_spawn_child の直前・戻り・子の Create を記録。0132 は直前で停止。無効設定の後の同名再生成、stop と install の逆順も通す。 |
| timeout | audit-main.patch の direct_receive_updates_timeout_immediately を使い、TestActorRef::receive(41) 直後に probe 配送を追加せず Finite(41s)。解除と restart 後の Undefined も検査。main は41秒、0132 は Undefined。 |
| 正常終了 | system_termination_test 全20件と actor_life_cycle_spec 全7件。貸出中 terminate → 二通目 tell → 返却で post_stop が1、二通目の invoke は0。post_stop が作る function ref の同期実行と hook 帰還後の閉鎖、実 EventStream の UnsubscriberNotice による購読解除、user の通知を観測したセルの返却前に system 枝の hook が開始しないことを個別に記録。 |
| fatal と callback panic | 実外部 function ref の Terminated handler で weak.is_actor_terminated・terminate・try_spawn_child・閉じた peer への tell を同期実行。閉鎖、拒否、追加 handler 0、全体未完了を確認。handler、payload Drop、ShardBoundary.close、dead letter 購読者を別ケースで意図的に panic させる。もう一人の watcher、残りの boundary.close、値の解体は各一回。最後の実 Arc drop 前後と callback 帰還前後で停止し、最後に内部 Done 遷移1・root 通知数は別集計。0132 の audit_fatal_external_reentry は already borrowed。 |
| 実 FIFO と完了 | 異なる2 mailbox を予約、先頭 pop → Again → 次が後者であることを確認。新規 reserve〜submit、pop〜take、Again〜submit の各区間に fatal。submit/prepend 拒否、close の取り外し、wake panic と invoke unwind のいずれでも予約の実 drop が新規取得数と一致。直接 receive のみを保持した場合にも未完了を確認する。 |

## 小さな検証の記録

Quint 0.32.0 の typescript backend で今回の2モデルを typecheck、test、run した。共有メモリ上の同期点を手として表した。integrated_hook は親一つ、同名の世代、hook 中の予約、所有スレッドの移動、timeout の書込を表し5場面成功。integrated_retirement は2個の mailbox、FIFO、機械的閉鎖、解放前後、2件の callback を表し6場面成功。seed 0x1 で各1,000本、最大40手・45手の順に invariant 違反0。b304fa24 の名前・終了モデルも同 backend の test を再実行し3件・11件成功。通知順は旧モデルの normalTest と観測セル返却3場面で照合した。

| 一時コピーで落とした案 | 実行結果 |
|---|---|
| hook が名前ロックを持つ、または timeout 書込が handle に反映されない | hookTest、timeoutTest がそれぞれ失敗 |
| 閉鎖後の give が無条件に slot に戻す | closedReturnTest ほか3件失敗 |
| finish が outstanding を見ない、または active を見ない | earlyFinishTest、activeFinishTest がそれぞれ失敗 |

再実行は上記二つの .qnt に対して quint typecheck、quint test --backend=typescript、quint run --backend=typescript --invariant=invariant --seed=0x1 --max-samples=1000 と各 max-steps を指定する。変異は beginHook で locked=true、write の handleTimeout 更新を除去、give の slot を常に slot、finish の outstanding==0 または not(active) をそれぞれ単独で除去したもの。

別の一時 Rust 試作では Manual が Mutex<Option<VecDeque<Arc<u8>>>> と件数を持ち、Ticket は &Manual と Option<Arc<u8>> を持った。submit 成功時は take して FIFO に push、pop 時は呼出側の &Manual で包み直す。2件を積み、1件目を Again に回すと2件目を先に取得できた。2件目の実行を panic で巻き戻し、1件目の再 submit を閉鎖 FIFO に拒否させると、未返却0、両 Arc の strong_count は各1に戻った。借用を FIFO 自身に格納する案では既存 manual が自身を借りる構造になる。採用案では永続 FIFO は所有値だけを格納する。これは標準 VecDeque での所有移動の観測であり、実際の ManualTask への接続は次の実装で検証する。

501 の既存独立試作4件も slot と二段階の閉鎖を支持する。いずれの試作も Rust 内部の全 hook、no_std、負荷、公平性、弱参照切断、無限の再入を検証していない。Quint の callback の panic は claim 済みの一件だけが unwind して settle する抽象遷移であり、catcher の実装検査は上表に残る。

## 機能確認後の計測

0132 の既報の生存数は mailbox/予約台帳/executor 強/executor 弱の順で idle 7/1/1/2、予約後 8/2/1/2、各 run 取得中 8/2/2/3。固定瞬間の生存数は区間内で相殺する clone/drop を捉えない。統合版では reserve、submit/拒否、pop、take、context 作成と各 invoke、Again、unwind、最終 drop/ack を型・呼出箇所別に計数する。strong clone/upgrade/drop と weak clone/downgrade/drop を区別し、各参加スレッドの差分を合計。新規予約 S に mailbox clone/drop 各 S、Again は move、配送用の台帳・executor の強参照追加0。同じ run に1通と複数通を先に入れ、test-support の handle 読み、context.system() の weak 操作を含め main との差の傾きが0であることを検査する。所有数の観測に Weak::upgrade は使わない。

速度は別実行。release/test-support の同一機材で S1 外から連送、S2 自己送信 run_until_idle、S3 自己送信 weak.run_one、S4 二者返信を各20万通×7の中央値で比較する。main と機能確認済み SHA の A/B/B/A/A/B/B/A、CONTROL 差5%超の対は除外、4対未満は再測定。今回の設計に速度・実 Arc の合格値は付けていない。
