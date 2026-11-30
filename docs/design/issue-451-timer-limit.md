# #451　システムの tick で受信・FSM タイマの予約上限を決める

対象は main `bf10297f898268bb2f68f97a158f8404e79cfd51` と Apache Pekko v2.0.0（`9fbd2283b1cf701c90a1223bf621942c191db61f`）。受信期限にも予約上限を適用する（#371）。通常の FSM と TestFsmRef を含む各入口で設定から上限と診断全文を求める（#388・#389）。受理したタイマには呼び手が指定した長さを渡し、配達精度は現行どおりとする。#450 が扱う索引への開始・取消の反映時点はこの設計の前提にしない。

## 1. 公開設定と数値の契約

actor kernel にシステム単位の `SchedulerSettings` を1型設け、既存の `Setup` を実装する。利用例を示す。

```rust
let timers = SchedulerSettings::try_from_millis(20)?;
let setup = ActorSystemSetup::empty().with_setup(timers);
let system = ActorSystem::with_setup("example", boundary, setup);
```

設定の引数は有効な tick の整数ミリ秒（`u64`）。Pekko の既定の検証有効時に合わせ、下限は Windows で10、その他で1とする。上限は Scala の有限期間を nanoseconds の Long で表せる最大の整数ミリ秒 9,223,372,036,854。境界は両方とも含む。範囲外は設定の生成時に既存の `ConfigurationException` を `Err` で返し、メッセージに入力値、単位、有効範囲を含める。フィールドを非公開にして不正な設定でシステムを開始できないようにする。小数や単位の文字列を読む設定パーサー、Pekko の検証失敗時に下限へ補正するオプションはこの API の対象外。整数入力と失敗位置は Rust 側の設計判断である。[Pekko の設定と検証](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala#L57-L84)

`ActorSystem::with_setup` はシステムを公開する前に設定を一度解決する。無指定、`Default`、既存コンストラクタはすべて10 ms。同型を二度渡した場合は既存の Setup の置換規則に従う。生成後の値は不変で、同一システムの executor、FSM の各インスタンス・view、同期テスト参照で共有する。別システム、時計の epoch、`set_clock`、testkit の time factor からは独立する。公開済みの `FSM_TIMER_MAX_DELAY` は今までと同じ `Duration::from_millis(21_474_836_470)` を返す。rustdoc に「既定 tick での上限」と明記し、実行時の比較を設定値に移す。[既存の Setup 適用箇所](../../crates/fraktor-actor/src/kernel/actor_system/actor_system_value.rs)

**丸めと診断。** T を有効な tick の ns、M を 2,147,483,647、L を T × M、d を指定した期間の ns とする。正の d は T の整数倍へ切り上げて R とする。原典の FiniteDuration 域内でこの切り上げが Long.MaxValue を越えると、Pekko の `roundUp` は d 自身を返すため、その場合は R = d とする。Scala の域外の Rust Duration には数学的な切り上げを適用する。整数商 R / T が M を**超えた**ときに拒否する。積、商、秒表示は u128 で求める。L や R が Rust の Duration 域を越える場合も値を Duration に戻す必要はない。ゼロの単発と周期ゼロの既存検査は各入口で区別する。[丸め](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala#L93-L97)・[最大 tick 数と例外文](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala#L222-L253)

予約時のエラーには整数秒 A = floor(R / 10⁹)、B = floor(L / 10⁹) − 1 を使う。1秒の控除は表示だけにかかる。名前、状態名などの前置きは付けない。受理時の期限計算、受信メッセージに載せる元の期間、繰り返しの間隔には d を使う。

```text
Task scheduled with [A] seconds delay, which is too far in future, maximum delay is [B] seconds
```

## 2. 受信設定から予約まで

**観測した順序。** Pekko の setter は設定と版を記録し、`ActorCell.invoke` の finally で最終設定に対して再予約する。通常の tell で上限を超えても setter の次の行は実行された。上限だけなら同じ actor は後続の問い合わせに答え、監督者は失敗を受け取らなかった。通常 dispatcher では実行スレッド境界、CallingThreadDispatcher ではログに上限例外が出た。ハンドラも例外を投げた場合、監督者は元の原因を1件受け、上限は別に実行境界へ出た。preStart 後の失敗は ActorInitializationException、postRestart 後は PostRestartException の cause が上限例外だった。TestActorRef.receive はセルの invoke を通らず再予約しない。これらは v2.0.0 の配布 jar で行った独立照合の結果である。[ActorCell の通常受信](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala#L568-L585)・[起動](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala#L661-L700)・[再起動](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala#L277-L302)

**Rust の実装契約。** `ActorContext::set_receive_timeout` の公開型と既存の有限設定の単調時計要件を保つ。setter で長さを検査せず、予約も取消もしない。現在ある task のまま設定と version を更新する。`Executor::check_receive_timeout` から呼ぶ `ReceiveTimeoutState::check` が実予約に入る分岐だけで共有計算を使い、結果を私有の `Result` として返す。エラー値に診断を確定するのに必要な数値を持たせ、成功時の文字列生成を避ける。

| 最終設定と task | 状態・索引の更新 |
|---|---|
| Undefined / Infinite | 従来どおり取消。有限ゼロは既存の即送信経路を通り、期限索引を作らない。既にメールボックスへ送った通知は残す。 |
| 正の有限で再予約不要 | 変更のない非影響メッセージで task が非 Empty なら何もしない。 |
| 正の有限で再予約が必要 | 旧予約を取り消して判定する。合法なら元の d が作る deadline を正逆索引へ登録する。合法でも now.checked_add(d) が失敗すれば従来どおり未予約。 |
| 上限超過 | 旧 deadline を task と正逆索引（receive_timeout_index、receive_timeout_indexed）から除去し、新規行ゼロで失敗値を返す。索引同期は Err の場合も実行し、早期の `?` で飛ばさない。外への報告・期限走査より先に完了する。 |

原典の `data.task = scheduleOnce(...)` は右辺が投げると代入されず、直後の version 加算にも到達しない。旧 handle を持っていたら「取消済みだが非 Empty」を Rust の私有 task 状態で表す。索引はなく、変更のない非影響メッセージでは再試行しない。元から Empty なら Empty のままで、その次の非影響メッセージでも予約を試す。影響するメッセージでの事前取消、再設定による版の更新、既に送った通知は既存の規則に従う。失敗した設定値は getter `ActorContext::receive_timeout()` で読み返せる。時計の入れ替えで取消済みの行を再生しない。[原典の task と version](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/scala/org/apache/pekko/actor/dungeon/ReceiveTimeout.scala#L39-L102)・[Rust の task](../../crates/fraktor-actor/src/kernel/actor/receive_timeout_state.rs)

### 失敗を届ける相手と処理の順序

| 場所 | 予約失敗だけの場合 | 同時に別の失敗がある場合 |
|---|---|---|
| 通常・自動受信の after | 送信者に返信せず、監督にも Failed を送らない。既存の Error を event stream と設定済み sink に各1回発行する。Error の本文を共通の上限全文にして actor のパスを source に持たせる。actor は応答を続ける。 | ハンドラの RunOutcome::Failed の原因・sender・型を従来の監督経路に渡す。上限は別の Error 1件。元の例外を上限で置換せず、上限で2件目の監督判断も起こさない。Kill・既に確定した停止の扱いも維持する。 |
| 起動・起動のやり直し | 新 behavior と一時 stack を保留して pre_start を実行し、実予約成功後にだけ behavior・stack を採用して mark_started。上限時は一時 behavior・stack と受信設定・索引を片付け、元のセルに失敗開始を記録し、既存の Initialization / ActorInitializationException 経路へ。根本原因の本文に上限全文を保持する。 | factory / pre_start が失敗したら再予約には到達しない。元の初期化失敗だけを扱う。合法な再試行に一時的な become や予約を持ち越さない。 |
| 再起動 | 新 behavior の post_restart が返った後に再予約し、成功時だけ新 stack と behavior を確定し、note_restart、生存子への Recreate に進む。上限なら旧行を除去し、新 stack・新 behavior を採用せず、既存の再起動失敗の Error、同フレームのタイマの後始末、停止へ進む。 | factory / post_restart 自体の失敗では再予約せず、その失敗が今回の理由になる。最初の再起動原因は以前の監督判断の理由として残る。Pekko は今回の原因を PostRestartException に包みもう一度監督へ渡す。Rust の既存経路との差は #301 の対象。 |

通常 `cell.receive` はセル自身の stack を借りる。呼び出しが戻ったら `exit_frame` を済ませ、ハンドラ結果と予約結果を別々に保持する。5箇所の `receive_timeout_after`（通常受信、テストの ActorControl、Kill、PoisonPill、処理対象がなくなった termination 通知）すべてで同じ診断規則を使う。direct receive 自体には after を追加しない。フック中の既存 catcher なしのユーザー panic の契約は今回の scheduler 検査のために変えない。

**起動成功を公開する位置。** 現行は ActorCell::create が ActorHandle::mark_started を、Fsm::pre_start が別に FsmHandle::mark_started を呼ぶ。TestFsmRef::start は後者を待つ。FSM フックだけを完了させて外側の起動を失敗させた独立試験では、停止後も FsmHandle の started が true のままで、FSM 期限の正逆両索引にも行が残った。受信期限が最後に失敗するケースでも同じ箇所を通る。[セル](../../crates/fraktor-actor/src/kernel/executor/actor_cell.rs)・[FSM フック](../../crates/fraktor-actor/src/kernel/actor/fsm.rs)・[起動待ち](../../crates/fraktor-testkit/src/test_fsm_ref/test_fsm_ref_value.rs)

初回・再試行・再起動の開始時に actor のキーと予約通番を控える。フック中の FSM の開始通知と test handle の名前付き・状態タイマの記録はその試行に保留する。フックとその試行の全予約（初期遷移の名前付き・状態タイマ、最後の受信再予約）が成功して初めて、セルの behavior と stack、予約記録を確定する。初回とその再試行では ActorHandle と FsmHandle の開始をこの時点で通知する。再起動では同じ成功点で ActorHandle::note_restart を呼ぶ。FsmHandle の started は以前に成功したインスタンスがあれば true のまま、新しい試行だけで false を true にしない。

失敗時は受信索引の整理に続き、その actor が試行開始後に作った FSM 行を削除する。既存の `drop_fsm_timers_scheduled_after` と `remove_fsm_timer` が扱う `fsm_timers`、`fsm_timer_index`、追加状態期限のスロットを含む。試行中の test handle の予約記録・active 表示も破棄する。初回失敗なら両開始印は false、名前付き・状態予約ともゼロ。以前の成功記録や他 actor の行まで一律に消さない。停止済みのインスタンスの post_stop に後始末を任せると、初期化失敗・再起動失敗でこの条件を満たせない。

**失敗を確定してから次の処理へ進む。** 予約超過は内部の失敗値で返す。セルを貸出中に unwind すると、RunGuard がセルを戻しても in_run のまま executor が fatal になり得る。次の順序で同じ実行中に決着させる。

1. stack と予約を上記の規則で確定または破棄し、フレームを抜ける。通常ハンドラの元の失敗と予約結果は別々に退避する。発生した箇所からセルの所有者まで、残りのキューと今回の失敗を返す。
2. セルを一度だけスロットに復元する。対象を通常処理に再公開する前に、この失敗に限った処理を直ちに適用する。通常受信なら上表の監督判断・Error、起動なら Initialization、再起動なら既存の失敗処理を実行する。既に決着した停止は二度実行せず、閉じたスロットにセルを戻さない。
3. その後に限り、残ったシステムメッセージ、次回 run の reserve・再 dispatch、`fire_due_timers` / `finish_run` に進める。通常キューの取り出しもこの境界を越えない。直後に自停止する場合も、当該試行の予約と成功印が一瞬だけ見える状態を作らない。

`Next::Yield` はこの順序を保証しない。`Mailbox::process_mailbox` は Yield を見る前にシステムキューを処理し、`process_all_system_messages` は先にフラグを下ろす。`Executor::system_invoke` には stash から戻したメッセージを先頭に積む局所 VecDeque もある。失敗はこれらのループから明示的に返し、後続を pop しない。局所キューの未処理分を mailbox の残りより先に元の順で保全する。失敗を起こしたメッセージの処理前の stash 状態も保持し、失敗処理で状態が下がれば、従来の規則どおり解放した stash を残件に前置する。キューに残件があればフラグを立て直す。失敗処理後の suspend / stop 状態で残件を再判定する。実行権を返してから別の run に失敗処理を積むと、再 dispatch や期限走査が先行する。[Mailbox の両ループ](../../crates/fraktor-actor/src/kernel/dispatch/mailbox.rs)・[run の返却と再予約](../../crates/fraktor-actor/src/kernel/dispatch/mailbox_run.rs)・[Executor の局所キュー](../../crates/fraktor-actor/src/kernel/executor/executor_value.rs)

`receive_directly` は MailboxRun を介さずセルを借り、未起動なら `handle_create` も呼ぶ。この経路では同じ貸出中に復元・初期化失敗を決着させて呼び手に返す。失敗したインスタンスに直接メッセージを渡したり、CallingThread のシステムキューや finish_run を先に進めたりしない。起動済みセルを直接 receive するだけなら従来どおり受信再予約はない。

## 3. FSM と同期テスト参照

通常の状態関数・遷移フックが使う FsmView に、所属システムの設定を渡す。状態期限にも同じ判定を使う。単発と正の周期の名前付きタイマ（single / fixed-delay / fixed-rate）が上限判定に進むときは、同名の旧予約を取り消す。成功後に新しい表の行を登記する。超過時は新しい予約を作らず、同名が既存なら旧表の行は残って active、未登録なら inactive。失敗前に未発火だった旧タイマも発火しない。周期ゼロの fixed-delay / fixed-rate は既存の事前検査で拒否する。FsmView は置換前、TestFsmRef は停止済み判定の後、先行キューを駆動して actor に開始を渡す前に拒否する。上限超過時の取消保証はこの入力には適用しない。上限超過には取消を記録する現在の経路を使い、索引への反映時刻を変更する前提を置かない。[原典の同名置換](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/scala/org/apache/pekko/actor/FSM.scala#L596-L605)

状態期限は遷移先が存在し、reply・遷移フック・通知・currentState の更新が済んでから選ぶ。明示の無期限および明示の i64::MAX ns は予約を作らず、既定期限も引かない。省略時は更新済みの遷移先の登録値を使う。登録値の i64::MAX ns と、名前付き・有限受信期限として指定した同じ値には通常の上限判定を行う。登録しただけでは予約しない。[原典の期限選択](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/scala/org/apache/pekko/actor/FSM.scala#L886-L913)

TestFsmRef は全コンストラクタが合流する `start` で、actor に渡した同じシステムから不変設定を取得する。設定型に属する共通の判定・文生成を test-support の crate 境界からも呼べるようにし、10 ms 定数と文のコピーを取り除く。既存の doc-hidden な前置き付き文生成関数を互換用に残す場合も、実際の予約診断は新しい共通計算を使う。同期 set_state の actor 側では呼び出し専用 reply の `Processed(Some(d))`、呼び手側では `Ok(Some(d))` の変換位置を保つ。これなら公開済みの test-support の返値と、直接・キュー経由の既存制御契約を変えずに済む。

先行キュー処理 → 遷移 → 期限の選択 → actor 側の結果 → 呼び手の診断の順。同期状態変更で超過または明示番兵を選ぶと、新規予約はゼロ、以前の状態期限は残る。同期呼び出しの優先順は、直接処理の失敗、今回の追加予約そのものの失敗、対象自身の停止、処理済みの上限結果。名前付きの上限超過も actor 側で旧予約を取り消した後に呼び手が同じ設定で診断する。[同期状態変更の既存契約](issue-375-sync-state-timeout.md)・[Pekko の TestFSMRef](https://github.com/apache/pekko/blob/v2.0.0/testkit/src/main/scala/org/apache/pekko/testkit/TestFSMRef.scala#L66-L90)

## 4. 固定試験条件

両設定で厳密な境界と例外の**全文**を照合する。実装の formatter を期待値生成に使わない。各行で L − 1 ns と L は受理、L + 1 ns と L + T は拒否。L + 1 ns の全文は次の通り。

| tick | L（ms） | L + 1 ns の全文 |
|---|---:|---|
| 10 ms | 21,474,836,470 | `Task scheduled with [21474836] seconds delay, which is too far in future, maximum delay is [21474835] seconds` |
| 20 ms | 42,949,672,940 | `Task scheduled with [42949672] seconds delay, which is too far in future, maximum delay is [42949671] seconds` |

| ケース | 期待する観測 |
|---|---|
| 設定の省略・同型 Setup・システム間の分離 | 無指定、Default、既存の標準コンストラクタは10 ms。同型を 10 → 20 ms の順に入れた系は20 ms、逆順の系は10 ms。両系を同時に持ち、21,474,836,470 ms + 1 ns の予約が前者で成功、後者で失敗する。時計を交換しても同じ。公開定数は既定値のまま。 |
| 設定生成時の検証 | Windows は 1・9 ms を拒否、10 ms を受理。他のプラットフォームは 0 ms を拒否、1 ms を受理。どちらも 9,223,372,036,854 ms を受理し、その値 + 1 ms と u64::MAX は ConfigurationException。失敗時にはシステムを作成せず、診断の入力・単位・有効範囲を検査する。 |
| 秒の切り上げと巨大値 | 10 ms で 21,474,837 s − 1 ns → 要求秒 21474837、20 ms で 42,949,673 s − 1 ns → 42949673。Long.MaxValue ns は両設定で要求秒 9223372036。Duration::MAX は両設定で 18446744073709551616。上限秒は表の各値。巨大な合法 tick で L が Duration 域を越えても中間演算があふれない。 |
| T = 4294 ms | (i64::MAX − 1) ns と i64::MAX ns を有限予約に使うと、切り上げが Long を越えて R = d。節1の全文の (A, B) は (9223372036, 9221294779)。i64::MAX ns + 1 ns は Rust 専用域で切り上げ、(9223372037, 9221294779) で拒否。明示状態番兵は数値検査前に予約を省く。 |
| T = 4295 ms | i64::MAX ns を明示した状態期限は無予約。同じ値を登録既定値・名前付き・有限受信期限にすると合法で予約される。i64::MAX ns の前後 1 ns も有限予約で受理。L = 9,223,442,263,865,000,000 ns は受理、L + 1 ns は Rust 専用域で (9223442268, 9223442262) の全文で拒否。 |
| 最大の合法 tick | T = 9,223,372,036,854 ms で L > Duration::MAX。手動時計の原点で Duration::MAX が上限検査に通ることを確かめる。受理後の絶対時刻加算は別に検査する。Pekko の最大設定では実時計の終了処理が次 tick を待つため、常設の境界試験は数値計算と制御時計で行う。 |
| 予約する全入口 | 有限の受信期限、通常 FSM と TestFsmRef の名前付き3種・明示状態期限・遷移先既定期限で境界を横断する。d がゼロの単発、周期ゼロの既存失敗、Undefined・Infinite・明示番兵と登録番兵は別に検査する。 |
| 同一ハンドラ内の上書き | 超過→合法・ゼロ・Undefined・Infinite は最後の設定だけが有効。合法→超過では setter 後の処理が済み、実予約で失敗する。直接 receive だけでは再予約しない。 |
| 受信の再試行と回復 | 旧短期限つきの非影響メッセージで超過へ変更。両索引なし、旧新の配達ゼロ、未変更の非影響メッセージで診断の追加ゼロ。元から Empty の対照では再試行。合法な値に再設定すると発火する。既に届いた通知は取り消さない。 |
| 通常受信の複合失敗 | 元 panic + 上限で、監督者に元原因1件、実行境界に上限 Error 1件。上限単独では監督0件。actor が設定した become、別 actor の応答、後続キューが失われない。 |
| 起動と再起動 | pre_start が正常に戻り上限で失敗すると初期化失敗。再試行時に一時 stack を引き継がず、合法な試行だけが開始済み。post_restart の超過では再起動成功加算・生存子への再起動ゼロ、旧受信期限が発火しない。各フック自身の panic と超過設定の組合せでは元原因だけ。 |
| FSM の起動試行の巻き戻し | 初期遷移で合法な名前付き・状態期限を張り、最後の受信予約で失敗させる。監督判断前と停止後の両方で ActorHandle と FsmHandle の新規 started は false、試行分の FSM 正逆索引・test handle の名前付きと状態予約はゼロ。時計を進めても未配達。合法な再試行でだけ両方 started、TestFsmRef が生成成功する。 |
| システム FIFO・自停止 | 初期化失敗と再起動失敗のそれぞれで、同じフックが自身へ停止を要求する場合と、後続の Suspend / Resume などを積む場合を試す。stash 復帰分・mailbox の残件、期限到達済みの対照タイマを用意する。復元と当該失敗処理が各1回済んだ後に、残件が元の FIFO で現状態に応じ処理され、次の run と期限走査が進む。自停止で失敗通知が消えず、二重停止・閉じたセルの復活・残件の重複や欠落も起きない。 |
| 直接起動 | 未起動のセルを直接 receive で借り、起動フック後の再予約を失敗させる。次の drive を呼ぶ前に、今回の貸出で初期化失敗が確定し直接 receive は失敗を返す。渡したメッセージの処理は0回、失敗試行の予約は0件。生存セルのスロットは復元済み、停止済みなら取り除かれている。 |
| 同期遷移と同名タイマ | 呼び手は遷移先と新 data・返信・通知を観測でき、失敗した新状態期限は未予約。旧状態期限を用意した場合は旧期限が生きる。先行メッセージ・未登録先・フック失敗・自身の停止がある場合も既存の優先順。同名の成功は新 payload だけ、上限超過の失敗は active だが旧新とも未配達。cancel 後の再登録も通る。 |
| 同期遷移の複合失敗 | 遷移フックの元 panic と自停止が競合したら元 panic。自停止と処理済みの期限超過なら停止診断。遷移先の合法な既定期限の実予約が時計なしで失敗し、同じフレームが自停止したら予約失敗。子だけを停止した場合は set_state の呼び手に期限超過の全文が返る。 |
| 手動時計・実時計と絶対時刻の加算 | 長期の予約は手動時計を進め、期限の 1 ns 前に配達ゼロ、期限ちょうどに1件を確認する。実時計は標準 ChannelBoundary で予約時の成否・全文を検査し、短い対照だけを発火まで観測する。d が合法でも now + d があふれれば未予約で上限 Error はない。 |

従来の `receive_timeout_property_test::edge_durations_do_not_panic` は巨大 d を受理して配達する期待も持つ。更新時は「最終 d が上限超過なら失敗」「合法な d で絶対時刻だけがあふれれば未予約」「合法な 1 ns は元の期限で発火」を独立に残す。モデルの期限は元の d、診断の境界は設定の T から求める。FSM と testkit の接頭辞を含む既存の全文期待も更新する。

## 5. 観測済みの差と追跡先

**配達精度の差を実測した。** 10 ms tick の v2.0.0 LightArrayRevolverScheduler で時計と待機だけを制御し、時刻0で 1 ns の単発予約を投入した。時刻0で wheel に取り込み、1 ns と 9,999,999 ns では発火せず、10,000,000 ns で発火した。Rust の受信期限の既存試験は 1 ns の経過で配達する。これは同じ受理結果でも指定から配達までの時間が異なる例である。wheel の位相やスレッドの遅延もあるため、実時計で常にちょうど 10 ms とする試験は置かない。[wheel の予約と駆動](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala#L282-L356)・[Rust の受信期限試験](../../crates/fraktor-actor/tests/receive_timeout_property_test.rs)

受理済み期限の配達精度は #526 で追跡する。再起動失敗を再度監督へ渡す差は既存の #301 に属する。[配達精度 #526](https://github.com/j5ik2o/fraktor-ng-rs/issues/526)・[再起動失敗 #301](https://github.com/j5ik2o/fraktor-ng-rs/issues/301)・[差一覧](../pekko-differences.md)

**周期ゼロの同名置換（別件）。** Pekko 2.0.0 の TestFSMRef で、同名の旧単発タイマを開始し、fixed-delay と fixed-rate のそれぞれを周期ゼロで指定した。どちらも checkPeriod の例外となり、名前は active のまま、旧メッセージは届かなかった。現行 Rust は両入口で置換前に拒否するので、既存名の旧予約は生きている。#451 ではこの挙動を維持する。原典との整合は既存の #376 で追跡する。[周期ゼロの取消順 #376](https://github.com/j5ik2o/fraktor-ng-rs/issues/376)

**独立レビューの実行結果。** 指定 SHA の一時コピーで同期回帰52件が成功した。FSM フック直後に外側の初期化を失敗させた一時 Rust 試験1件で、開始印と索引の残留を再現した。Pekko 実測は10/20 ms の名前付き3種・同期状態の境界に加え、4294/4295 ms と最大設定での Long.MaxValue ns を含む。最大設定では生成と予約受理を確認した後、終了待ちが5秒でタイムアウトした。最大設定での終了成功は未確認。

**確認範囲。** 指定 main の Rust 既存82件・一時試験2件と、Pekko の10/20 msの実測は修正前の根拠である。独立照合で通常受信・起動・再起動の通知先と複合失敗の順序を確認した。上記の Rust 公開設定、run の失敗値の運搬、復元後の Error 発行は設計であり、実装時に第4節の試験で確認する。プラットフォーム別下限は原典のソースと照合した。Windows 実機での挙動は未計測。
