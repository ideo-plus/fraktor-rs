# TestFsmRef::set_state で状態タイマを引き継ぐ（#370・#375）

## 1. 今の形

基点は #474 を含む main の `f26e9f6`。以下の Rust の行番号はこの版を指す。

- `test_fsm_ref_value.rs:283–300,375–386` の `TestFsmRef::set_state` は番兵まで処理してから呼び手で `receive_directly` を実行する。戻った後に明示値の上限を調べる。
- `fsm.rs:673–705` の `FsmControl::SetState` は最初に `cancel_state_timer_with_context` を呼び、予約と active 表示を消して世代を進める。遷移後は明示した有限期限だけを張る。通常の `apply_next` は同ファイル 430–441 行で遷移後の状態から既定値も選ぶ。
- `executor_value.rs:1195–1208,1249–1255,1270–1297` は同じ actor の状態タイマを一つの `FsmTimerSlot::State` に登録する。冒頭の取消を外しても、次の有限期限の挿入が古い行と期限索引を消す。

## 2. Apache Pekko v2.0.0 の約束

`TestFSMRef.scala:66–72` は現在の名前・データと省略値 `Option(null)` を使って `applyState` を直接呼ぶ。`FSM.scala:874–899` は有効な遷移なら通知を済ませて `currentState` を更新する。通常受信時の取消・世代更新（822–832, 846–853 行）をこの呼出しは通らない。

同 901–912 行では明示の有限期限を優先し、省略時は遷移先の `stateTimeouts` を引く。明示の `SomeMaxFiniteDuration` または既定値なしなら代入しない。予約に成功して初めて `timeoutFuture` が新しい参照を指す。古い予約はそのまま発火し、818–821 行の世代検査を通れば、その時点の状態に届く。新しい予約の失敗時にも古い参照は残る。存在しない状態への遷移では 887–888, 933–940 行の終了処理が、停止理由を初めて記録するときに名前付きタイマをすべて消し、最新の状態予約だけを取り消す。状態名・データ・active は保つ。停止理由を記録済みなら終了処理を省き、成功した遷移で理由を消す。

`TestFSMRefSpec.scala:25–34,41–50` は名前だけ、データだけを指定した直後の値と、明示した 100 ms で状態 2・データ "timeout" に移ることを確認する。旧期限と新期限の共存、省略時の既定期限については上の実装が根拠となる。

## 3. 直したあとの形

1. `FsmControl::SetState` の先頭の取消を外す。#390 の番兵、同期呼出し、`TimerFlushGuard` を介した `make_transition`、正常時の `flush_timer_ops_result` と unwind 時の flush を保つ。遷移が失敗した場合は従来の `terminate` を通す。
2. `Fsm::apply_next` の期限選択を共有する。明示値は `FsmTimeout::After` に写し、省略時だけ遷移後の `current` から `state_timeouts` を引く。明示の最大ナノ秒値は予約を増やさない。既定値に同じ数値がある場合は原典の 911 行から直接スケジューラに渡るため上限検査の対象になる。
3. 成功した遷移の flush 後、選択した期限が範囲内なら `arm_state_timer_with_context` を呼ぶ。同関数（`fsm_timer_flush.rs:166–177`）は予約成功後にハンドルを更新する。上限超過時は予約せず、`FsmControl::SetState` に呼び手と共有する結果欄（例 `Arc<Mutex<Option<Duration>>>`）を持たせて超過値を返す。`TestFsmRef::set_state` は `run_on_caller` の正常復帰後にその値で既存の panic を起こす。明示値だけを見て状態関数を再判定するコードを置き換える。遷移後の snapshot を読め、actor の失敗処理を起動せず、遷移ハンドラや flush の失敗が優先する。
4. `FsmTimerSlot::State` に予約ごとの識別子を持たせ、`fsm_timers` と `fsm_timer_index` に同一世代の複数行を保持する。executor には actor ごとの最新の状態予約 ID を持たせ、`cancel_fsm_state_timer` はその行だけを取り消す。期限ゼロの即時投入でも最新参照を更新し、以前の行を取消対象に戻さない。発火・削除時に最新 ID と一致する場合だけ対応を外す。actor の停止では、原典の postStop からの terminate（FSM.scala:924–940）に従って最新の状態予約だけを取り消す。古い予約は停止後も期限まで保持し、予約時の自己参照を送り手・宛先にした印を dead letters へ配送する（Scheduler.scala:355–359）。全行を回収するのはシステムを破棄するときである。通常受信では従来どおり世代を進めるので、残った旧予約や配送済みの印は `fsm.rs:883–895` で棄却できる。発火だけで `is_state_timer_active` を下げない。

## 4. 申し送り

**テストの書き手へ。** DS41F の一時試験では次の最初の 2 件が現在の active の検査で失敗し、明示 100 ms の対照は通った。各試験で制御時計を期限直前と期限まで進め、回数と遷移先も観測する。

| 入力 | 期待 |
|---|---|
| 状態 1 に 100 ms を張り、既定なしの 2 へ None で移る | 直後は active。100 ms に状態 2 で一度受けて 3 へ移る |
| 旧予約なし。既定 100 ms の 2 へ None で移る | 同じく active、100 ms に一度受けて 3 へ移る |
| 旧期限 50 ms、次の明示期限 200 ms。受け手は既定なしで stay | 50 ms に 1 回、200 ms に累計 2 回。間に通常メッセージを入れた場合は後者が届かない |
| 同じ 2 予約を張り、50 ms より前に通常メッセージを受ける | 200 ms を過ぎても受理は 0 回。通常受信で最新予約を取り消し、50 ms に届く旧印は世代で捨てる |
| 同じ 2 予約を張り、50 ms より前に actor の停止を確認する | 旧期限の状態タイマの印を DeadLetter で 1 件観測する。送り手と宛先はともに停止した FSM 自身。200 ms を過ぎても 2 件目は届かない |
| 遷移先の既定値が上限超過 | None なら呼び手で panic。新状態・データは反映済みで、旧期限には新状態で一度受けてデータを更新する。明示の短い期限ならその期限だけを新規登録する |

`test_fsm_ref_property_test.rs:599–614` の試験は旧期限が一度発火する名前と期待に改める。既存 fixture では状態 2、データ "timeout"、回数 1、active が真となる。続く通常メッセージで取り消す試験も維持する。同 219–230 行の `P1Model::apply` は先頭の無条件クリアを外し、有効な有限期限なら真、期限を選ばないときは前値を保つ。存在しない状態は既存の終了処理に従う。操作列ごとの状態・データ・通知・タイマの照合を残す。

**muse へ。** §3 の選択・結果返却・予約 ID を一緒に実装し、公開メソッドの説明も改める。#369 の `wip/369-fsm-timer-sender` と重なるのは `fsm.rs` の名前付きタイマ処理、`ActorContext` の予約経路、executor の `FsmTimerRequest`、ゼロ期限の即時送信と `fire_one_fsm_timer` の印送信である。統合時は即時送信、生存中の発火、停止後の発火のいずれでも状態予約の各 ID に自己参照、名前付きに dead letters を使う。名前付きの同名置換と繰返しの再登録を維持し、#369 の sender 試験も通す。

## 5. Quint

(a) 変異試験。一時コピーで取消と世代更新を復活させると `oldDeadlineSurvivesSetStateTest` が失敗した。状態予約を一行に戻す変異、None で既定値を選ばない変異では、順に `destinationDefaultAndOldDeadlineTest` と `destinationDefaultAloneTest` が失敗した。通常受信の世代更新を外すと ordinaryBeforeBothDeadlinesTest、初回の終了時に名前付きタイマを残すと missingStateTerminatesOnceTest、上限超過時に旧予約を消すと overLimitDefaultPreservesOldDeadlineTest が失敗した。

(b) 到達確認。`oldDeadlineSurvivesSetStateTest` は旧予約だけ、`destinationDefaultAloneTest` は既定だけ、`destinationDefaultAndOldDeadlineTest` は同一世代の二つの印を順に受理する。`overLimitDefaultPreservesOldDeadlineTest` と `explicitTimeoutOverridesOverLimitDefaultTest` は既定値の超過後に旧印が届く場合と、明示値優先を通る。初回の無効遷移、停止理由を記録済みの再試行、成功した遷移後に再び終了処理が働く列も検査した。Quint の型検査と全 23 試験が通った。初期状態 30 列と最大 20 歩の 10,000 列で `invariant` の違反はなく、11 の操作すべてに到達した（後者の seed は `0xe32852c3e71f5ea9`）。

(c) 対応。`applySetState` の一歩が呼び手の遷移と上限判定、`scheduled` が executor の未発火行、`stSid` が発火後も FSM に残る最新参照、`stActive` がハンドルの表示、`stateMarks` が配送中の印に当たる。`issueStateMark` は指定した予約の印を発行する。stopReasonRecorded は Fsm::terminate の再実行を防ぐフラグに対応する。受理条件は世代の一致で、`firstLiveSid` は通常受信前の印の誤受理を独立に検出する。超過時には「新規予約ゼロ」を検査するので、以前の予約がある列も検査できる。

(d) 限界。モデルは状態 1 に既定なし、2 に有限、3 に上限超過を割り当て、直接遷移の選択を検査する。通常イベントの応答による既定値の再予約、実時間・同時期限の順序、ゼロ期限や最大ナノ秒、panic 時の flush、executor の後始末は抽象化している。時間と回数、停止後の旧印とその送り手・宛先は §4 の Rust 試験で確かめる。

## 6. 差の一覧

`docs/pekko-differences.md:61,64` の #370 と #375 は設計段階ではともに open を保つ。実装と試験が入ったとき、#370 は旧期限の配送と二期限の共存、停止後に届く旧印の送り手・宛先、#375 は遷移先の既定期限の配送と上限超過の同期 panic を根拠に、それぞれの行を closed に更新する。

## 7. 後でよい

- 予約 ID には既存の timer_seq が使える。最新 ID を FSM 側で持って取消時に渡す案もある。どちらでも、期限ゼロの即時投入後に旧予約を取消対象に繰り上げない。
- Quint を整理する機会に、期限選択と終了条件を純粋関数にまとめる余地がある。executor の最新索引は行の削除で消え、FSM 側の最新参照は発火後も残る。

時計交換と再起動失敗時の巻き戻しはコード上の確認にとどまるため、今回は変更を見送る。
