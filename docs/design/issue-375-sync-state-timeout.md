# #375　同期 set_state で遷移先の既定期限を選ぶ

基点は #370 取り込み後の main `91de2a376d78b57736d2475ae1a225f6640de729`。変更対象は `Fsm::handle_sync_set_state` の期限選択と、それを説明する同期 API の rustdoc。公開型・メソッドを増やす必要はない。固定 main では、状態2に50 msを登録して期限省略で移ると、状態は2になるが50 ms後もデータは7のままだった。上限超過の既定値でも遷移は完了し、例外は届かなかった。[再現報告](issue-375-sync-state-timeout-repro.md)

## 期限を選ぶ位置

Pekko の TestFSMRef.setState は省略された期限を Option(null) として applyState に渡す。makeTransition は未登録先なら終了処理に進む。登録先では遷移ハンドラと通知を実行し、currentState を更新する。その後、明示の最大有限値は予約を作らず、その他の非負の有限値はその値で予約し、省略時だけ更新後の状態から既定値を引く。したがって、明示の最大有限値と同じ数値が既定値として選ばれた場合は通常の上限検査に進む。[TestFSMRef.scala 66–71](https://github.com/apache/pekko/blob/v2.0.0/testkit/src/main/scala/org/apache/pekko/testkit/TestFSMRef.scala#L66-L71) [FSM.scala 886–912](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/scala/org/apache/pekko/actor/FSM.scala#L886-L912)

固定 main の `crates/fraktor-actor/src/kernel/actor/fsm.rs` では、通常遷移の `apply_next` が更新済みの `current` から `state_timeouts` を引く。同期経路の `handle_sync_set_state` も、`make_transition` が真で通常の `flush_timer_ops_result` が成功した位置で、この既定値の検索式を利用できる。通常遷移全体を呼ぶと、予約方法と失敗を返す経路まで変わる。同期側では以下の順で値だけを選び、既存の追加予約と返信処理につなぐ。

|要求の timeout|選択|
|---|---|
|明示 i64::MAX ns|予約も超過通知もなし。既定値を引かない。|
|その他の明示値|指定値を使う。既定の有無・大きさは影響しない。|
|省略|遷移を適用した actor の current の状態名で state_timeouts を引く。名前も省略した場合は先行キュー処理後の実際の状態。登録値なしなら予約も超過通知もなし。|

選択した値が上限以下なら、ゼロを含めて既存の `arm_state_timer_additional_with_context` に一度だけ渡す。上限超過なら予約せず、その Duration を今回の `SyncSetStateReply::Processed(Some(d))` に渡す。既定 i64::MAX ns もこの経路。未登録先なら従来の terminate と Processed(None) に進み、既定値を検索しない。対象そのものが存在しない既存の未処理経路も保つ。

## #370 が提供する経路

`TestFsmRef::set_state` → `FsmHandle::set_state_on_caller` → 私有 FIFO 確認 → `WeakActorSystem::run_sync_set_state` → `Executor::receive_sync_set_state` → `Fsm::handle_sync_set_state`。返信は呼び出しごとに作る。executor は同じ貸出内で元の失敗、停止、処理済み返信の順に確定する。testkit は貸出後に自分の Ok(Some(d)) だけを checkMaxDelay の panic に変換する。遷移失敗、flush 失敗、unwind の優先順を維持する。公開 sequence や遷移後の共有スナップショットで結果を照合しない。

有限の既定値で追加予約する場合も、現在の StateExtra と actor ごとの fsm_state_extra_slots を使う。旧予約の世代を進めない。取消は対象 actor の通常枠と追加予約から現存する最新の seq を選び、他 actor・名前付きタイマを走査しない。失敗・既定値なし・超過の場合は取消索引に何も足さない。保存版の fsm_state_latest や共有返信欄を移植する必要はない。公開 SetState の sequence・state・data・timeout の4欄、公開キューと汎用直接受信の事前取消・同枠置換を維持する。この2経路では省略しても既定値を選ばず、汎用直接受信の正常な遷移は Completed を返す。

## 保存モデルと実経路の対応

保存版は `5114e7e16c30de18661d4528509327f7c164872b` の `docs/design/issue-370-375-set-state-timer.md` と `crates/fraktor-actor/specs/test_fsm_ref.qnt`。当時の公開 SetState 一経路の設計に対し、固定 main では下表の applySetState を**同期要求**に対応させる。モデルの状態1は既定なし、2は有限、3は超過。scheduled は未発火予約、stSid は最新参照、generation は配送印の世代、lastCall は完了した呼び出しの観測。実装の取消索引や返信の所有は別途検査する。[保存版設計](https://github.com/j5ik2o/fraktor-ng-rs/blob/5114e7e16c30de18661d4528509327f7c164872b/docs/design/issue-370-375-set-state-timer.md) [保存モデル](https://github.com/j5ik2o/fraktor-ng-rs/blob/5114e7e16c30de18661d4528509327f7c164872b/crates/fraktor-actor/specs/test_fsm_ref.qnt)

|保存した run|同期経路で確認すること|
|---|---|
|destinationDefaultAloneTest|旧予約なしで有限既定だけを選ぶ。手動時計で期限直前0件、期限に1件。|
|explicitTimeoutOverridesOverLimitDefaultTest|超過既定の状態に短い期限を明示し、その期限だけで正常に発火する。|
|destinationDefaultAndOldDeadlineTest|旧50 ms・既定200 ms。旧印・新印を同世代で順に受理する。最初の受信で既定なしの状態へ移して通常遷移による追加予約を区別する。|
|overLimitDefaultPreservesOldDeadlineTest|状態とデータの更新後、呼び手に既定超過。新規予約0件で旧期限は新状態に届く。|
|oldDeadlineSurvivesSetStateTest|既定なしへ省略で移り、旧予約だけが届く。|
|ordinaryBeforeBothDeadlinesTest|通常受信で最新予約を取り消し、旧印は世代不一致で捨てる。|
|missingStateTerminatesOnceTest|未登録先では既定値を扱わず、既存の初回終了処理・再試行・停止理由の解除を保つ。|

## 実装候補の合格条件

- 固定 main の omitted_timeout_does_not_arm_the_destination_default は #370 の範囲を固定した逆向きの期待。#375 の同期試験では正の期待に更新し、公開キュー・汎用直接受信にはそれぞれ省略時に予約しない対照を置く。保存試験名は前回の [隔離報告](/Users/j5ik2o/.orca/bots/fraktor-ng-rs/work/370-isolated-report.md) にある。
- 名前と期限の両方を省略する例、既定なし、既定ゼロ、上限ちょうど、上限+1 ns、明示と既定の i64::MAX ns を区別する。明示値優先は有限・超過の双方を検査する。超過は caller の文言、反映済みの状態とデータ、actor の再起動0件で確認する。
- 遷移ハンドラ失敗と時計なしの flush 失敗を超過既定と組み合わせる。元の失敗が優先し、捕捉後の正常呼び出しへ超過が残らない。未登録先では超過が届かない。停止と貸出拒否は #370 の既存ケースを維持する。
- 既定超過と正常呼び出しを貸出後の既存ラッチで両順に交差させ、該当 caller だけが panic する。公開4欄・最大 sequence の先行キュー・汎用直接受信の Completed・公開経路の取消を検査する。
- 既定値の追加予約後に通常受信を挟み、最新だけの取消と旧印の棄却を確認。固定 main の executor の取消4試験で、予約なし・通常枠・追加枠・新しい通常枠について対象外の行を走査しないことを維持する。同期 API の説明を省略時の動作に合わせる。公開 API の追加、台帳の達成判定は対象外。

保存モデルでは期限選択と返答が1ステップにまとまる。実時間の境界、タイマ再予約、公開配送との違い、返信の交差、停止・flush・unwind、索引の走査範囲については Rust の固定例が合格の根拠となる。
