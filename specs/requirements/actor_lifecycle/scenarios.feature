# SPDX-License-Identifier: Apache-2.0
# language: ja
機能: アクターライフサイクル・システム終了・CoordinatedShutdown
  actor_termination・system_termination・top_level_attach・termination_callback_end・actor_system_close・
  coordinated_shutdown_system・coordinated_shutdown_tasks・constructor_children・child_terminated_siblings の
  9 仕様からリバースで起こした受け入れの具体例（reverse-draft）。
  壊した版で不変条件が破れる run（負の対照）は links.yaml の negative_control_runs で EARS に結ぶ。

  @SCN-LC-001 @EARS-LC-001 @status:reverse-draft
  シナリオ: トップレベルアクターはガーディアンのターンでキュー構築と開始を行い到着順に配送する
    前提 アクターシステムが稼働している
    もし トップレベルアクターまたはルータを接続してメッセージを送りガーディアンを駆動する
    ならば ガーディアンのターンでキュー構築と 1 回の開始が行われ到着順に配送される

  @SCN-LC-002 @EARS-LC-002 @status:reverse-draft
  シナリオ: トップレベル接続でキュー構築またはルータ子生成が失敗すると開始せず初期化失敗またはガーディアン停止で終了する
    前提 トップレベル接続でキュー構築またはルータ子生成が失敗する条件にある
    もし トップレベルアクターまたはルータを接続して駆動する
    ならば アクターは開始されず初期化失敗またはガーディアン停止で終了する

  @SCN-LC-003 @EARS-LC-003 @status:reverse-draft
  シナリオ: コンストラクタ内で予約・登録した子は preStart より前に利用でき停止や再試行前に清掃される
    前提 親アクターのコンストラクタで子アクターを予約・登録する
    もし 親が起動を完了してメッセージを受け、その後停止または再試行する
    ならば 子は preStart より前に登録され親の停止や名前再利用の前に孤児なく清掃される

  @SCN-LC-004 @EARS-LC-004 @status:reverse-draft
  シナリオ: コンストラクタ内で重複名により失敗した試行は preStart と postStop を実行しない
    前提 親アクターのコンストラクタで重複名による子登録失敗が発生する
    もし 親の生成が失敗して停止する
    ならば 失敗した試行の preStart と postStop は実行されない

  @SCN-LC-005 @EARS-LC-005 @status:reverse-draft
  シナリオ: 再起動するアクターは停止した子の終了を待ってから再生成され再開後に受信する
    前提 親アクターと子アクターが稼働している
    もし 失敗または監督指令により再起動・一時停止・再開・再試行が起きる
    ならば 停止した子の終了後に再生成され再開完了後にのみ通常メッセージを受信する

  @SCN-LC-006 @EARS-LC-006 @status:reverse-draft
  シナリオ: preRestart や postRestart の失敗でも致命扱いにせず親のリプレイ後と兄弟整合を保つ
    前提 再起動処理中に preRestart または postRestart の失敗が発生する
    もし 親のリプレイと監督判断を経て再起動または停止が進行する
    ならば preRestart の失敗は致命扱いにならず postRestart の停止は親のリプレイ後かつ兄弟へ整合して反映される

  @SCN-LC-007 @EARS-LC-007 @status:reverse-draft
  シナリオ: 親は自身が停止を命じた子だけを待機しシステムメッセージを名前順で配送する
    前提 親アクターが複数の子アクターを持つ
    もし 外部停止と監督判断による停止、および子へのシステムメッセージ配送が起きる
    ならば 親は自身が停止を命じた子だけを待機し子への配送順序が名前順で一貫する

  @SCN-LC-008 @EARS-LC-008 @status:reverse-draft
  シナリオ: 子終了通知の処理中に未処理の実行中および停止済み兄弟が参照できる
    前提 親アクターが複数の子アクターを持ち一部の子が受信中または停止済みである
    もし 停止した子の終了通知を親が処理する
    ならば 親のハンドラから未処理の実行中および停止済みの兄弟アクターがすべて参照できる

  @SCN-LC-009 @EARS-LC-009 @status:reverse-draft
  シナリオ: 停止するアクターは全子の終了を待ってから postStop を 1 回実行し親の解放後に監視者へ通知する
    前提 親アクターと子アクターおよび外部監視者が稼働している
    もし アクターの停止が要求され子アクターが終了する
    ならば 全子の終了後に postStop が 1 回だけ実行され親の解放後に監視者へ重複なく終了通知が届く

  @SCN-LC-010 @EARS-LC-010 @status:reverse-draft
  シナリオ: 停止処理中のアクターは新規子生成や再起動を拒み再度の停止要求で完了する
    前提 アクターが停止処理中に入っている
    もし 停止処理中に子生成・再起動・再度の停止要求・古い失敗通知が起きる
    ならば 新規子生成や再起動は行われず自身を失敗状態として保ち再度の停止要求で終了を完了する

  @SCN-LC-011 @EARS-LC-011 @status:reverse-draft
  シナリオ: postStop の実行中に失敗してもログへ記録しつつ停止処理を完了する
    前提 アクターの postStop が失敗を投げる
    もし アクターを停止する
    ならば 失敗がログへ記録されアクターの停止処理が完了する

  @SCN-LC-012 @EARS-LC-012 @status:reverse-draft
  シナリオ: ガーディアンが停止すると配下の全アクターが停止し新規開始や再決定は行われない
    前提 ガーディアン配下にトップレベルアクターが稼働している
    もし ガーディアンが Kill または監督判断失敗で停止する
    ならば 配下の全アクターが停止し停止後のガーディアン配下での新規開始や再決定は行われない

  @SCN-LC-013 @EARS-LC-013 @status:reverse-draft
  シナリオ: ActorSystem の終了要求は受信中の即時完了を避けユーザー領域・フック・システム領域の順に終了する
    前提 ActorSystem と終了フックおよびアクターが稼働している
    もし 通常終了・システム失敗・ルート失敗・受信中からの終了要求が起きる
    ならば 受信中やコールバック中の即時完了を避けユーザー領域・終了フック・システム領域の順に終了する

  @SCN-LC-014 @EARS-LC-014 @status:reverse-draft
  シナリオ: 終了コールバック実行中の新規登録は拒否され拒否されたコールバックはロック外で破棄される
    前提 ActorSystem が終了コールバックの実行フェーズにある
    もし 新たな終了コールバックの登録を試みる
    ならば 登録は拒否され拒否されたコールバックはロック外で破棄される

  @SCN-LC-015 @EARS-LC-015 @status:reverse-draft
  シナリオ: 終了コールバック内で起きた参照停止や終了要求は復帰後に通知を 1 回ずつ実行し whenTerminated を 1 回完了する
    前提 終了コールバックが実行中である
    もし コールバック内で参照停止やシステム終了が起きる
    ならば コールバック復帰後に受理済みの通知が 1 回ずつ実行され whenTerminated が 1 回だけ完了する

  @SCN-LC-016 @EARS-LC-016 @status:reverse-draft
  シナリオ: ActorSystem.close は終了を駆動し期限内の完了で正常復帰し期限超過でタイムアウトする
    前提 ActorSystem に終了フックが登録されている
    もし ActorSystem.close を呼び出し終了フックが期限内に応答する場合と応答しない場合を駆動する
    ならば 期限内の応答で終了完了後に正常復帰し期限超過ではタイムアウトとして返る

  @SCN-LC-017 @EARS-LC-017 @status:reverse-draft
  シナリオ: CoordinatedShutdown は ActorSystem.terminate と連携し登録アクターの停止を待ってシステムを終了する
    前提 CoordinatedShutdown が ActorSystem と連携している
    もし ActorSystem.terminate または CoordinatedShutdown.run を呼び出す
    ならば 連携有効時は登録アクターの停止を待ってからシステムを終了し無効時は terminate 単独で走らない

  @SCN-LC-018 @EARS-LC-018 @status:reverse-draft
  シナリオ: CoordinatedShutdown はフェーズ順序・取消・recover 設定・無効フェーズスキップに従ってタスクを実行する
    前提 CoordinatedShutdown に複数フェーズのタスクが登録されている
    もし 開始フェーズを指定して実行し途中登録・取消・失敗・タイムアウト・無効フェーズを処理する
    ならば 初回理由と開始フェーズを保持しフェーズ順にタスクを実行して recover 設定どおりに継続または中断する
