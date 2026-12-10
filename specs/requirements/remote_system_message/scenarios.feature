# SPDX-License-Identifier: Apache-2.0
# language: ja
機能: Artery のシステムメッセージ配信

  @SCN-RSM-001 @EARS-RSM-001 @EARS-RSM-002 @EARS-RSM-004 @status:reverse-draft
  シナリオ: 送信済み封筒を累積 ACK まで保持する
    前提 送信バッファに2件の空きがある
    もし 2件を連番付きで送出し、受信側が順に受け取って ACK を返す
    ならば 未確認キューには送信直後に両方が残り、ACK が示す連番以下だけが順に解放される

  @SCN-RSM-002 @EARS-RSM-002 @EARS-RSM-003 @status:reverse-draft
  シナリオ: 重複と欠番を送信元ごとに判別する
    前提 2つの送信元で同じ連番を使う
    もし 先頭を飛ばした封筒、連続した封筒、既に配信済みの封筒を受け取る
    ならば 欠番は NACK、重複は累積 ACK だけを返し、各送信元の連続した封筒だけを配信する

  @SCN-RSM-003 @EARS-RSM-003 @EARS-RSM-004 @EARS-RSM-009 @status:reverse-draft
  シナリオ: 欠番の NACK で未確認の連番を残しタイマで再送する
    前提 先頭の封筒が届かず、送信側は未確認分を保持している
    もし 受信側から NACK を返し、その後に予定した再送 tick を処理する
    ならば 未確認分を古い順に再送し、上流が完了していれば最後の ACK が届いた時点でステージを終了する

  @SCN-RSM-004 @EARS-RSM-005 @EARS-RSM-010 @status:reverse-draft
  シナリオ: 新世代キューを旧 UID や未来の応答から守る
    前提 相手が世代交代し、旧世代を片付けて連番1を新世代に送った
    もし 旧 UID からの ACK と採番済みの範囲を超える ACK/NACK の後で、新 UID から正しい ACK が届く
    ならば 無効な応答は未確認キューを解放せず、有効な応答だけが連番1を解放する

  @SCN-RSM-005 @EARS-RSM-004 @EARS-RSM-006 @status:reverse-draft
  シナリオ: ACK コールバック内の再送を保留する
    前提 再送タイマが未確認キューから再送バッチを用意した
    もし ACK の適用中に再送要求が再入する
    ならば コールバック終了まではバッチ位置を進めず、終了後に同じ順で再送する

  @SCN-RSM-006 @EARS-RSM-007 @EARS-RSM-010 @status:reverse-draft
  シナリオ: 満杯の次の1件で検疫してキューを一度だけ解放する
    前提 未確認キューが満杯になっている
    もし 新しいメッセージを投入し、検疫が現在の世代向けの ClearSystemMessageDelivery を送る
    ならば 上限を超えて採番せずに検疫し、あふれた1件と未確認分を dead letters に一度ずつ送る

  @SCN-RSM-007 @EARS-RSM-008 @status:reverse-draft
  シナリオ: 強制停止と無応答期限で未確認分を片付ける
    前提 未確認封筒があり、再送または制御応答の適用を待っている
    もし 配信ステージを強制停止するか、応答のないまま期限を超える
    ならば キューと保留処理を残さず、未確認分を dead letters へ送り検疫を要求する

  @SCN-RSM-008 @EARS-RSM-001 @EARS-RSM-009 @status:reverse-draft
  シナリオ: アイドルによる接続停止は未確認状態を消さない
    前提 送信封筒に対する ACK を待っている
    もし 通常のアイドル停止の後に制御接続を再開する
    ならば 保持済みの採番と未確認分を使って再送し、受信側の ACK に従って解放する
