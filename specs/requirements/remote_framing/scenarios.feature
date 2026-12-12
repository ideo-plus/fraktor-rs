# SPDX-License-Identifier: Apache-2.0
# language: ja
機能: Artery TCP の接続ヘッダとフレーム

  @SCN-RFR-001 @EARS-RFR-001 @EARS-RFR-002 @status:reverse-draft
  シナリオ: 設定済みの接続 magic を受理する
    前提 既定の tcp-magic が PEKK と AKKA で、別の接続では TEST を設定している
    もし 既定設定で PEKK または AKKA、カスタム設定で TEST を受信する
    ならば 3つの接続がヘッダを受理し、送信側の既定の magic は PEKK になる

  @SCN-RFR-002 @EARS-RFR-003 @EARS-RFR-004 @status:reverse-draft
  シナリオ: 接続ヘッダからレーンを選ぶ
    前提 接続の magic は設定に合っている
    もし streamId 1 を受け取り、その接続から長さ 0 のフレームを受信する
    ならば 制御レーンに空フレームを1件渡し、同じ接続の後続フレームにも同じ streamId を付ける

  @SCN-RFR-003 @EARS-RFR-002 @EARS-RFR-003 @status:reverse-draft
  シナリオ: 未知の magic と streamId を拒否する
    前提 設定外の magic または streamId 4 を持つ接続がある
    もし TCP 入力を処理する
    ならば その入力を Artery のどのレーンにも配送しない

  @SCN-RFR-004 @EARS-RFR-004 @status:reverse-draft
  シナリオ: レーン別の最大長を適用する
    前提 通常レーンと大メッセージレーンは異なる上限を持つ
    もし 負数、上限ちょうど、上限を1だけ超えた長さを4バイトの長さ欄で受け取る
    ならば 負数と該当レーンの上限超過を本体の前に拒否し、上限ちょうどの本体は受理する

  @SCN-RFR-005 @EARS-RFR-003 @EARS-RFR-005 @status:reverse-draft
  シナリオ: 分割入力からフレームを順に渡す
    前提 大メッセージレーンの長さ欄と本体が複数のチャンクに分かれている
    もし 長さ 5 の本体と、続く長さ 1 の本体が順にそろう
    ならば 途中のチャンクは渡さず、長さ 5 と長さ 1 のフレームを同じ streamId で順に渡す

  @SCN-RFR-006 @EARS-RFR-005 @EARS-RFR-006 @status:reverse-draft
  シナリオ: 未完成の入力を接続終了で解放する
    前提 空の接続、magic だけを読み切った接続、magic や長さ欄や本体の途中まで読んだ接続がある
    もし 入力が完了するか、途中で受信をキャンセルする
    ならば 空の接続と magic だけの接続は正常終了し、途中のデータがある接続では EOF を失敗として扱い、いずれも未完成のフレームを残さない

  @SCN-RFR-008 @EARS-RFR-006 @status:reverse-draft
  シナリオ: 受け渡し中に入力が終わったら後ろに残った入力で終わり方を決める
    前提 完成したフレームを受け渡していて、同じチャンクの後ろに何も無いか、長さ欄の途中か、本体の途中の入力が残っている
    もし 受け渡しの間に入力が終わり、フレームを手放す
    ならば 何も残っていなければ正常終了し、途中の入力が残っていれば失敗を報告して未完成のフレームを残さない

  @SCN-RFR-007 @EARS-RFR-005 @EARS-RFR-007 @status:reverse-draft
  シナリオ: 受け渡し中の読み直しを保留する
    前提 最初のフレームの受け渡しが処理中である
    もし 受け渡しのコールバックから次の読み取りが要求される
    ならば 受け渡しが終わるまで次の長さ欄を消費しない
