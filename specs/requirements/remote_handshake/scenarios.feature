# SPDX-License-Identifier: Apache-2.0
# language: ja
機能: Artery の基本ハンドシェイク

  @SCN-RHS-001 @EARS-RHS-001 @status:reverse-draft
  シナリオ: 初回の pull で HandshakeReq が先に出る
    前提 相手が既知の接続と UID が未確定の接続がある
    もし それぞれの送信レーンを初めて pull する
    ならば どちらも自分の UniqueAddress と相手の Address を含む HandshakeReq を先に送る

  @SCN-RHS-002 @EARS-RHS-002 @EARS-RHS-006 @EARS-RHS-011 @status:reverse-draft
  シナリオ: 応答を待つ間は再送し通常メッセージを止める
    前提 送信レーンが初回の HandshakeReq を送り、ハンドシェイクの完了を待っており、送信元に通常メッセージがある
    もし 需要がある状態で再送 tick が来て、その後に制御レーンから HandshakeRsp が届く
    ならば 通常メッセージは待機中には送られず、UID 確定とタイマ停止の後に送られる

  @SCN-RHS-003 @EARS-RHS-003 @EARS-RHS-004 @status:reverse-draft
  シナリオ: 自分宛の HandshakeReq に応答する
    前提 相手の UID は未確定で、宛先が違う要求と自分宛の要求を受信する
    もし 宛先を照合し、自分宛の要求の完了通知を処理する
    ならば 宛先の違う要求では確定も応答もせず、自分宛の要求では相手を確定し自分の UniqueAddress を返す

  @SCN-RHS-004 @EARS-RHS-003 @EARS-RHS-008 @status:reverse-draft
  シナリオ: 送信元を確定するまで通常メッセージを落とす
    前提 相手の UID がまだ登録されていない
    もし ハンドシェイクの前後に通常メッセージが届く
    ならば UID 確定前のメッセージは破棄し、確定後はその UID のメッセージを渡す

  @SCN-RHS-005 @EARS-RHS-005 @status:reverse-draft
  シナリオ: 閉じたレーンが保留と再送を残さない
    前提 応答待ちのレーンと、制御フレームの後に通常メッセージを保留しているレーンがある
    もし 待機期限に到達するか、保留中のレーンが停止する
    ならば タイムアウトは失敗になり、両方とも保留状態と再送を残さない

  @SCN-RHS-006 @EARS-RHS-007 @EARS-RHS-013 @status:reverse-draft
  シナリオ: 確定済みの新 UID を旧応答で置き換えない
    前提 古い相手の UID を隔離し、新 UID とハンドシェイクを完了した
    もし 旧 UID か自分の UID を名乗る遅延 HandshakeRsp と通常メッセージが届く
    ならば 応答の UID を確かめる前に最終利用時刻を更新し、確定済みの新 UID を保持して旧 UID の通常メッセージを破棄する

  @SCN-RHS-007 @EARS-RHS-009 @status:reverse-draft
  シナリオ: 定期 HandshakeReq の後で保留メッセージを送る
    前提 送信レーンは完了し、再挿入の間隔が経過した
    もし 通常メッセージを受け取って次の pull が届く
    ならば 定期 HandshakeReq を先に送り、次の pull で保留した通常メッセージを送る

  @SCN-RHS-008 @EARS-RHS-010 @status:reverse-draft
  シナリオ: アイドル中の生存を確認する
    前提 完了済みレーンに保留メッセージがなく、下流に需要がある
    もし 生存確認の間隔が経過する
    ならば 通常メッセージがなくても HandshakeReq を送る

  @SCN-RHS-009 @EARS-RHS-005 @EARS-RHS-011 @status:reverse-draft
  シナリオ: 既知の UID と送信レーンの完了を区別する
    前提 最初の pull より前に受信側で相手の UID が登録された
    もし 送信レーンが最初の pull を処理する前か、処理した後に開始時の期限に達する
    ならば pull 前のレーンはタイムアウトし、pull で完了したレーンは期限と再送のタイマを解除している

  @SCN-RHS-010 @EARS-RHS-012 @status:reverse-draft
  シナリオ: 要求で相手の世代が変わったときに利用時刻を更新する
    前提 相手の UID が未登録か隔離済みで、生存確認の間隔が経過している
    もし 初回、同じ UID、別の UID の順に自分宛の HandshakeReq を完了するか、隔離の後に新しい UID の HandshakeReq を完了する
    ならば 初回と同じ UID では最終利用時刻を保ち、別の UID か隔離した UID の後の UID を登録したときに更新する
