# SPDX-License-Identifier: Apache-2.0
# language: ja
機能: FixedSizeBuffer・ResizableMultiReaderRingBuffer・FanoutPublisherBridgeStage の容量管理とファンアウト配送
  Pekko v2.0.0 の Buffers・ResizableMultiReaderRingBuffer・FanoutPublisherBridgeStage から順方向に起こした受け入れシナリオ（reverse-draft）。

  @SCN-SFB-001 @EARS-SFB-001 @EARS-SFB-002 @EARS-SFB-003 @EARS-SFB-004 @status:reverse-draft
  シナリオ: 複数カーソルのリングバッファが満杯で倍増し rebase とカーソル離脱後も最古カーソルと残件数を保つ
    前提 初期容量 2・最大容量 4 のリングバッファにカーソル 1 が登録されている
    もし バッファ種別選択後に書き込みとカーソル 2 追加・満杯倍増・読み出し・rebase・カーソル 1 離脱を行う
    ならば 容量は 4 へ拡張され全カーソル順序と残件数が保存され離脱後の readIx がカーソル 2 へ進む

  @SCN-SFB-002 @EARS-SFB-005 @status:reverse-draft
  シナリオ: 複数購読者の部分キャンセルで稼働を継続し上流完了後の遅延購読者へ完了を届ける
    前提 FanoutPublisherBridgeStage が稼働している
    もし 2 購読者が接続して 1 人がキャンセルした後に上流が完了し遅延購読者が接続する
    ならば 部分キャンセル中は稼働を維持し遅延購読者へ完了シグナルが伝播される

  @SCN-SFB-003 @EARS-SFB-005 @EARS-SFB-006 @status:reverse-draft
  シナリオ: 購読タイムアウトの Warn では稼働を維持し Cancel および上流失敗では遅延購読者へ失敗を届ける
    前提 FanoutPublisherBridgeStage に購読者がまだ接続されていない
    もし WarnTermination と CancelTermination の各設定で購読タイムアウトが満了するか、別のステージで上流が失敗してから購読者が接続する
    ならば Warn では稼働を維持し Cancel と上流失敗ではステージと遅延購読者が失敗状態へ遷移する

  @SCN-SFB-004 @EARS-SFB-007 @status:reverse-draft
  シナリオ: 購読通知の中で要素を要求しても配送は購読通知の完了後に行われる
    前提 FanoutPublisherBridge に要素が 1 件あり、購読者はまだいない
    もし 購読者が on_subscribe の実行中に要素を 1 件要求する
    ならば on_subscribe が戻ってから要素が 1 件配送される
