# SPDX-License-Identifier: Apache-2.0
# language: ja
機能: SubSink・SubSource・SubInletOutlet ライフサイクルと購読タイムアウト
  Pekko v2.0.0 の原典コードとテストから順方向に起こした受け入れシナリオ（reverse-draft）。

  @SCN-SSU-001 @EARS-SSU-001 @status:reverse-draft
  シナリオ: SubSink の materialize 前 RequestOne を Cancel が上書きし 1 回のみ配送され 2 重 materialize は失敗する
    前提 SubSink は Uninitialized 状態である
    もし materialize 前に RequestOne 予約・Cancel 上書き・初回 materialize・2 回目 materialize 失敗を順に実行する
    ならば 保留 Cancel が 1 回のみ配送され 2 回目の materialize は拒否される

  @SCN-SSU-002 @EARS-SSU-002 @EARS-SSU-003 @EARS-SSU-004 @status:reverse-draft
  シナリオ: 未購読 SubSource のタイムアウトと滞留コールバック抑止の後に親ステージ終了で全子ポートが閉じる
    前提 SubSource は Uninitialized 状態で滞留コールバックが 1 件存在する
    もし 購読タイムアウト発火・滞留コールバックの安全消化・親ステージ終了を順に実行する
    ならば SubSourceOutlet は閉鎖され閉鎖後コールバックは配送されず全子ポートが閉じる

  @SCN-SSU-003 @EARS-SSU-001 @EARS-SSU-003 @status:reverse-draft
  シナリオ: SubSource は初回 materialize 後の 2 重 materialize を拒否し親ステージ終了で自動クローズされる
    前提 SubSource は Uninitialized 状態である
    もし SubSource の初回 materialize・2 回目 materialize 失敗・親ステージ終了を順に実行する
    ならば materialize 回数は 1 に保たれ親ステージ終了時に全子ポートが閉じる
