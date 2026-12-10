# SPDX-License-Identifier: Apache-2.0
# language: ja
機能: FlattenMerge・FlattenConcat・concatAllLazy・mergeAll（上限・順序・null 完了・停止解放）
  Pekko v2.0.0 の原典コードとテストから順方向に起こした受け入れシナリオ（reverse-draft）。

  @SCN-SFC-001 @EARS-SFC-001 @EARS-SFC-004 @EARS-SFC-005 @status:reverse-draft
  シナリオ: FlattenMerge で上限 2 のソースを接続し上流完了後に全ソースを掃き出してから完了する
    前提 FlattenMerge は breadth=2 で初期状態である
    もし 下流 pull・2 ソース接続・上流完了・2 回の送出と再 pull を順に実行する
    ならば 稼働ソース総数は 2 以下を保ち全ソース掃き出し直後にのみステージが完了する

  @SCN-SFC-002 @EARS-SFC-002 @EARS-SFC-003 @EARS-SFC-005 @status:reverse-draft
  シナリオ: FlattenConcat で先頭 FutureSource が Success(null) 完了した後に後続ソースを送出する
    前提 FlattenConcat は parallelism=2 で初期状態である
    もし 先頭 FutureSource 登録・後続 SubSink 接続・先頭 Success(null) 空完了・後続要素送出・上流完了を実行する
    ならば null は送出されず先頭解放後に後続ソースの要素が送出されて完了する

  @SCN-SFC-003 @EARS-SFC-004 @status:reverse-draft
  シナリオ: 失敗または postStop 時に全稼働 SubSinkInlet と滞留 FutureSource をキャンセルする
    前提 滞留 FutureSource と稼働 SubSinkInlet が各 1 件存在する
    もし 停止または失敗による全滞留キャンセルを実行する
    ならば 稼働 SubSinkInlet と滞留 FutureSource はともに 0 となる
