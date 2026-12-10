# SPDX-License-Identifier: Apache-2.0
# language: ja
機能: Compression（gzip・deflate・zstd の圧縮と復号）
  Pekko v2.0.0 の原典コードとテストから順方向に起こした受け入れシナリオ（reverse-draft）。

  @SCN-SCO-001 @EARS-SCO-001 @EARS-SCO-002 @status:reverse-draft
  シナリオ: 圧縮ステージは finish の出力を放出してから完了し放出待ちの pull で圧縮器を呼ばない
    前提 圧縮ステージは要素を圧縮している
    もし 上流が完了し、最後のブロックの放出待ちの間に pull が届く
    ならば 圧縮器は再び呼ばれず、最後のブロックを放出してから完了し、停止で文脈を1回閉じる

  @SCN-SCO-002 @EARS-SCO-003 @EARS-SCO-004 @status:reverse-draft
  シナリオ: 停止や準備の失敗で native の文脈と辞書をちょうど1回閉じる
    前提 zstd の圧縮器は文脈と辞書を開いている
    もし 最後のブロックの放出前に止まるか、準備の途中で失敗する
    ならば 文脈と辞書はちょうど1回閉じられる

  @SCN-SCO-003 @EARS-SCO-005 @EARS-SCO-007 @EARS-SCO-009 @status:reverse-draft
  シナリオ: gzip の復号は連結した member を続けて復号し途中の打ち切りで失敗し deflate は打ち切りでも完了する
    前提 gzip の復号ステージはヘッダを待っている
    もし 2つの member を続けて送るか、member の途中で上流を完了させる
    ならば gzip は両方の member を復号して完了するか打ち切りとして失敗し、deflate は打ち切りでも完了する

  @SCN-SCO-004 @EARS-SCO-006 @status:reverse-draft
  シナリオ: 壊れたヘッダや trailer で復号ステージは失敗する
    前提 gzip の復号ステージはヘッダを待っている
    もし 壊れたヘッダか壊れた trailer を受け取る
    ならば ステージは本体を待たずに失敗する

  @SCN-SCO-005 @EARS-SCO-008 @status:reverse-draft
  シナリオ: zstd の設定と辞書の切り出しを原典と同じ範囲で検証する
    前提 zstd の設定と辞書がある
    もし 範囲の外の level・windowLog・辞書の切り出しを渡す
    ならば 設定は拒まれ、範囲の中の値だけが受け付けられる
