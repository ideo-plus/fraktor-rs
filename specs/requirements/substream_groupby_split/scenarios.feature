# SPDX-License-Identifier: Apache-2.0
# language: ja
機能: GroupBy・SplitWhen・SplitAfter（サブストリーム上限・背圧・再生成・キャンセル）
  Pekko v2.0.0 の原典コードとテストから順方向に起こした受け入れシナリオ（reverse-draft）。

  @SCN-SGS-001 @EARS-SGS-001 @EARS-SGS-002 @EARS-SGS-004 @status:reverse-draft
  シナリオ: GroupBy で上限内オープン・監督スキップ・背圧要素保持・上流完了後に全保持要素を配送して完了する
    前提 GroupBy は maxSubstreams=2 で初期状態である
    もし 2 サブストリームを開き監督スキップ・背圧要素保持・上流完了の後にサブストリーム pull で全保持要素を配送する
    ならば 全保持要素の配送完了後にのみステージが完了し重複 pull は起きない

  @SCN-SGS-002 @EARS-SGS-001 @EARS-SGS-003 @status:reverse-draft
  シナリオ: allowClosedSubstreamRecreation 有効時は閉鎖済みキーを再利用しマスターキャンセル後に全サブストリーム終了で完了する
    前提 GroupBy は初期状態である
    もし 再生成モード有効化・サブストリーム開閉・再オープン・マスターキャンセル・残サブストリームキャンセルを実行する
    ならば closedSubstreams は増加せず最終サブストリーム閉鎖時にステージが完了する

  @SCN-SGS-003 @EARS-SGS-003 @status:reverse-draft
  シナリオ: Split の eagerCancel 有効時はサブストリームキャンセルでマスターステージも即座に終了する
    前提 Split は eagerCancel 有効で初期状態である
    もし サブストリームを開きキャンセルまたはタイムアウトを実行する
    ならば 稼働サブストリームは 0 となりマスターステージも終了する

  @SCN-SGS-004 @EARS-SGS-001 @EARS-SGS-003 @status:reverse-draft
  シナリオ: GroupBy で maxSubstreams を超過すると Stop 監督で全サブストリームを解放して失敗する
    前提 GroupBy は maxSubstreams=2 で初期状態である
    もし 2 サブストリームを開いた状態で上限超過の Stop 拒否を実行する
    ならば ステージは失敗し稼働サブストリームは 0 となる

  @SCN-SGS-005 @EARS-SGS-003 @status:reverse-draft
  シナリオ: 上流失敗時は全稼働サブストリームと保持要素を解放して失敗する
    前提 GroupBy に稼働中サブストリームが 1 件存在する
    もし 上流失敗アボートを実行する
    ならば 稼働サブストリームと未配送初回要素は 0 となりステージが失敗する
