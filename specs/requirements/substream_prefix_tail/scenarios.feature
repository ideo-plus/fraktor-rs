# SPDX-License-Identifier: Apache-2.0
# language: ja
機能: PrefixAndTail・FlatMapPrefix（先頭蓄積・tail 購読タイムアウト・早期キャンセル伝播・matPromise）
  Pekko v2.0.0 の原典コードとテストから順方向に起こした受け入れシナリオ（reverse-draft）。

  @SCN-SPT-001 @EARS-SPT-001 @EARS-SPT-004 @EARS-SPT-005 @status:reverse-draft
  シナリオ: PrefixAndTail で先頭 2 件を蓄積し tail 購読でタイマー解除した後に上流完了で終了する
    前提 PrefixAndTail は n=2 で初期状態である
    もし 先頭 2 要素の蓄積・tail 購読 pull・上流完了を順に実行する
    ならば 購読タイムアウトは解除され上流完了時にステージが正常完了する

  @SCN-SPT-002 @EARS-SPT-004 @status:reverse-draft
  シナリオ: PrefixAndTail の tail が未購読のままタイムアウトすると tail とステージを閉じて完了する
    前提 PrefixAndTail は n=2 で初期状態である
    もし 先頭 2 要素の蓄積の後に CancelTermination 購読タイムアウトを実行する
    ならば tail とタイマーが閉鎖されステージが完了する

  @SCN-SPT-003 @EARS-SPT-002 @EARS-SPT-003 @EARS-SPT-005 @status:reverse-draft
  シナリオ: FlatMapPrefix の伝播有効モードでは早期下流キャンセルを保留し先頭完了時の materialize で適用する
    前提 FlatMapPrefix は propagateToNestedMaterialization=true で初期状態である
    もし 1 要素蓄積・早期下流キャンセル保留・2 要素目蓄積による materializeFlow を順に実行する
    ならば matPromise は完了し保留キャンセルが適用されてステージが終了する

  @SCN-SPT-004 @EARS-SPT-003 @status:reverse-draft
  シナリオ: FlatMapPrefix の伝播無効モードでは早期下流キャンセルで即座に NeverMaterialized 失敗となる
    前提 FlatMapPrefix は propagateToNestedMaterialization=false で初期状態である
    もし 早期下流キャンセルを実行する
    ならば matPromise は NeverMaterialized で解決しステージが終了する

  @SCN-SPT-005 @EARS-SPT-003 @status:reverse-draft
  シナリオ: FlatMapPrefix が materialize 前に突然終了したとき matPromise は AbruptTermination で失敗する
    前提 FlatMapPrefix は propagateToNestedMaterialization=true で初期状態である
    もし materialize 前の突然終了または上流失敗を実行する
    ならば matPromise は AbruptTermination で解決し未解決のまま残らない
