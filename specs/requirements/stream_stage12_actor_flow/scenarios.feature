# SPDX-License-Identifier: Apache-2.0
# language: ja
機能: stream-typed ActorFlow と MapAsyncPartitioned の並列度・順序・失敗・再入制御
  Pekko v2.0.0 の原典コードとテストから順方向に起こした受け入れシナリオ（reverse-draft）。

  @SCN-TAF-001 @EARS-TAF-001 @EARS-TAF-002 @EARS-TAF-005 @status:reverse-draft
  シナリオ: ActorFlow が並列度上限と投入順・文脈対応・再入直列化を守って完了する
    前提 ActorFlow は parallelism 2 の実行状態である
    もし 2 件の ask を投入して応答と再入応答を完了し上流完了を通知する
    ならば in-flight 数が 0 になり投入順と文脈対応を保ったまま完了する

  @SCN-TAF-002 @EARS-TAF-003 @EARS-TAF-004 @status:reverse-draft
  シナリオ: StatusReply.Error・タイムアウト・対象アクター終了・下流キャンセルで in-flight を破棄し終了後放出を防ぐ
    前提 ActorFlow に in-flight ask が存在する
    もし StatusReply.Error・タイムアウト・監視対象アクター終了・下流キャンセルのいずれかが起き、その後に遅延応答が届く
    ならば ストリームは対応する終了状態へ遷移し in-flight が破棄され遅延応答で要素は放出されない
