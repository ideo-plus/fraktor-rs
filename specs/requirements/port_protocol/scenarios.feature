# SPDX-License-Identifier: Apache-2.0
# language: ja
機能: GraphInterpreter 単一接続のポートプロトコル
  Pekko v2.0.0 の GraphInterpreter と GraphStage のポート状態遷移から順方向に起こした受け入れシナリオ（reverse-draft）。

  @SCN-SPP-001 @EARS-SPP-001 @EARS-SPP-002 @EARS-SPP-004 @EARS-SPP-005 @status:reverse-draft
  シナリオ: 下流の pull 後に上流が push と complete を続けると要素が先に届き完了が 1 回だけ届く
    前提 接続は InReady 状態で未閉鎖である
    もし 下流が pull し上流へ配送された後に上流が push と complete を行う
    ならば 下流は先に push を 1 回受け取りその後に complete を 1 回だけ受け取る
    かつ ポートの活性相は常に高々 1 つである

  @SCN-SPP-002 @EARS-SPP-004 @EARS-SPP-005 @EARS-SPP-006 @status:reverse-draft
  シナリオ: 未配送の push の直後に上流が fail すると保留要素が先に届き失敗が 1 回だけ届く
    前提 接続は pull 配送後の OutReady 状態である
    もし 上流が push の直後に fail を呼ぶ
    ならば OutClosed と InFailed が同時に立ち保留中の push が先に配送された後に fail が 1 回だけ届く

  @SCN-SPP-003 @EARS-SPP-003 @EARS-SPP-005 @status:reverse-draft
  シナリオ: 下流が cancel した接続では push が配送されず cancel が 1 回だけ上流へ届く
    前提 接続は未閉鎖である
    もし 下流が cancel を呼び上流へ配送される
    ならば 上流へ cancel が 1 回だけ届き下流へ push や complete は配送されない
