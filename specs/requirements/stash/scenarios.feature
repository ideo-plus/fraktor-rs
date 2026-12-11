# SPDX-License-Identifier: Apache-2.0
# language: ja
機能: Classic アクターの Stash（容量上限・unstashAll 溢れ・停止時解放・Terminated 再受信）
  bounded_stash.qnt の不変条件・遷移・証人からリバースで起こした受け入れの具体例（reverse-draft）。
  壊した版で不変条件が破れる run（負の対照）はシナリオにせず、links.yaml の negative_control_runs で EARS に結ぶ。

  @SCN-STASH-001 @EARS-STASH-001 @EARS-STASH-002 @status:reverse-draft
  シナリオ: unstashAll で有界メールボックスが溢れると古い側の退避メッセージが DeadLetters へ送られる
    前提 容量 3 の Stash と容量 3 のメールボックスを持つアクターが生存している
    もし アクターがメッセージ 0・1・2 を順に退避し、その後メッセージ 3・4 がメールボックスに積まれた状態で unstashAll を呼ぶ
    ならば メールボックスの先頭から 2・3・4 が並び、Stash は空になる
    かつ 溢れた最古側のメッセージが 1・0 の順で DeadLetters へ配送される

  @SCN-STASH-002 @EARS-STASH-003 @status:reverse-draft
  シナリオ: メールボックスが空のアクターが停止すると退避メッセージが退避順に DeadLetters へ送られる
    前提 容量 3 の Stash を持つアクターがメッセージ 0・1 を順に退避している
    かつ 容量 3 のメールボックスは空である
    もし アクターが停止する
    ならば 退避済みメッセージは失われず 0・1 の順で DeadLetters へ配送される

  @SCN-STASH-003 @EARS-STASH-004 @status:reverse-draft
  シナリオ: 退避した Terminated が unstashAll の溢れで DeadLetters に出ても再送時に 1 回だけ受信できる
    前提 アクターが Terminated メッセージを退避しており、メールボックスが通常メッセージ 3 件で満杯である
    もし アクターが unstashAll を呼んで Terminated が DeadLetters へ溢れ、通常メッセージ 3 件を処理した後に Terminated を 2 回再送する
    ならば 再送された Terminated は 1 回だけ受信され、2 回目は受信されない
