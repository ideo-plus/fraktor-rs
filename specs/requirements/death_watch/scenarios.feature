# SPDX-License-Identifier: Apache-2.0
# language: ja
機能: DeathWatch の監視・解除・終了通知・閉鎖経路・再起動・UID 識別
  death_watch.qnt の不変条件・遷移・証人・負の対照からリバースで起こした受け入れ具体例（reverse-draft）。

  @SCN-DW-001 @EARS-DW-001 @status:reverse-draft @negative-control
  シナリオ: 自己監視を試みる壊れた動作は不変条件に違反する
    前提 監視者 "w" が生存しており故障モードが SelfWatch である
    もし "w" が自分自身 "w" を監視登録する
    ならば 不変条件 noSelfWatch が破れる

  @SCN-DW-002 @EARS-DW-002 @status:reverse-draft
  シナリオ: 別アクターシステムの生存セルを監視し停止後にのみ終了通知を受ける
    前提 監視者 "w" と別アクターシステムの生存セル "o" が稼働している
    もし "w" が "o" を監視登録して "o" が監視を受理する
    ならば "o" が生存している間は "w" に終了通知は届かない
    もし "o" が停止を完了して終了通知が "w" へ配送される
    ならば "w" は "o" の終了通知を 1 回だけ受け取り DeadLetter は発生しない

  @SCN-DW-003 @EARS-DW-002 @status:reverse-draft @negative-control
  シナリオ: 別アクターシステムの生存セルへの監視を閉鎖扱いすると不変条件に違反する
    前提 故障モードが ForeignWatchAnsweredAsClosed である
    もし "w" が別アクターシステムの生存セル "o" を監視登録して返答を処理する
    ならば "o" が生存中のまま終了通知が配送され不変条件 noticeOnlyAfterStop が破れる

  @SCN-DW-004 @EARS-DW-003 @status:reverse-draft
  シナリオ: 生存中のアクターを監視したあと監視解除すると被監視者一覧から外れる
    前提 監視者 "w" と子アクター "c" が生存している
    もし "w" が "c" を監視登録し "c" が受理したあと "w" が監視解除して "c" が解除を受理する
    ならば "c" の被監視者一覧は空になり不変条件を満たす

  @SCN-DW-005 @EARS-DW-003 @status:reverse-draft
  シナリオ: 終了通知の受信と通常処理の間に監視解除するとキュー済みの終了通知が破棄される
    前提 監視者 "w" が閉じたセル "x" を監視登録してシステム終了通知を通常キューへ積んでいる
    もし "w" が通常処理の前に "x" の監視を解除し、その後キュー先頭の終了通知を処理する
    ならば "w" には "x" の終了通知が配送されない

  @SCN-DW-006 @EARS-DW-004 @status:reverse-draft
  シナリオ: 停止処理に入った監視者は監視一覧と終了通知予約を空にする
    前提 監視者 "w" が子アクター "c" を監視している
    もし "w" が停止処理を開始する
    ならば "w" の監視一覧と終了通知予約は空になり不変条件 stoppingWatcherUnwatches を満たす

  @SCN-DW-007 @EARS-DW-004 @status:reverse-draft @negative-control
  シナリオ: 停止処理開始時に監視一覧を保持したままにすると不変条件に違反する
    前提 監視者 "w" が子アクター "c" を監視しており故障モードが KeepWatchingWhileStopping である
    もし "w" が停止処理を開始する
    ならば 不変条件 stoppingWatcherUnwatches が破れる

  @SCN-DW-008 @EARS-DW-005 @status:reverse-draft
  シナリオ: 監視していない相手への終了通知を受け取っても通常キューへ積まない
    前提 親アクター "p" が子アクター "c" を監視していない
    もし "c" が停止を完了し "p" が終了通知を受信する
    ならば "p" の通常キューに "c" の終了通知は積まれず不変条件 noTerminatedWithoutWatch を満たす

  @SCN-DW-009 @EARS-DW-006 @EARS-DW-007 @status:reverse-draft
  シナリオ: 親と外部監視者が子を監視中に子が停止すると親の子解放後に重複なく各 1 回通知が届く
    前提 親アクター "p" と外部監視者 "w" が子アクター "c" を監視している
    もし "c" が停止を完了し "p" と "w" がそれぞれの終了通知を処理する
    ならば "p" は子管理解放済みの状態で "c" の終了通知を 1 回受け取り "w" も 1 回受け取る
    かつ "p" と "w" への終了通知発行回数は各 1 回で DeadLetter は発生しない

  @SCN-DW-010 @EARS-DW-006 @EARS-DW-007 @status:reverse-draft @negative-control
  シナリオ: 子停止時に親へ終了通知を 2 重送信すると不変条件に違反する
    前提 親アクター "p" が子アクター "c" を監視しており故障モードが DoubleDWN である
    もし "c" が停止を完了する
    ならば 親への重複通知により不変条件 noDuplicateNotice が破れる

  @SCN-DW-011 @EARS-DW-007 @status:reverse-draft @negative-control
  シナリオ: 子停止時に親の子解放より先に監視者通知を処理すると不変条件に違反する
    前提 親アクター "p" が子アクター "c" を監視しており故障モードが WatchersBeforeParent である
    もし "c" が停止を完了し "p" が最初の終了通知を受信して処理する
    ならば 子管理が未解放のまま終了通知が配送され不変条件 parentBeforeWatchers が破れる

  @SCN-DW-012 @EARS-DW-008 @status:reverse-draft
  シナリオ: 親が子を監視していなくても子停止の親通知で子管理が解放される
    前提 親アクター "p" は子アクター "c" を監視していない
    もし "c" が停止を完了し "p" が親向け終了通知を処理する
    ならば "p" の子管理は解放され通常キューに終了通知は積まれない

  @SCN-DW-013 @EARS-DW-008 @status:reverse-draft @negative-control
  シナリオ: 親が未監視のときに親通知による子管理解放を省略すると不変条件に違反する
    前提 親アクター "p" は子アクター "c" を監視しておらず故障モードが IgnoreDWNIfNotWatching である
    もし "c" が停止を完了し "p" が親向け終了通知を処理する
    ならば 子管理が解放されず不変条件 parentBeforeWatchers が破れる

  @SCN-DW-014 @EARS-DW-009 @status:reverse-draft
  シナリオ: 親の既定再起動前処理は監視中の子を解除してから停止し終了通知を受け取らない
    前提 親アクター "p" が子アクター "c" を監視している
    もし "p" が既定の preRestart を実行し "c" が解除を受理して停止を完了し "p" が親通知を処理する
    ならば "p" の子管理は解放され "p" には "c" の終了通知が配送されない

  @SCN-DW-015 @EARS-DW-009 @status:reverse-draft @negative-control
  シナリオ: 親の既定再起動前処理が子を解除せず停止すると不変条件に違反する
    前提 親アクター "p" が子アクター "c" を監視しており故障モードが PreRestartKeepsWatch である
    もし "p" が再起動前処理を実行する
    ならば 不変条件 preRestartUnwatches が破れる

  @SCN-DW-016 @EARS-DW-010 @status:reverse-draft
  シナリオ: 既に閉じたメールボックスを監視するとシステム終了通知が返答され終了通知が 1 回届く
    前提 監視者 "w" が生存しており対象セル "x" のメールボックスは既に閉じている
    もし "w" が "x" を監視登録し "x" の閉鎖経路が返答し "w" が終了通知を処理する
    ならば "w" は "x" の終了通知を 1 回受け取り DeadLetter は発生しない

  @SCN-DW-017 @EARS-DW-010 @status:reverse-draft @negative-control
  シナリオ: 閉じたメールボックスへの監視要求を破棄すると不変条件に違反する
    前提 対象セル "x" が閉じており故障モードが NoClosedWatchAnswer である
    もし "w" が "x" を監視登録し "x" の閉鎖経路が処理する
    ならば 不変条件 closedWatchAnswered が破れる

  @SCN-DW-018 @EARS-DW-010 @status:reverse-draft @negative-control
  シナリオ: 閉じたメールボックスへの監視要求で通常キューへ直接終了通知を積むと不変条件に違反する
    前提 対象セル "x" が閉じており故障モードが ClosedWatchAsNormal である
    もし "w" が "x" を監視登録し "x" の閉鎖経路が処理する
    ならば 不変条件 closedWatchAnswered が破れる

  @SCN-DW-019 @EARS-DW-011 @status:reverse-draft
  シナリオ: 閉じたメールボックスまたは deadLetters への監視解除は無音で破棄される
    前提 監視者 "w" が deadLetters "d" を監視解除する
    もし "d" の閉鎖経路が監視解除を処理する
    ならば DeadLetter も SuppressedDeadLetter も発行されず不変条件 closedUnwatchSilent を満たす

  @SCN-DW-020 @EARS-DW-011 @status:reverse-draft @negative-control
  シナリオ: 閉じたメールボックスへの監視解除を DeadLetter として発行すると不変条件に違反する
    前提 対象セル "x" が閉じており故障モードが UnwatchPublishes である
    もし "w" が "x" を監視登録して解除し "x" の閉鎖経路が監視解除を処理する
    ならば 不変条件 closedUnwatchSilent が破れる

  @SCN-DW-021 @EARS-DW-012 @status:reverse-draft
  シナリオ: deadLetters を監視しても終了通知も DeadLetter も発行されない
    前提 監視者 "w" が生存している
    もし "w" が deadLetters "d" を監視登録し "d" の閉鎖経路が処理する
    ならば "w" のシステムキューは空のままで DeadLetter も発行されない

  @SCN-DW-022 @EARS-DW-013 @status:reverse-draft
  シナリオ: 閉じた監視者へ終了通知が届いたとき SuppressedDeadLetter として抑止される
    前提 監視者 "w" が子アクター "c" を監視しており "c" の停止後に "w" も停止完了する
    もし 閉じた "w" の経路が未処理の終了通知を処理する
    ならば 通常の DeadLetter ではなく SuppressedDeadLetter が記録され不変条件 dwnSuppressed を満たす

  @SCN-DW-023 @EARS-DW-013 @status:reverse-draft @negative-control
  シナリオ: 閉じた監視者への終了通知を通常の DeadLetter として発行すると不変条件に違反する
    前提 監視者 "w" が子アクター "c" を監視しており故障モードが DWNAsDeadLetter である
    もし "c" と "w" が停止完了したあとに閉じた "w" の経路が終了通知を処理する
    ならば 不変条件 dwnSuppressed が破れる

  @SCN-DW-024 @EARS-DW-014 @status:reverse-draft
  シナリオ: 同名の子を新 UID で再作成して再監視したあと旧 UID の遅延終了通知が届いても破棄される
    前提 親 "p" と外部監視者 "w" が子 "c"（UID 1）を監視している
    もし "p" が再起動して旧 "c" を停止させ新 "c"（UID 2）を再作成し "p" と "w" が新 "c" を再監視したあと旧 UID 1 の終了通知が "w" に届く
    ならば "w" は旧通知を破棄し生存中の新 "c" に対する終了通知は配送されない

  @SCN-DW-025 @EARS-DW-014 @status:reverse-draft
  シナリオ: 親再起動後に旧子通知を処理してから同名の子を新 UID で再作成して再監視できる
    前提 親 "p" が子 "c"（UID 1）を監視している
    もし "p" が再起動し旧 "c" の停止と親通知の処理を経て新 "c"（UID 2）を再作成して再監視する
    ならば "p" は新 "c"（UID 2）を監視状態になり誤った終了通知は届かない

  @SCN-DW-026 @EARS-DW-014 @status:reverse-draft @negative-control
  シナリオ: 終了通知の照合で UID を無視すると旧世代の遅延通知が新世代の監視に誤一致する
    前提 親 "p" と外部監視者 "w" が子 "c"（UID 1）を監視しており故障モードが IgnoreUidOnDWN である
    もし "p" が再起動して新 "c"（UID 2）を再作成し "w" が新 "c" を再監視したあと旧 UID 1 の終了通知が "w" に届く
    ならば 生存中の新 "c" に終了通知が誤って積まれ不変条件 noStaleUidTerminated が破れる
