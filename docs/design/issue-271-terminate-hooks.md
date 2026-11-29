# #271 系の終了時にもアクター自身の停止処理を通す

対象は通常の終了と、移植したケースと「作らない」ケースが混在するノードの完了判定である。以下の Rust と Python の行は main `0ca2c2f`（#464 マージ後）、Scala の行は Apache Pekko v2.0.0 による。

## 1. 今の形

`crates/fraktor-actor/src/kernel/actor_system/actor_system_value.rs:635–643` の `ActorSystem::terminate` は executor を借りて `stop_all` する。拡張の初期化失敗（354–365）と所有者の Drop（663–667）もここを通る。以下、E は同じ kernel の `executor/executor_value.rs` を指す。

- E3527–3570 は配送境界を閉じ、各 mailbox を閉じてセルを取り出し、一括で drop する。セルの破棄は Rust のデストラクタを走らせるだけである。拡張 A がアクターを起動したあとで拡張 B が失敗すると、A のアクターの終了処理が抜ける。
- 個別の `Executor::stop`（E2477–2492）はセルへ `SystemMessage::Terminate` を積む。`handle_terminate`（E2512–2527）は子を止めて待ち、最後の子の通知（E2628）または子が空ならその場で `finish_terminate` に進む。E2540–2587 の `run_post_stop` は E2695–2717 でコンテキストを渡す。その後で親、watcher に知らせ、表から個体を外す。
- guardian 経由は途中まで個別停止を使う。E1635–1649 は二度目の要求を捨て、E2584–2586 は最後のトップレベルの終了で一括破棄を予約する。E3235–3238 と E3597–3605 が予約を消費する。後者には例外が捕捉されず実行器が壊れた場合の後始末もある。
- `ledger/tools/verify_green.py:250–295,363–371` は #225 で対象行を選び `ledger_case_check.check_nodes` を呼ぶ。`ledger_case_check.py:296–332` は green の合計に承認済みの両区分をすでに足すが、red の時点で戻る。原典件数との照合も `original_cases` が渡された場合だけ（375–384、389 行以降のタグ検査は outside のある行だけ）。台帳内で数字が合えば、outside のない混在行から原典の一件が丸ごと抜けても通り得る。
- `ledger/tools/lineage.py:120–153` は green で `total == ported + len(excluded)` を要求する。有効な not_built が一件あるだけで正しい引き継ぎを拒む。`verify_red.py:328–336` の already_green と `rollup.py:81–141` の完了判定はすでに not_built を数える。

## 2. 原典の約束

`actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1120–1148` の terminate は設定に応じて CoordinatedShutdown を起動する。その最終 phase のタスクが finalTerminate を呼ぶ（同ディレクトリの `CoordinatedShutdown.scala:238–266`）。直接 finalTerminate に進む設定でも、dead letter listener に停止を要求して user guardian を止める。listener と user の完了順はここでは決まらない。

`dungeon/FaultHandling.scala:180–211,345–348` は毎回すべての子に stop を送り、最後の子を待つ。247–275 行で生きたインスタンスの aroundPostStop を呼び、非致命的な例外は Error として出す。finally で function refs を止め、dispatcher から外し、親、watcher の順に知らせる。従って通常終了では各生存インスタンスの最終 postStop が一度、子から親の順で観測される。兄弟間の全順序は自由であり、開始に失敗してインスタンスがない場合や、再起動中の preRestart に由来する postStop は別に扱う。

LocalActorRefProvider の実体は `ActorRefProvider.scala` にある。620–627 行で system が user を、root が system を watch する。346–377 行の SystemGuardian は user の Terminated で登録先に TerminationHook を送り、登録先ごとの Done または死亡で待ち集合から外す。空になってから logger を止めて自分を止める。さらに系の registerOnTermination は別の通知である。`actor-tests/src/test/scala/org/apache/pekko/actor/ActorSystemSpec.scala:215–235,237–251,253–264` は登録 1…10 の出力が 10…1、whenTerminated の完了時には callback 実行済み、結果が rootGuardian の終了であることを観測する。同じ場所の `ActorLifeCycleSpec.scala:61–80` は最後の Kill の出力が ("postStop", id, 3) 一通で、その後は無音であることを確認する。親子順の根拠は上記の子の死亡通知である。参考モデル `supervision_b.qnt:1946–1976` と notes/supervision_b.md の guardian の節も、hook 応答待ちと system guardian 自体の失敗を別の経路としている。

## 3. 直したあとの形

`ActorSystem::terminate(&mut self)` の同期契約を保つ。新しい内部入口 `Executor::terminate_system(&mut self)` を一度の lend の中で呼ぶ。停止中の phase と各 guardian の完了を Executor 自身が所有する。次の表の「完了」は通知を出せる時点を表す。

| 段階 | 要求と完了条件 |
| --- | --- |
| 通常 → user 停止中 | listener を take して stop する。最上位の新規生成を閉じ、top_level_actors の各個体へ通常の stop を送る。すでに user が停止中でも明示 terminate なら残った枝に再送する（#348 の Recreate で停止が取り消された場合）。空なら直ちに次へ進む。 |
| user 完了 | 最後の子の finish_terminate 後、user の watcher に一度知らせる。Pekko の TerminationHook 待ちに相当する場所はここ。現行 Rust に登録 API はなく、待ち集合は空である。 |
| system 停止中 | system 直属のセルは Executor::stop、セルのない参照は stop_function_ref に渡す。E925–935 の function_ref は function_parents に載らないので、system 直属を登録時に所有者と関連づける。E2940–2952 の add_function_ref はすでに所有者を記録する。E3011–3037 と child_ended_under に従い、閉じた参照でも残った子の完了まで待つ。listener に先に stop を送った分も含め、開いた参照と停止待ちの子がともに空になれば system の watcher に一度知らせる。 |
| root 完了 | root 直下に残るセル・参照についても通常の停止と子の完了を待ち、root を通知する。その後に配送境界、手動実行器、予約、タイマー、表を閉じる。ここで初めて is_terminated が真になる。 |

実行中のセルは MailboxRun が所有する。E2540 の通常の finish で post_stop_suppressed、failed_sender、終了通知・保留応答の規則を共用する。guardian や function ref 自身に ActorCell はない。#234 の所有の決まりに従い、セルを別の Arc/Mutex に包まず、mailbox のロックを外した run 上でユーザーコードを呼ぶ。公開ハンドルから executor を借り直さない。kernel にスレッド、時計待ち、新しい共有表を持ち込まない。

E3235 と E3602 の予約の消費先を、新設の段階更新 `Executor::advance_termination` にまとめる。子の停止中に run_task を再帰呼び出しせず、既存の ManualTask を外側のループが一件ずつ処理する。terminate_system は終端までこのループを駆動し、通常の run_task の末尾でも同じ段階更新を行う。完了は各段階の子表・参照の待ちで判定する。空の実行列を終了条件にすると、止める要求を失った子が残る。進む仕事が尽きたら残った枝の根に Terminate を再送し、最後の子の通知を処理する。停止中の新規登録は終了済みの枝に受け付けず、進行中の post_stop が作った所有参照は既存の二度目の stop_function_refs_of で回収する。捕捉できない panic の後の `lend` の fatal 分岐（E3572–3601）はユーザーコードを再実行できないので、そこだけ現行の強制破棄を使う。

#431/#441 の作業枝の設計 §A3（679–683 行）は `guardians_told` で三者を一緒に通知する。統合時は各 guardian の完了段階で通知済みかを判定し、途中の watch は対応する guardian の完了まで保持する。既存の PoisonPill/Kill からも同じ通知点を使い、予約時に三者をまとめて再通知しない。root/system 自身の障害順の全面移植は #409 が扱う。

## 4. 台帳の勘定

実装後に green と判定する一行について、#225 の「主ファイルのテスト数 − 数えない数 ＋ 外のケース ＋ 別ファイルからの引き継ぎ」で ported を求める。同じファイルの carried はすでに主ファイルで数えている。完了には次の三条件がすべて要る。

1. 基準タグを確認した原典の件数が total と一致する。outside の有無にかかわらず、混在の完了判定に原典を渡す。Scala は #225 の全件を説明できた結果、Java は verify_red.count_original_cases の @Test 照合を共用する。原典の不足、未対応の文法、件数不明は対象 id と理由を出して拒む。
2. passing = ported かつ total = ported + 承認済み excluded + 有効な not_built。三件数は非負の整数。not_built は name、reason、alternative、人による承認が揃ったもの。無効な行をゼロ件として続けない。
3. 前後の空白を除いた原典ケース名で区分内の重複と carried/excluded、carried/not_built、excluded/not_built の共通部分を拒む。引き継ぎについてはさらに ported ≥ carried の件数を要求する。

`ledger_case_check._approved_count` の検査を、検証済みの名前集合とエラーを返す共通関数にし、`_check_counts` と `lineage.carried_count_problems` が同じ区分・合計を使う。lineage の部分移植の条件（148–153 行）は維持する。verify_green の _static_targets から「完了を検査する対象 id」を check_nodes に渡す。response の指定行と ledger fallback の一行には保存状態が red の段階から混在の完了条件を課す。crate だけの一括検査では保存済みの green の混在行を検査し、無関係な部分移植に完了を強制しない。台帳への green の書き戻しは後続の記録段階が担う。静的な矛盾は既存の JSON（all_pass=false, ledger_rejected=true, detail に id と式）、cargo の失敗は既存の gate 失敗で返す。#225 の --exact 証拠収集も通す。

#463 と共通になる区分間の重複はこの共通関数で一度だけ判定する。#463 は verify 入口から一般の lineage 全体を呼ぶこと、主ファイル欠落・null、パス別名、Rust/Scala パーサや注釈の強化、--crate と --response の優先順位を担当する。#271 では混在の完了と引き継ぎの式を対象にし、パーサが全件を説明できない入力を通す抜け道は足さない。

## 5. 申し送り

| red にする入力 | 観測する結果 |
| --- | --- |
| 親 P と子 A・B を起動し、各 post_stop が系外の記録に個体名を追記する。terminate、もう一度 terminate、Drop。 | 最初の呼び出しから戻った時点で A,B,P または B,A,P。各一回、その後の追記はゼロ。現行の一括破棄では空になる。明示終了を省いた Drop でも同じ。 |
| 最初の拡張がアクターを起動し、次の拡張の初期化が失敗する。 | with_extensions が元の原因で Err を返すまでに一回記録する。extension_spec.rs:211–217,235–241 の原因検査に観測を足す。 |
| system 直属の function ref に実セルの子を作る。user と三 guardian を観測し、個別 stop 済みの子も混ぜる。 | user 配下の最終 hook → user 完了 → system 配下の生存セルの hook → system 完了 → root 完了。個別停止済みの hook は増えず、function ref が閉じた後は handler を呼べない。通知順は送信点か同一の受け手で観測する。 |
| 外部ケースなしの原典4件、主2件（うち carried 1）、excluded 1、not_built 1。各名は別、承認済み。 | green と対象 red の完了検査が通り、green の lineage が通る。主にない引き継ぎを使う変形では主1＋別ファイル1。 |
| 上例の原典だけを5件にする。次に正例からそれぞれ承認、alternative を消す、passing を1にする、または区分をまたいで同じ名を使う。 | 各入力で不一致の id と原因が出る。原典不足を gate の成功で埋めない。三組の重複を別々に試し、総数だけは一致させる。 |

muse は §3 の要求・段階更新・最終回収を分けて実装する。系の callback 登録 API や CoordinatedShutdown の phase 実装はこの変更の前提にしない。§2 の LIFO の出力をセルの post_stop 順に当てはめない。

## 6. Quint の範囲と見直し

`crates/fraktor-actor/specs/system_termination.qnt` は通常終了の観測列を扱う。既存の actor_termination.qnt が表す mailbox 内の停止を、ここでは個体ごとの完了一手に縮めた。

- (a) 壊した版を一時ディレクトリで実行した。finish の先行条件を外すと最初に user が現れ、一回限りの条件を外すと leaf, leaf が現れた。どちらも invariant 違反（seed 0x1、8 手）。
- (b) 同じ seed、8 手、100 本で pending と complete に各100本、siblingFirst に26本到達した。ordinaryTest はもう一方の兄弟順を通る。
- (c) request は terminate_system の入口、leaf/sibling/parent と systemChild は E2540 の finish、user/system/root は guardian の通知直前に対応する。現行の stop_all はこの対応を飛び越す。実装レビューでは各通知が子の完了の後にあるかを照合する。
- (d) 初期化済みの有限木、通常終了一回、登録済み system hook ゼロを仮定する。並行スケジューリングの公平性、再起動、panic、実セルを持たない参照の実装、台帳は範囲外。サンプル実行で違反は観測されなかった。進行不能の一般的な排除は主張しない。

## 7. 差の一覧

`docs/pekko-differences.md:30` は実装と red 例の通過までは open。復元時にセルの post_stop と function ref の子の通常終了を記し、状態を closed にする。47 行の #348 の再送の説明から stop_all 依存を取り除く。84 行の #409 は通常終了で解消した部分だけ更新し、障害時の順は別途検証する。4 行の索引は一覧に残る issue と整合させる。台帳は移植先独自の検査なので差の行は増やさない。
