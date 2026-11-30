# #301 再起動失敗を親の監督に戻す

基点は fraktor-ng-rs `d1f905a9c0aac9dfcfb78a8d97f6f60b64163508`、比較対象は Apache Pekko 2.0.0 `9fbd2283b1cf701c90a1223bf621942c191db61f`。引き継ぎ調査は `/tmp/fraktor-301-intake.HBH13r/report.md`。この文書の試験結果はソースから導いた期待値で、実行による判定は独立設計レビュー後に行う。 [#301](https://github.com/j5ik2o/fraktor-ng-rs/issues/301)

## 原典と基点の差

| 観測点 | Pekko 2.0.0 | 基点の fraktor |
| --- | --- | --- |
| 失敗を受け取る側 | `finishRecreate` が構築または `postRestart` の例外を `PostRestartException(actor, thrown, originalCause)` に包む。セルを再 suspend し、再起動前の生存子を除いて suspend し、直接の親へ同じ ref/UID の `Failed` を一通送る | 子自身が `RuntimeException` のログを出し、親の表に停止印を付け、その実行中に停止する。親に二度目の `Failed` が届かない |
| 既定の判断 | `PostRestartException` は `ActorInitializationException` の派生型なので親が Stop。トップレベルは `/user` が判断する | 停止する。親による二度目の判断と監督由来のログがなく、失敗した新個体の `post_stop` も走らない |
| カスタム Restart | 親の decider が Restart を返し、再試行枠があれば同じ ref/UID で次の個体を構築する。fatal のため失敗した個体の `preRestart` は飛ぶ | 親の decider は初回の receive 失敗だけを受け取り、二度目の Restart を選べない |
| フック失敗後の最終 Stop | 新個体はフックの前にセルに入っている。Stop 時のセルの個体で `postStop` が走り、watcher に終了が届く | 新個体の代入はフックの後。フックが失敗すると旧個体が残り、停止フックを抑止する |

[Pekko dungeon/FaultHandling.scala:215–257,278–314](https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala#L215-L314) · [ActorCell.scala:641–668](https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala#L641-L668) · [Actor.scala:238–265](https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/actor/Actor.scala#L238-L265) · [FaultHandling.scala:214–227](https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/actor/FaultHandling.scala#L214-L227) · [Rust executor_value.rs:5273–5320](../../crates/fraktor-actor/src/kernel/executor/executor_value.rs#L5273-L5320) · [actor_cell.rs:199–249](../../crates/fraktor-actor/src/kernel/executor/actor_cell.rs#L199-L249)

## 実装で満たす契約

1. **子の失敗処理。** 生存子の控えを取って、前の再起動指示に対応する suspend を一つ解く。通常の失敗参照を消し、新個体を生成してセルに入れ、`post_restart` を実行する。成功した時点で再起動完了を記録し、receive timeout を再設定して生存子へ `Recreate` を送る。捕捉した失敗では fatal を立て、失敗封筒と失敗したフックの behavior stack を消す。同じ実行内で再 suspend し、生存子を除いた子に suspend を送り、親への既存の `Failed` 経路に入る。失敗処理が正常に進む限り、子からは停止印・自己停止・監督ログを出さない。receive 失敗の既存経路は、子を除く条件を増やさずに使う。 [Pekko dungeon/FaultHandling.scala:215–243,278–314](https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala#L215-L314) · [Rust executor_value.rs:4648–4779](../../crates/fraktor-actor/src/kernel/executor/executor_value.rs#L4648-L4779)
2. **親の判断。** `FailureKind::PostRestart` を公開列挙型に追加し、カスタム decider に同じ子参照とこの区分を渡す。完全な `match` を使う呼び出し側には新しい分岐が要る。既定の答えは Stop。初回開始に限った再試行設定の意味を保ち、`PostRestart` を再試行するには decider が Restart を返す。all-for-one でも decider が選んだ答えと兄弟への適用範囲を両立させる。新しい区分は失敗した個体の生成時に指定した戦略の分岐を通さず、Pekko と同じく親が子に適用する戦略に渡す。セルを持つ親は子の参照と世代を検査してから処理し、トップレベルでは既存の `/user` のインライン経路を使う。再試行枠の消費と停止印は既存の親の処理に委ねる。 [Pekko dungeon/FaultHandling.scala:305–318](https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala#L305-L318) · [Rust executor_value.rs:4790–5015](../../crates/fraktor-actor/src/kernel/executor/executor_value.rs#L4790-L5015) · [supervisor_strategy.rs:307–359](../../crates/fraktor-actor/src/kernel/supervision/supervisor_strategy.rs#L307-L359)
3. **失敗の原因。** `Failure` と `RestartCause` の内部表現で子参照、今回の失敗の型と文、および元の再起動原因を保持する。再失敗のラッパーから元の原因をたどれる形にする。親の監督由来の `Error` は一判断につき一件、子の path、`PostRestartException` の原因名、元の例外型を含むラッパーの文、今回の内側の例外の表示文を持つ。Rust の型名は #336 の表記に従い、ログクラスは Rust の既存の表現を使う。 [Pekko Actor.scala:238–265](https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/actor/Actor.scala#L238-L265) · [FaultHandling.scala:365–418](https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/actor/FaultHandling.scala#L365-L418) · [Rust system_message.rs:32–69](../../crates/fraktor-actor/src/kernel/dispatch/system_message.rs#L32-L69)
4. **fatal と個体。** fatal はセルの状態で、次の `pre_restart` を省く。Pekko の `clearFailed` は `FailedRef` だけを消すので、再試行成功後にも fatal は残る。fatal は通常の失敗参照と排他的にし、後続の失敗参照の記録でも上書きしない。通知の発生と数は suspend および system message の処理で追う。fatal 自体は suspend の深さ、親の判断待ち、停止理由、最終フックの可否を表さない。親が Stop を選ぶと、その時点でセルに入っている個体で停止フックを走らせる。構築の途中で失敗した場合は新個体がセルに入っていない。`newActor` は成功時にだけ `_actor` を差し替え、`finishRecreate` の catch は `clearActorFields` でそれを null にしないため、旧個体が残り得る。旧個体の既定 `preRestart` が `postStop` を呼んだあとでも、Stop 時にその個体が残っていれば `postStop` の対象になる。基点で factory が失敗したときの `post_stop == 1` は暫定期待として扱い、独立レビュー後に Pekko で個体番号を記録して確定する。 [Pekko dungeon/FaultHandling.scala:72–118](https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala#L72-L118) · [同:247–257](https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala#L247-L257) · [ActorCell.scala:641–668](https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala#L641-L668) · [同:737–745](https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala#L737-L745)
5. **待ちと再生。** 最後の子が終了して Recreation の待ちを抜けた場合、再起動失敗による再 suspend 後の状態は 1。状態 2 で取り置いた `Recreate` は戻って実行できる。状態 1 で取り置く `Failed` は条件を再評価する。親が送る Stop との全順序は加えない。再生された `Recreate` が先なら `pre_restart` を飛ばして個体 3 の `post_restart` が走り、それから Stop が届けば個体 3 の `post_stop` が走る。この間に親が受け取る個体 2 の `Failed` は、同じ ActorRef と世代に対する通知として有効。既定 decider を使う all-for-one では兄弟も止める。 [Pekko ActorCell.scala:501–551](https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala#L501-L551) · [FaultHandling.scala:554–565](https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/actor/FaultHandling.scala#L554-L565) · [設計 §11.13.15](issue-234-multithread-executor.md#111315-選ばなかった形)

### FSM の構築境界

直接 `Props` が返す裸の `Fsm` の初期遷移を、再構築時にセルへ入れる前に実行する。実装の入口は `Actor` の既定 no-op の内部用フックとし、`Fsm` 自身だけが初期化を引き取る。初期化成功後の既定 `post_restart` → `pre_start` による二重実行を防ぎ、普通の起動とラッパーからの `Fsm::pre_start` は現在の入口を通す。裸の初期化で panic した場合、panic 前に予約したタイマー操作を失わないよう `TimerFlushGuard` の仕組みを製品経路で再利用し、候補個体の停止フックは呼ばない。親の Stop 後に新タイマーを進めると対象 ref 宛ての DeadLetter が一件出る。ラッパー自身の `pre_start` 失敗は導入済みの個体で起きるので、ラッパーが停止時に委譲する FSM のフックで新タイマーを取り消す。旧個体が意図して残したタイマーの DeadLetter も検査する。この二つを確認して一時的な `drop_fsm_timers_scheduled_after` を外す。 [#301 の FSM 追記](https://github.com/j5ik2o/fraktor-ng-rs/issues/301#issuecomment-7241873351) · [Rust fsm.rs:842–871,959–983](../../crates/fraktor-actor/src/kernel/actor/fsm.rs#L842-L871) · [fsm_timer_flush.rs](../../crates/fraktor-actor/src/kernel/actor/fsm_timer_flush.rs) · [fsm_test.rs:735–809](../../crates/fraktor-actor/tests/fsm_test.rs#L735-L809)

## 子を持たない最小回帰

同じ fixture を Pekko と Rust に用意する。実行を手動で進められる dispatcher を使い、外の probe が child ref/UID、個体番号付きフック、Ping の返答、型付き `Error`、`Terminated` を記録する。親のカスタム decider の呼び出しは別の記録に残す。子は親の戦略を継承する経路で作る。watch と購読の成立を確かめ、個体 1 の Ping に返答が来てから receive を一度だけ失敗させる。個体 2 だけが `post_restart` で別の原因を出す。Pekko の既存 `SupervisorSpec` は構築失敗後の 3 回目の構築と Pong を補強する。以下のフック失敗例は別に確かめる。 [Pekko SupervisorSpec.scala:421–460](https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor-tests/src/test/scala/org/apache/pekko/actor/SupervisorSpec.scala#L421-L460) · [Rust pre_restart_exception_spec.rs](../../crates/fraktor-actor/tests/pre_restart_exception_spec.rs)

| 例 | 合格に必要な外部観測 | 基点で予想する赤 |
| --- | --- | --- |
| 既定 Stop | 個体 1 の既定 `pre_restart` 由来の `post_stop(1)`、個体 2 の `post_restart(2)` 開始、`post_stop(2)`、同じ ref の生存確認済み `Terminated` 一通。イベントは初回の receive 失敗一件と `PostRestartException` 一件。既定の親のほか `/user` でも確認する | `Terminated` は成立する。`post_stop(2)` とラッパーのログが欠ける |
| カスタム Stop | 同じ子について親が receive 失敗で Restart、二度目の失敗で Stop を一回ずつ選び、上と同じフック、ログ、終了を観測する | 二度目の判断が欠ける |
| カスタム Restart | 十分な再試行枠で親が同じ子について二回 Restart。`post_restart(3)` が成功し、元の ref に送った Ping に個体 3 が返す。途中の `pre_restart(2)`、`post_stop(2)`、`Terminated` は 0。明示的な Stop で `post_stop(3)` と終了を回収する | 親の二度目の呼び出しがなく、個体 3 の返答がなく、初回の試行で終了する |

最初の赤はカスタム Restart の親 decider の呼び出し回数を確認する。既存 API だけでコンパイルして全失敗に Restart を返すと、基点で受け取れるのは一回。個体 3 の返答のタイムアウトや提案した列挙値の未定義を赤の理由にしない。既定 Stop の赤は `post_stop(2)` の欠落でも独立に確認する。実装後は decider が受け取る区分が `MessageHandling`、`PostRestart` の順であることを追加で検査する。イベント購読者の受信順を watcher の受信順と比較せず、フックと因果関係は fixture 自身の記録で確認する。親が答える前に Ping を積む検査は、手動スケジュールで子が suspend 中であることを決めてから行う。

拡張回帰では、§11.13.15 の (a) all-for-one の兄弟の Stop、(b) 保持した `Recreate` による個体 3 の生成と `post_restart`、(c) 親が停止させた時点の個体の最終フックを確認する。G2 の暫定完全列は、固定したスケジュールの (b)(c) と、終端・生存子・フックの因果関係を検査する形に更新する。再試行枠切れ、構築失敗とフック失敗、裸とラッパーの FSM も検査する。FSM の時刻は手動で進め、ref とタイマー固有のメッセージで DeadLetter を数える。 [Rust G2](../../crates/fraktor-actor/src/kernel/executor/executor_value_test.rs#L3921-L4006) · [設計 §11.13.15](issue-234-multithread-executor.md#111315-選ばなかった形)

## Quint の正負対照

`actor_termination.qnt` の現行 `Fixed` と `aFailedRestartOnlyStops` は即時停止する暫定実装を表す。緑は基点の回帰を確認する材料に限る。レビュー後のモデルでは、`finishRecreate` からの `PostRestart` 通知を親の `Failed` 処理から独立した遷移にする。参照と世代、失敗の種類と試行を区別し、suspend 深さ、fatal、セル内の個体番号、親の方針と再試行枠を別に持つ。ログの文と FSM タイマーはランタイムの回帰で確かめる。 [現行 actor_termination.qnt](../../crates/fraktor-actor/specs/actor_termination.qnt#L1005-L1016)

| 確認する性質 | 正しい遷移を通る例 | 一箇所を誤らせる負の対照 |
| --- | --- | --- |
| 失敗した再構築一回につき、同じ ref/世代への通知が一通。適格な親が一回判断する | 子なしで再 suspend して通知を積む。親を動かすまで子は通常受信できず、自己停止もしない | 直接停止、通知欠落、通知二重、再 suspend 忘れを個別に検出する。旧 `StopAtTheTail` の代わりに、子が自分へ `Terminate` を積む変更も親の判断以前の自己停止として検出する |
| 既定は Stop。カスタム Restart は親の枠が許せば進む | 既定 Stop では個体 2 の最終フック一回。Restart では同じ ref で個体 3 が通常受信。枠切れと全員対象の Stop では親が該当参照を停止させる | すべて Stop、既定も Restart、最終フック脱落、兄弟の停止漏れをそれぞれ検出する |
| fatal が立っていると再起動前フックを飛ばす。セルに入った個体の最終フックは行う | fatal を維持して個体 2 の `pre_restart` を飛ばす。子待ちから戻した `Recreate` で個体 3 を作り、その後の Stop で個体 3 のフックを一回記録する | fatal 後に `pre_restart` を実行する、待ち解除後の `Recreate` を捨てる、fatal だけを理由に `post_stop` を省く変更を個別に検出する |
| #336 の `pre_restart` 失敗は記録して再起動を続ける | `pre_restart` の失敗後にも再構築が進み、fatal を立てず、今回の失敗通知を追加しない | `PreRestartPanicFatal` を専用の性質で検出する |

決まった `run` で各正の経路が実際に成立することを確認し、同じ起点から負の対照を走らせて対応する性質が破れることを確認する。非到達、構文エラー、タイムアウトを対照の検出に数えない。通知回数は失敗を処理した遷移以降の状態で確かめ、親が処理し終わることは親に順番を渡す決定的な `run` で確認する。仮に親が先に走る場合と取り置いた再起動を子が先に処理する場合の双方を許す。探索の追加証拠には使用した Quint 0.32.0、コマンド、seed、手数、試行数と違反時のトレースを残す。 [CI の Quint チェック](../../scripts/quint-check-specs.sh)

## レビューと検証の順序

1. 独立設計レビューでは固定 SHA の差分を読み、親の選択、公開 `FailureKind` の追加、fatal の持続、factory 失敗後の残存個体、FSM の構築境界、G2 の部分順序を原典と照合する。
2. 承認後、回帰担当が Pekko の対応例と基点の Rust を同じ外部観測で走らせ、Rust の最初の失敗アサーションとログを保存する。その後、Quint の正負対照と実装を進める。
3. 実装後に同じ回帰を再実行し、関連する #336・guardian・FSM・G2 と Rust のワークスペース試験を通す。`npm ci` 後に `bash scripts/quint-check-specs.sh` を実行する。最終判定はレビュー、基点の赤、変更後の緑、Quint の対照、必須 CI の記録で行う。

公開 `Directive` の Resume/Escalate、#482 の終了フックの失敗で読む封筒、#486 の停止待ちの失敗参照は別件として扱う。 [#301 の guardian 追記](https://github.com/j5ik2o/fraktor-ng-rs/issues/301)
