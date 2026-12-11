# 設計：actor_termination.qnt を Apalache の登録の対象外にする（#1743）

[Issue #1743](https://github.com/ideo-plus/fraktor-rs/issues/1743) の結論の記録である。

次の 2 本は `quint-verify/` に登録せず、Apalache の有界モデル検査にはかけない。

- `crates/fraktor-actor/specs/actor_termination.qnt`（モデル、約 88KB）
- `crates/fraktor-actor/specs/actor_termination_tests.qnt`（`quint test` の 109 本の run）

モデルの意味論、アクターの数、欄は変えない。代わりに、下の「代わりに受け持つ検証」が CI でこの仕様を検査する。

`scripts/check_mbt_gate_scan.py` の `APALACHE_EXEMPT_QNT_SPECS` は、この 2 本の `quint-verify/` の未登録を `UNREGISTERED_QNT` から外す。外れるのは、この文書が実在してそれぞれのパスを書いている間だけである。

## なぜ Apalache にかけないか

1 仕様の目安は 60 秒で、48 秒（目安の 80%）を超えると警告が出る。この仕様は、どう分けても、どう表し直しても、どの状態から始めても、48 秒に収まらなかった。

実測の条件は次のとおり。

- Apalache 0.62.4、Quint 0.35.0
- DGX Spark のコンテナ（メモリの上限 8GiB）
- `--invariant=invariant`（45 個の検証条件）
- 実測日は 2026-12-11
- メモリはコンテナの cgroup の `memory.peak` で測った

### 1 本のまま

| 構成 | 深さ | 時間 | 内訳 |
|:---|:---|:---|:---|
| `actor_termination` の `init`・`step` | 1 | 106.9 秒 | 型検査（Snowcat）約 30 秒、`runSys` の遷移 1 本の符号化 48.6 秒 |
| 同じ `step` の `mode` を literal の `Fixed` にしたもの | 1 | 79.8 秒 | `runSys` の遷移 23.4 秒 |
| `actor_termination` の `init`・`step` | 5 | 300 秒の打ち切り | — |

費用の中心は 2 つある。1 つ目は、型検査に渡る式の量である。2 つ目は、4 アクター × 約 30 欄のレコードの map を `updA` のたびに書き換える遷移の符号化で、深さに応じて膨らむ。`step` から届かない演算子は Apalache に渡らない。spawn・send・stop・tellRest だけを持つ `step` は、深さ 1 で 21.5 秒だった。

### 案 A：責務ごとに分ける

モデルを import し、`step` が呼ぶメッセージ種別を絞った仕様を作った。

- life：Create・Terminate・ChildTerm。失敗は起きない
- decide：Create・Failed・Suspend・Resume と receive の失敗
- restart：Recreate・Terminate・ChildTerm・SupervisorStop・SelfStopAfterRestart と receive の失敗

初期状態は 2 通り試した。1 つはモデルの `init`、もう 1 つは p・c1・c2・g が Alive の木を組み終えた状態である。

| 分割 | 初期状態 | 深さ 2 | 深さ 3 |
|:---|:---|:---|:---|
| life | init | 58.5 秒・2.12GiB | 217 秒・3.05GiB |
| life | 組み終えた木 | 48.8 秒・2.04GiB | 376 秒・2.62GiB |
| decide | init | 141 秒・4.34GiB | 未測定 |
| decide | 組み終えた木 | 81 秒・2.98GiB | 528 秒・4.72GiB |
| restart | init | 156 秒・7.94GiB | 未測定 |
| restart | 組み終えた木 | 151 秒・5.07GiB | 8GiB を超えて OOM |

深さ 2 でも 48 秒に収まる分割は無かった。メッセージ種別をすべて持つ分割は、qualified import の下で Quint の flattening が内部エラー（QNT404）になり、測れなかった。

深さ 3 までに SupervisorStop・SelfStopAfterRestart・unwind はどの分割にも届かない。1 本のままの仕様の深さ 5 でも届かない（`quint run`、10 万本）。

### 案 B：actors の map を表し直す

`actor_termination.qnt` が `actors` に触れるのは、`act`・`updA`・`init` の 3 か所だけである。そこで写しを 2 つ作った。

- R1：アクターごとの Actor のレコード
- R2：アクター × 欄ごとの 4 × 28 本の欄

どちらの写しでも `quint test` の 109 本は通った。測ったのは、spawn と Create の処理だけの分割の深さ 3 である。

| 表し方 | 時間 | メモリのピーク |
|:---|:---|:---|
| 今の map | 162.2 秒 | 2.71GiB |
| R1 | 156.5 秒 | 3.36GiB |
| R2 | 状態 2 で OOM | 8GiB 超 |

R1 は 4% しか縮まず、半分には届かなかった。

### 案 C：quint test が固定した状態から 1 歩

`quint test` の run が通る具体的な状態を literal の初期状態にし、モデルの `step` を 1 歩だけ検査した。親の postRestart が失敗して SupervisorStop(ROOT) が積まれた状態（P2）の深さ 1 は、245.9 秒・8.00GiB（コンテナの上限）で `[ok]` になった。目安の約 5 倍である。

## 代わりに受け持つ検証

どれも CI の必須の経路で流れる。

| 検証 | 中身 | CI で流れる所 |
|:---|:---|:---|
| `quint test` | `actor_termination_tests.qnt` の 109 本の run。正しい設計の run と、壊したモード（`Mode`）の run の両方がある。壊したモードの run は、不変条件が破れることを `expect` で確かめる | `ci.yml` の `quint` ジョブの specs の段（`scripts/quint-check-specs.sh`）。件数が run の数と違えば落ちる |
| `quint run` の正の対照 | `--invariant=invariant --max-steps=20 --max-samples=10000`。2 本とも流す | 同じ段（`scripts/quint-check-specs.sh`） |
| `quint run` の負の対照 | `scripts/quint_actor_termination_evidence.py` の壊した写しのうち、不変条件を破るべき 9 本。seed を固定し、それぞれ `[violation]` を求める。反例（`--mbt` の ITF）に、仕様から外れる最初の歩み、つまり写しが変えた action（`runSysMode`・`receiveMode`・`stopMode`）でその写しの差が出る歩み（例：子の終了を待ち始めた actor の suspend が増えない、閉じたメールボックスにシステムメッセージが積まれる）があることも照合し、無ければ退けたと数えない。同じ組（action と差）を、元の仕様の `quint run` 100 本が 1 歩も取らないことも確かめる | 同じジョブの mutants の段の `quint mutants of actor_termination.qnt`（`scripts/quint_actor_termination_mutants.py`） |
| fixture と仕様の一致 | `scripts/quint_fixtures/actor_termination.py` が、run と 24 個の Mutant から 25 本の traces を作り直す | 同じジョブの fixtures の段（`scripts/quint_run_fixtures.py --check`） |
| 1:1 の Rust の MBT | `mbt-replays/actor-termination.json`（正）と `mbt-replays/actor-termination-mutants.json`（負）。kernel の実際の系で traces を再生し、壊したモードの traces を退ける | `kernel-no-std` ジョブ。`crates/fraktor-actor/tests/*` を変えた PR と main への push で流れ、`MBT replays are selected` が試験の選択を確かめる |

`quint` ジョブの specs・fixtures・mutants の段は、仕様の入力（`.qnt`・fixture・登録・`scripts/quint*`）を変えた PR とマージグループで流れる（`scripts/ci_quint_parts.py`）。main への push では、すべての段が流れる。mutants の段（上限 5 分）は、specs の段が上限 20 分に近いので（2026-12-11 の main への push の ubuntu-latest で 18.4 分と、20 分での時間切れ 2 回。2026-12-10 のマージグループでも時間切れ 2 回、#2333）、この検査と `quint_condition_one_mutants.py` のために分けた。

## 個々の要素を Apalache で受け持つ登録済みの仕様

`actor_termination.qnt` は、停止・監督・watch を 1 つの木にまとめた統合の仕様である。その要素のそれぞれは、次の焦点の仕様が `quint-verify/` に登録され、Apalache で検査されている。

| 仕様 | 受け持つ要素 | max_steps／full |
|:---|:---|:---|
| `system_termination` | 個々の停止と系の終了が共有する finish、ガーディアンの失敗による終了 | 6／8 |
| `termination_callback_end` | 終了の callback が始める系の終了と、その callback を待つこと | 5／6 |
| `termination_drive_handoff` | pool の上の系の通常の終了を、どの文脈が進めるか | 12／14 |
| `death_watch` | Watch・Unwatch・DeathWatchNotification、停止の T1 の unwatch、T4 の親を先にする通知 | 5／6 |
| `bounded_death_watch` | 満杯のメールボックスが Terminated を断るとき | 5／8 |
| `child_terminated_siblings` | 親の child-terminated のフックが受け取る子 | 5／8 |
| `constructor_children` | 名前の予約、再作成と停止が子の終わりを待つこと | 5／8 |
| `child_order` | 2 人の子への親の判断の順 | 2／2 |
| `supervisor_strategy` | OneForOne・AllForOne、一時的な停止、再起動のフックの順、入れ子の一括の再起動 | 4／5 |
| `post_restart_supervision` | postRestart の失敗、G2 の待ちと Suspend・Recreate の組、systemInvoke の中の replay | 5／8 |
| `escalate_supervision` | 監督者が判断を公開すること、エスカレートの原因、/user の戦略が最上位の終わりを知ること | 3／5 |
| `death_pact_supervision` | 扱われない Terminated（DeathPactException と既定の Stop） | 5／8 |
| `actor_error_supervision` | ActorError と panic の失敗の経路の合流 | 6／8 |
| `stash_unstash_failure` | unstash 中の失敗で PostStop・PreRestart を送る相手 | 8／10 |
| `monitor_watch_termination` | stream の Flow.monitor と watchTermination の終わり | 6／8 |

## 範囲と限界

- Apalache の網羅は、上の焦点の仕様のそれぞれの中に限られる。この 2 本の状態空間（4 アクターの木で停止・監督・watch が交わるところ）を、有界の深さまで網羅する検査は無い。
- `quint test` の 109 本は、選んだ経路を固定する。`quint run` は乱数の模擬で、20 歩・1 万本を見る。どちらも全到達の網羅ではない。
- 1:1 の MBT は、traces になった run と Mutant の経路を、実際の系で確かめる。

## 再評価の条件

Quint・Apalache か Veil のバックエンドが速くなって予算に収まる場合、または個々の仕様では拾えない横断の不変条件が出た場合は、`actor_termination.qnt` を縮めずに、専用の焦点の仕様を足す。
