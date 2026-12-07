# SRS・EARS・Gherkin のリバース生成とトレーサビリティ設計案（#1826 試行：death_watch）

`docs/design/verification-chain.md`（#1614）が示す「SRS と EARS → Gherkin → Quint → MBT / Lean」の鎖のうち、未整備の上流（SRS・EARS・Gherkin）を既存の Quint 仕様（`.qnt`）と原典 Apache Pekko v2.0.0 からリバースで起こし、双方向にたどれる形にする設計案である。

本設計は `death_watch` 領域での試行を対象とする。検証機（CI で切れ目を落とすスクリプトと workflow）の設計・実装は別担当が受け持つため、本書では検証機が読むデータ構造と検査要件の境界までを定める。

## 1. 置き場と ID の振り方

### 1.1 ディレクトリ構成の比較

複数の PR が単一の大きな表（例：`docs/requirements.md` の 1 ファイル）へ行を足す構成は、マージキューでのコンフリクトと差し戻しの原因になる（#1710・#1416 の学び）。そのため、ファイルを領域単位または項目単位に分離する。

| 案 | 配置例 | 利点 | 欠点 | 採否 |
|---|---|---|---|---|
| **案 A：領域ごとのディレクトリ** | `specs/requirements/<domain>/{srs.yaml, ears.yaml, scenarios.feature, links.yaml}` | 異なる領域の PR は絶対に衝突しない。1 領域の全体像を 4 ファイルで俯瞰でき、レビュー負荷が低い。 | 同一領域を 2 本の PR が同時に編集すると衝突しうる。 | **採用** |
| **案 B：1 項目 1 ファイル** | `specs/requirements/<domain>/ears/EARS-DW-001.yaml` | 同一領域内の並列 PR でも別項目なら衝突しない。 | 1 領域で 30〜50 ファイルに増え、一覧性とレビュー性が落ちる。 | 不採用 |

`specs/requirements/<domain>/` の 4 ファイルは手書き（またはリバース生成してコミットする正本）とし、全体のトレーサビリティ表は生成物とする（手編集しない）。

### 1.2 ID 体系

領域間の採番衝突を防ぐため、ID に領域の略称（`domain_code`）を含める。グローバル採番表は置かない。

| 層 | ID 形式 | 例 | 意味 |
|---|---|---|---|
| SRS | `SRS-<CODE>-<NNN>` | `SRS-DW-000` | `000` は領域の最上位要求（「Pekko v2.0.0 と観察できる振る舞いが同じ」）。`001` 以降は機能群の要求。 |
| EARS | `EARS-<CODE>-<NNN>` | `EARS-DW-001` | 定型 5 種のいずれかで書いた単一の要求文。必ず 1 つの `SRS-*` を親に持つ。 |
| Gherkin シナリオ | `SCN-<CODE>-<NNN>` | `SCN-DW-001` | `.feature` 内の 1 シナリオ。タグ `@SCN-DW-001` と `@EARS-DW-001`（複数可）を持つ。 |

`domain_code` の重複検査は PR ごとではなく日次定時 workflow で全領域を横断して行う。

## 2. 書く言語（日本語既定 vs 英語キーワード案）

既定の記述言語は **日本語** とする。Gherkin は公式の `# language: ja` を使い、EARS は日本語の定型 5 種を機械検査する。識別子（ID・タグ・`.qnt` のシンボル名・ファイルパス）は ASCII に統一する。

### 2.1 日本語 EARS の定型 5 種

各 EARS 項目は `pattern` フィールドに 5 種のいずれかを明示し、`text` が対応する正規表現を満たすことを検証機で検査する。

| `pattern` | 日本語名称 | 定型（語頭と語尾を固定） | 検査用正規表現の骨子 |
|---|---|---|---|
| `ubiquitous` | 常時 | `<主語>は、常に<応答>なければならない。` | `^.+は、常に.+なければならない。$` |
| `event_driven` | 事象 | `<トリガ>とき、<主語>は<応答>なければならない。` | `^.+とき、.+は.+なければならない。$` |
| `state_driven` | 状態 | `<前提状態>の間、<主語>は<応答>なければならない。` | `^.+の間、.+は.+なければならない。$` |
| `unwanted` | 望ましくない振る舞い | `もし<異常条件>場合、<主語>は<応答>なければならない。` | `^もし.+場合、.+は.+なければならない。$` |
| `optional` | 任意の機能 | `<機能条件>がある場合、<主語>は<応答>なければならない。` | `^.+がある場合、.+は.+なければならない。$` |

語頭の目印（`常に` / `〜とき、` / `〜の間、` / `もし〜場合、` / `〜がある場合、`）を排他的にし、語尾を義務表現の `なければならない。` に統一する（サ変動詞以外の「送らなければならない」「完了させなければならない」を自然に書くため）。これにより、どの定型に属するかを文字列から一意に判定できる。

### 2.2 日本語既定案と英語キーワード案の比較

| 観点 | 日本語既定案（採用） | 英語キーワード案（比較対象） |
|---|---|---|
| レビュー負荷 | オーナー・中将・元帥の議論と既存設計文書（`docs/design/`）が日本語であり、意図のズレに気づきやすい。 | 英語の原文を頭の中で訳す手間が増え、微妙なニュアンスの誤認が起きやすい。 |
| EARS 構文の機械検査 | 定型 5 種の語頭・語尾を固定すれば正規表現で厳密に検査できる。ただし日本語の助詞揺れを抑える規約が必要。 | `When / While / If ... then / Where ... / The <system> shall` の既存テンプレートをそのまま使え、構文規則が単純。 |
| Gherkin ツール互換 | Cucumber/Gherkin 公式の `# language: ja`（`機能:`・`シナリオ:`・`前提`・`もし`・`ならば`・`かつ`）が使える。 | デフォルトの `# language: en` がそのまま使える。 |
| 原典 Pekko との対照 | 原典 Spec の英語テスト名・型名はコード表記でそのまま残すため照合できる。 | 原典 Spec の文言を直接引用しやすい。 |
| 移行コスト | 既存の `docs/design/`・`docs/guides/` の日本語運用と一貫する。 | 上流要求だけ英語になり、設計文書と用語が二重化する。 |

## 3. 状態（`reverse-draft`・`reviewed`）と切り替え手順

リバースで起こした SRS・EARS・Gherkin は、既存の `.qnt` と原典からの推測を含む。そのため、`reverse-draft` 状態の項目を「承認済みの要求」として扱ってはならない。

### 3.1 状態の定義

- `reverse-draft`: Quint 仕様と原典 Pekko v2.0.0 からリバースで起こした初期状態。未承認。
- `reviewed`: 人間が原典 Pekko v2.0.0 と照合し、要求の粒度・観察可能性・根拠の正確さを承認した状態。

### 3.2 `reverse-draft` から `reviewed` への切り替え手順

1. **実施者**: オーナー、またはオーナーが指名した人間のレビュー担当。エージェント単独では `reviewed` に変更しない。
2. **確認観点**:
   - 指している原典 Pekko v2.0.0 の `file:line` が実在し、記述内容が原典の意味論と一致していること（v1.7.1 の行番号の混入が無いこと）。
   - EARS の文が内部実装の都合ではなく、外部から観察可能な振る舞いまたは契約を述べていること。
   - `.qnt` に書かれていない原典 Spec の振る舞いが隠されず、`pekko_spec_gaps` または別仕様への参照として記録されていること。
3. **記録方法**: 対象項目の `status` を `reviewed` に変更し、`reviewed_by`（GitHub ID）と `reviewed_at`（`YYYY-MM-DD` または PR 番号）を追記する。Gherkin の `.feature` 側も対応タグを `@status:reverse-draft` から `@status:reviewed` へ更新する。

## 4. Quint・MBT・原典の `file:line` との結び方

### 4.1 3 案の比較

前提として、`.qnt` ファイル自体は書き換えない（#1826 の「やらないこと」）。

| 案 | 結びの置き場 | 利点 | 欠点 | 採否 |
|---|---|---|---|---|
| **案 1：領域ごとの `links.yaml`** | `specs/requirements/<domain>/links.yaml` | 既存の `.qnt`・`quint-verify/`・`mbt-replays/` のスキーマに手を入れずに済む。`death_watch.qnt` のように `quint-verify/death_watch.json` が存在しない領域でも一貫して置ける。対象外理由や原典ギャップも同居できる。 | `.qnt` 側だけを変更したときに更新漏れが起きうる（検証機の逆方向網羅検査で防ぐ）。 | **採用** |
| **案 2：既存の `quint-verify/*.json`・`mbt-replays/*.json` に追記** | 既存 JSON に `ears_ids` 等を足す | ファイル数が増えない。 | `death_watch.qnt` は `quint-verify/death_watch.json` が無く `bounded_death_watch.json` のみ。`mbt-replays/` も通常と mutant で 2 ファイルに分かれており、結びが分散する。既存スキーマ検査にも影響する。 | 不採用 |
| **案 3：`.qnt` 内の構造化コメント** | `// @EARS-DW-001` を `.qnt` に書く | 仕様の直近に置ける。 | `.qnt` の変更は `check_pr.sh` で Rust 変更扱いになり CI 負荷が上がる。`.qnt` を書き換えない制約に反する。 | 不採用 |

### 4.2 `links.yaml` のデータ構造

`specs/requirements/<domain>/links.yaml` は次の 5 セクションを持つ。

- `domain` / `domain_code` / `pekko_ref`（例：`v2.0.0`、`9fbd2283b1cf701c90a1223bf621942c191db61f`）
- `quint_spec`: 対象 `.qnt` パス、モジュール名、モデル内部補助アクション（`init`・`initWith`・`failUnchanged` など要求へ直接結ばない定義の明示一覧）、関連 `mbt-replays/*.json` パス
- `scenario_links`: 各 `SCN-*` から以下への対応
  - `ears_ids`: 親 EARS ID の配列
  - `quint_runs`: 対応する `.qnt` の `run` 名（正の証人・負の対照）。対象外の場合は空配列とし `quint_excluded_reason` を必須とする
  - `quint_invariants`: 対応する `.qnt` の不変条件名
  - `quint_actions`: 対応する `.qnt` の `action` 名
  - `mbt_replays`: 対応する `mbt-replays/*.json` パスと Rust MBT テスト名（対象外なら理由を `mbt_excluded_reason` に書く）
  - `rust_tests`: 対応する Rust Spec テスト（`path::fn_name`）
  - `pekko_sources`: 原典 Pekko v2.0.0 の `path:start-end` の配列
- `pekko_spec_gaps`: 原典 Spec にケースがあるが、対象 `.qnt` に対応が無い・または不変条件に漏れがある項目の一覧（`pekko_source`、`rust_test`、`gap_kind`、`other_spec`、`issue`、`note`）

## 5. リバース生成の手順

1. 対象 `.qnt` の `action`・`invariant`・`run`（正の証人と負の対照）を全件棚卸しする。
2. 各 `run` および `invariant` に対し、受け入れの具体例として Gherkin シナリオ（`SCN-*`）を 1 件以上起こす。
3. シナリオが検証しているルールを抽出し、観察可能な振る舞いとして日本語 EARS 定型 5 種のいずれかに当てはめる（`EARS-*`）。
4. EARS を機能群ごとに SRS 要求（`SRS-*`）へ束ね、最上位 `SRS-<CODE>-000` にぶら下げる。
5. `git -C ~/Sources/github.com/j5ik2o/pekko show v2.0.0:<path>` で原典 Pekko v2.0.0 の実在と行番号を確認し、`links.yaml` に `SCN ⇔ EARS ⇔ Quint ⇔ MBT ⇔ Rust 試験 ⇔ 原典` の結びを書く。
6. 原典 Spec にあって `.qnt` に対応が無いケースや不変条件の穴を `pekko_spec_gaps` に記録する（`.qnt` は変更しない）。
7. トレーサビリティ表生成スクリプトを実行し、孤立項目や未接続の Quint 定義が無いことを確認する。

## 6. 検証機（別担当）へ渡す検査要件の案

PR ごとの検査は変更された領域ディレクトリのみを対象とし、全領域の網羅と生成物の鮮度検査は日次定時 workflow に分ける（キューで落ちない運用）。

1. **EARS 定型検査**: 全 `ears.yaml` の項目が、宣言した `pattern` の正規表現に一致すること。
2. **Gherkin 構文とタグ検査**: `scenarios.feature` が `# language: ja` の Gherkin として解析でき、全シナリオが `@SCN-*`・`@EARS-*`・`@status:*` タグを持つこと。
3. **参照整合（正方向）**: 親の無い EARS、シナリオの無い EARS、Quint にも `quint_excluded_reason` にも結ばれないシナリオを落とすこと。
4. **逆方向網羅**: 対象 `.qnt` の `invariant` 構成要素・`step` 内の `action`・`run` のうち、どの `SCN-*`（ひいては `EARS-*`）にもさかのぼれないものを落とすこと（`model_internal_actions` 明示分を除く）。
5. **実在検査**: 指した `.qnt` のシンボル名、`mbt-replays/*.json` のパス、Rust テスト関数名、原典 Pekko v2.0.0 のファイルと行範囲（`v2.0.0` タグ基準）がすべて実在すること。
6. **実行検査**: シナリオに結んだ `.qnt` の `run` が `quint test` で通過すること。
7. **ステータス保護**: `status: reviewed` の項目は `reviewed_by`・`reviewed_at` が空でないこと。
