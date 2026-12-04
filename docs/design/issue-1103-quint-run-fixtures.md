# quint_run_fixtures.py の fixture の置き場所（#1103）

`scripts/quint_run_fixtures.py` は、Quint の名前つき `run` から再生用の fixture（`*_traces.json`）を書き出し、`--check` で照合する。fixture の定義は仕様ごとに `scripts/quint_fixtures/<fixture 名>.py` に置く。本体は、このディレクトリのモジュールを読み込み、実行し、照合するだけにした。

## 置き場所

| ファイル | 持つもの |
|---|---|
| `scripts/quint_fixtures/<fixture 名>.py` | その仕様の `FIXTURE = Fixture(...)`（仕様のパス、出力先、`run`、読むフィールド、変異）と、その仕様だけの定数や関数 |
| `scripts/quint_fixtures/__init__.py` | 共通の型 `Fixture`・`Mutant` と、仕様の文字列を扱う関数（`run_span`、`without_expects`） |
| `scripts/quint_run_fixtures.py` | モジュールの読み込み（名前順）、Quint の実行、書き出しと `--check` |

モジュールの名前が fixture の名前になり、`python3 scripts/quint_run_fixtures.py <fixture 名>` で1つだけ選べる。`FIXTURE` を持たないモジュールがあると、本体はエラーで止まる。

## 足し方

- **新しい仕様の fixture：** `scripts/quint_fixtures/<fixture 名>.py` を1つ足し、`FIXTURE = Fixture(...)` を書く。本体と一覧は触らない。
- **既存の仕様の `run` や変異：** その仕様のモジュールだけを直す。
- 足したら `python3 scripts/quint_run_fixtures.py <fixture 名>` で書き出し、`--check` で照合する。CI は `ci.yml` の「quint run fixtures match the specs」で全モジュールを照合する。

分ける前のファイルに `FIXTURES = {...}` の行を足していたブランチは、その行を `"<名前>": Fixture(` から `FIXTURE = Fixture(` に変え、`scripts/quint_fixtures/<名前>.py` に移す。
