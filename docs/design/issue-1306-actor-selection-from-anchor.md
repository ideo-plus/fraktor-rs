# 任意の anchor から作る公開の `ActorSelection(anchorRef, path)`（#1306）

- 対象 issue: [#1306](https://github.com/ideo-plus/fraktor-rs/issues/1306)（#1269 から切り出し）
- 根拠の原典版: Apache Pekko `v2.0.0` (`9fbd2283b1cf`)
- 解けるケース数: **6 件**（`ActorSelectionSpec.scala` の未移植 6 件すべて。なお #1306 受け入れ条件に挙げられている `forward to selection` は `crates/fraktor-actor/tests/actor_selection_spec.rs:612` に移植済み）
- 前提: `Hash`・`Display`・`to_serialization_format`・`forward` は `#1307`・`#1308` で `crates/fraktor-actor-kernel/src/kernel/actor/actor_selection.rs` に実装済み。
- スコープ外: リモートアドレスの解決（ローカルプロバイダ範囲に限定）。

---

## 1. Pekko `v2.0.0` の根拠（`file:line`）

| 項目 | 原典 `file:line` | 既定の振る舞い・不変条件 |
|---|---|---|
| `ActorSelection.apply(anchorRef, path: String)` | `actor/.../actor/ActorSelection.scala:180` | `path.split("/+")` で分割し `apply(anchorRef, elements)` へ委譲する。先頭・末尾・連続する `/` で生じる空要素は落とす（例: `""` と `"/"` は空列、`"/../*/hello"` と `"../*/hello"` は同一）。 |
| `ActorSelection.apply(anchorRef, elements: Iterable[String])` | `actor/.../actor/ActorSelection.scala:188-201` | 空文字列を除いた各要素を `'?'` / `'*'` 含むなら `SelectChildPattern`、`".."` なら `SelectParent`、それ以外は `SelectChildName` にコンパイルし、`anchor = anchorRef`・`path = compiled` の `ActorSelection` を返す。`ActorSystem` や `ActorContext` を引数に取らない。 |
| `ActorSelection.equals` / `hashCode` | `actor/.../actor/ActorSelection.scala:153-163` | `anchor` とコンパイル済み `path` 要素列の両方で比較・ハッシュ化する。`ActorSelection(c21, "../*/hello")` と `ActorSelection(c21, "/../*/hello")` は同値。 |
| `ActorSelection.toString` | `actor/.../actor/ActorSelection.scala:121-125`（既存 `actor_selection.rs:389-398`） | `ActorSelection[Anchor(<anchor path>#<uid>), Path(/<elements>)]`。`uid == undefinedUid`（0）のとき `#<uid>` は省く。 |
| `ActorSelection.toSerializationFormat` | `actor/.../actor/ActorSelection.scala:132-151`（既存 `actor_selection.rs:228-237`） | `anchor` のパス文字列の末尾に、非空の `elements` があるときだけ `/` 区切りで連結する（`ActorSelection(c2, "/")` は `"pekko://.../user/c2"`、`"../*/hello"` と `"/../*/hello"` はともに `"pekko://.../user/c2/../*/hello"`）。 |
| `ActorSelection.deliverSelection` | `actor/.../actor/ActorSelection.scala:208-260`（既存 `actor_selection.rs:271-343`） | `elements` が空なら `anchor.tell(msg, sender)` へ直接送る。ワイルドカード分岐（`wildcardFanOut = true`）の後に未解決枝が出ても `EmptyLocalActorRef` / `DeadLetter` へ送らず黙って落とす。 |

---

## 2. `fraktor-actor-kernel` の設計（`no_std`・`Arc` 循環なし）

### 2.1 `ActorSelection` の公開コンストラクタ

`crates/fraktor-actor-kernel/src/kernel/actor/actor_selection.rs` に次の 2 つの公開コンストラクタを追加する：

```rust
impl ActorSelection {
  /// Constructs a selection relative to `anchor` from a `/`-separated `path`.
  ///
  /// Mirrors `org.apache.pekko.actor.ActorSelection.apply(anchorRef, path)`.
  /// Repeated, leading, and trailing `/` characters are ignored, matching
  /// Pekko's `path.split("/+")` followed by empty-element filtering.
  pub fn from_path(anchor: ActorRef, path: &str) -> Self {
    Self::from_elements(anchor, path.split('/'))
  }

  /// Constructs a selection relative to `anchor` from path `elements`.
  ///
  /// Mirrors `org.apache.pekko.actor.ActorSelection.apply(anchorRef, elements)`.
  /// Empty elements are discarded; elements containing `*` or `?` become
  /// wildcard patterns, `..` steps to the parent, and all other elements select
  /// a child by name.
  pub fn from_elements<I, S>(anchor: ActorRef, elements: I) -> Self
  where
    I: IntoIterator<Item = S>,
    S: AsRef<str>,
  {
    let compiled_strings: Vec<String> = elements
      .into_iter()
      .map(|element| element.as_ref().to_owned())
      .filter(|element| !element.is_empty())
      .collect();
    let path = ActorPath::new(anchor.path().root().clone(), compiled_strings);
    match anchor.selection_tables() {
      | Some(tables) => Self::new(
        tables.boundary(),
        tables.boundary_gate(),
        tables.dead_letters(),
        anchor,
        path,
        tables.tree_weak(),
      ),
      | None => Self::new(
        Arc::new(NoOpBoundary),
        BoundaryGate::closed(),
        anchor.clone(),
        anchor,
        path,
        Weak::new(),
      ),
    }
  }
}
```

### 2.2 `ActorRef` から `SharedTables` を引く仕組み（`Arc` 循環を作らない）

`ActorSelection::new` はすでに `Executor::anchored_selection`（`executor_value.rs:4287-4297`）と同じ 6 引数 `(boundary, gate, carrier, anchor, path, Weak<ActorTree>)` で任意 anchor の選択を処理できる。不足しているのは「`ActorRef` 単体から所属システムの `SharedTables` を弱参照で取り出す経路」だけである。

1. `crates/fraktor-actor-kernel/src/kernel/actor_ref/actor_ref_value.rs` の `ActorRef` に `owner_tables: Option<Weak<SharedTables>>` を追加する（`DeadLettersEndpoint` がすでに `Weak<SharedTables>` を持つのと同じパターン）。
   - `Weak` のみなので `ActorSystem` / `SharedTables` と `ActorRef` の間に `Arc` 循環は一切生じない（システム終了後の `Weak::upgrade()` は `None` になる）。
   - `PartialEq` / `Eq` / `Hash` は引き続き `(id, generation)` のみを比較するため、`ActorRef` の等価性・ハッシュの意味論は変わらない。
2. `Executor` がローカル `ActorRef` を生成する箇所（top-level・child・guardian・router head・function ref・dead letters・empty ref・test actor）で `.with_owner_tables(Arc::downgrade(&self.shared))` を付与する。
3. `SharedTables`（`executor_value.rs:1301-1316`）にはすでに `boundary`・`routes_closed`（`BoundaryGate`）・`dead_letters`・`tree` が揃っているため、公開ヘルパ（`pub(crate)`）を 4 つ生やすだけで追加状態ゼロで完結する。
4. `owner_tables` が `None` またはシステム終了済みで `upgrade()` が `None` の場合でも、`from_path` / `from_elements` は panic せず `NoOpBoundary` + 閉じた `BoundaryGate` + `Weak::new()` で構築される。これにより：
   - `PartialEq` / `Hash` / `Display` / `to_serialization_format` は終了後・孤立 `ActorRef` でも常に原典どおり動作する。
   - `send_message` は `elements.is_empty()` のとき `deliver_selection` が `anchor.send_message(message, sender)` を直接呼ぶ（`ActorSelection.scala:209-210`）ため、空パスの直接送信も動作する。

### 2.3 既定の振る舞いの整合チェック

- `ActorSelection::from_path(c21, "../*/hello")`:
  - `self.inner.path` は `ActorPath::new(c21.path().root().clone(), vec!["..", "*", "hello"])`。
  - `self.inner.path.root() == self.anchor().path().root()` が成立するため、`original_anchor()` は `c21` 自身を返す。
  - `Display`: `ActorSelection[Anchor(pekko://ActorSelectionSpec/user/c2/c21#<uid>), Path(/../*/hello)]`（`ActorSelectionSpec.scala:348` と完全一致）。
  - `to_serialization_format`: `"pekko://ActorSelectionSpec/user/c2/c21/../*/hello"`（`c2` なら `"pekko://ActorSelectionSpec/user/c2/../*/hello"`、`ActorSelectionSpec.scala:356` と完全一致）。
- `ActorSelection::from_path(c2, "/")` と `ActorSelection::from_path(c2, "")`:
  - `elements` は空。`to_serialization_format` は `"pekko://ActorSelectionSpec/user/c2"`（`ActorSelectionSpec.scala:355` と完全一致）。
- `ActorSelection::from_path(c21, "../../*")`:
  - `c21 -> c2 -> user -> *` を辿り、`/user` 直下の `c1`・`c2` に送信される（`TestProbe` は `/system` 配下なので巻き込まれない）。
- `ActorSelection::from_path(c21, "../../*/c21")`:
  - `c1` 側と `c2` 側の 2 枝にファンアウト（`wildcard_fan_out = true`）し、`c1/c21` は存在しないがファンアウト済みなので dead letters に送らず落とし、`c2/c21` のみに届く（`ActorSelectionSpec.scala:309-317` と完全一致）。

---

## 3. 解ける 6 ケースの一覧と Rust テスト本文（`#[ignore = "https://github.com/ideo-plus/fraktor-rs/issues/1306"]` 付き）

配置先: `crates/fraktor-actor/tests/actor_selection_spec.rs`

| # | 原典行 | 原典ケース名 |
|--:|--:|---|
| 1 | 281 | `An ActorSelection must send messages directly` |
| 2 | 299 | `An ActorSelection must send messages with correct sender` |
| 3 | 309 | `An ActorSelection must drop messages which cannot be delivered` |
| 4 | 337 | `An ActorSelection must compare equally` |
| 5 | 346 | `An ActorSelection must print nicely` |
| 6 | 351 | `An ActorSelection must have a stringly serializable path` |

```rust
use std::collections::hash_map::DefaultHasher;
use std::collections::HashSet;
use std::hash::{Hash, Hasher};

fn hash_of<T: Hash>(value: &T) -> u64 {
  let mut hasher = DefaultHasher::new();
  value.hash(&mut hasher);
  hasher.finish()
}

// 1. ActorSelectionSpec.scala:281
// "An ActorSelection must send messages directly"
#[test]
#[ignore = "https://github.com/ideo-plus/fraktor-rs/issues/1306"]
fn an_actor_selection_sends_messages_directly() {
  let mut f = Fixture::new();
  let test_actor = f.spec.test_kit().test_actor();
  let dead_letters = f.spec.system().dead_letters();
  ActorSelection::from_path(f.c1.clone(), "").tell(GetSender(test_actor), dead_letters.clone());
  let received = f.spec.expect_msg_type::<ActorRef>();
  assert_eq!(received, dead_letters);
  assert_eq!(f.spec.test_kit().last_sender(), f.c1);
  f.spec.terminate();
}

// 2. ActorSelectionSpec.scala:299
// "An ActorSelection must send messages with correct sender"
#[test]
#[ignore = "https://github.com/ideo-plus/fraktor-rs/issues/1306"]
fn an_actor_selection_sends_messages_with_correct_sender() {
  let mut f = Fixture::new();
  let test_actor = f.spec.test_kit().test_actor();
  let (c1, c2, c21) = (f.c1.clone(), f.c2.clone(), f.c21.clone());
  ActorSelection::from_path(c21, "../../*").tell(GetSender(test_actor), c1.clone());

  let mut actors = HashSet::new();
  for _ in 0..2 {
    let seen_sender = f.spec.expect_msg_type::<ActorRef>();
    assert_eq!(seen_sender, c1);
    actors.insert(f.spec.test_kit().last_sender());
  }
  assert_eq!(actors, HashSet::from([c1, c2]));
  f.spec.test_kit_mut().expect_no_message(Duration::from_millis(200));
  f.spec.terminate();
}

// 3. ActorSelectionSpec.scala:309
// "An ActorSelection must drop messages which cannot be delivered"
#[test]
#[ignore = "https://github.com/ideo-plus/fraktor-rs/issues/1306"]
fn an_actor_selection_drops_messages_which_cannot_be_delivered() {
  let mut f = Fixture::new();
  let test_actor = f.spec.test_kit().test_actor();
  let (c2, c21) = (f.c2.clone(), f.c21.clone());
  ActorSelection::from_path(c21.clone(), "../../*/c21").tell(GetSender(test_actor), c2.clone());

  let seen_sender = f.spec.expect_msg_type::<ActorRef>();
  assert_eq!(seen_sender, c2);
  assert_eq!(f.spec.test_kit().last_sender(), c21);
  f.spec.test_kit_mut().expect_no_message(Duration::from_millis(200));
  f.spec.terminate();
}

// 4. ActorSelectionSpec.scala:337
// "An ActorSelection must compare equally"
#[test]
#[ignore = "https://github.com/ideo-plus/fraktor-rs/issues/1306"]
fn an_actor_selection_compares_equally() {
  let mut f = Fixture::new();
  let (c2, c21) = (f.c2.clone(), f.c21.clone());
  assert_eq!(ActorSelection::from_path(c21.clone(), "../*/hello"), ActorSelection::from_path(c21.clone(), "../*/hello"));
  assert_eq!(
    hash_of(&ActorSelection::from_path(c21.clone(), "../*/hello")),
    hash_of(&ActorSelection::from_path(c21.clone(), "../*/hello")),
  );
  assert_ne!(ActorSelection::from_path(c2.clone(), "../*/hello"), ActorSelection::from_path(c21.clone(), "../*/hello"));
  assert_ne!(
    hash_of(&ActorSelection::from_path(c2, "../*/hello")),
    hash_of(&ActorSelection::from_path(c21.clone(), "../*/hello")),
  );
  assert_ne!(ActorSelection::from_path(c21.clone(), "../*/hell"), ActorSelection::from_path(c21.clone(), "../*/hello"));
  assert_ne!(
    hash_of(&ActorSelection::from_path(c21.clone(), "../*/hell")),
    hash_of(&ActorSelection::from_path(c21, "../*/hello")),
  );
  f.spec.terminate();
}

// 5. ActorSelectionSpec.scala:346
// "An ActorSelection must print nicely"
#[test]
#[ignore = "https://github.com/ideo-plus/fraktor-rs/issues/1306"]
fn an_actor_selection_prints_nicely() {
  let mut f = Fixture::new();
  let c21 = f.c21.clone();
  let expected = format!(
    "ActorSelection[Anchor(pekko://{SPEC_SYSTEM_NAME}/user/c2/c21#{}), Path(/../*/hello)]",
    c21.uid()
  );
  assert_eq!(ActorSelection::from_path(c21, "../*/hello").to_string(), expected);
  f.spec.terminate();
}

// 6. ActorSelectionSpec.scala:351
// "An ActorSelection must have a stringly serializable path"
#[test]
#[ignore = "https://github.com/ideo-plus/fraktor-rs/issues/1306"]
fn an_actor_selection_has_a_stringly_serializable_path() {
  let mut f = Fixture::new();
  let user = f.user_path();
  assert_eq!(
    f.selection(&user.with_child("c2")).to_serialization_format(),
    format!("pekko://{SPEC_SYSTEM_NAME}/user/c2"),
  );
  assert_eq!(
    f.selection(&user.with_child("c2").with_child("c21")).to_serialization_format(),
    format!("pekko://{SPEC_SYSTEM_NAME}/user/c2/c21"),
  );
  assert_eq!(
    ActorSelection::from_path(f.c2.clone(), "/").to_serialization_format(),
    format!("pekko://{SPEC_SYSTEM_NAME}/user/c2"),
  );
  assert_eq!(
    ActorSelection::from_path(f.c2.clone(), "../*/hello").to_serialization_format(),
    format!("pekko://{SPEC_SYSTEM_NAME}/user/c2/../*/hello"),
  );
  assert_eq!(
    ActorSelection::from_path(f.c2.clone(), "/../*/hello").to_serialization_format(),
    format!("pekko://{SPEC_SYSTEM_NAME}/user/c2/../*/hello"),
  );
  f.spec.terminate();
}
```
