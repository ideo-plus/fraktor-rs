# 任意の anchor から作る公開の `ActorSelection(anchorRef, path)`（#1306）

- 対象 issue: [#1306](https://github.com/ideo-plus/fraktor-rs/issues/1306)（#1269 から切り出し）
- 原典: Apache Pekko `v2.0.0`
- 移すケース: `ActorSelectionSpec.scala` の未移植の6件（send messages directly、send messages with correct sender、drop messages which cannot be delivered、compare equally、print nicely、have a stringly serializable path）。forward to selection は移植済み。

## 1. 原典の根拠

| 項目 | 原典 | 振る舞い |
|---|---|---|
| `ActorSelection.apply(anchorRef, path: String)` | `actor/src/main/scala/org/apache/pekko/actor/ActorSelection.scala:180` | `path.split("/+")` を要素の版に渡す |
| `ActorSelection.apply(anchorRef, elements: Iterable[String])` | 同 `:188-201` | 空の要素を捨て、`?` か `*` を含めば `SelectChildPattern`、`..` は `SelectParent`、ほかは `SelectChildName`。`ActorSystem` も `ActorContext` も取らない |
| `deliverSelection` | 同 `:208-262` | 要素が空なら `anchor.tell`。`..` は `getParent`、子は anchor のセルから引く。ワイルドカードで広がった後の未解決は dead letters に送らない |
| `InternalActorRef.getParent` | `actor/src/main/scala/org/apache/pekko/actor/ActorRef.scala`（`LocalActorRef.getParent = actorCell.parent`） | 止まったアクターも、自分を作った親を返す。後から同じパスにできた別の世代は返さない |

## 2. 設計

### 2.1 公開の口

`ActorSelection::from_path(anchor: ActorRef, path: &str)` と `ActorSelection::from_elements(anchor, elements: impl IntoIterator<Item = impl AsRef<str>>)`。`from_path` は `/` で分けて `from_elements` に渡す。空の要素を捨てるので、`/+` で分けたのと同じ要素の列になる。

### 2.2 anchor から系の表を引く

原典の anchor（`InternalActorRef`）は自分の provider を持つ。fraktor の `ActorRef` には系の `SharedTables` への弱参照の入れ物（`Option<Arc<spin::Once<Weak<SharedTables>>>>`）を持たせ、`ActorRef::selection_tables()` で引く。入れ物はパスと同じ `Arc` に入れる。`ActorRef` に欄を足すと、`ActorRef` を2つ持つ `SystemMessage` が clippy の `result_large_err` の上限を超えるため。

- 付ける場所: 3つの guardian、`install_actor`（セルを持つアクター、router の head と routee を含む）、user guardian のセル、2つの function ref、空の参照（`empty_ref` と未解決の選択の受け手）。dead letters は `DeadLettersEndpoint` が持つ `owner` を使う。
- `Weak` だけを持つので `Arc` の循環はできない。系が落ちた後は `upgrade()` が `None` になる。
- `PartialEq`・`Hash` は今までどおり `(id, generation)` だけを見る。
- 表が引けないとき（系が終わった、表を持たない参照）は、何もしない boundary と閉じた gate で作る。等価・ハッシュ・表示・`to_serialization_format` は原典どおりに動き、空のパスの送信は anchor に直接届く。

### 2.3 止まった anchor の `..`

`ActorTree::parent_of` はパスで親を引くので、止まった anchor の親が作り直されていると、後の世代を返していた。原典の `getParent` は作った親を返し、それが止まっていれば dead letters に行く。親は子より先に作られ、参照の識別子は作った順に増えるので、anchor が今の木にいないときは、anchor より後に作られた親を親と認めない（`ActorRef::created_before`）。

### 2.4 残る差

- 表を持たない参照（ask の返信アドレス、ScatterGather の参照）を anchor にした、空でないパスの選択は落とす。原典は `ActorSelectionMessage` をその参照に渡す（`deliverSelection` の `case _`）。#1919 で直す。

## 3. 試験と仕様

- 原典のケース: `crates/fraktor-actor/tests/actor_selection_spec.rs` の6件。
- 単体: `crates/fraktor-actor-kernel/src/kernel/actor/actor_selection_test.rs`（`/` の正規化、系が落ちた後、guardian と弱参照から戻した参照、止まった anchor、作り直された親、router の head）。
- 仕様: `crates/fraktor-actor/specs/selection_incarnation.qnt` に `makeSelectionFromRef`・`sendDirect`・`sendToParent` と負の対照 `bugSendToParent` を足した。再生は `selection_incarnation_mbt_test.rs`。
