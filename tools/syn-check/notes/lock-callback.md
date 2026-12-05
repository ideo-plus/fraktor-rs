# lock-callback（#1266、旧 lint なし）

ロックのガードが生きている区間で、呼んだ側が持たないコードを呼ぶことを違反にする。fraktor-rs のロック（`spin::Mutex`、`std::sync::Mutex`、`RwLock`）は再入できないので、呼んだ先が同じロックを取ると戻らない。PR #1258 の `StashBuffer`（`T::clone` と `PartialEq` をロックの中で呼ぶ）と #1229（future の読む mutex を持ったまま `wake` を呼ぶ）がこの形だった。CLAUDE.md の「ロック保持中に外部オブジェクトを `drop`／コールバック実行しない」を、構文で確かめられる範囲で機械の検査にする。

旧 fraktor-rs の lint には無い。新しく作った規則である。

## 状態：警告（既定では動かない）

main（dde045c25）で 25 件の違反が出る。直すまでは `default_enabled` を `false` にして、既定の実行（CI の `syn checker` の段）には入れない。CI は別の段 `syn checker warnings (lock-callback)` で `--rules lock-callback` を流し、違反をジョブの要約に出す。この段は `continue-on-error` で、ジョブを落とさない。`scripts/check_pr.sh` も最後に同じ一覧を出すが、失敗にはしない。

| issue | 箇所 | 件数 |
|---|---|---|
| #1282 | `fraktor-actor-kernel` の `switch/switch_value.rs`（action をロックの中で呼ぶ） | 9 |
| #1283 | `fraktor-actor-kernel` の `index/index_value.rs`（比較関数、K・V の `Clone`・`PartialEq`） | 8 |
| #1284 | `fraktor-testkit` の `test_actor.rs`（無視のフィルタ）と `hdr_histogram.rs`（`with_inner`） | 2 |
| #1285 | `fraktor-actor-kernel` の `actor/test_support/`（`FsmHandle`。`ActorHandle` の 1 か所は規則が見ない形で、issue に手で書いた） | 6 |

**既定で有効にする段取り（#1287）。** 上の issue がすべて閉じて main の違反が 0 件になったら、次を 1 つの PR で行う。

1. `src/rules/lock_callback.rs` の `default_enabled` を消す（既定の `true` に戻す）。
2. `tests/lock_callback.rs` の `the_rule_is_off_by_default` を消す。
3. `.github/workflows/ci.yml` の `syn checker warnings (lock-callback)` の段と、`scripts/check_pr.sh` の警告の一覧を消す。既定の `syn checker` の段が違反で落とすようになる。
4. この節と README の表の「警告」を直す。

## 何を見るか

### ガード

次の式を、ロックを取ってガードを返す式とみなす。

- 引数の無いメソッド呼び出し `lock()`、`try_lock()`、`read()`、`write()`、`try_read()`、`try_write()`、`upgradeable_read()`
- 関数呼び出し `lock(..)`、`try_lock(..)`（`crate::kernel::sync::lock(&mutex)` など）
- 同じファイルにある関数で、戻り値の型に `Mutex` か `RwLock` を含み `Guard` で終わる名前の型（`MutexGuard`、`RwLockReadGuard`、`Option<spin::MutexGuard<..>>` など）があるものの呼び出し。PR #1258 の `fn lock(&self) -> MutexGuard<'_, StashState<T>>` がこれに当たる

後ろに `unwrap()`、`expect(..)`、`unwrap_or(..)`、`unwrap_or_else(..)`、`unwrap_or_default()`、`?`、`.await` が続いても、ガードを返す式のままとみなす。

### ガードが生きている区間

- `let` で名前に束ねたガード（`let guard = ..`、`let Some(guard) = .. else { .. }`、`let guard: MutexGuard<..> = ..`）は、同じブロックの終わりまで生きる。同じブロックの文として `drop(guard)`（`mem::drop`、`core::mem::drop` も）があれば、そこで落ちる
- `let` の右辺が、末尾の式でガードを返すブロック、`unsafe` のブロック、`if`（どちらかの枝）、`match`（どれかの腕）であるときも、束ねたガードとみなす。`let v = &mutex.lock().field;` や `let v = &*mutex.lock().unwrap();` のように、ガードの中の場所を借りる `let` も、一時のガードが `let` の終わりまで延びるので、束ねたガードとみなす
- 同じ名前の `let` で隠しても、前のガードはブロックの終わりまで生きる。`drop(name)` は、その時点で名前が指す束縛（最後の `let`）だけを落とす。それが値の束縛なら、ガードは落ちない
- 同じブロックの `let` で束ねた名前に `name = mutex.lock()` と代入し直すと、その束縛はまたガードを持つ。ガードを持たないことが明らかな値（リテラル、`()`、`None`、中身がそのどれかの `Err(..)`）を代入し直すと、持っていたガードは落ちる。判じられない値（`result.or_else(..)` など）の代入では、ガードは生きているとみなす。`drop` と同じく、外側のブロックの束縛への代入は追わない
- `let _ = mutex.lock();` や `let Ok(_) = mutex.lock() else { .. };` のように名前を束ねないパターンでは、ガードは `let` の終わりで落ちる。`let _ = &*mutex.lock().unwrap();` のように借りるときは、一時のガードが延びるので束ねたガードとみなす。借りた参照を `drop` しても、代入し直しても、延びたガードはブロックの終わりまで生きる。代入 `v = &*mutex.lock().unwrap();` では一時のガードは延びず、文の終わりで落ちる
- 名前に束ねない一時のガード（`self.lock().messages.contains(m)`）は、それを作った文が終わるまで生きる。式の中では、ガードを作った後に評価される部分（メソッドの鎖の先、後ろの引数、代入の左辺）が区間に入る
- 次の頭で作った一時のガードは、本体の間も生きる。`match` の頭（すべての腕）、`if let` の頭（then の側。else は入らない）、`while let` の頭、`for` の頭。`let` を含まない `if` と `while` の条件で作ったガードは、条件の評価で落ちる
- ブロックの末尾の式で作った一時のガードは、そのブロックを出ると落ちる（edition 2024）
- 区間の中で書いた閉包の本体も、区間に入るとみなす（`iter().map(|m| m.clone())` は区間の中で呼ばれる）。`async` のブロックの本体は入らない

### 呼んだ側が持たないコード

ガードが生きている区間で次を呼ぶと違反にする。

- **`Waker::wake`**：引数の無い `wake()` と `wake_by_ref()`
- **閉包と関数の値の呼び出し**：
  - 関数の引数や、パターンで束ねた名前（`for handler in ..`、`|h| ..`、`if let Some(f) = ..`）を関数として呼ぶ。小文字で始まる名前だけを見る。`let f = |..| ..;` のようにその場で書いた閉包は、書いた本人のコードなので除く。除くのは、呼んだ位置でその名前が指す `let` が閉包リテラルを束ね、その後に閉包リテラル以外を代入し直していないときだけ。`let` のタプルや構造体のパターン、`for`・`match`・`if let`・`while let` のパターン、閉包の引数で同じ名前を束ねると、そのスコープの間は名前が隠れる
  - フィールドや式が持つ閉包を呼ぶ（`(state.on_change)(x)`）
  - 型が閉包（`impl Fn..`、`&dyn FnMut..`、`Box<dyn FnOnce..>`、`Fn..` で縛った型引数）の引数を、メソッドに渡す（`iter.for_each(&mut f)`）。`push`、`push_back`、`push_front`、`insert`、`register`、`replace`、`set` は引数を持たせるだけなので除く
- **型引数の trait の実装**：構文には型が無いので、境界つきの型引数を手がかりにする。境界は `impl` と関数の型引数、`where` 節から読み、`Ord` は `PartialOrd`・`Eq`・`PartialEq` を、`PartialOrd` と `Eq` は `PartialEq` を含むとみなす。型が型引数を「値で持つ」とは、型引数そのものか、参照・スライス・配列・タプルの中か、`Option`・`Result`・`Box`・`Vec`・`VecDeque`・`LinkedList`・`BinaryHeap`・`BTreeMap`・`BTreeSet`・`HashMap`・`HashSet`・`Mutex`・`RwLock`・`RefCell`・`Cell`・`LockCell` の型引数の中にあることをいう。`Arc<T>` やそのほかの型（`Behavior<T>` など）の中の `T` は値で持たない。それを写しても `T` の `Clone` は走らないとみなす
  - `PartialEq`：`==`、`!=`、`eq`、`ne`、`contains` で、受け手か引数（`&`、`*`、括弧を外して）が、`PartialEq` で縛った型引数を値で持つ型の関数の引数であるもの（`message: &T` と `T: PartialEq` の `messages.contains(message)`）
  - `PartialOrd`：`<`、`<=`、`>`、`>=`、`partial_cmp`、`lt`、`le`、`gt`、`ge` で、同じく
  - `Ord`：`cmp`、`binary_search` で、同じく
  - `Clone`：`clone`、`cloned`、`clone_from`、`to_vec`、`to_owned` で、受け手に至る道（メソッドの鎖、添字、`?`、`&`、`*`）でファイルの構造体が宣言したフィールドを読むなら、その宣言の型で決める。どれかが `Clone` で縛った型引数を値で持てば違反（PR #1258 の `messages: VecDeque<T>` の `front().cloned()`）、どれも持たなければ違反にしない（main に入った直しの `VecDeque<Arc<T>>`、`Option<Behavior<T>>`）。そのフィールドを読まないときは、受け手がその型引数を値で持つ型の関数の引数であるか、関数の戻り値の型がその型引数を値で持つ（`fn head(&self) -> Option<T>`）なら違反

### 対象外にする本体：`RawLock` の `lock`

`RawLock`（`fraktor_actor_port::sync::RawLock`）を実装する `impl` の、`lock` メソッドの本体だけは見ない。対象外はこの 1 か所だけで、同じ `impl` のほかのメソッド、ほかの trait の `lock`、固有の `impl` の `lock` は対象のままである（フィクスチャ `raw_lock.rs`）。

規則の目的は、呼んだ側が持たないコードをガードの下で走らせないことである。`RawLock::lock` の本体は閉区間ロックそのもので、ガードを取って `section` を呼ぶ。`section` は `LockCell::with` が渡す閉包で、不変条件 I16（`kernel/sync/lock_cell.rs` の `LockCell` の文書）により、セルの値を出し入れするだけの kernel の閉包である。アクター、参照、ハンドラには届かず、利用者のコードを呼ばない。だから規則の目的がこの本体には当たらない。`section` が利用者のコードを呼ばないことは、`LockCell::with` の閉包を書く側で守る（下の「既知の限界」のとおり、この規則はその閉包の中を見ない）。

この除外は、オーナーが元帥を通して #1266 で許可した（2026-12-06）。条件は、範囲を `lock` メソッドの本体に限ること、I16 を根拠としてこの箇所と規則のコードに書くこと。範囲を広げるには、改めて許可が要る。main ではこの除外で 2 件（`fraktor-actor-adaptor-std/src/sync.rs`、`fraktor-actor-kernel/src/kernel/sync/spin_lock_factory.rs`）が対象外になる。

### 対象のファイル

試験、ベンチ、example のファイル（`tests/`、`benches/`、`examples/` の下と、`tests.rs`、`*_test.rs`、`*_tests.rs`）は対象外。試験のコードは本番のロックの使い方を縛らない。`tests/ui/` の下は、規則自身のフィクスチャのために対象のまま。

## 既知の限界

構文だけで判定するので、次のものは見えない。誤検出を減らすことを優先し、見逃しは限界としてここに書く。

- **ガードの型は見ない。** 名前で `lock()` などを拾うので、ロックでない型の同名のメソッドもガードとみなす。逆に、別のファイルにあるガードを返す関数（`gated_executor.rs` の `take_permit` など）は、名前が `lock` と `try_lock` でなければ拾えない
- **`LockCell::with` の閉包の中は見ない。** kernel の主なロックだが、ガードを返さず閉包を渡す形なので、上のガードに当たらない。閉包の中を区間とみなすと、`I16` で利用者のコードを呼ばないと約束した kernel の閉包（`Mailbox::with_cell` の `read` など）と、利用者の閉包を構文で見分けられない。試しに入れると main で 4 件増え、3 件はその約束の下の閉包、1 件は `Box::new(callback)` に渡して持たせるだけのものだった。`LockCell` の約束はその型の文書（`kernel/sync/lock_cell.rs`）とレビューで守る
- **型引数の trait の実装は、関数の引数と戻り値の型と、同じファイルの構造体のフィールドの宣言からしか見ない。** 閉包の引数の型は分からないので、`state.items.iter().any(|x| x == y)` で `x` と `y` がどちらも型引数の値でも、`y` が型を書いた関数の引数でなければ見逃す。`String` 同士の比較を `S: PartialEq` の `impl` の中で書いても誤検出しないための線引きである。`Clone` は、フィールドを読まない受け手では戻り値の型で見るので、`T` を値で返す関数の中でロックを持ったまま `Arc` の局所変数を `clone` すると誤検出する。逆に、フィールドの型が値で持たない形から取り出した値の `clone` は見逃す。`Box<dyn Any>` を `downcast_ref::<T>()` してから `cloned()` する形（`test_support/actor_handle.rs:138`、#1285 に手で書いた）や、閉包の中の `value.clone()`（`index_value.rs:270`、#1283 に手で書いた）がこれに当たる。同じ名前のフィールドが別の構造体にもあるときは、どれかが値で持てば違反とみなす
- **`Hash`、`Debug`、`Display`、`Drop` の実装は見ない。** `HashMap` の操作が呼ぶ `Hash`、`format!` の中の `Debug`（マクロの中は見ない）、ロックの中で値を落とすときの `Drop` は対象外。CLAUDE.md の「ロック保持中に外部オブジェクトを `drop` しない」は、この規則では確かめない
- **マクロの中は見ない。** `format!`、`assert!`、`vec!` などの引数の中の呼び出しは対象外
- **`drop(guard)` は同じブロックの文としてだけ見る。** `if` の中など入れ子の中で落としたガードは、ブロックの終わりまで生きているとみなす（誤検出側に倒す）。ガードを別の関数に渡して落とす形、`mem::forget`、別の変数への移動も追わない
- **区間の中で書いた閉包は、その場で呼ばれるとみなす。** 区間の中で作って後で呼ぶために持たせる閉包も、その本体の呼び出しを違反にする（誤検出側に倒す）
- **トレイトのメソッドを経由した呼び出しは見ない。** ガードの下で `self.handler.on_event(..)` のように trait object のメソッドを呼ぶ形は、閉包と同じ危険があるが、型が分からないので対象外
- **`Expr::Path` の閉包の呼び出しは名前で決める。** パターンで束ねた名前と同じ名前の自由関数を呼ぶと、閉包の呼び出しとみなす
