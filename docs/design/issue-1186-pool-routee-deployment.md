# #1186 Pool の routee に deployment の節を当て、拒否を捨てない

## 目的

Pool の routee の生成で `pekko.actor.deployment` の節を引き、上書きの結果が設定に合わなければ、routee の欠けた Pool を成功として返さずに生成を拒む。#1167 では、`start_pool_routees` が routee の生成の失敗を捨てるため、routee に節を当てなかった。

## 原典の入口ごとの見え方と、移植の対応

原典（Pekko v2.0.0）は routee を `RoutedActorCell.start` の `pool.newRoutee` → head の `context.actorOf` で作る（`routing/RoutedActorCell.scala:114-128`、`routing/RouterConfig.scala:212`）。`context.actorOf` は `lookupDeploy = true` で節を引く（`ActorRefProvider.scala:691-708`）。`start` は `RepointableActorRef.point` の中で走るため、拒否の見え方は Pool を作った入口で分かれる。

| 原典の入口 | 原典の見え方 | 移植の入口 | 移植の見え方 |
|---|---|---|---|
| `context.actorOf`（`async = false`、`dungeon/Children.scala:59-62`） | `initialize` が同期に `point(false)` を呼ぶ。routee の `ConfigurationException` は `LocalActorRefProvider.actorOf` の `try`（`ActorRefProvider.scala:745-762`）で router と routee の dispatcher・mailbox を並べた `ConfigurationException` に包まれ、呼び出し元へ投げられる | `ActorContext::actor_of`・`actor_of_with_strategy`、`WeakActorSystem::try_spawn_child`・`spawn_child` | 同じ。head を登録する前に拒み、`ActorCreationError::Configuration` を返す（`actor_of_with_strategy` と `spawn_child` は panic） |
| `system.actorOf`（`async = true`、`ActorSystem.scala:944-958`） | ref はすぐ返る。guardian が `Supervise` を処理するとき `point(catchFailures = true)` が走るが、`catchFailures` は `newCell` だけを包み、routee を作る `cell.start()` は包まない（`RepointableActorRef.scala:112-131`）。拒否は guardian の `systemInvoke` の失敗になる | `ActorSystem::actor_of`・`try_actor_of`・`actor_of_named` | 生成の拒否として返す（上の行と同じ）。fraktor の top-level の生成は同期であり、設定の失敗をすべて生成の拒否として返すため（コーディネーターの判断）。top-level を同期に作ること自体の違いは #1205 |
| 実行時の追加（`ResizablePoolCell`、`AdjustPoolSize`、`RoutedActorCell.scala:210` 付近） | head の受信の中の `context.actorOf` が投げ、head の失敗として監督される | `RouterHeadActor` の `AdjustPoolSize` → `ActorContext::spawn_pool_routee` | 同じ。節を引き、拒まれれば head の受信の panic（失敗として監督） |

## 作り

- `Executor::try_spawn_router` は、head を登録する前に `deployed_pool_routees` で初めの routee の path（`<head>/$N`）を決め、節で上書きした `Props` を `verify_configuration` で検証する。1 つでも合わなければ、原典の外側の文面（`configuration problem while creating [<head>] with router dispatcher [...] and mailbox [...] and routee dispatcher [...] and mailbox [...]`）で routee の `ConfigurationException` を包んで返す。head も routee も登録しない。
- `PoolRoutees` は routee の数と `Props` の代わりに、決めた `(path, Props)` の列を持つ。`start_pool_routees`（同期の生成のその場と、外からの生成の `point_child`）はその列のとおりに作る。検証は済んでいるため、残る失敗は系の終了（`is_terminated()`）だけである。
- `spawn_pool_routee`（`AdjustPoolSize`）は節を引いて検証し、拒まれれば panic する。

## 試験

`crates/fraktor-actor/tests/deployment_wiring_test.rs`：

- `/pool/*` の節の mailbox（有界）が routee に効く。
- `/pool/*` の節が未登録の dispatcher を指すと、`system.actor_of_named` が `Configuration` で拒み、文面に `with router dispatcher [` を含み、名前 `pool` が空いたままになる。
- 親の `context.actor_of` で作る Pool も同じく拒まれる。
- `AdjustPoolSize` で足した routee にも節の mailbox が効く。

MBT は対象外とする。生成の前の設定の解決と検証であり、状態の遷移・順序・ロック・再入に関わらないため。
