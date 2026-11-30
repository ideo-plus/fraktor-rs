# #508 未処理メッセージの Debug に宛先の参照種別を記録する

監査585の設計候補。調査基点は `001eedb8683ebec0ab70809ac126de15e0892f2a`。公開の `LogClass` を維持し、内部で宛先参照の種別を整数に対応づける方針は承認済み。下表の値と適用範囲は独立照合にかける提案であり、対応する EventStreamSpec のケースは照合と後続の試験が通るまで **deferred** とする。[課題 #508](https://github.com/j5ik2o/fraktor-ng-rs/issues/508)

## 原典と現行の差

Pekko v2.0.0 の forwarder は、受け取った通知の `recipient` からパスと参照オブジェクトの実行時クラスを取り、Debug の `logSource` と `logClass` に渡す。本文には `sender` と元のメッセージを使う。EventStreamSpec は両役に同じ dead letters を渡し、元通知と、3フィールドのそろった Debug の両方を期待する。このケースだけでは両役の取り違えを検出できない。[Logging.scala 169–170](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/scala/org/apache/pekko/event/Logging.scala#L169-L170)・[EventStreamSpec.scala 140–148](https://github.com/apache/pekko/blob/v2.0.0/actor-tests/src/test/scala/org/apache/pekko/event/EventStreamSpec.scala#L140-L148)

fraktor の forwarder は既に宛先パスと送信者を含む本文を組み立てている。欠けているのは、クラス引数に渡す宛先由来の値である。購読者には公開の `LogEvent::log_class() -> i32` を通して現在の固定値 0 が見えている。既存テストは通知2件、元通知の中身、Debug の型・レベル・パス・本文全文を検査する。[発行点](../../crates/fraktor-actor/src/kernel/event/event_stream.rs#L361-L383)・[公開の取得口](../../crates/fraktor-actor/src/kernel/actor/Logging/log_event.rs#L29-L40)・[対応テスト](../../crates/fraktor-actor/tests/event_stream_spec.rs#L356-L384)

## 宛先の生成経路と整数案

以下の整数は fraktor がこの forwarder で出す値の案である。Scala のクラスにはこの番号は付いていない。同一種別ならシステムやインスタンスをまたいでも同じ値を返す。表の `executor_value.rs` は固定基点の [Executor](../../crates/fraktor-actor/src/kernel/executor/executor_value.rs) を指す。

| 宛先と整数案 | どの経路で通知に載るか | 種別を確定できる生成点 |
|---|---|---|
| dead letters **−1** | 原典どおり両役に使って直接 publish するケース。dead letters への通常の配送は dead-letter 処理へ進む | `create_dead_letters` の返却用とハンドラー内の再構築用の両方。既定 provider の `DeadLetterActorRef` に対応（executor_value.rs 948–976） |
| 一般の最上位 actor **−2** | `Props::empty()` または利用者の actor が `ActorContext::unhandled` を呼び、受信時の sender と自身の参照を渡す | `try_spawn_user` の router 無し分岐（2092–2100、2162–2169）。Pekko の `ActorSystem.actorOf → attachChild` は async で `RepointableActorRef` を作る |
| 一般の子 actor、user guardian、system guardian **−3** | 子は同じ context 経路。guardian は直接配送と selection の両方で、扱わなかったメッセージを dead letters が送り手の通知にする | 子の生成（2121–2137、2385–2389）と guardian の生成（657–659）、通知（4408–4416、4607–4615）。Pekko の context による子生成と user/system guardian はいずれも `LocalActorRef` |
| root guardian **−4** | 同じ guardian の2経路 | 同じ生成点の root。原典は親・子の検索を上書きした `LocalActorRef` の匿名サブクラスなので、user/system と異なる |
| router head **−5** | 最上位で router を指定すると、現在の head は受けたメッセージを `context.unhandled` に渡す | router の有無が分かる 2092–2100 で選ぶ。通常の mailbox を作る 2166 まで待つと情報が消える。原典の `RoutedActorRef` に対応（fraktor の受信は 363–371） |
| test-support の `TestActorRef` **−6** | 包んだ actor の受信処理から context 経由で通知できる | 専用生成の 2424、2462、2518。原典の `TestActorRef` は `LocalActorRef` のサブクラス |

原典の生成点は [dead letters と guardian](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/scala/org/apache/pekko/actor/ActorRefProvider.scala#L418-L423)、[root・user・system の実体](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/scala/org/apache/pekko/actor/ActorRefProvider.scala#L545-L605)、[ActorSystem の入口](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala#L942-L958)、[子生成の async 引数](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/scala/org/apache/pekko/actor/dungeon/Children.scala#L59-L66)、[通常と router の生成](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/scala/org/apache/pekko/actor/ActorRefProvider.scala#L714-L755)、[TestActorRef](https://github.com/apache/pekko/blob/v2.0.0/testkit/src/main/scala/org/apache/pekko/testkit/TestActorRef.scala#L33-L34) を参照。

`UnhandledMessage::new` と `EventStream::publish` は公開されている。次の参照も呼び出し側が明示的に宛先にできる。これらへの通常配送から自動的に未処理通知が生じるという前提は置かない。[通知の生成](../../crates/fraktor-actor/src/kernel/actor/unhandled_message.rs#L28-L39)・[publish](../../crates/fraktor-actor/src/kernel/event/event_stream.rs#L135)

| 宛先と整数案 | 生成点と識別理由 |
|---|---|
| 関数参照 **−7** | システムの関数参照と親が作る `FunctionRef`（executor_value.rs 1118–1124、3310–3316）。testkit の probe が使う関数参照もこの種別 |
| ask の一時返信先 **−8** | 通常は送り手。受信側がこの参照を取得できる。fraktor は専用生成点で関数境界を作り、Pekko の ask は `PromiseActorRef` を使う。[ask の生成](../../crates/fraktor-actor/src/adaptor/ask_future.rs#L279-L285)・[PromiseActorRef](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/scala/org/apache/pekko/pattern/AskSupport.scala#L514) |
| 未解決の参照 **−9** | 同一系で解決できないパスと未解決 selection の空参照（executor_value.rs 1853–1875、4418–4419）。解決結果が既存参照ならその種別を保ち、別の系のルートで dead letters を返した場合は −1 |
| 停止後に明示的に作る no-op 参照 **−10** | `detached_noop` は元参照の id・世代・パスを引き継ぎ、専用の配送先を持つ。通常の停止済み参照のコピーは生成時の種別を保つ。[生成と性質](../../crates/fraktor-actor/src/kernel/actor_ref/actor_ref_value.rs#L170-L189) |

分類の単位は通知に格納された `ActorRef`。例えば fraktor の `TestFsmRef` は既存の最上位参照または子参照を包んで返す。この場合は実際に渡された参照の値を使う。Pekko のテスト用ラッパーまで個別の実行時クラスとして再現するには fraktor の生成口に区別が必要になる。この違いを #508 の対象に含めるかは独立照合で明示する。[TestFsmRef の生成](../../crates/fraktor-testkit/src/test_fsm_ref/test_fsm_ref_value.rs#L183-L199)・[参照の取り出し](../../crates/fraktor-testkit/src/test_fsm_ref/test_fsm_ref_value.rs#L297)・[Pekko の TestFSMRef](https://github.com/apache/pekko/blob/v2.0.0/testkit/src/main/scala/org/apache/pekko/testkit/TestFSMRef.scala#L44-L46)

## 内部表現と互換性

既存の `ActorRef` が通知とともに届くので、参照を作る時に crate 内の種別を一つ記録し、forwarder では `recipient` の種別を固定表で整数に変換する。新しい種別を足すと変換の追加が必要になるよう、照合は全列挙にする。既存の `detached` フラグは no-op 種別から判定できる。配送先を持つ `Endpoint` と、id・世代を使う等価性とハッシュは既存のまま使う。clone 時に種別をコピーし、`spawn_at` にはセル・呼び出し元が同じ参照を受け取る前に種別を渡す。[ActorRef の構成](../../crates/fraktor-actor/src/kernel/actor_ref/actor_ref_value.rs#L40-L65)・[clone・等価性・ハッシュ](../../crates/fraktor-actor/src/kernel/actor_ref/actor_ref_value.rs#L227-L254)

`Endpoint` の mailbox には一般 actor と router が入り、boundary には dead letters・関数参照・guardian などが入る。パスは停止と再生成で再利用され、no-op は元と同じ id を持つ。生成点で区別すれば、発行中に executor を借り直したり、生存中の参照を表で引いたりする必要がない。購読用の `EventClass` は配信されるメッセージ型の `TypeId` を持ち、ここで必要な宛先種別とは役割が異なる。[Endpoint](../../crates/fraktor-actor/src/kernel/actor_ref/endpoint.rs#L25-L34)・[EventClass](../../crates/fraktor-actor/src/kernel/event/event_class.rs#L25-L40)

| 現在の発行元 | 購読者が読める値と本提案の影響 |
|---|---|
| unhandled forwarder | 全宛先で 0 → 宛先ごとの表の値。独自の購読者が `log_class() == 0` を条件にしていると該当しなくなる（event_stream.rs 371–381） |
| EventStream と unsubscriber の Debug | 購読・単一解除・全解除は 0。終了時の解除・unwatch と executor が後で発行する watch 関連通知も 0。この経路の発行元は stream または unsubscriber（event_stream.rs 49–51、163、186、207、252、256、executor_value.rs 4543–4555） |
| ActorEventBus の Debug | watch 登録・解除・終了時の2件も 0（actor_event_bus.rs 40–42、154、174、224–229） |
| dead-letter listener と executor のログ | dead-letter Info は 0（executor_value.rs 1088、別件 #458）。actor や provider の Warning/Error は 3。未処理通知と並行して event sink に出す Warning も 3（95–96、1717、1990–1996、5210、5308–5312、5347–5363） |
| 利用者が生成するログ | `Debug::new` などは呼び出し側の整数、publisher と marker adapter は `LogClass::new(i32)` の値をそのまま渡す。既存テストでも 0、3、最小・最大値を使う（Logging/log_class.rs 19–40、log_publisher.rs 111–118、log_marker_adapter.rs 48・89、tests/log_publisher_format_test.rs 41、tests/log_marker_contract_test.rs 26、tests/marker_logging_spec.rs 145・182） |

負数を選ぶ理由は既存の組み込み値 0・3 と区別するためである。利用者は全 `i32` を指定できるので、どの候補値にも利用者ログとの衝突はあり得る。値の意味をこの forwarder が発行した Debug に限定し、公開 API の値域を予約しない。**独立照合で判断する契約**は、上表の種別の粒度・固定番号と、この範囲での衝突を許容すること。採用後は、購読者に見える番号として扱い、種別を追加する際も既存の番号を振り直さない。

## 後続試験の合格条件

1. 原典の dead letters 同士のケースで元通知と Debug を順不同で受ける。既存の型・レベル・パス・本文全文を比較し、クラス値は独立照合で確定した dead letters の数値リテラルとも比較する。期待値を本番の変換関数から取得すると誤割当てを検出できない。[現行ケース](../../crates/fraktor-actor/tests/event_stream_spec.rs#L356-L384)
2. **異種の送信者と宛先で実際に配送する。** forwarder を起動し、dead letters を sender にして最上位の `Props::empty()` に `tell(42, …)` する。元通知にはその sender と actor、Debug には actor のパス・最上位参照のクラス（案 −2）・dead letters のパスを含む本文全文が各1件届くこと。guardian は root/user/system に通常のメッセージを送り、各自のパスとクラス、通知上の sender である dead letters を確認する。router head と一般の子も実配送で対応行を確認する。[context の通知](../../crates/fraktor-actor/src/kernel/actor/actor_context.rs#L113-L117)・[guardian の配送例](../../crates/fraktor-actor/tests/local_actor_ref_provider_spec.rs#L96-L133)・[router の配送例](../../crates/fraktor-actor/tests/actor_configuration_verification_property_test.rs#L134-L150)
3. **クラスだけを変える負の対照。** 正常版が通った後、一時コピーで dead letters 宛てが出す値だけを一般 actor の値に差し替える。元通知・レベル・パス・本文が一致したまま、対応ケースのクラス比較だけが落ちること。別の対照でクラスの算出元だけを sender にすると、同一参照の原典ケースは通り、手順2の異種参照の比較が落ちること。差し替えを外した版で全件の成功を確認する。
4. 残りの表は参照を直接宛先にして値を照合する。同種の別個体・別系・clone、同じパスや id を持ちうる別種も含め、誤ってインスタンスを分類する変更を検出する。実装後に既存の EventStreamSpec、forwarder の所有権試験と上記の他の Debug 経路も実行し、購読・解除・watch に伴う Debug のクラスが従来どおり 0 であることを確認する。[所有権試験](../../crates/fraktor-actor/tests/unhandled_message_forwarder_ownership.rs#L67)
