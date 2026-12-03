# ByteStringSpec のケースと公開 API の対応

Pekko v2.0.0 の `ByteStringSpec.scala` には `"ケース名" in {` が246件ある。#190 の249件は着手時の目安で、群1の43件は #290 で移植済みである。候補の22件を移植すると65件になり、181件が残る。各表の行番号は原典でケースが始まる行を指す。原典の節名とケース名は既存設計の §3 にある。[原典](https://github.com/apache/pekko/blob/v2.0.0/actor-tests/src/test/scala/org/apache/pekko/util/ByteStringSpec.scala) · [7群のケース一覧](issue-190-bytestring.md#3-群ごとのケースの一覧と足す本体)

## 次に移植する候補（22件）

`ByteString` を既存 API から作り、固定入力で断片の切り出し、配列へのコピー、値の等価性を検証する。`ByteString1` の部分配列は `from_shared_range`、`ByteString1C` の配列全体は `from_shared`、複数断片は `concat` で作る。負の件数と範囲端は、原典がゼロに丸める入力なので `usize` の `0` に対応する。空の参照同一性は、空の値との等価性、コンパクト性、非空断片が0個であることを確かめる。[既存設計 §4.2・§5.2](issue-190-bytestring.md)

| 原典の行 | 原典のケース | 公開 API |
|---|---|---|
| 373 | `ByteString1` の `drop` | `drop` |
| 390 | `ByteString1` の `dropRight` | `drop_right` |
| 407 | `ByteString1` の `take` | `take` |
| 420 | `ByteString1` の `copyToArray` | `copy_to_array` |
| 443 | `ByteString1C` の `drop` | `drop` |
| 460 | `ByteString1C` の `dropRight` | `drop_right` |
| 477 | `ByteString1C` 節の `take` | `drop`、`take`。原典がこのケースで使う値は `ByteString1` |
| 484 | `ByteString1C` の `copyToArray` | `copy_to_array` |
| 507 | 空のコレクションから空を作る | `from_iterator`、`empty`、`is_empty`、`is_compact`、`as_non_empty_byte_slices` |
| 512 | コレクションから正しいバイト列を作る | `from_iterator`、`to_vec` |
| 517 | コンパクトな値を作る | `from_iterator`、`is_compact` |
| 520 | イテレータを一度だけ取得する | `from_iterator`、`IntoIterator::into_iter` の呼び出し回数 |
| 532 | 空のイテレータを一度だけ取得する | `from_iterator`、`IntoIterator::into_iter` の呼び出し回数と507行と同じ空の検査 |
| 546 | 複数断片の `drop` | `drop` |
| 588 | 複数断片の `dropRight` | `drop_right` |
| 634 | 複数断片の `slice` | `slice` |
| 683 | 複数断片の `take` | `drop`、`take` |
| 1216 | 複数断片の `copyToArray` | `copy_to_array` |
| 1954 | 同じ内容を持つ表現間の等価性 | `PartialEq` |
| 1977 | 先頭バイトが違う値の不等価性 | `PartialEq` |
| 1992 | 末尾バイトが違う値の不等価性 | `PartialEq` |
| 2006 | 長さが違う値の不等価性 | `PartialEq` |

## 移植済みの群1（43件）

| 原典の行 | 公開 API |
|---|---|
| 2142、2143、2144、2145、2146、2149 | `concat`、`len`、`drop`、`take`、`take_right`、`drop_right` |
| 2153、2154 | `take`、`drop`、`iterator` |
| 2158、2171 | `concat`、`as_byte_slices` |
| 2187、2192、2204 | `compact`、`split_at`、`concat`、`PartialEq` |
| 2223 | `from_string`、`decode_string` |
| 2229 | `take`、`as_non_empty_byte_slices` |
| 2235 | `encode_base64`、`decode_base64` |
| 2243 | `from_iterator` |
| 2250 | `compact`、`is_compact`、`as_non_empty_byte_slices` |
| 2261、2280、2294 | `as_byte_slices`、`as_non_empty_byte_slices`。2280行の書き込み可能性は #428 の決定による環境差 |
| 2310 | `Display` |
| 2317、2323、2334、2339、2344、2349、2354 | `concat`、`get`、`head`、`tail`、`last`、`init`、`len` |
| 2360、2366、2371 | `span`、`take_while`、`drop_while` |
| 2376、2381、2386、2393 | `index_where`、`index_where_from`、`index_of`、`index_of_from` |
| 2399、2406 | `iterator().for_each(…)`、`iterator().fold(…)` |
| 2411、2417、2428、2439、2447 | `to_vec`、`slice`、`take`、`drop`、`grouped`、`copy_to_array` |

## 候補22件を移植したあとの181件

### 範囲操作、等価性、要素取得（群2の残り23件）

| 原典の行 | 公開 API と残した理由 |
|---|---|
| 1727、1966、2037 | `PartialEq` はある。ハッシュ値の一致と `HashSet` の重複排除には `Hash` が要る |
| 1770、1793、1805、1812、1822 | `copy_to_array` は宛先の開始位置だけを取る。原典が比較するコピー元の範囲指定付き API は未実装 |
| 1861、1880、1889、1895、1907 | `slice(…).decode_string()` は原典の比較対象に当たる。範囲付き復号 API は未実装 |
| 2017、2030 | Rust の等価性は `ByteString` 同士に限る。異なる列型との対称な比較・ハッシュと、異なる型や `null` を受ける比較の扱いは要判断 |
| 2063、2067、2071、2078、2086、2091、2107、2112 | `get`、`to_vec`、`iterator` で順方向・逆方向・反復・並行読みと範囲外を検証できる。原典の非公開 `byteAtUnchecked` を扱う8件は一緒に残す |

### 検索（群3の残り19件）

| 原典の行 | 公開 API と残した理由 |
|---|---|
| 697、754、1002、1044 | `index_of`、`index_of_from` が使える。検索のまとまりで扱う |
| 726、820、885 | 逆方向検索の公開 API がない |
| 1115、1128 | `index_of` の結果から包含を判定できる。検索のまとまりで扱う |
| 1141 | `index_of_from` は検索の開始位置を取る。終端も指定する API は未実装 |
| 1238、1252、1301、1357、1409 | 部分列の包含・検索・逆方向検索の公開 API がない |
| 1473、1519、1595、1646 | 接頭列・接尾列の一致判定の公開 API がない |

### イテレータ（群4の37件）

| 原典の行 | 公開 API と残した理由 |
|---|---|
| 3030、3038、3043、3048、3053、3058 | `Iterator::chain`、`Peekable::peek`、`next`、`count`、`ByteIterator::clone` で連結、先読み、取得、残数、複製を写せる。イテレータのまとまりで扱う |
| 3067 | `Iterator` に述語を境に同じ走査を二分する `span` がない。前後の消費順と後半の取得方法は要判断 |
| 3073、3078、3083、3088 | `take_while`、`skip_while`、`position`、`ByteIterator::index_of` が使える。比較結果と残りのバイト列をイテレータのまとまりで扱う |
| 3093、3098、3105、3110、3116、3127 | `collect`、`for_each`、`fold`、`skip`、`take` が使える。イテレータのまとまりで扱う |
| 3138、3348、3357 | イテレータの `copy_into` はクレート内に限る。呼び出し側の配列への連続コピーを検証できる公開 API がない |
| 3153、3166、3174 | `next` は1バイトを読む。指定数を配列や `ByteString` として読み出す専用の公開 API がない |
| 3182 | `ByteString::as_input_stream` に `skip`、`read_range`、`read` がある。作成済みの `ByteIterator` を包んで読み取り位置を共有する公開 API がない |
| 3210、3222、3287 | 原典が呼ぶ `ByteString.copyToBuffer` は書き込み後のバッファ位置を進める。既存の `copy_to_array` は書き込み先の開始位置を取る。バッファ位置とコピー元の開始位置を扱う API は未実装 |
| 3367、3372、3377、3382、3387、3392 | `ByteIterator::get_short`、`get_int`、`get_long` と `ByteOrder` が使える。イテレータのまとまりで扱う |
| 3397、3402、3407、3412 | 浮動小数点をデコードするイテレータの公開 API がない |

### ビルダーの書き込み（群5の37件、群6の32件）

| 原典の行 | 公開 API と残した理由 |
|---|---|
| 3422 | `ByteStringBuilder::add_all`、`append`、`result` が使える。ビルダーのまとまりで扱う |
| 3439 | `add_all` でバイトを追加できる。`putByte` と部分配列を取る `putBytes` の公開 API がない |
| 3451 | `OutputStream` に当たるビルダーの書き込みアダプターがない。どの書き込みインターフェースを提供するかは要判断 |
| 3465、3470、3852、3857、3862、3867、3872、3877、3882、3888、3894、3903 | `ByteOrder` はある。ビルダーの `Short` 書き込みは未実装 |
| 3475、3480、3542、3547、3552、3557、3562、3567、3572、3578、3584、3593 | `ByteOrder` はある。ビルダーの `Int` 書き込みは未実装 |
| 3485、3490、3605、3611、3617、3623、3629、3635、3641、3647、3655、3664 | `ByteOrder` はある。ビルダーの `Long` 書き込みは未実装 |
| 3495、3500 | `Long` のうち指定したバイト数を書き込む API がない |
| 3505、3510、3676、3683、3690、3697、3704、3711、3718、3725、3731、3742、3751 | ビルダーの `Float` 書き込みは未実装 |
| 3515、3520、3763、3770、3777、3784、3791、3798、3805、3814、3820、3831、3840 | ビルダーの `Double` 書き込みは未実装 |
| 3528、3533 | `result().is_empty()` が使える。ビルダー自体の空判定の公開 API がない |

### 直列化、数値の読み取り、表現の横断（群7の33件）

| 原典の行 | 公開 API と残した理由 |
|---|---|
| 2462、2468、2475、2486、2497、2506、2515 | Java 直列化の7件。#190 の決定に従い、後続 issue で直列化の設計と一緒に扱う |
| 2529 | `from_shared` と `as_non_empty_byte_slices` で単一配列の共有を確認できる。連結済みの値を単一配列として取り出す `toArrayUnsafe` の公開 API はない |
| 2541、2563、2587、2611、2623、2643、2663 | `ByteIterator` は整数を読める。`ByteString` の開始位置を指定する整数読み取りと不足時のエラーを検証する公開 API がない |
| 2683、2709、2722、2747 | `take_right`、`get`、`copy_to_array`、`grouped` が使える。群7の境界ケースとして残す |
| 2737、2891 | ビルダーの `sizeHint` に対応する API がない |
| 2756、2773 | `from_iterator` と `iterator().map(…)`、`iterator().for_each(…)` が使える。表現横断のまとまりで扱う |
| 2793、2829 | `slice` と `from_shared_range` が使える。全範囲のバッキング共有と空の検査を表現横断のまとまりで扱う |
| 2811、2821 | 部分列検索の公開 API がない。原典の `Seq[Int]` と `Byte` の値比較を扱うかは要判断 |
| 2835、2846、2856、2868、2881 | `result` はある。原典が前提とする `sizeHint`、`putBytes`、`clear` と一時バッファの引き渡しを覆う公開 API がない |
| 2901 | `len`、`PartialEq`、`as_byte_slices`、`get`、`iterator`、範囲操作、`copy_to_array`、`index_of`、`compact` が使える。`Hash`、直接の整数読み取り、`copyToBuffer` が未実装なのでケース全体を残す |
