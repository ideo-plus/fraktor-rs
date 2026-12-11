# SPDX-License-Identifier: Apache-2.0
# language: ja
機能: 直列化拡張の生成と既定のバイト配列の割り当て

  @SCN-SER-001 @EARS-SER-001 @status:reverse-draft
  シナリオ: 別のインスタンスが同じ識別子を要求する
    前提 同じ識別子を返す別々のファクトリを設定する
    もし 系を起動する
    ならば 重複した識別子を示す失敗を返す

  @SCN-SER-002 @EARS-SER-001 @status:reverse-draft
  シナリオ: 同じインスタンスを別名で登録する
    前提 同じインスタンスを二つの別名に登録する
    もし 系を起動する
    ならば 起動が成功し、識別子から元の直列化器を引ける

  @SCN-SER-003 @EARS-SER-002 @status:reverse-draft
  シナリオ: 生成中の拡張を取得する
    前提 直列化器のファクトリが実行中である
    もし ファクトリがその系の SerializationExtension を二度引く
    ならば 二度とも同じ失敗が返り、起動が失敗する

  @SCN-SER-004 @EARS-SER-003 @status:reverse-draft
  シナリオ: 未登録のファクトリ名を設定する
    前提 設定したファクトリ名が型つきの設定にない
    もし 系を起動する
    ならば ファクトリ名を示す失敗を返す

  @SCN-SER-005 @EARS-SER-004 @status:reverse-draft
  シナリオ: 型の割り当てから直列化器を引く
    前提 設定とプログラムの両方が型を同じ直列化器に割り当てている
    もし どちらの型についても直列化器を要求する
    ならば 同じ直列化器が返る

  @SCN-SER-006 @EARS-SER-005 @status:reverse-draft
  シナリオ: バイト配列を往復する
    前提 既定の設定を使う
    もし バイト配列をバイト列と ByteBuffer の両方で往復させる
    ならば 同じバイト列が得られ、バッファの位置が読んだ長さだけ進む

  @SCN-SER-007 @EARS-SER-006 @status:reverse-draft
  シナリオ: 対応する割り当てがない
    前提 アクターの値と割り当てのない型がある
    もし それらのメッセージを直列化しようとする
    ならば NotSerializable が返る

  @SCN-SER-008 @EARS-SER-007 @status:reverse-draft
  シナリオ: ファクトリがパニックする
    前提 直列化器のファクトリを登録する
    もし 生成中のファクトリがパニックする
    ならば 呼び出し元にパニックが伝わり、系が返らない
