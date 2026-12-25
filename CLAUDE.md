# Celeritas (Ct)

LUDIARS の C++ ライブラリ。公開リポなので、秘密情報・個人情報・非公開リポの名前を書かない。

- 用途は、サービス同士の双方向の通信。同じ PC の相手とは共有メモリ、別の PC の相手とは WebSocket (TLS 1.3 の相互認証の上) でつなぎ、
  ステートフルプロセスチェーンをそのまま載せる。設計の正本は [spec/design.md](spec/design.md)。
- C++23。全ターゲットに Lorica (`Lorica::boundary` と `lorica_harden_target`) を適用する。
- 外部入力は Lorica の `checked_size` / `input_budget` / `byte_view` / `byte_reader` で扱う。
- 公開ヘッダは `include/celeritas/`、実装は `src/`、テストは `tests/`。1 ファイル 1 責務。
- C/C++ のソースを足したら `praesidium.json` の `native` と `spec/domains/` も更新する。
- 変更は task worktree から Revisor の local PR で出す。main へ直接 push しない。

## 踏み外さないこと

- **依存を足さない。** Portus・Lorica・OpenSSL だけ。フレーム・CBOR・チェーンの核は Portus のものを使い、写しを作らない。
- **相手の検証を外す設定を足さない。** 同じ PC の経路でも、相互認証を省かない。
- **共有メモリの値を信じない。** 相手の側の位置は毎回範囲を確かめ、中身は写し取ってから解釈する。
- **黙って別の経路へ回らない。** 別の PC へ回るのは、同じ PC にその名前が無いときだけ。
- **どちらの経路でも同じ結果にする。** 動きを足したら `ROUTE_CASE` で両方を試す。
- **秘匿値 (資格・params・秘密鍵) をログにも失敗の理由にも出さない。**
- `RouteSink`・`Link::Events`・`PushSource` を、`write`・`send`・`wake` の中から呼ばない。呼ぶ側が錠を持っている。

## 変えたら

`ctest` に加えて、ASan + UBSan (`-DLUDIARS_CXX_SANITIZE=asan-ubsan`) と TSan (`tsan`) でも試験を通す。CMake の指定は `.github/workflows/cpp.yml` と同じにする。
速さに触れたら `celeritas_round_trip` を前後で比べる。
