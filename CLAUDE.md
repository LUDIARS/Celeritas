# Celeritas (Ct)

LUDIARS の C++ ライブラリ。公開リポなので、秘密情報・個人情報・非公開リポの名前を書かない。

- 用途は未確定。人間が決めるまで、機能や API を推測で足さない。
- C++23。全ターゲットに Lorica (`Lorica::boundary` と `lorica_harden_target`) を適用する。
- 外部入力は Lorica の `checked_size` / `input_budget` / `byte_view` で扱う。
- 公開ヘッダは `include/celeritas/`、実装は `src/`、テストは `tests/`。1 ファイル 1 責務。
- C/C++ のソースを足したら `praesidium.json` の `native` と `spec/domains/` も更新する。
- 変更は task worktree から Revisor の local PR で出す。main へ直接 push しない。
