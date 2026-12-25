# ライブラリの骨格

- `Celeritas::celeritas` は C++23 の静的ライブラリ。
- `celeritas::version()` は、リンクされたライブラリの版を `MAJOR.MINOR.PATCH` で返す。
- ライブラリとテストの両方に Lorica の堅牢化設定を適用する。
- 用途は、サービス同士の双方向の通信。決めたことと理由は [design.md](design.md)。
