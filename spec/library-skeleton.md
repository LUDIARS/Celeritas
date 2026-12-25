# ライブラリの骨格

- `Celeritas::celeritas` は C++23 の静的ライブラリ。
- `celeritas::version()` は、リンクされたライブラリの版を `MAJOR.MINOR.PATCH` で返す。
- ライブラリとテストの両方に Lorica の堅牢化設定を適用する。
- ライブラリの用途と、それに伴う API は未確定。
