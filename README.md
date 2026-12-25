# Celeritas

LUDIARS の C++ ライブラリ。プロジェクトコードは `Ct`。

現在は骨格だけで、公開している API は版の取得 (`celeritas::version()`) のみ。
何を提供するライブラリかは未確定で、決まったらこの節と `spec/` に書く。

## 必要なもの

- C++23 に対応したコンパイラ
- CMake 3.25 以上
- [Lorica](https://github.com/LUDIARS/Lorica) (堅牢化ライブラリ)

## ビルド

Lorica のソースの場所を `CELERITAS_LORICA_DIR` で渡す。
省略するとインストール済みの Lorica を `find_package` で探す。

```sh
cmake -S . -B build -DCELERITAS_LORICA_DIR=<Lorica のパス>
cmake --build build --config Release
ctest --test-dir build -C Release --output-on-failure
```

## 使い方

```cmake
add_subdirectory(Celeritas)
target_link_libraries(<target> PRIVATE Celeritas::celeritas)
```
