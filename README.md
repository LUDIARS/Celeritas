# Celeritas

サービス同士の、双方向の通信ライブラリ (C++23)。ラテン語で「速さ」。プロジェクトコードは `Ct`。

- **同じ PC の相手とは管 (名前付きパイプか AF_UNIX。両端が選べば共有メモリ)、別の PC の相手とは WebSocket (TLS 1.3 の相互認証の上)** でつなぐ。どちらになるかは、呼ぶ側のコードに現れない。
- **双方向**。つないだ側に関係なく、どちらからも要求と push を出せる。
- **ステートフルプロセスチェーン** ([AIFormat](https://github.com/LUDIARS/AIFormat) の `protocol/stateful-process-chain.md`) をそのまま載せられる。

決めたことと理由は [spec/design.md](spec/design.md) にある。

## 使い方

```cpp
#include <celeritas/node.hpp>

celeritas::NodeOptions options;
options.service = "alpha";
options.identity = {.certificate_pem = certificate, .private_key_pem = key};
options.peer_check = [](const celeritas::PeerKey& key) { return registered_service(key.sha256); };
options.verify = [](const celeritas::Credentials& credentials) { return check(credentials); };
options.operations = {{.number = 0x7f01, .contract_versions = {1}, .errors = kErrors,
                       .handle = [](celeritas::Request&& request, celeritas::Reply reply) {
                           reply.finish(portus::cbor_encode(request.params).bytes.value());
                       }}};
auto started = celeritas::Node::start(std::move(options));

// 同じ PC に beta が居れば管 (IPC) で、居なければ url へつなぐ
auto beta = started.node->peer({.service = "beta", .url = "wss://box.example:7443"});
auto answer = beta.call(request, std::chrono::seconds(2));
```

チェーンは `ChainService` (呼ばれた側)、`ChainClient` (呼ぶ側)、`relay_chain` (途中でほかのサービスを呼ぶ) で載せる。
画面 (HTTPS と WebSocket) から始めるときも同じ `ChainService` に入れる。つなぎ方の見本は [tests/consumer/screens.hpp](tests/consumer/screens.hpp)。

- `peer_check` は、どの鍵の相手を認めるかを決める。空では始められず、検証を切る設定は無い。
- `RunsOn::IoThread` の操作は糸の受け渡しが無く、一番速い。待つ仕事には使わない。
- `stop` は、受けた要求に答え終えてから接続を閉じる。待つのは `stop_drain` (既定 1 秒) まで。
- `LocalTuning::spin` は、続けて来る要求のために次を見張る時間。0 にすると、待つ間の CPU をまったく使わない。

## 組み立て

C++23 のコンパイラ (GCC 13 以降、Clang 18 以降、MSVC 19.4x 以降)、CMake 3.25 以降、OpenSSL 3、[Lorica](https://github.com/LUDIARS/Lorica) が要る。
[Portus](https://github.com/LUDIARS/Portus) は、`portus::portus` のターゲットが無ければ、固定した commit を取得して組み立てる。

```sh
cmake -S . -B build -DCELERITAS_LORICA_DIR=<Lorica のソースのパス> -DCMAKE_EXPORT_COMPILE_COMMANDS=ON
cmake --build build --config Release
ctest --test-dir build -C Release --output-on-failure
```

`CELERITAS_LORICA_DIR` を省くと、インストール済みの Lorica を `find_package` で探す (場所は `CMAKE_PREFIX_PATH`)。

使う側は `add_subdirectory` か `FetchContent` で取り込み、`Celeritas::celeritas` をリンクする。Windows と Linux で動く。

Windows では、Lorica の契約の実行時 (`lorica_contracts.dll`) を実行ファイルの隣に置く。無いと、起動の時点で止まる。

```cmake
add_custom_command(TARGET <サービス> POST_BUILD COMMAND_EXPAND_LISTS
	COMMAND ${CMAKE_COMMAND} -E copy_if_different $<TARGET_RUNTIME_DLLS:<サービス>> $<TARGET_FILE_DIR:<サービス>>)
```

## 計測

`-DCELERITAS_BUILD_BENCH=ON` で作る。`celeritas_methods` は運び方の比較、`celeritas_round_trip` は公開の口での往復、`celeritas_stages` と `celeritas_steps` はその内訳、`celeritas_chunks` は分割の版の定数の確かめ。

サービスが Lorica と Lapilli をソースのまま取り込んでいても、先に `add_subdirectory` していればそのターゲットを使う。例は [tests/consumer](tests/consumer/CMakeLists.txt)。
