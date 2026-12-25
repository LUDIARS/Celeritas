// Domain: verification
#pragma once
// 方式を比べるための、最小の口。1 つのプロセスが channels 本の接続を持ち、1 本のスレッドで回す
//   ライブラリ本体とは独立している。相手を確かめる処理は含まない (方式の素の速さだけを見る)
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <string>
#include <string_view>
#include <vector>

namespace bench {

struct Endpoint {
    Endpoint() = default;
    virtual ~Endpoint() = default;
    Endpoint(const Endpoint&) = delete;
    Endpoint& operator=(const Endpoint&) = delete;

    virtual void send(std::size_t channel, const char* data,
                      std::size_t size) = 0; // 全部渡すまで戻らない
    virtual std::size_t receive(std::size_t channel, char* out,
                                std::size_t capacity) = 0;  // 無ければ 0
    virtual void wait(std::vector<std::size_t>& ready) = 0; // 何か届くか切れるまで眠る
    virtual bool closed(std::size_t channel) const = 0;
    virtual bool detects_death() const { return true; }
};

struct Setup {
    std::string method;
    std::string name; // 両側で共有する、この回だけの名前
    std::size_t channels = 1;
    bool server = false;
};

// server は待ち受けを作ってから ready を呼び、相手がつなぐのを待つ
std::unique_ptr<Endpoint> open_endpoint(const Setup& setup);
std::vector<std::string> method_names();

using Clock = std::chrono::steady_clock;

[[noreturn]] void fail(std::string_view what);
double process_cpu_ms();
void relax(); // 待つ間に CPU を譲る命令

} // namespace bench
