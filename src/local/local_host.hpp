// Domain: local-route
// 同じ PC の相手を待ち受け、つなぎに行き、確かめ終えた Link を渡す (内部)。
//
//   管をつなぐ (OS が同じ利用者かを確かめる)
//   → 管の上で TLS 1.3 の相互認証 (ALPN ludiars-service/4、相手のサービスを確かめる)
//   → TLS の中でモードを交渉する (既定は IPC、両端が明示 opt-in した場合のみ共有メモリ)
//   → IPC なら共有メモリを確保せず PipeRoute、共有メモリなら CRC-32C スロット付き RingRoute を渡す
//
// Thread-safety: I/O の糸だけが呼ぶ (コンストラクタを除く)
#pragma once

#include "../link/link.hpp"
#include "handshake.hpp"
#include "pipe.hpp"
#include "reactor.hpp"

#include <celeritas/limits.hpp>

#include <cstddef>
#include <functional>
#include <memory>
#include <optional>
#include <set>
#include <string>
#include <string_view>

namespace celeritas::detail {

struct TlsContexts {
    std::shared_ptr<const portus::TlsMutualContext> server;
    std::shared_ptr<const portus::TlsMutualContext> client;
};

class LocalHost {
public:
    using Accepted = std::function<void(std::shared_ptr<Link> link)>;
    struct Failure {
        std::string reason{}; // 表示用
        bool absent = false;  // 同じ PC に居ない。ほかの経路を試してよい
    };
    using Dialed = std::function<void(std::shared_ptr<Link> link, const Failure& failure)>;

    LocalHost(Reactor& reactor, TlsContexts tls, const ConnectionLimits& limits, bool shared_memory,
              std::size_t ring_bytes, std::size_t max_handshakes,
              std::function<void(const std::string&)> log);
    ~LocalHost();
    LocalHost(const LocalHost&) = delete;
    LocalHost& operator=(const LocalHost&) = delete;

    [[nodiscard]] bool listen(const std::string& name, Accepted accepted);
    void dial(const std::string& name, Dialed done);
    /** 待ち受けだけをやめる。張ってある接続には触らない。 */
    void stop_listening() { reactor_.poller().stop_listening(); }
    /** 待ち受けと、確かめる途中のものをやめる。 */
    void shut_down();

private:
    class Entry;
    void drop(const std::shared_ptr<Entry>& entry) { entries_.erase(entry); }

    Reactor& reactor_;
    const TlsContexts tls_;
    const ConnectionLimits limits_;
    const bool shared_memory_;
    const std::size_t ring_bytes_;
    const std::size_t max_handshakes_;
    const std::function<void(const std::string&)> log_;
    Accepted accepted_;
    std::set<std::shared_ptr<Entry>> entries_;
    std::size_t accepting_ = 0;
};

} // namespace celeritas::detail
