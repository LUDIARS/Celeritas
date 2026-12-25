// Domain: local-route
// 同じ PC の相手を待ち受け、つなぎに行き、確かめ終えた Link を渡す (内部)。
//
//   管をつなぐ (OS が同じ利用者かを確かめる)
//   → 管の上で TLS の相互認証 (相手のサービスを確かめる)
//   → つながれた側が共有メモリを作り、その在りかを TLS の中で渡す
//   → つないだ側が開けたと答えたら、以後の中身は共有メモリを通る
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

    LocalHost(Reactor& reactor, TlsContexts tls, const ConnectionLimits& limits,
              std::size_t ring_bytes, std::size_t max_handshakes,
              std::function<void(const std::string&)> log);
    ~LocalHost();
    LocalHost(const LocalHost&) = delete;
    LocalHost& operator=(const LocalHost&) = delete;

    [[nodiscard]] bool listen(const std::string& name, Accepted accepted);
    void dial(const std::string& name, Dialed done);
    /** 待ち受けと、確かめる途中のものをやめる。 */
    void shut_down();

private:
    class Entry;
    void drop(const std::shared_ptr<Entry>& entry) { entries_.erase(entry); }

    Reactor& reactor_;
    const TlsContexts tls_;
    const ConnectionLimits limits_;
    const std::size_t ring_bytes_;
    const std::size_t max_handshakes_;
    const std::function<void(const std::string&)> log_;
    Accepted accepted_;
    std::set<std::shared_ptr<Entry>> entries_;
    std::size_t accepting_ = 0;
};

} // namespace celeritas::detail
