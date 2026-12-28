// Domain: remote-route
// 別の PC の相手を待ち受け、つなぎに行き、確かめ終えた Link を渡す (内部)。糸を 1 本持つ。
// Thread-safety: listen・port・stop は作った糸から呼ぶ。dial と post はどの糸からでも呼べる
#pragma once

#include "../link/link.hpp"
#include "../local/local_host.hpp"
#include "dialer.hpp"

#include <celeritas/limits.hpp>

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <optional>
#include <set>
#include <string>

namespace celeritas::detail {

/** wss の宛先。 */
struct RemoteTarget {
    std::string host{};
    int port = 0;
    std::string host_header{};
    std::string path{};
};
/** wss:// でないもの、名前や利用者の情報を含むものは空。 */
[[nodiscard]] std::optional<RemoteTarget> parse_target(const std::string& url);

class RemoteHost {
public:
    using Accepted = std::function<void(std::shared_ptr<Link> link)>;
    using Dialed = std::function<void(std::shared_ptr<Link> link, const std::string& reason)>;

    RemoteHost(TlsContexts tls, const ConnectionLimits& limits,
               std::chrono::milliseconds connect_timeout, std::size_t max_handshakes,
               std::function<void(const std::string&)> log);
    ~RemoteHost();
    RemoteHost(const RemoteHost&) = delete;
    RemoteHost& operator=(const RemoteHost&) = delete;

    /** 待ち受けた port。始められなければ空。 */
    [[nodiscard]] std::optional<std::uint16_t> listen(const std::string& address,
                                                      std::uint16_t port, Accepted accepted);
    void dial(const RemoteTarget& target, Dialed done);
    void post(std::function<void()> task) { thread_.loop().post(std::move(task)); }
    /** 待ち受けだけをやめる。張ってある接続には触らない。 */
    void stop_listening();
    /** 待ち受けと、つなぐ途中のものをやめる。last をループの糸で動かしてから戻る。 */
    void stop(const std::function<void()>& last);

private:
    /** WebSocket のメッセージ 1 つの上限 (wire v4 物理フレーム上限 32,767 B)。 */
    [[nodiscard]] std::size_t max_message() const { return portus::kServiceFrameMaxWireBytes; }
    using RoutePtr = std::shared_ptr<class WebSocketRoute>;

    void on_acceptable();
    void accept(portus::socket_t fd);
    void start_tls(portus::socket_t fd, const RemoteTarget& target, const Dialed& done);
    void shake(const RoutePtr& route, const std::string& host_header, const std::string& path,
               Dialed done);

    const TlsContexts tls_;
    const ConnectionLimits limits_;
    const std::chrono::milliseconds connect_timeout_;
    const std::size_t max_handshakes_;
    const std::function<void(const std::string&)> log_;

    // ここから下はループの糸だけが触る (listener_ は待ち受ける前を除く)
    portus::Listener listener_;
    Accepted accepted_;
    std::set<RoutePtr> shaking_;
    std::map<std::uint64_t, std::shared_ptr<Dialer>> dialing_;
    std::uint64_t last_dial_ = 0;
    std::size_t accepting_ = 0;
    bool stopping_ = false;

    portus::LoopThread thread_;
    portus::ThreadPool resolvers_{1}; // 引いた名前を thread_ へ渡すので、先に止める
};

} // namespace celeritas::detail
