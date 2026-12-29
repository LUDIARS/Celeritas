// Domain: session
// Node の中身 (内部)。経路・接続・相手の表をつなぐ。
// Thread-safety: thread-safe。start と stop だけは、Node を作った側から呼ぶ
#pragma once

#include "../local/local_host.hpp"
#include "../local/reactor.hpp"
#include "../remote/remote_host.hpp"
#include "deadlines.hpp"
#include "inbound.hpp"
#include "outbound.hpp"

#include <celeritas/node.hpp>

#include <condition_variable>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <string>

namespace celeritas::detail {

class NodeCore : public std::enable_shared_from_this<NodeCore> {
public:
    explicit NodeCore(NodeOptions options);

    [[nodiscard]] SetupError start(std::string& detail);
    void stop();

    [[nodiscard]] std::shared_ptr<Peer::State> peer(const PeerAddress& address);
    [[nodiscard]] std::uint16_t remote_port() const { return remote_port_; }
    void recheck_peers();
    void dial(const std::string& service);

private:
    struct Session {
        std::shared_ptr<Link> link;
        std::shared_ptr<Inbound> inbound;
        std::shared_ptr<Peer::State> peer;
        bool accepted = false;
    };
    using SessionPtr = std::shared_ptr<Session>;

    [[nodiscard]] TlsContexts make_tls(std::string& problem) const;
    void log(const std::string& message) const noexcept;
    [[nodiscard]] std::shared_ptr<Peer::State> known_peer(const std::string& service);
    void arrived(const std::shared_ptr<Link>& link, const std::string* wanted);
    void open(const std::shared_ptr<Link>& link, bool accepted);
    void closed(const SessionPtr& session, const std::string& reason);
    void wind_down();
    void recheck(Link& link) const;
    void dial_remote(const std::shared_ptr<Peer::State>& peer, const PeerAddress& address,
                     const std::string& local_reason);
    [[nodiscard]] RemoteHost& remote();

    const NodeOptions options_;
    std::shared_ptr<Services> services_;
    TlsContexts tls_;
    Deadlines deadlines_;
    Reactor reactor_;
    std::unique_ptr<LocalHost> local_;
    std::uint16_t remote_port_ = 0;

    std::mutex mutex_; // 下の全部を守る
    std::map<std::string, std::shared_ptr<Peer::State>> peers_;
    std::set<SessionPtr> sessions_;
    std::size_t accepted_ = 0;
    std::unique_ptr<RemoteHost> remote_; // 別の PC を使うまで作らない
    std::condition_variable none_left_;  // sessions_ が空になった
    bool leaving_ = false;               // 新しい接続は受けず、張ってある接続を畳んでいる
    bool stopping_ = false;
};

} // namespace celeritas::detail

namespace celeritas {

struct Peer::State {
    PeerAddress address; // NodeCore::mutex_ が守る
    std::shared_ptr<detail::Outbound> outbound;
    std::weak_ptr<detail::NodeCore> core;
    std::chrono::microseconds spin{};
};

} // namespace celeritas
