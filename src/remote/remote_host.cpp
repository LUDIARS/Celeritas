// Domain: remote-route
#include "remote_host.hpp"

#include "web_socket_route.hpp"

#include <portus/url.hpp>

#include <future>
#include <stdexcept>
#include <utility>

namespace celeritas::detail {

using portus::kInvalidSocket;

namespace {
constexpr int kAcceptRetryMs = 100;
/** handshake の間に溜めてよい送信待ち。 */
constexpr std::size_t kHandshakeBuffer = std::size_t{64} * 1024;
} // namespace

std::optional<RemoteTarget> parse_target(const std::string& url) {
    portus::Url parsed;
    if (!portus::parse_url(url, parsed) || parsed.scheme != "wss" || !parsed.userinfo.empty())
        return std::nullopt;
    return RemoteTarget{.host = parsed.host,
                        .port = parsed.port,
                        .host_header = parsed.host_header(),
                        .path = parsed.target};
}

RemoteHost::RemoteHost(TlsContexts tls, const ConnectionLimits& limits,
                       std::chrono::milliseconds connect_timeout, std::size_t max_handshakes,
                       std::function<void(const std::string&)> log)
    : tls_(std::move(tls)),
      limits_(limits),
      connect_timeout_(connect_timeout),
      max_handshakes_(max_handshakes),
      log_(std::move(log)) {}

RemoteHost::~RemoteHost() { stop({}); }

std::optional<std::uint16_t> RemoteHost::listen(const std::string& address, std::uint16_t port,
                                                Accepted accepted) {
    try {
        listener_ = portus::listen_tcp(address, port);
    } catch (const std::runtime_error&) {
        return std::nullopt;
    }
    thread_.loop().dispatch_sync([&] {
        accepted_ = std::move(accepted);
        thread_.loop().add(listener_.fd, portus::kRead, [this](unsigned) { on_acceptable(); });
    });
    return static_cast<std::uint16_t>(listener_.port);
}

void RemoteHost::on_acceptable() {
    while (listener_.fd != kInvalidSocket) {
        const auto fd = portus::accept_tcp(listener_.fd, nullptr);
        if (fd != kInvalidSocket) {
            accept(fd);
            continue;
        }
        if (portus::last_error_would_block()) return;
        // 記述子の枯渇など。待ち受けたままだとループが空回りするので、少し外してから戻す
        thread_.loop().remove(listener_.fd);
        thread_.loop().set_timer(kAcceptRetryMs, [this] {
            if (listener_.fd != kInvalidSocket)
                thread_.loop().add(listener_.fd, portus::kRead,
                                   [this](unsigned) { on_acceptable(); });
        });
        return;
    }
}

void RemoteHost::accept(portus::socket_t fd) {
    const auto conn = std::make_shared<portus::TcpConn>(thread_.loop(), fd, kHandshakeBuffer);
    if (accepting_ >= max_handshakes_) {
        log_("celeritas: 接続を断った (確かめる途中の数の上限)");
        return conn->close();
    }
    try {
        conn->enable_tls_mutual(tls_.server);
    } catch (const std::runtime_error&) {
        return conn->close();
    }
    ++accepting_;
    const auto route = std::make_shared<WebSocketRoute>(thread_.loop(), conn, false, max_message(),
                                                        limits_.max_buffered);
    shake(route, {}, {}, [this](std::shared_ptr<Link> link, const std::string& reason) {
        --accepting_;
        if (link)
            accepted_(std::move(link));
        else
            log_("celeritas: 接続を断った (" + reason + ")");
    });
}

void RemoteHost::shake(const RoutePtr& route, const std::string& host_header,
                       const std::string& path, Dialed done) {
    shaking_.insert(route);
    thread_.loop().set_timer(static_cast<int>(limits_.handshake_timeout.count()),
                             [this, weak = std::weak_ptr(route)] {
                                 const auto alive = weak.lock();
                                 if (alive && shaking_.contains(alive))
                                     alive->shut("相手を確かめる時間切れ");
                             });
    route->shake(
        host_header, path,
        [this, weak = std::weak_ptr(route), done = std::move(done)](const std::string& reason) {
            const auto alive = weak.lock();
            if (!alive) return;
            shaking_.erase(alive);
            if (!reason.empty()) return done(nullptr, reason);
            const auto& peer = alive->peer();
            done(std::make_shared<Link>(
                     alive, PeerIdentity{.service = peer.name, .key = {.sha256 = peer.key_sha256}},
                     limits_),
                 {});
        });
}

void RemoteHost::dial(const RemoteTarget& target, Dialed done) {
    post([this, target, done = std::move(done)] {
        if (stopping_) return done(nullptr, "停止した");
        const auto number = ++last_dial_;
        auto connected = [this, number, target, done](portus::socket_t fd,
                                                      const std::string& reason) {
            dialing_.erase(number);
            if (fd == kInvalidSocket) return done(nullptr, reason);
            start_tls(fd, target, done);
        };
        const auto dialer = std::make_shared<Dialer>(thread_.loop(), target.host, target.port,
                                                     connect_timeout_, std::move(connected));
        dialing_.emplace(number, dialer);
        dialer->start(resolvers_);
    });
}

void RemoteHost::start_tls(portus::socket_t fd, const RemoteTarget& target, const Dialed& done) {
    const auto conn = std::make_shared<portus::TcpConn>(thread_.loop(), fd, kHandshakeBuffer);
    try {
        conn->enable_tls_mutual(tls_.client);
    } catch (const std::runtime_error&) {
        conn->close();
        return done(nullptr, "TLS を準備できない");
    }
    const auto route = std::make_shared<WebSocketRoute>(thread_.loop(), conn, true, max_message(),
                                                        limits_.max_buffered);
    shake(route, target.host_header, target.path, done);
}

void RemoteHost::stop_listening() {
    thread_.loop().dispatch_sync([this] {
        if (listener_.fd == kInvalidSocket) return;
        thread_.loop().remove(listener_.fd);
        portus::close_socket(std::exchange(listener_.fd, kInvalidSocket));
    });
}

void RemoteHost::stop(const std::function<void()>& last) {
    stop_listening();
    thread_.loop().dispatch_sync([this, &last] {
        if (std::exchange(stopping_, true)) return;
        for (const auto& [number, dialer] : std::exchange(dialing_, {})) dialer->cancel();
        for (const auto& route : std::set(shaking_)) route->shut("停止した");
        if (last) last();
    });
    // 閉じる仕事は post で積まれている。それが済むまで待つ
    std::promise<void> flushed;
    thread_.loop().post([&flushed] { flushed.set_value(); });
    flushed.get_future().wait();
}

} // namespace celeritas::detail
