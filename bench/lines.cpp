// Domain: verification
#include "lines.hpp"

#include "local/pipe_route.hpp"
#include "local/region.hpp"
#include "local/ring_route.hpp"
#include "remote/web_socket_route.hpp"
#include "testkit/station.hpp"

#include <portus/event_loop.hpp>
#include <portus/socket.hpp>
#include <portus/tcp_conn.hpp>
#include <portus/tls_mutual.hpp>

#include <algorithm>
#include <charconv>
#include <cstdint>
#include <future>
#include <stdexcept>
#include <utility>

namespace celeritas::bench {

using namespace celeritas::detail;
using portus::TcpConn;

namespace {

constexpr std::size_t kBuffer = std::size_t{16} * 1024 * 1024;
constexpr std::size_t kRing = std::size_t{256} * 1024;

/** 両端が別の糸で動く管。 */
struct Pipes {
    Pipes() {
        if (!near.start() || !far.start()) throw std::runtime_error("I/O の糸を始められない");
        const auto name = test::local_name_of("chunks");
        std::promise<void> ready;
        std::promise<bool> listening;
        far.post([&] {
            listening.set_value(far.poller().listen(name, [&](std::shared_ptr<Pipe> pipe) {
                accepted = std::move(pipe);
                ready.set_value();
            }));
        });
        if (!listening.get_future().get()) throw std::runtime_error("待ち受けられない");
        std::promise<void> done;
        near.post([&] {
            dialed = near.poller().dial(name).pipe;
            done.set_value();
        });
        done.get_future().wait();
        ready.get_future().wait();
    }
    void stop() {
        near.stop({});
        far.stop({});
    }
    Reactor near{std::chrono::microseconds(50), [](const std::string&) {}};
    Reactor far{std::chrono::microseconds(50), [](const std::string&) {}};
    std::shared_ptr<Pipe> dialed;
    std::shared_ptr<Pipe> accepted;
};

/** 片方のソケットから来たものを、決まった速さでもう片方へ流す。ループの糸だけが触る。 */
class Relay : public std::enable_shared_from_this<Relay> {
public:
    Relay(portus::EventLoop& loop, portus::socket_t from, portus::socket_t to, SlowLine line)
        : loop_(loop),
          line_(line),
          from_(std::make_shared<TcpConn>(loop, from, kBuffer)),
          to_(std::make_shared<TcpConn>(loop, to, kBuffer)) {}
    void start() {
        join(from_, to_, true);
        join(to_, from_, false);
        from_->start();
        to_->start();
        tick();
    }
    void stop() {
        from_->close();
        to_->close();
    }

private:
    static constexpr int kTickMs = 10;
    static constexpr std::size_t kHeld = std::size_t{64} * 1024; // 途中の機器が溜める量

    void join(const std::shared_ptr<TcpConn>& in, const std::shared_ptr<TcpConn>& out, bool slow) {
        in->set_on_data(
            [self = shared_from_this(), in, out, slow](const char* data, std::size_t size) {
                if (!slow || self->line_.bytes_per_second == 0) return out->write({data, size});
                self->held_.append(data, size);
                if (self->held_.size() > kHeld) in->pause_read(true);
            });
        in->set_on_close([out] { out->end(); });
    }
    void tick() {
        if (from_->closed() && held_.empty()) return;
        const auto now = std::chrono::steady_clock::now();
        if (now >= resume_ && !held_.empty()) {
            allowed_ += static_cast<double>(line_.bytes_per_second) * kTickMs / 1000;
            const auto size = std::min(held_.size(), static_cast<std::size_t>(allowed_));
            allowed_ = std::min(allowed_ - static_cast<double>(size), 65536.0);
            to_->write(held_.substr(0, size));
            held_.erase(0, size);
            passed_ += size;
            if (held_.size() <= kHeld) from_->pause_read(false);
            if (line_.pause_after > 0 && passed_ > line_.pause_after) {
                resume_ = now + line_.pause;
                line_.pause_after = 0;
            }
        }
        loop_.set_timer(kTickMs, [self = shared_from_this()] { self->tick(); });
    }

    portus::EventLoop& loop_;
    SlowLine line_;
    const std::shared_ptr<TcpConn> from_;
    const std::shared_ptr<TcpConn> to_;
    std::string held_;
    double allowed_ = 0;
    std::size_t passed_ = 0;
    std::chrono::steady_clock::time_point resume_{};
};

std::shared_ptr<const portus::TlsMutualContext> context(portus::TlsRole role) {
    const std::string service = "alpha";
    const auto& identity = test::identity_of(service);
    auto out =
        portus::TlsMutualContext::create(role, {.certificate_chain_pem = identity.certificate_pem,
                                                .private_key_pem = identity.private_key_pem,
                                                .alpn = std::string(portus::kServiceAlpn),
                                                .verify_peer = [](const portus::TlsPeerView&) {
                                                    return std::optional<std::string>("alpha");
                                                }});
    if (!out.context) throw std::runtime_error("TLS を準備できない: " + out.problem);
    return out.context;
}

/** つながったソケットの組。 */
std::pair<portus::socket_t, portus::socket_t> connected() {
    const auto listener = portus::listen_tcp("127.0.0.1", 0);
    const auto dialed = portus::connect_tcp("127.0.0.1", listener.port, 5000);
    portus::socket_t accepted = portus::kInvalidSocket;
    while (accepted == portus::kInvalidSocket) accepted = portus::accept_tcp(listener.fd, nullptr);
    portus::close_socket(listener.fd);
    return {dialed, accepted};
}

} // namespace

Ends open_pipe() {
    const auto pipes = std::make_shared<Pipes>();
    return {.sender = std::make_shared<PipeRoute>(pipes->near, pipes->dialed, kBuffer),
            .receiver = std::make_shared<PipeRoute>(pipes->far, pipes->accepted, kBuffer),
            .close = [pipes] { pipes->stop(); }};
}

Ends open_ring() {
    const auto pipes = std::make_shared<Pipes>();
    // 本物と同じく、受けた側が作って、管で番号を渡す
    std::promise<std::optional<SharedRegion>> taken;
    std::promise<void> listening;
    pipes->near.post([&] {
        pipes->dialed->listen(
            {.received =
                 [&](std::string_view text) {
                     std::uint64_t token = 0;
                     std::from_chars(text.data(), text.data() + text.size(), token);
                     taken.set_value(pipes->dialed->take_over(token, RegionLayout::size(kRing)));
                 },
             .closed = [] {}});
        listening.set_value();
    });
    listening.get_future().wait();
    std::promise<std::optional<SharedRegion>> made;
    pipes->far.post([&] {
        auto region = SharedRegion::create(RegionLayout::size(kRing));
        const auto token = region ? pipes->accepted->hand_over(*region) : std::nullopt;
        const bool sent = token && pipes->accepted->write(std::to_string(*token));
        made.set_value(sent ? std::move(region) : std::nullopt);
    });
    auto mine = made.get_future().get();
    if (!mine) throw std::runtime_error("共有メモリを渡せない");
    auto theirs = taken.get_future().get();
    if (!theirs) throw std::runtime_error("共有メモリを開けない");
    return {.sender = std::make_shared<RingRoute>(pipes->near, pipes->dialed, std::move(*theirs),
                                                  kRing, false, kBuffer),
            .receiver = std::make_shared<RingRoute>(pipes->far, pipes->accepted, std::move(*mine),
                                                    kRing, true, kBuffer),
            .close = [pipes] { pipes->stop(); }};
}

Ends open_web_socket(const std::optional<SlowLine>& line) {
    struct Loops {
        portus::LoopThread near;
        portus::LoopThread far;
        portus::LoopThread middle;
        std::shared_ptr<Relay> relay;
    };
    const auto loops = std::make_shared<Loops>();
    auto [dialed, accepted] = connected();
    if (line) {
        const auto [out, last] = connected();
        loops->relay = std::make_shared<Relay>(loops->middle.loop(), accepted, out, *line);
        loops->middle.loop().dispatch_sync([&] { loops->relay->start(); });
        accepted = last;
    }
    const auto open = [](portus::LoopThread& thread, portus::socket_t fd, bool dialer) {
        std::shared_ptr<WebSocketRoute> route;
        thread.loop().dispatch_sync([&] {
            const auto conn = std::make_shared<TcpConn>(thread.loop(), fd, kBuffer);
            conn->enable_tls_mutual(
                context(dialer ? portus::TlsRole::client : portus::TlsRole::server));
            route = std::make_shared<WebSocketRoute>(thread.loop(), conn, dialer,
                                                     portus::kServiceFrameMaxWireBytes, kBuffer);
        });
        return route;
    };
    const auto near = open(loops->near, dialed, true);
    const auto far = open(loops->far, accepted, false);
    std::promise<std::string> near_done;
    std::promise<std::string> far_done;
    loops->far.loop().post([&] {
        far->shake({}, {}, [&](const std::string& reason) { far_done.set_value(reason); });
    });
    loops->near.loop().post([&] {
        near->shake("localhost", "/",
                    [&](const std::string& reason) { near_done.set_value(reason); });
    });
    const auto problem = near_done.get_future().get() + far_done.get_future().get();
    if (!problem.empty()) throw std::runtime_error(problem);
    return {.sender = near, .receiver = far, .close = [loops, near, far] {
                loops->near.loop().dispatch_sync([&] { near->shut("終わり"); });
                loops->far.loop().dispatch_sync([&] { far->shut("終わり"); });
                if (loops->relay) loops->middle.loop().dispatch_sync([&] { loops->relay->stop(); });
            }};
}

} // namespace celeritas::bench
