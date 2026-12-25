// Domain: connection
// 相手を確かめ終えた接続 1 本の、フレームの送り受け (内部)。
//   ping と
//   pong、フレームの違反での切断をここで済ませ、残りのフレームだけを渡す。どちらの経路でも同じ物を使う。
//
// Thread-safety: send・close・buffered・post・peer はどの糸からでも呼べる。Events は I/O
// の糸から重ならずに呼ぶ。 send と close の中から Events を呼ばない。
#pragma once

#include "route.hpp"

#include <celeritas/limits.hpp>
#include <portus/service_frame.hpp>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <functional>
#include <memory>
#include <string>
#include <string_view>

namespace celeritas::detail {

struct PeerIdentity {
    std::string service{};
    PeerKey key{};
};

class Link : public RouteSink, public std::enable_shared_from_this<Link> {
public:
    struct Events {
        std::function<void(portus::ServiceFrame&& frame)> frame{}; // ping と pong は渡さない
        std::function<void()> drained{};
        std::function<void(const std::string& reason)> closed{}; // 一度だけ、最後に
    };

    Link(std::shared_ptr<ByteRoute> route, PeerIdentity peer, const ConnectionLimits& limits);

    /** I/O の糸から一度だけ呼ぶ。 */
    void open(Events events);
    /** 閉じているか、上限を超える body なら false。 */
    bool send(portus::ServiceFrameKind kind, std::uint32_t request_id, std::string_view body);
    void close(const std::string& reason) { route_->shut(reason); }
    [[nodiscard]] std::size_t buffered() const { return route_->buffered(); }
    void post(std::function<void()> task) { route_->post(std::move(task)); }
    [[nodiscard]] const PeerIdentity& peer() const { return peer_; }
    [[nodiscard]] Route route() const { return route_->route(); }
    [[nodiscard]] std::size_t max_body() const {
        return limits_.max_frame_length - portus::kServiceFrameMinLength;
    }

private:
    using Clock = std::chrono::steady_clock;

    void on_bytes(std::string_view bytes) override;
    void on_drained() override;
    void on_closed(const std::string& reason) override;
    void on_frame(portus::ServiceFrame&& frame);
    void watch(std::chrono::milliseconds delay);
    void check_alive();

    const std::shared_ptr<ByteRoute> route_;
    const PeerIdentity peer_;
    const ConnectionLimits limits_;
    // ここから下は I/O の糸だけが触る
    portus::ServiceFrameReader reader_;
    std::shared_ptr<Events> events_;
    Clock::time_point last_frame_{};
    Clock::time_point pong_due_{};
    std::uint32_t ping_id_ = 0;
    bool awaiting_pong_ = false;
};

/** フレームの先頭 (length・kind・requestId) を作る。body_size は上限を確かめてから渡す。 */
[[nodiscard]] std::string frame_head(portus::ServiceFrameKind kind, std::uint32_t request_id,
                                     std::size_t body_size);

} // namespace celeritas::detail
