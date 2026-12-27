// Domain: connection
// 相手を確かめ終えた接続 1 本の、wire v4 フレームの送り受け (内部)。
//   ping と pong (独立した 16bit pingSeq 空間)、GOAWAY、チャンク分割・再構築、フレーム違反での
//   切断をここで済ませ、揃った論理フレームだけを渡す。どちらの経路でも同じ物を使う。
//
// Thread-safety: send・send_goaway・close・buffered・post・peer はどの糸からでも呼べる。
// Events は I/O の糸から重ならずに呼ぶ。send と close の中から Events を呼ばない。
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

/** 論理 body の上限計算で差し引く旧 v3 互換マージン (1 MiB - 5 = 1,048,571 B を維持)。 */
inline constexpr std::size_t kLogicalBodyMargin = 5;

struct PeerIdentity {
    std::string service{};
    PeerKey key{};
};

class Link : public RouteSink, public std::enable_shared_from_this<Link> {
public:
    struct Events {
        std::function<void(portus::ServiceFrame&& frame)> frame{}; // ping・pong・goaway は渡さない
        std::function<void(std::uint16_t last_accepted_id, std::uint16_t reason_code)> goaway{};
        std::function<void()> drained{};
        std::function<void(const std::string& reason)> closed{}; // 一度だけ、最後に
    };

    Link(std::shared_ptr<ByteRoute> route, PeerIdentity peer, const ConnectionLimits& limits);

    /** I/O の糸から一度だけ呼ぶ。 */
    void open(Events events);
    /** 閉じているか、上限を超える body なら false。frameBudget 超えは自動でチャンク分割して送る。 */
    bool send(portus::ServiceFrameKind kind, std::uint16_t request_id, std::string_view body,
              bool end_stream = true);
    /** GOAWAY を送る (新規 requestId の受付停止・安全ドレイン開始の通知)。 */
    bool send_goaway(std::uint16_t last_accepted_id, std::uint16_t reason_code);
    void close(const std::string& reason) { route_->shut(reason); }
    [[nodiscard]] std::size_t buffered() const { return route_->buffered(); }
    void post(std::function<void()> task) { route_->post(std::move(task)); }
    [[nodiscard]] const PeerIdentity& peer() const { return peer_; }
    [[nodiscard]] Route route() const { return route_->route(); }
    [[nodiscard]] std::size_t frame_budget() const {
        return route_->route() == Route::Local ? limits_.local_frame_budget
                                               : limits_.remote_frame_budget;
    }
    [[nodiscard]] std::size_t max_body() const {
        return limits_.max_frame_length - kLogicalBodyMargin;
    }

private:
    using Clock = std::chrono::steady_clock;

    void on_bytes(std::string_view bytes) override;
    void on_drained() override;
    void on_closed(const std::string& reason) override;
    void on_frame(portus::ServiceFrame&& frame);
    void watch(std::chrono::milliseconds delay);
    void check_alive();
    [[nodiscard]] std::uint16_t next_ping_id() noexcept;

    const std::shared_ptr<ByteRoute> route_;
    const PeerIdentity peer_;
    const ConnectionLimits limits_;
    // ここから下は I/O の糸だけが触る
    portus::ServiceFrameReader reader_;
    portus::ServiceFrameReassembler reassembler_;
    std::shared_ptr<Events> events_;
    Clock::time_point last_frame_{};
    Clock::time_point pong_due_{};
    std::uint16_t ping_id_ = 0; // 1..65535 (requestId 空間と完全独立)
    bool awaiting_pong_ = false;
};

} // namespace celeritas::detail
