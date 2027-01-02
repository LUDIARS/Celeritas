// Domain: connection
// 相手を確かめ終えた接続 1 本の、wire v4 フレームの送り受け (内部)。
//   ping と pong (独立した 16bit pingSeq 空間)、GOAWAY、チャンク分割・再構築、フレーム違反での
//   切断をここで済ませ、揃った論理フレームだけを渡す。どちらの経路でも同じ物を使う。
//
// 畳み方 (goaway): 次の 4 つが揃ったら、送り残しを渡し終えてから閉じる。一方向が空いただけでは
// 閉じない。
//   goaway を送った (say_goaway) / goaway を受けた
//   自分の要求がどれも終わった (own_side_done) / 相手の要求にどれも答えた (peer_side_done)
//
// Thread-safety: open と receiving のほかは、どの糸からでも呼べる。
// Events は I/O の糸から重ならずに呼ぶ。send と close の中から Events を呼ばない。
#pragma once

#include "route.hpp"

#include <celeritas/limits.hpp>
#include <celeritas/operation.hpp>
#include <portus/service_frame.hpp>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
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
        /** 相手が、この接続に新しい要求を出すのをやめた。一度だけ。 */
        std::function<void()> goaway{};
        /** goaway を受けた後で、組み立て途中のものが無くなった。何度か呼ぶことがある。 */
        std::function<void()> quiet{};
        std::function<void()> drained{};
        std::function<void(const std::string& reason)> closed{}; // 一度だけ、最後に
    };

    Link(std::shared_ptr<ByteRoute> route, PeerIdentity peer, const ConnectionLimits& limits);

    /** I/O の糸から一度だけ呼ぶ。 */
    void open(Events events);
    /**
     * 閉じているか、上限を超える body なら false。frameBudget 超えは自動でチャンク分割して送る。
     * 分割したものは、一つの全部のチャンクを続けて書く。同時に分割中のものは片方向に 1
     * つだけになり、 決まりの 8 件を超えない。分割しないフレームは、間に入ってよい。
     */
    bool send(portus::ServiceFrameKind kind, std::uint16_t request_id, std::string_view body,
              bool end_stream = true, const WritePermit& permit = {});
    /** goaway を送る。何度呼んでも、送るのは一度だけ。自分の新しい要求を止めてから呼ぶ。 */
    void say_goaway(portus::ServiceGoawayReason reason);
    /** 相手の goaway を受け、相手の要求で組み立て途中のものも無い。 */
    [[nodiscard]] bool peer_requests_over() const {
        return (parting_.load() & kHeard) != 0U && !assembling_.load();
    }
    /** 相手の goaway を受けた。 */
    [[nodiscard]] bool heard_goaway() const { return (parting_.load() & kHeard) != 0U; }
    /** say_goaway の後で、自分の要求の応答と push を受け終えた。 */
    void own_side_done() { part(kOwnDone); }
    /** peer_requests_over で、相手の要求にどれも答え終えた。 */
    void peer_side_done() { part(kPeerDone); }
    void close(const std::string& reason) {
        generation_->open_.store(false);
        route_->shut(reason);
    }
    [[nodiscard]] std::shared_ptr<const ConnectionState> generation() const { return generation_; }
    /** その番号の応答か push が、組み立て途中か。I/O の糸から呼ぶ。 */
    [[nodiscard]] bool receiving(std::uint16_t request_id) const {
        return reassembler_.assembling(portus::ServiceFrameKind::push, request_id);
    }
    [[nodiscard]] std::size_t buffered() const { return local_posted_.load() + route_->buffered(); }
    void post(std::function<void()> task) { route_->post(std::move(task)); }
    [[nodiscard]] const PeerIdentity& peer() const { return peer_; }
    [[nodiscard]] const ByteRoute& byte_route() const { return *route_; }
    [[nodiscard]] Route route() const { return route_->route(); }
    [[nodiscard]] std::size_t frame_budget() const {
        return route_->route() == Route::Local ? limits_.local_frame_budget
                                               : limits_.remote_frame_budget;
    }
    [[nodiscard]] std::size_t max_body() const {
        return limits_.max_frame_length - kLogicalBodyMargin;
    }

private:
    using Clock = ByteRoute::Clock;
    static constexpr unsigned kSaid = 1;
    static constexpr unsigned kHeard = 2;
    static constexpr unsigned kOwnDone = 4;
    static constexpr unsigned kPeerDone = 8;

    void on_bytes(std::string_view bytes) override;
    void on_drained() override;
    void on_closed(const std::string& reason) override;
    void on_frame(portus::ServiceFrame&& frame);
    void watch(std::chrono::milliseconds delay);
    void check_alive();
    void watch_chunks(std::chrono::milliseconds delay);
    void check_chunks();
    void part(unsigned what);
    bool write(std::string_view frame, const WritePermit& permit = {});
    void write_local(std::string_view frame, const WritePermit& permit);
    void leave();
    [[nodiscard]] std::uint16_t next_ping_id() noexcept;

    const std::shared_ptr<ConnectionState> generation_ = std::make_shared<ConnectionState>();
    const std::shared_ptr<ByteRoute> route_;
    const PeerIdentity peer_;
    const ConnectionLimits limits_;
    // Serializes admission to the local writer. The writer never calls the
    // authorizer with this mutex held.
    std::mutex local_send_mutex_;
    std::atomic<std::size_t> local_posted_{0};
    bool local_leaving_ = false;
    std::mutex split_mutex_;              // 一つを分割したチャンクの列を、ほかの列と混ぜない
    std::atomic<unsigned> parting_{0};    // 畳むのに要る 4 つのうち、済んだもの
    std::atomic<bool> assembling_{false}; // 届いたものが、組み立て途中か、渡している最中
    std::atomic<std::uint16_t> last_accepted_id_{0}; // goaway に書く記録
    // ここから下は I/O の糸だけが触る
    portus::ServiceFrameReader reader_;
    portus::ServiceFrameReassembler reassembler_;
    std::shared_ptr<Events> events_;
    Clock::time_point last_frame_{};
    Clock::time_point pong_due_{};
    std::uint16_t ping_id_ = 0; // 1..65535 (requestId 空間と完全独立)
    bool awaiting_pong_ = false;
    bool watching_chunks_ = false;
};

} // namespace celeritas::detail
