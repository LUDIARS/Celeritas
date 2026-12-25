// Domain: session
// 1 つの相手への、要求を出す側 (内部)。その相手との接続が何本あっても、待っている要求の表は 1
// つにまとめる。
//
//   -
//   相手からつながった接続も、こちらからつないだ接続も、同じように使う。いちばん新しい接続から出す
//   - 接続が無ければ、つなぐのを頼んで、要求を並べて待つ
//   - requestId は、接続ごとに自分の側だけの番号。1
//   本の接続で使い回さない。相手の側の番号とは、フレームの種類で区別できる
//
// Thread-safety: attach・on_frame・detach は、その接続の I/O の糸から、ほかはどの糸からでも呼べる。
// mutex_ を持ったまま、Events を呼ばない
#pragma once

#include "../link/link.hpp"
#include "deadlines.hpp"

#include <celeritas/outgoing.hpp>
#include <portus/service_frame.hpp>

#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <vector>

namespace celeritas::detail {

class Outbound : public std::enable_shared_from_this<Outbound> {
public:
    using Ticket = std::uint64_t;
    /** つなぐのを頼む。結果は attach か dial_failed で返る。mutex_ を持たずに呼ぶ。 */
    using Dial = std::function<void()>;

    Outbound(Deadlines& deadlines, std::size_t max_calls, std::size_t max_frame_length, Dial dial)
        : deadlines_(deadlines),
          max_calls_(max_calls),
          max_frame_length_(max_frame_length),
          dial_(std::move(dial)) {}

    Ticket submit(const Outgoing& request, std::chrono::milliseconds wait, Events events);
    /** 待つのをやめる。まだ送っていなかったなら true で、この後も送らない。 */
    bool forget(Ticket ticket);
    [[nodiscard]] std::optional<Route> route() const;

    void attach(const std::shared_ptr<Link>& link);
    /** response・error・push だけを渡す。 */
    void on_frame(const Link& link, const portus::ServiceFrame& frame);
    void detach(const Link& link, const std::string& reason);
    void dial_failed(const std::string& reason);
    /** 待っている要求をすべて lost にする。この後の submit は not_sent になる。 */
    void shut_down();

private:
    enum class Stage : std::uint8_t { Queued, Waiting, Pending, Done };
    struct Lane;
    struct Call {
        Ticket ticket = 0;
        std::string request; // 送るまで
        std::shared_ptr<const Events> events;
        Deadlines::Key deadline{};
        Lane* lane = nullptr; // waiting と pending の間
        std::uint32_t id = 0;
        Stage stage = Stage::Queued;
    };
    using CallPtr = std::shared_ptr<Call>;
    /** 接続 1 本の、自分の側の番号。 */
    struct Lane {
        std::shared_ptr<Link> link;
        std::uint32_t last_id = 0;
        std::unordered_map<std::uint32_t, CallPtr> sent; // waiting と pending
        std::unordered_set<std::uint32_t> abandoned; // 待つのをやめた後、応答がまだ来ていない番号
    };
    struct Loss {
        std::shared_ptr<const Events> events;
        Lost lost;
        std::string reason;
    };
    using Losses = std::vector<Loss>;

    static void tell(const Losses& losses) noexcept;
    void retire(const CallPtr& call);
    void lose(const CallPtr& call, Lost lost, std::string reason, Losses& losses);
    [[nodiscard]] Lane* usable_lane();
    [[nodiscard]] Lane* find_lane(const Link& link);
    void transmit(const CallPtr& call, Lane& lane);
    void abandon(Lane& lane, std::uint32_t id);
    void expire(Ticket ticket);
    void on_body(const Link& link, const CallPtr& call, Stage expected, std::string_view body);
    void on_error(const Link& link, const CallPtr& call, std::string_view body);

    Deadlines& deadlines_;
    const std::size_t max_calls_;
    const std::size_t max_frame_length_;
    const Dial dial_;

    mutable std::mutex mutex_; // 下の全部を守る
    std::unordered_map<Ticket, CallPtr> calls_;
    std::deque<CallPtr> queued_;
    std::vector<std::unique_ptr<Lane>> lanes_; // 後ろほど新しい
    Ticket last_ticket_ = 0;
    bool dialing_ = false;
    bool stopped_ = false;
};

} // namespace celeritas::detail
