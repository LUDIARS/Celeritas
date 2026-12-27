// Domain: session
// 1 つの相手への、要求を出す側 (内部)。その相手との接続が何本あっても、待っている要求の表は 1
// つにまとめる。
//
//   - 相手からつながった接続も、こちらからつないだ接続も、同じように使う。いちばん新しい接続から出す
//   - 接続が無ければ、つなぐのを頼んで、要求を並べて待つ
//   - requestId は 1..65535 の 16bit。接続ごとに 8 KiB ビットマップで管理し、
//     END_STREAM=1 到達または切断まで再利用しない。ウォーターマーク到達・GOAWAY 時は新接続へ移行する
//
// Thread-safety: attach・on_frame・on_goaway・detach は、その接続の I/O の糸から、ほかはどの糸からでも呼べる。
// mutex_ を持ったまま、Events を呼ばない
#pragma once

#include "../link/link.hpp"
#include "deadlines.hpp"

#include <celeritas/outgoing.hpp>
#include <portus/service_frame.hpp>

#include <array>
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
    /** 待つのをやめる。 */
    Forgotten forget(Ticket ticket);
    [[nodiscard]] std::optional<Route> route() const;

    void attach(const std::shared_ptr<Link>& link);
    /** response・error・push だけを渡す。 */
    void on_frame(const Link& link, const portus::ServiceFrame& frame);
    /** 相手から GOAWAY を受け取った。新規要求はこの接続に出さず、既存要求だけ排出する。 */
    void on_goaway(const Link& link, std::uint16_t last_accepted_id, std::uint16_t reason_code);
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
        std::uint16_t id = 0;
        Stage stage = Stage::Queued;
    };
    using CallPtr = std::shared_ptr<Call>;
    /** 接続 1 本の、自分の側の 16bit requestId 管理 (8 KiB 使用中ビットマップ)。 */
    struct Lane {
        Lane() { in_use[0] = 1U; } // ID 0 は予約済みで使用不可
        std::shared_ptr<Link> link;
        std::array<std::uint64_t, 1024> in_use{};
        std::size_t in_use_count = 0;
        std::uint16_t last_id = 0;
        bool draining = false;
        std::unordered_map<std::uint16_t, CallPtr> sent;      // waiting と pending
        std::unordered_set<std::uint16_t> abandoned_waiting;  // タイムアウト/forget 後、応答待ち
        std::unordered_set<std::uint16_t> abandoned_pending;  // forget 後、終端 push 待ち
    };
    struct Loss {
        std::shared_ptr<const Events> events;
        Lost lost;
        std::string reason;
    };
    using Losses = std::vector<Loss>;

    static void tell(const Losses& losses) noexcept;
    [[nodiscard]] static std::optional<std::uint16_t> allocate_id(Lane& lane) noexcept;
    static void release_id(Lane& lane, std::uint16_t id) noexcept;
    void retire(const CallPtr& call, bool release_wire_id);
    void lose(const CallPtr& call, Lost lost, std::string reason, Losses& losses,
              bool release_wire_id);
    [[nodiscard]] Lane* usable_lane();
    [[nodiscard]] Lane* find_lane(const Link& link);
    /** 送信し、ソフトウォーターマーク到達で新接続の dial が必要なら true。 */
    bool transmit(const CallPtr& call, Lane& lane);
    void abandon_waiting(Lane& lane, std::uint16_t id);
    void abandon_pending(Lane& lane, std::uint16_t id);
    void expire(Ticket ticket);
    void on_body(const Link& link, const CallPtr& call, Stage expected, std::string_view body,
                 bool end_stream);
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
