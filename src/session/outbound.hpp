// Domain: session
// 1 つの相手への、要求を出す側 (内部)。その相手との接続が何本あっても、待っている要求の表は 1
// つにまとめる。
//
//   -
//   相手からつながった接続も、こちらからつないだ接続も、同じように使う。いちばん新しい接続から出す
//   - 接続が無ければ、つなぐのを頼んで、要求を並べて待つ
//   - requestId は 1..65535 の 16bit。接続ごとに 8 KiB ビットマップで管理し、
//     END_STREAM=1 のメッセージを受け切るか、切断するまで再利用しない。例外は、同じ接続で届け先を
//     移した番号だけで、元の要求と移した要求の両方の応答を受け切れば使い回す
//   - 番号の残りが少なくなるか、goaway を受けた接続には、新しい要求を出さない。応答と push を
//     受け終えたら、Link に知らせる。続きを待つ要求は、呼び出し側が新しい接続へ移せる
//
// Thread-safety: attach・on_frame・on_goaway・detach は、その接続の I/O
// の糸から、ほかはどの糸からでも呼べる。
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
#include <unordered_map>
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

    /** replaces は、この要求が応答を受けたら届け先を引き継ぐ、前の要求。それらの Events
     * は、引き継いだ後は呼ばれない。 */
    Ticket submit(const Outgoing& request, std::chrono::milliseconds wait, Events events,
                  std::vector<Ticket> replaces = {});
    /** 待つのをやめる。 */
    Forgotten forget(Ticket ticket);
    [[nodiscard]] std::optional<Route> route() const;

    void attach(const std::shared_ptr<Link>& link);
    /** response・error・push だけを渡す。 */
    void on_frame(const Link& link, const portus::ServiceFrame& frame);
    /** 相手から goaway を受けた。goaway を返し、この接続には新しい要求を出さない。redial なら、
     * 要求を待たずに新しい接続を張る (相手からはつなげないことがあるため)。 */
    void on_goaway(const Link& link, bool redial);
    /** こちらから畳み始める。 */
    void wind_down(const Link& link, portus::ServiceGoawayReason reason);
    void detach(const Link& link, const std::string& reason);
    void dial_failed(const std::string& reason);
    /** まだ出していない要求を lost にする。この後の submit は not_sent になり、載る接続は畳む。 */
    void shut_down();

private:
    enum class Stage : std::uint8_t { Queued, Waiting, Pending, Done };
    struct Lane;
    struct Call {
        Ticket ticket = 0;
        std::string request; // 送るまで
        std::vector<Ticket> replaces;
        std::shared_ptr<const Events> events;
        Deadlines::Key deadline{};
        Lane* lane = nullptr; // waiting と pending の間
        std::uint16_t id = 0;
        Stage stage = Stage::Queued;
    };
    using CallPtr = std::shared_ptr<Call>;
    /** 待つのをやめた番号。遅れて届く応答と push は捨てる。 */
    struct Left {
        Ticket ticket = 0;
        bool answered = false;  // 応答を受け切った。続きの push だけが来うる
        bool moved = false;     // 届け先が後の要求へ移り、移した先の応答も受け切った
        bool same_link = false; // 移した先も同じ接続
        bool owed = true;       // 終わるまで接続を畳めない
    };
    /** 接続 1 本の、自分の側の 16bit requestId 管理 (8 KiB 使用中ビットマップ)。 */
    struct Lane {
        Lane() { in_use[0] = 1U; } // ID 0 は予約済みで使用不可
        std::shared_ptr<Link> link;
        std::array<std::uint64_t, 1024> in_use{};
        std::size_t in_use_count = 0;
        std::uint16_t last_id = 0;
        bool draining = false;
        std::unordered_map<std::uint16_t, CallPtr> sent; // waiting と pending
        std::unordered_map<std::uint16_t, Left> left;    // 待つのをやめたが、まだ使えない番号
        std::size_t owed = 0;                            // left のうち、終わっていないもの
    };
    struct Loss {
        std::shared_ptr<const Events> events;
        Lost lost;
        std::string reason;
    };
    using Losses = std::vector<Loss>;
    /** 新しい接続へ移してよいと知らせる相手。 */
    using Moves = std::vector<std::shared_ptr<const Events>>;

    static void tell(const Losses& losses) noexcept;
    static void tell(const Moves& moves) noexcept;
    [[nodiscard]] static std::optional<std::uint16_t> allocate_id(Lane& lane) noexcept;
    static void release_id(Lane& lane, std::uint16_t id) noexcept;
    static void check_over(Lane& lane);
    void retire(const CallPtr& call, bool release_wire_id);
    void lose(const CallPtr& call, Lost lost, std::string reason, Losses& losses,
              bool release_wire_id);
    [[nodiscard]] Lane* usable_lane();
    [[nodiscard]] Lane* find_lane(const Link& link);
    /** 送信し、ソフトウォーターマーク到達で新接続の dial が必要なら true。 */
    bool transmit(const CallPtr& call, Lane& lane, Moves& moves);
    static void leave_id(Lane& lane, std::uint16_t id, const Left& left);
    static void drop_left(Lane& lane, std::uint16_t id);
    static void settle_left(Lane& lane, std::uint16_t id);
    static void on_left(Lane& lane, const portus::ServiceFrame& frame);
    void take_over(const CallPtr& call, const Lane& lane);
    void start_draining(Lane& lane, portus::ServiceGoawayReason reason, Moves& moves);
    void expire(Ticket ticket);
    void on_body(const Link& link, const CallPtr& call, Stage expected,
                 const portus::ServiceFrame& frame);
    void on_error(const Link& link, const CallPtr& call, const portus::ServiceFrame& frame);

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
