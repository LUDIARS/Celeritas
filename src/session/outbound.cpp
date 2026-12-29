// Domain: session
#include "outbound.hpp"

#include "../link/pause.hpp"

#include <portus/cbor.hpp>

#include <algorithm>
#include <limits>
#include <utility>

namespace celeritas::detail {

using Kind = portus::ServiceFrameKind;

namespace {
/** これを超えて応答/終端が返らない接続は、新しくする。 */
constexpr std::size_t kMaxAbandoned = 256;
} // namespace

void Outbound::tell(const Losses& losses) noexcept {
    for (const auto& loss : losses) {
        try {
            if (loss.events->lost) loss.events->lost(loss.lost, loss.reason);
        } catch (...) {
            // 呼び出し側の例外で、ほかの要求への知らせを止めない
            continue;
        }
    }
}

void Outbound::tell(const Moves& moves) noexcept {
    for (const auto& events : moves) {
        try {
            if (events->leaving) events->leaving();
        } catch (...) {
            // 移さなくても、続きは今の接続で届く
            continue;
        }
    }
}

std::optional<std::uint16_t> Outbound::allocate_id(Lane& lane) noexcept {
    if (lane.in_use_count >= 65535U) return std::nullopt;
    std::uint16_t candidate = lane.last_id;
    for (std::size_t tries = 0; tries < 65535U; ++tries) {
        candidate = candidate == 65535U ? 1U : static_cast<std::uint16_t>(candidate + 1U);
        const std::size_t word = candidate >> 6;
        const std::uint64_t bit = std::uint64_t{1} << (candidate & 63U);
        if ((lane.in_use[word] & bit) == 0U) {
            lane.in_use[word] |= bit;
            ++lane.in_use_count;
            lane.last_id = candidate;
            return candidate;
        }
    }
    return std::nullopt;
}

void Outbound::release_id(Lane& lane, std::uint16_t id) noexcept {
    if (id == 0U) return;
    const std::size_t word = id >> 6;
    const std::uint64_t bit = std::uint64_t{1} << (id & 63U);
    if ((lane.in_use[word] & bit) != 0U) {
        lane.in_use[word] &= ~bit;
        --lane.in_use_count;
    }
}

//---- ここから、mutex_ の中で呼ぶ物

/** 畳む接続で、自分の要求の応答と push をどれも受け終えたか。 */
void Outbound::check_over(Lane& lane) {
    if (lane.draining && lane.sent.empty() && lane.owed == 0U) lane.link->own_side_done();
}

/** この接続に、もう新しい要求を出さない。要求を出すのも mutex_ の中なので、goaway はどの要求よりも
 * 後になる。 */
void Outbound::start_draining(Lane& lane, portus::ServiceGoawayReason reason, Moves& moves) {
    if (std::exchange(lane.draining, true)) return;
    lane.link->say_goaway(reason);
    for (const auto& [id, call] : lane.sent) {
        if (call->stage == Stage::Pending) moves.push_back(call->events);
    }
    check_over(lane);
}

/** 待つのをやめた番号を、使えるようになるまで覚える。 */
void Outbound::leave_id(Lane& lane, std::uint16_t id, const Left& left) {
    lane.left.insert_or_assign(id, left);
    if (++lane.owed > kMaxAbandoned) lane.link->close("返らない応答が多すぎる");
    settle_left(lane, id);
}

void Outbound::drop_left(Lane& lane, std::uint16_t id) {
    const auto found = lane.left.find(id);
    if (found == lane.left.end()) return;
    if (found->second.owed) --lane.owed;
    lane.left.erase(found);
    release_id(lane, id);
    check_over(lane);
}

/** 届け先が移り、両方の応答を受け切った番号を片付ける。 */
void Outbound::settle_left(Lane& lane, std::uint16_t id) {
    auto& left = lane.left.at(id);
    if (!left.answered || !left.moved) return;
    if (left.same_link) {
        // 組み立て途中の push があれば、揃ったときに放す
        if (!lane.link->receiving(id)) drop_left(lane, id);
        return;
    }
    // 接続が違うと、始めてあった push が後から届きうる。番号は切れるまで使わないが、もう待たない
    if (std::exchange(left.owed, false)) --lane.owed;
    check_over(lane);
}

/** 待つのをやめた番号に届いたもの。中身は捨てる。 */
void Outbound::on_left(Lane& lane, const portus::ServiceFrame& frame) {
    const auto id = frame.request_id;
    auto& left = lane.left.at(id);
    const bool is_push = frame.kind == Kind::push;
    if (is_push != left.answered) return lane.link->close("待っていない requestId の応答");
    const bool rest_of_moved = is_push && left.moved && left.same_link;
    if (frame.kind == Kind::error || frame.end_stream || rest_of_moved) return drop_left(lane, id);
    left.answered = true;
    settle_left(lane, id);
}

/** call の応答を受け切った。前の要求の届け先は、call へ移っている。 */
void Outbound::take_over(const CallPtr& call, const Lane& lane) {
    for (const auto ticket : call->replaces) {
        if (const auto found = calls_.find(ticket); found != calls_.end()) {
            const auto old = found->second;
            const auto stage = old->stage;
            auto* const old_lane = old->lane;
            const auto id = old->id;
            retire(old, false);
            if (stage == Stage::Queued) continue;
            leave_id(*old_lane, id,
                     {.ticket = ticket,
                      .answered = stage == Stage::Pending,
                      .moved = true,
                      .same_link = old_lane == &lane});
            continue;
        }
        for (const auto& other : lanes_) {
            const auto left = std::ranges::find_if(
                other->left, [ticket](const auto& item) { return item.second.ticket == ticket; });
            if (left == other->left.end()) continue;
            left->second.moved = true;
            left->second.same_link = other.get() == &lane;
            settle_left(*other, left->first);
            break;
        }
    }
}

/** 表から外す。この後は Events を呼ばない。 */
void Outbound::retire(const CallPtr& call, bool release_wire_id) {
    if (call->stage == Stage::Done) return;
    auto* lane = call->lane;
    const auto id = call->id;
    if (call->stage == Stage::Queued)
        std::erase(queued_, call);
    else if (lane != nullptr)
        lane->sent.erase(id);
    call->stage = Stage::Done;
    call->lane = nullptr;
    deadlines_.cancel(call->deadline);
    calls_.erase(call->ticket);
    if (release_wire_id && lane != nullptr) {
        release_id(*lane, id);
        check_over(*lane);
    }
}

void Outbound::lose(const CallPtr& call, Lost lost, std::string reason, Losses& losses,
                    bool release_wire_id) {
    retire(call, release_wire_id);
    losses.push_back({.events = call->events, .lost = lost, .reason = std::move(reason)});
}

Outbound::Lane* Outbound::usable_lane() {
    for (auto it = lanes_.rbegin(); it != lanes_.rend(); ++it) {
        if (!(*it)->draining && (*it)->in_use_count < 65535U) return it->get();
    }
    return nullptr;
}

Outbound::Lane* Outbound::find_lane(const Link& link) {
    const auto found = std::ranges::find_if(
        lanes_, [&link](const auto& lane) { return lane->link.get() == &link; });
    return found == lanes_.end() ? nullptr : found->get();
}

/** queued_ からは外してから呼ぶ。もう閉じている接続なら、すぐ来る detach が no_answer にする。 */
bool Outbound::transmit(const CallPtr& call, Lane& lane, Moves& moves) {
    const auto id = lane.draining ? std::nullopt : allocate_id(lane);
    if (!id) {
        start_draining(lane, portus::ServiceGoawayReason::request_ids, moves);
        queued_.push_back(call);
        return !std::exchange(dialing_, true);
    }
    call->id = *id;
    call->stage = Stage::Waiting;
    call->lane = &lane;
    lane.sent.emplace(call->id, call);
    lane.link->send(Kind::request, call->id, std::exchange(call->request, {}), true);
    if (lane.in_use_count >= portus::kServiceRequestIdSoftLimit) {
        start_draining(lane, portus::ServiceGoawayReason::request_ids, moves);
        return !std::exchange(dialing_, true);
    }
    return false;
}

//---- ここまで

Outbound::Ticket Outbound::submit(const Outgoing& request, std::chrono::milliseconds wait,
                                  Events events, std::vector<Ticket> replaces) {
    auto body = portus::encode_service_request({.operation = request.operation,
                                                .contract_version = request.contract_version,
                                                .service_auth = request.service_auth,
                                                .subject_auth = request.subject_auth,
                                                .params = request.params});
    const auto call = std::make_shared<Call>();
    call->events = std::make_shared<const Events>(std::move(events));
    call->replaces = std::move(replaces);
    Losses losses;
    Moves moves;
    bool dial = false;
    {
        const auto lock = brief_lock(mutex_);
        call->ticket = ++last_ticket_;
        const auto give_up = [&](const char* reason) {
            losses.push_back({.events = call->events, .lost = Lost::NotSent, .reason = reason});
        };
        if (stopped_) {
            give_up("停止した");
        } else if (!body) {
            give_up("資格情報が長すぎる");
        } else if (body->size() > max_frame_length_ - kLogicalBodyMargin) {
            give_up("要求がフレームの上限を超える");
        } else if (calls_.size() >= max_calls_) {
            give_up("同時の要求が上限");
        } else {
            call->request = std::move(*body);
            calls_.emplace(call->ticket, call);
            call->deadline = deadlines_.add(Deadlines::Clock::now() + wait,
                                            [weak = weak_from_this(), ticket = call->ticket] {
                                                if (const auto self = weak.lock())
                                                    self->expire(ticket);
                                            });
            if (auto* lane = usable_lane()) {
                dial = transmit(call, *lane, moves);
            } else {
                queued_.push_back(call);
                dial = !std::exchange(dialing_, true);
            }
        }
    }
    tell(losses);
    tell(moves);
    if (dial) dial_();
    return call->ticket;
}

Forgotten Outbound::forget(Ticket ticket) {
    CallPtr call; // 錠の後で壊す
    const auto lock = brief_lock(mutex_);
    const auto found = calls_.find(ticket);
    if (found == calls_.end()) return Forgotten::Settled;
    call = found->second;
    const auto prev_stage = call->stage;
    auto* lane = call->lane;
    const auto id = call->id;
    // 待つのをやめても END_STREAM=1 到達まで wire ID は解放しない
    retire(call, false);
    if (lane != nullptr)
        leave_id(*lane, id, {.ticket = ticket, .answered = prev_stage == Stage::Pending});
    return prev_stage == Stage::Queued ? Forgotten::NeverLeft : Forgotten::MayHaveLeft;
}

void Outbound::expire(Ticket ticket) {
    Losses losses;
    {
        const auto lock = brief_lock(mutex_);
        const auto found = calls_.find(ticket);
        if (found == calls_.end()) return;
        const auto call = found->second;
        if (call->stage == Stage::Queued) {
            lose(call, Lost::NotSent, "接続を待つ間に待ち上限", losses, false);
        } else if (call->stage == Stage::Waiting) {
            auto& lane = *call->lane;
            const auto id = call->id;
            // タイムアウトだけで wire ID を解放しない (RFC 7766 §6.2.1)
            lose(call, Lost::NoAnswer, "応答が待ち上限までに無い", losses, false);
            leave_id(lane, id, {.ticket = ticket});
        }
    }
    tell(losses);
}

std::optional<Route> Outbound::route() const {
    const auto lock = brief_lock(mutex_);
    if (lanes_.empty()) return std::nullopt;
    return lanes_.back()->link->route();
}

void Outbound::attach(const std::shared_ptr<Link>& link) {
    bool dial = false;
    Moves moves;
    {
        const auto lock = brief_lock(mutex_);
        dialing_ = false;
        auto& lane = *lanes_.emplace_back(std::make_unique<Lane>());
        lane.link = link;
        // 停止か、載せる前に届いた goaway と行き違った
        if (stopped_) start_draining(lane, portus::ServiceGoawayReason::planned_stop, moves);
        if (link->heard_goaway())
            start_draining(lane, portus::ServiceGoawayReason::request_ids, moves);
        auto pending = std::exchange(queued_, {});
        for (const auto& call : pending) {
            if (transmit(call, lane, moves)) dial = true;
        }
    }
    tell(moves);
    if (dial) dial_();
}

void Outbound::on_goaway(const Link& link, bool redial) {
    bool dial = false;
    Moves moves;
    {
        const auto lock = brief_lock(mutex_);
        auto* lane = find_lane(link);
        if (lane == nullptr) return;
        start_draining(*lane, portus::ServiceGoawayReason::request_ids, moves);
        dial = redial && !stopped_ && usable_lane() == nullptr && !std::exchange(dialing_, true);
    }
    tell(moves);
    if (dial) dial_();
}

void Outbound::wind_down(const Link& link, portus::ServiceGoawayReason reason) {
    Moves moves;
    {
        const auto lock = brief_lock(mutex_);
        if (auto* lane = find_lane(link)) start_draining(*lane, reason, moves);
    }
    tell(moves);
}

void Outbound::dial_failed(const std::string& reason) {
    Losses losses;
    {
        const auto lock = brief_lock(mutex_);
        dialing_ = false;
        const auto waiting = queued_;
        for (const auto& call : waiting)
            lose(call, Lost::NotSent, "接続できない: " + reason, losses, false);
    }
    tell(losses);
}

void Outbound::detach(const Link& link, const std::string& reason) {
    Losses losses;
    {
        const auto lock = brief_lock(mutex_);
        auto* lane = find_lane(link);
        if (lane == nullptr) return;
        const auto sent = lane->sent;
        for (const auto& [id, call] : sent) {
            if (call->stage == Stage::Pending)
                lose(call, Lost::Interrupted, "続きを待つ間に接続が切れた: " + reason, losses,
                     false);
            else
                lose(call, Lost::NoAnswer, "応答の前に接続が切れた: " + reason, losses, false);
        }
        std::erase_if(lanes_, [lane](const auto& item) { return item.get() == lane; });
    }
    tell(losses);
}

void Outbound::shut_down() {
    Losses losses;
    {
        const auto lock = brief_lock(mutex_);
        stopped_ = true;
        const auto waiting = queued_;
        for (const auto& call : waiting) lose(call, Lost::NotSent, "停止した", losses, false);
    }
    tell(losses);
}

void Outbound::on_frame(const Link& link, const portus::ServiceFrame& frame) {
    CallPtr call;
    auto expected = frame.kind == Kind::push ? Stage::Pending : Stage::Waiting;
    {
        const auto lock = brief_lock(mutex_);
        auto* lane = find_lane(link);
        if (lane == nullptr) return;
        const auto found = lane->sent.find(frame.request_id);
        if (found != lane->sent.end() && found->second->stage == expected) call = found->second;
        if (!call) {
            if (lane->left.contains(frame.request_id)) return on_left(*lane, frame);
            lane->link->close("待っていない requestId の応答");
            return;
        }
    }
    if (frame.kind == Kind::error) return on_error(link, call, frame);
    on_body(link, call, expected, frame);
}

void Outbound::on_body(const Link& link, const CallPtr& call, Stage expected,
                       const portus::ServiceFrame& frame) {
    const bool end_stream = frame.end_stream;
    const auto& read = expected == Stage::Pending ? call->events->push : call->events->response;
    auto next = Next::Broken;
    if (expected == Stage::Pending && !read) {
        next = end_stream ? Next::Finished : Next::Pending;
    } else {
        const auto decoded =
            portus::cbor_decode(frame.body, {.max_bytes = portus::kServiceFrameMaxLogicalBody});
        if (decoded.value && decoded.value->is_object()) {
            try {
                next = read ? read(*decoded.value) : Next::Finished;
            } catch (...) {
                // 読めなかったものとして扱う
                next = Next::Broken;
            }
        }
    }
    Moves moves;
    {
        const auto lock = brief_lock(mutex_);
        auto* lane = find_lane(link);
        if (lane == nullptr) return;
        if (next == Next::Broken) return lane->link->close("応答か push が契約に合わない");
        // コールバック中に待つのをやめられた
        if (call->stage != expected) {
            if (lane->left.contains(frame.request_id)) on_left(*lane, frame);
            return;
        }
        if (expected == Stage::Waiting) take_over(call, *lane);
        if (end_stream) return retire(call, true);
        if (next == Next::Finished) {
            // 呼び出し側は終了と判断したが、相手側ストリームは未終端 (END_STREAM=0) のため
            // 終端 push が届くまで ID を再利用せず保持する
            const auto ticket = call->ticket;
            retire(call, false);
            return leave_id(*lane, frame.request_id, {.ticket = ticket, .answered = true});
        }
        if (expected == Stage::Pending) return;
        call->stage = Stage::Pending;
        deadlines_.cancel(call->deadline);
        if (lane->draining) moves.push_back(call->events);
    }
    tell(moves);
}

void Outbound::on_error(const Link& link, const CallPtr& call, const portus::ServiceFrame& frame) {
    const auto view = portus::decode_service_error(frame.body);
    auto diagnostics = view
                           ? portus::cbor_decode(view->diagnostics,
                                                 {.max_bytes = portus::kServiceFrameMaxLogicalBody})
                           : portus::CborDecoded{};
    {
        const auto lock = brief_lock(mutex_);
        auto* lane = find_lane(link);
        if (lane == nullptr) return;
        if (!diagnostics.value || !diagnostics.value->is_array())
            return lane->link->close("error が配置に合わない");
        if (call->stage != Stage::Waiting) {
            if (lane->left.contains(frame.request_id)) on_left(*lane, frame);
            return;
        }
        retire(call, true);
    }
    try {
        if (call->events->error) {
            call->events->error({.code = view->code,
                                 .retryable = view->retryable,
                                 .message = std::string(view->message),
                                 .diagnostics = std::move(*diagnostics.value)});
        }
    } catch (...) {
        // 呼び出し側の例外で、接続を道連れにしない
        return;
    }
}

} // namespace celeritas::detail
