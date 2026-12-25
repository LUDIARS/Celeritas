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
/** これを超えて応答が返らない接続は、新しくする。 */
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

//---- ここから、mutex_ の中で呼ぶ物

/** 表から外す。この後は Events を呼ばない。 */
void Outbound::retire(const CallPtr& call) {
    if (call->stage == Stage::Done) return;
    if (call->stage == Stage::Queued)
        std::erase(queued_, call);
    else
        call->lane->sent.erase(call->id);
    call->stage = Stage::Done;
    call->lane = nullptr;
    deadlines_.cancel(call->deadline);
    calls_.erase(call->ticket);
}

void Outbound::lose(const CallPtr& call, Lost lost, std::string reason, Losses& losses) {
    retire(call);
    losses.push_back({.events = call->events, .lost = lost, .reason = std::move(reason)});
}

Outbound::Lane* Outbound::usable_lane() { return lanes_.empty() ? nullptr : lanes_.back().get(); }

Outbound::Lane* Outbound::find_lane(const Link& link) {
    const auto found = std::ranges::find_if(
        lanes_, [&link](const auto& lane) { return lane->link.get() == &link; });
    return found == lanes_.end() ? nullptr : found->get();
}

/** queued_ からは外してから呼ぶ。もう閉じている接続なら、すぐ来る detach が no_answer にする。 */
void Outbound::transmit(const CallPtr& call, Lane& lane) {
    call->id = ++lane.last_id;
    call->stage = Stage::Waiting;
    call->lane = &lane;
    lane.sent.emplace(call->id, call);
    lane.link->send(Kind::request, call->id, std::exchange(call->request, {}));
    if (lane.last_id == std::numeric_limits<std::uint32_t>::max())
        lane.link->close("requestId を使い切った");
}

void Outbound::abandon(Lane& lane, std::uint32_t id) {
    lane.abandoned.insert(id);
    if (lane.abandoned.size() > kMaxAbandoned) lane.link->close("返らない応答が多すぎる");
}

//---- ここまで

Outbound::Ticket Outbound::submit(const Outgoing& request, std::chrono::milliseconds wait,
                                  Events events) {
    auto body = portus::encode_service_request({.operation = request.operation,
                                                .contract_version = request.contract_version,
                                                .service_auth = request.service_auth,
                                                .subject_auth = request.subject_auth,
                                                .params = request.params});
    const auto call = std::make_shared<Call>();
    call->events = std::make_shared<const Events>(std::move(events));
    Losses losses;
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
        } else if (body->size() > max_frame_length_ - portus::kServiceFrameMinLength) {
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
                transmit(call, *lane);
            } else {
                queued_.push_back(call);
                dial = !std::exchange(dialing_, true);
            }
        }
    }
    tell(losses);
    if (dial) dial_();
    return call->ticket;
}

Forgotten Outbound::forget(Ticket ticket) {
    CallPtr call; // 錠の後で壊す
    const auto lock = brief_lock(mutex_);
    const auto found = calls_.find(ticket);
    if (found == calls_.end()) return Forgotten::Settled;
    call = found->second;
    const bool never_left = call->stage == Stage::Queued;
    auto* lane = call->stage == Stage::Waiting ? call->lane : nullptr;
    const auto id = call->id;
    retire(call);
    if (lane != nullptr) abandon(*lane, id);
    return never_left ? Forgotten::NeverLeft : Forgotten::MayHaveLeft;
}

void Outbound::expire(Ticket ticket) {
    Losses losses;
    {
        const auto lock = brief_lock(mutex_);
        const auto found = calls_.find(ticket);
        if (found == calls_.end()) return;
        const auto call = found->second;
        if (call->stage == Stage::Queued) {
            lose(call, Lost::NotSent, "接続を待つ間に待ち上限", losses);
        } else if (call->stage == Stage::Waiting) {
            auto& lane = *call->lane;
            const auto id = call->id;
            lose(call, Lost::NoAnswer, "応答が待ち上限までに無い", losses);
            abandon(lane, id);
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
    const auto lock = brief_lock(mutex_);
    dialing_ = false;
    if (stopped_) return link->close("停止した");
    auto& lane = *lanes_.emplace_back(std::make_unique<Lane>());
    lane.link = link;
    for (const auto& call : std::exchange(queued_, {})) transmit(call, lane);
}

void Outbound::dial_failed(const std::string& reason) {
    Losses losses;
    {
        const auto lock = brief_lock(mutex_);
        dialing_ = false;
        const auto waiting = queued_;
        for (const auto& call : waiting)
            lose(call, Lost::NotSent, "接続できない: " + reason, losses);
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
                lose(call, Lost::Interrupted, "続きを待つ間に接続が切れた: " + reason, losses);
            else
                lose(call, Lost::NoAnswer, "応答の前に接続が切れた: " + reason, losses);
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
        for (const auto& call : waiting) lose(call, Lost::NotSent, "停止した", losses);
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
            // 待っていない番号の push
            // は捨てる。待つのをやめた要求の応答も捨てる。それ以外の番号は配置の違反
            if (frame.kind != Kind::push && lane->abandoned.erase(frame.request_id) == 0)
                lane->link->close("待っていない requestId の応答");
            return;
        }
    }
    if (frame.kind == Kind::error) return on_error(link, call, frame.body);
    on_body(link, call, expected, frame.body);
}

void Outbound::on_body(const Link& link, const CallPtr& call, Stage expected,
                       std::string_view body) {
    const auto& read = expected == Stage::Pending ? call->events->push : call->events->response;
    if (expected == Stage::Pending && !read) return;
    auto next = Next::Broken;
    const auto decoded = portus::cbor_decode(body, {.max_bytes = max_frame_length_});
    if (decoded.value && decoded.value->is_object()) {
        try {
            next = read ? read(*decoded.value) : Next::Finished;
        } catch (...) {
            // 読めなかったものとして扱う
            next = Next::Broken;
        }
    }
    const auto lock = brief_lock(mutex_);
    if (next == Next::Broken) {
        if (const auto* lane = find_lane(link)) lane->link->close("応答か push が契約に合わない");
        return;
    }
    // 呼んでいる間に、待つのをやめられている
    if (call->stage != expected) {
        if (auto* lane = expected == Stage::Waiting ? find_lane(link) : nullptr)
            lane->abandoned.erase(call->id);
        return;
    }
    if (next == Next::Finished) return retire(call);
    if (expected == Stage::Pending) return;
    call->stage = Stage::Pending;
    deadlines_.cancel(call->deadline);
}

void Outbound::on_error(const Link& link, const CallPtr& call, std::string_view body) {
    const auto view = portus::decode_service_error(body);
    auto diagnostics =
        view ? portus::cbor_decode(view->diagnostics, {.max_bytes = max_frame_length_})
             : portus::CborDecoded{};
    {
        const auto lock = brief_lock(mutex_);
        auto* lane = find_lane(link);
        if (lane == nullptr) return;
        if (!diagnostics.value || !diagnostics.value->is_array())
            return lane->link->close("error が配置に合わない");
        if (call->stage != Stage::Waiting) {
            lane->abandoned.erase(call->id);
            return;
        }
        retire(call);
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
