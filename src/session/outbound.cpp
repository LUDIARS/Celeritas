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
/** 16bit ID 空間 (65,535) の 75% で予防的 GOAWAY＋新接続切替を開始する。 */
constexpr std::size_t kIdSoftWatermark = 49152;
constexpr std::uint16_t kGoawayReasonIdRotate = 1;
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
    if (lane.draining && lane.in_use_count == 0U) lane.link->close("GOAWAY 排出完了");
}

//---- ここから、mutex_ の中で呼ぶ物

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
    if (release_wire_id && lane != nullptr) release_id(*lane, id);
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
bool Outbound::transmit(const CallPtr& call, Lane& lane) {
    const auto id = allocate_id(lane);
    if (!id) {
        lane.draining = true;
        queued_.push_back(call);
        return !std::exchange(dialing_, true);
    }
    call->id = *id;
    call->stage = Stage::Waiting;
    call->lane = &lane;
    lane.sent.emplace(call->id, call);
    lane.link->send(Kind::request, call->id, std::exchange(call->request, {}), true);
    if (!lane.draining && lane.in_use_count >= kIdSoftWatermark) {
        lane.draining = true;
        lane.link->send_goaway(lane.last_id, kGoawayReasonIdRotate);
        return !std::exchange(dialing_, true);
    }
    return false;
}

void Outbound::abandon_waiting(Lane& lane, std::uint16_t id) {
    lane.abandoned_waiting.insert(id);
    if (lane.abandoned_waiting.size() + lane.abandoned_pending.size() > kMaxAbandoned)
        lane.link->close("返らない応答が多すぎる");
}

void Outbound::abandon_pending(Lane& lane, std::uint16_t id) {
    lane.abandoned_pending.insert(id);
    if (lane.abandoned_waiting.size() + lane.abandoned_pending.size() > kMaxAbandoned)
        lane.link->close("返らない応答が多すぎる");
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
                dial = transmit(call, *lane);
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
    const auto prev_stage = call->stage;
    auto* lane = call->lane;
    const auto id = call->id;
    // 待つのをやめても END_STREAM=1 到達まで wire ID は解放しない
    retire(call, false);
    if (lane != nullptr) {
        if (prev_stage == Stage::Waiting)
            abandon_waiting(*lane, id);
        else if (prev_stage == Stage::Pending)
            abandon_pending(*lane, id);
    }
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
            abandon_waiting(lane, id);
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
    {
        const auto lock = brief_lock(mutex_);
        dialing_ = false;
        if (stopped_) return link->close("停止した");
        auto& lane = *lanes_.emplace_back(std::make_unique<Lane>());
        lane.link = link;
        auto pending = std::exchange(queued_, {});
        for (const auto& call : pending) {
            if (transmit(call, lane)) dial = true;
        }
    }
    if (dial) dial_();
}

void Outbound::on_goaway(const Link& link, std::uint16_t, std::uint16_t) {
    const auto lock = brief_lock(mutex_);
    auto* lane = find_lane(link);
    if (lane == nullptr) return;
    lane->draining = true;
    if (lane->in_use_count == 0U) lane->link->close("GOAWAY 排出完了");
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
            // タイムアウト/forget 済みの番号への遅い応答・push は捨て、END_STREAM=1 で ID を解放する
            if (frame.kind != Kind::push && lane->abandoned_waiting.erase(frame.request_id) > 0) {
                if (frame.kind == Kind::error || frame.end_stream)
                    release_id(*lane, frame.request_id);
                else
                    lane->abandoned_pending.insert(frame.request_id);
                return;
            }
            if (frame.kind == Kind::push && lane->abandoned_pending.contains(frame.request_id)) {
                if (frame.end_stream) {
                    lane->abandoned_pending.erase(frame.request_id);
                    release_id(*lane, frame.request_id);
                }
                return;
            }
            lane->link->close("待っていない requestId の応答");
            return;
        }
    }
    if (frame.kind == Kind::error) return on_error(link, call, frame.body);
    on_body(link, call, expected, frame.body, frame.end_stream);
}

void Outbound::on_body(const Link& link, const CallPtr& call, Stage expected,
                       std::string_view body, bool end_stream) {
    const auto& read = expected == Stage::Pending ? call->events->push : call->events->response;
    auto next = Next::Broken;
    if (expected == Stage::Pending && !read) {
        next = end_stream ? Next::Finished : Next::Pending;
    } else {
        const auto decoded = portus::cbor_decode(body, {.max_bytes = max_frame_length_});
        if (decoded.value && decoded.value->is_object()) {
            try {
                next = read ? read(*decoded.value) : Next::Finished;
            } catch (...) {
                // 読めなかったものとして扱う
                next = Next::Broken;
            }
        }
    }
    const auto lock = brief_lock(mutex_);
    auto* lane = find_lane(link);
    if (next == Next::Broken) {
        if (lane != nullptr) lane->link->close("応答か push が契約に合わない");
        return;
    }
    // コールバック中に待つのをやめられた
    if (call->stage != expected) {
        if (lane != nullptr) {
            if (expected == Stage::Waiting && lane->abandoned_waiting.erase(call->id) > 0) {
                if (end_stream)
                    release_id(*lane, call->id);
                else
                    lane->abandoned_pending.insert(call->id);
            } else if (expected == Stage::Pending && end_stream &&
                       lane->abandoned_pending.erase(call->id) > 0) {
                release_id(*lane, call->id);
            }
        }
        return;
    }
    if (end_stream) {
        retire(call, true);
        return;
    }
    if (next == Next::Finished) {
        // 呼び出し側は終了と判断したが、相手側ストリームは未終端 (END_STREAM=0) のため
        // 終端 push が届くまで ID を再利用せず保持する
        auto* active_lane = call->lane;
        const auto id = call->id;
        retire(call, false);
        if (active_lane != nullptr) abandon_pending(*active_lane, id);
        return;
    }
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
            if (lane->abandoned_waiting.erase(call->id) > 0) release_id(*lane, call->id);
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
