// Domain: connection
#include "link.hpp"

#include "pause.hpp"

#include <lorica/contracts.hpp>

#include <algorithm>
#include <bit>
#include <utility>

namespace celeritas {

namespace {
constexpr std::size_t kMinFrameLength = 1024;
/** これを超えるものは、受け手が wire の版の定数で切る。 */
constexpr std::size_t kMaxFrameLength =
    portus::kServiceFrameMaxLogicalBody + detail::kLogicalBodyMargin;
constexpr std::size_t kMinRing = std::size_t{64} * 1024;
constexpr std::size_t kMaxRing = std::size_t{16} * 1024 * 1024;
constexpr std::chrono::microseconds kLongestSpin{1000};
} // namespace

bool valid(const ConnectionLimits& limits) {
    using std::chrono::milliseconds;
    constexpr milliseconds kLongest = std::chrono::hours(24);
    const auto in_range = [&](milliseconds value) {
        return value > milliseconds(0) && value <= kLongest;
    };
    const auto valid_budget = [&](std::size_t budget) {
        return budget >= portus::kServiceBudgetMin && budget <= portus::kServiceFrameMaxWireBytes;
    };
    return limits.max_frame_length >= kMinFrameLength &&
           limits.max_frame_length <= kMaxFrameLength &&
           limits.max_buffered / 2 >= limits.max_frame_length &&
           valid_budget(limits.local_frame_budget) && valid_budget(limits.remote_frame_budget) &&
           in_range(limits.handshake_timeout) && in_range(limits.ping_interval) &&
           in_range(limits.pong_timeout);
}

bool valid(const LocalTuning& tuning) {
    return std::has_single_bit(tuning.ring_bytes) && tuning.ring_bytes >= kMinRing &&
           tuning.ring_bytes <= kMaxRing && tuning.spin >= std::chrono::microseconds(0) &&
           tuning.spin <= kLongestSpin;
}

std::string_view to_string(Route route) { return route == Route::Local ? "local" : "remote"; }

namespace detail {

using Kind = portus::ServiceFrameKind;

namespace {

/** 途切れたチャンクを、期限の後にもう一度見るまで。期限は最後のチャンクから数えるので、延びる。 */
constexpr std::chrono::milliseconds kChunkRecheck{1000};

} // namespace

Link::Link(std::shared_ptr<ByteRoute> route, PeerIdentity peer, const ConnectionLimits& limits)
    : route_(std::move(route)),
      peer_(std::move(peer)),
      limits_(limits),
      reader_(portus::kServiceFrameMaxWireBytes) {}

void Link::open(Events events) {
    events_ = std::make_shared<Events>(std::move(events));
    last_frame_ = route_->now();
    route_->start(shared_from_this());
    watch(limits_.ping_interval);
}

bool Link::send(Kind kind, std::uint16_t request_id, std::string_view body, bool end_stream,
                const WritePermit& permit) {
    if (body.size() > max_body()) return false;
    const auto frames =
        portus::encode_service_message(kind, request_id, body, end_stream, frame_budget());
    if (!frames) return false;
    if (frames->size() == 1) return write(frames->front(), permit);
    const auto lock = brief_lock(split_mutex_);
    return std::ranges::all_of(*frames, [&](const auto& frame) { return write(frame, permit); });
}

bool Link::write(std::string_view frame, const WritePermit& permit) {
    if (route() == Route::Remote)
        return permit ? route_->write_guarded(frame, permit) : route_->write(frame, {});

    const auto lock = brief_lock(local_send_mutex_);
    if (!generation_->open() || local_leaving_) return false;
    if (!permit && local_posted_.load() == 0) return route_->write(frame, {});
    const auto pending = buffered();
    if (pending > limits_.max_buffered || frame.size() > limits_.max_buffered - pending) {
        close("相手が読まない");
        return false;
    }
    // The handler may still hold locks used by the authorizer. Perform the
    // check on the reactor, before committing the frame to the pipe or ring.
    auto work = [weak = weak_from_this(), wire = std::string(frame), permit] {
        if (auto self = weak.lock()) self->write_local(wire, permit);
    };
    local_posted_.fetch_add(frame.size());
    try {
        route_->post(std::move(work));
    } catch (...) {
        local_posted_.fetch_sub(frame.size());
        close("送信待ちを記録できない");
        return false;
    }
    return true;
}

void Link::write_local(std::string_view frame, const WritePermit& permit) {
    bool authorized = false;
    try {
        authorized = generation_->open() && (!permit || permit());
    } catch (...) {
        // Authorization errors carry no diagnostic on the wire.
    }
    {
        const auto lock = brief_lock(local_send_mutex_);
        local_posted_.fetch_sub(frame.size());
        if (!generation_->open()) return;
        if (!authorized) return close("authorization ended");
        try {
            if (!route_->write(frame, {})) return close("送信できない");
        } catch (...) {
            return close("送信できない");
        }
    }
    if (buffered() == 0) on_drained();
}

void Link::say_goaway(portus::ServiceGoawayReason reason) {
    if ((parting_.fetch_or(kSaid) & kSaid) != 0U) return;
    const std::string body =
        portus::encode_service_goaway({.last_accepted_id = last_accepted_id_.load(),
                                       .reason_code = static_cast<std::uint16_t>(reason)});
    if (const auto wire = portus::encode_service_frame(Kind::goaway, 0, body, true))
        write(*wire);
}

/** 4 つが揃った 1 回だけ、閉じる。 */
void Link::part(unsigned what) {
    constexpr unsigned kAll = kSaid | kHeard | kOwnDone | kPeerDone;
    const auto before = parting_.fetch_or(what);
    if ((before | what) != kAll || before == kAll) return;
    leave();
    // 相手が読まなければ、渡し終わらない
    route_->post([weak = weak_from_this()] {
        const auto self = weak.lock();
        if (!self) return;
        self->route_->after(self->limits_.pong_timeout, [weak] {
            if (const auto late = weak.lock()) late->close("畳む間に、相手が読まない");
        });
    });
}

void Link::leave() {
    static constexpr auto reason = "goaway を返し合い、両方向を終えた";
    if (route() == Route::Remote) return route_->leave(reason);

    const auto lock = brief_lock(local_send_mutex_);
    local_leaving_ = true;
    if (local_posted_.load() == 0) return route_->leave(reason);
    // Preserve the same order for guarded frames, GOAWAY and the close.
    route_->post([weak = weak_from_this()] {
        if (auto self = weak.lock(); self && self->generation_->open())
            self->route_->leave(reason);
    });
}

void Link::on_bytes(std::string_view bytes) {
    reader_.append(bytes);
    // 閉じたら events_ が空になる
    while (events_) {
        auto frame = reader_.next();
        if (!frame) break;
        on_frame(std::move(*frame));
    }
    if (events_ && reader_.failed()) close("フレームの違反");
}

void Link::on_frame(portus::ServiceFrame&& frame) {
    const auto now = route_->now();
    last_frame_ = now;
    if (frame.kind == Kind::ping || frame.kind == Kind::pong) {
        if (!frame.body.empty()) return close("中身のある ping か pong");
        if (frame.kind == Kind::ping) {
            send(Kind::pong, frame.request_id, {}, false);
        } else if (awaiting_pong_ && frame.request_id == ping_id_) {
            awaiting_pong_ = false;
        }
        return;
    }
    if (frame.kind == Kind::goaway) {
        // どの理由でも扱いは同じ。lastAcceptedId は記録で、受け付けられたかの判定には使わない
        if (!portus::decode_service_goaway(frame.body)) return close("GOAWAY が配置に合わない");
        if ((parting_.fetch_or(kHeard) & kHeard) != 0U) return;
        const auto events = events_;
        if (events->goaway) events->goaway();
        if (events->quiet && !assembling_) events->quiet();
        return;
    }
    // peer_requests_over を見る側に、渡し終える前の要求を見落とさせない
    assembling_ = true;
    auto logical = reassembler_.push(std::move(frame), now);
    if (reassembler_.failed()) return close("チャンクの違反");
    // 呼び先が閉じても、呼んでいる間は残す
    const auto events = events_;
    if (logical) {
        if (logical->kind == Kind::request) last_accepted_id_ = logical->request_id;
        events->frame(std::move(*logical));
    }
    if (reassembler_.active_count() == 0) {
        assembling_ = false;
        if (events->quiet && heard_goaway()) events->quiet();
    } else if (!std::exchange(watching_chunks_, true)) {
        watch_chunks(portus::kServiceFrameReassemblyIdle);
    }
}

void Link::watch_chunks(std::chrono::milliseconds delay) {
    route_->after(delay, [weak = weak_from_this()] {
        const auto self = weak.lock();
        if (self && self->events_) self->check_chunks();
    });
}

/** ping の間隔は期限より長いので、組み立て途中のものがある間だけ、別に見る。 */
void Link::check_chunks() {
    if (!reassembler_.check_timeouts(route_->now())) return close("チャンクの時間切れ");
    watching_chunks_ = reassembler_.active_count() > 0;
    if (watching_chunks_) watch_chunks(kChunkRecheck);
}

void Link::on_drained() {
    if (const auto events = events_; events && events->drained) events->drained();
}

void Link::on_closed(const std::string& reason) {
    generation_->open_.store(false);
    reassembler_.reset();
    if (const auto events = std::exchange(events_, nullptr)) events->closed(reason);
}

void Link::watch(std::chrono::milliseconds delay) {
    route_->after(delay, [weak = weak_from_this()] {
        const auto self = weak.lock();
        if (self && self->events_) self->check_alive();
    });
}

std::uint16_t Link::next_ping_id() noexcept {
    ping_id_ = ping_id_ == 65535U ? 1U : static_cast<std::uint16_t>(ping_id_ + 1U);
    return ping_id_;
}

void Link::check_alive() {
    const auto now = route_->now();
    if (awaiting_pong_) {
        if (now >= pong_due_) return close("pong が返らない");
        return watch(std::chrono::ceil<std::chrono::milliseconds>(pong_due_ - now));
    }
    const auto due = last_frame_ + limits_.ping_interval;
    if (now < due) return watch(std::chrono::ceil<std::chrono::milliseconds>(due - now));
    awaiting_pong_ = true;
    pong_due_ = now + limits_.pong_timeout;
    send(Kind::ping, next_ping_id(), {}, false);
    watch(std::min(limits_.pong_timeout, limits_.ping_interval));
}

} // namespace detail
} // namespace celeritas
