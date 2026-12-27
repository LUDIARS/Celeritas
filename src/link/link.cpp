// Domain: connection
#include "link.hpp"

#include <lorica/contracts.hpp>

#include <algorithm>
#include <bit>
#include <utility>

namespace celeritas {

namespace {
constexpr std::size_t kMinFrameLength = 1024;
constexpr std::size_t kMaxFrameLength = std::size_t{16} * 1024 * 1024;
constexpr std::size_t kMinBudget = 64;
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
        return budget >= kMinBudget && budget <= portus::kServiceFrameMaxWireBytes;
    };
    return limits.max_frame_length >= kMinFrameLength &&
           limits.max_frame_length <= kMaxFrameLength &&
           limits.max_buffered / 2 >= limits.max_frame_length &&
           valid_budget(limits.local_frame_budget) && valid_budget(limits.remote_frame_budget) &&
           limits.min_non_final_fragment >= 1 &&
           limits.min_non_final_fragment <= portus::kServiceFrameMaxChunkFragment &&
           limits.max_chunks_per_message >= 2 && limits.max_chunks_per_message <= 65535 &&
           limits.max_reassemblies >= 1 && limits.max_reassembly_bytes >= limits.max_frame_length &&
           in_range(limits.reassembly_timeout) && in_range(limits.handshake_timeout) &&
           in_range(limits.ping_interval) && in_range(limits.pong_timeout);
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

portus::ServiceReassemblyLimits reassembly_limits_of(const ConnectionLimits& limits) {
    return portus::ServiceReassemblyLimits{
        .max_logical_body = limits.max_frame_length - kLogicalBodyMargin,
        .min_non_final_fragment = limits.min_non_final_fragment,
        .max_chunks = limits.max_chunks_per_message,
        .max_concurrent = limits.max_reassemblies,
        .max_total_bytes = limits.max_reassembly_bytes,
        .timeout = limits.reassembly_timeout,
    };
}

} // namespace

Link::Link(std::shared_ptr<ByteRoute> route, PeerIdentity peer, const ConnectionLimits& limits)
    : route_(std::move(route)),
      peer_(std::move(peer)),
      limits_(limits),
      reader_(portus::kServiceFrameMaxWireBytes),
      reassembler_(reassembly_limits_of(limits)) {}

void Link::open(Events events) {
    events_ = std::make_shared<Events>(std::move(events));
    last_frame_ = Clock::now();
    route_->start(shared_from_this());
    watch(limits_.ping_interval);
}

bool Link::send(Kind kind, std::uint16_t request_id, std::string_view body, bool end_stream) {
    if (body.size() > max_body()) return false;
    const auto frames = portus::encode_service_message(kind, request_id, body, end_stream,
                                                       frame_budget(), max_body());
    if (!frames) return false;
    for (const auto& wire : *frames) {
        if (!route_->write(wire, {})) return false;
    }
    return true;
}

bool Link::send_goaway(std::uint16_t last_accepted_id, std::uint16_t reason_code) {
    const std::string body = portus::encode_service_goaway(
        {.last_accepted_id = last_accepted_id, .reason_code = reason_code});
    const auto wire = portus::encode_service_frame(Kind::goaway, 0, body, true);
    return wire && route_->write(*wire, {});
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
    const auto now = Clock::now();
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
        const auto view = portus::decode_service_goaway(frame.body);
        if (!view) return close("GOAWAY が配置に合わない");
        if (const auto events = events_; events && events->goaway)
            events->goaway(view->last_accepted_id, view->reason_code);
        return;
    }
    auto logical = reassembler_.push(std::move(frame), now);
    if (reassembler_.failed()) return close("チャンクの違反");
    if (!logical) return;
    // 呼び先が閉じても、呼んでいる間は残す
    if (const auto events = events_) events->frame(std::move(*logical));
}

void Link::on_drained() {
    if (const auto events = events_; events && events->drained) events->drained();
}

void Link::on_closed(const std::string& reason) {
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
    const auto now = Clock::now();
    if (!reassembler_.check_timeouts(now)) return close("チャンクの時間切れ");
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
