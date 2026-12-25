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
    return limits.max_frame_length >= kMinFrameLength &&
           limits.max_frame_length <= kMaxFrameLength &&
           limits.max_buffered / 2 >= limits.max_frame_length + portus::kServiceFrameHeaderBytes &&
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

std::string frame_head(Kind kind, std::uint32_t request_id, std::size_t body_size) {
    LORICA_PRE(body_size <= kMaxFrameLength);
    const auto length = static_cast<std::uint32_t>(body_size + portus::kServiceFrameMinLength);
    std::string head;
    head.reserve(portus::kServiceFrameHeaderBytes);
    const auto put = [&head](std::uint32_t value) {
        for (const int shift : {24, 16, 8, 0})
            head.push_back(static_cast<char>((value >> shift) & 0xffU));
    };
    put(length);
    head.push_back(static_cast<char>(kind));
    put(request_id);
    return head;
}

Link::Link(std::shared_ptr<ByteRoute> route, PeerIdentity peer, const ConnectionLimits& limits)
    : route_(std::move(route)),
      peer_(std::move(peer)),
      limits_(limits),
      reader_(limits.max_frame_length) {}

void Link::open(Events events) {
    events_ = std::make_shared<Events>(std::move(events));
    last_frame_ = Clock::now();
    route_->start(shared_from_this());
    watch(limits_.ping_interval);
}

bool Link::send(Kind kind, std::uint32_t request_id, std::string_view body) {
    if (body.size() > max_body()) return false;
    return route_->write(frame_head(kind, request_id, body.size()), body);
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
    last_frame_ = Clock::now();
    if (frame.kind == Kind::ping || frame.kind == Kind::pong) {
        if (!frame.body.empty()) return close("中身のある ping か pong");
        if (frame.kind == Kind::ping) {
            send(Kind::pong, frame.request_id, {});
        } else if (awaiting_pong_ && frame.request_id == ping_id_) {
            awaiting_pong_ = false;
        }
        return;
    }
    // 呼び先が閉じても、呼んでいる間は残す
    if (const auto events = events_) events->frame(std::move(frame));
}

void Link::on_drained() {
    if (const auto events = events_; events && events->drained) events->drained();
}

void Link::on_closed(const std::string& reason) {
    if (const auto events = std::exchange(events_, nullptr)) events->closed(reason);
}

void Link::watch(std::chrono::milliseconds delay) {
    route_->after(delay, [weak = weak_from_this()] {
        const auto self = weak.lock();
        if (self && self->events_) self->check_alive();
    });
}

void Link::check_alive() {
    const auto now = Clock::now();
    if (awaiting_pong_) {
        if (now >= pong_due_) return close("pong が返らない");
        return watch(std::chrono::ceil<std::chrono::milliseconds>(pong_due_ - now));
    }
    const auto due = last_frame_ + limits_.ping_interval;
    if (now < due) return watch(std::chrono::ceil<std::chrono::milliseconds>(due - now));
    awaiting_pong_ = true;
    pong_due_ = now + limits_.pong_timeout;
    send(Kind::ping, ++ping_id_, {});
    watch(std::min(limits_.pong_timeout, limits_.ping_interval));
}

} // namespace detail
} // namespace celeritas
