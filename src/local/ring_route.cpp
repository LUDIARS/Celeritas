// Domain: local-route
#include "ring_route.hpp"

#include "../link/pause.hpp"

#include <lorica/contracts.hpp>

#include <algorithm>
#include <cstring>
#include <memory>
#include <span>
#include <utility>

namespace celeritas::detail {

namespace {

constexpr std::size_t kFairShare =
    std::size_t{256} * 1024;                // 1 本の接続が続けて読む量。ほかの接続を待たせない
constexpr std::size_t kControlOffset = 256; // 見出しの後の、位置を置く所
constexpr std::string_view kMagic = "CELERITAS-RING-1";
static_assert(kControlOffset % kCacheLine == 0);
static_assert(kMagic.size() + RegionLayout::kNonceBytes <= kControlOffset);
static_assert(kControlOffset + 2 * sizeof(RingControl) <= RegionLayout::kHeaderBytes);

/** 0 で埋まったメモリの上の位置。どちらの側も、作り直さずにそのまま使う。 */
RingControl& control_at(const SharedRegion& region, std::size_t index) {
    const auto place =
        region.bytes().subspan(kControlOffset + index * sizeof(RingControl), sizeof(RingControl));
    // NOLINTNEXTLINE(cppcoreguidelines-pro-type-reinterpret-cast): 読み替え (§C2.5)
    return *std::launder(reinterpret_cast<RingControl*>(place.data()));
}

std::span<std::byte> ring_at(const SharedRegion& region, std::size_t ring_bytes,
                             std::size_t index) {
    return region.bytes().subspan(RegionLayout::kHeaderBytes + index * ring_bytes, ring_bytes);
}

std::string_view text_at(const SharedRegion& region, std::size_t offset, std::size_t size) {
    const auto place = region.bytes().subspan(offset, size);
    // NOLINTNEXTLINE(cppcoreguidelines-pro-type-reinterpret-cast): 読み替え (§C2.5)
    return {reinterpret_cast<const char*>(place.data()), place.size()};
}

} // namespace

void prepare_region(const SharedRegion& region, std::string_view nonce) {
    LORICA_PRE(nonce.size() == RegionLayout::kNonceBytes);
    std::memcpy(region.bytes().data(), kMagic.data(), kMagic.size());
    std::memcpy(region.bytes().subspan(kMagic.size()).data(), nonce.data(), nonce.size());
}

bool region_matches(const SharedRegion& region, std::string_view nonce) {
    return text_at(region, 0, kMagic.size()) == kMagic &&
           text_at(region, kMagic.size(), RegionLayout::kNonceBytes) == nonce;
}

// 輪 0 はつないだ側から作った側へ、輪 1 はその逆
RingRoute::RingRoute(Reactor& reactor, std::shared_ptr<Pipe> pipe, SharedRegion region,
                     std::size_t ring_bytes, bool creator, std::size_t max_buffered)
    : reactor_(reactor),
      pipe_(std::move(pipe)),
      region_(std::move(region)),
      max_buffered_(max_buffered),
      writer_(control_at(region_, creator ? 1 : 0), ring_at(region_, ring_bytes, creator ? 1 : 0)),
      reader_(control_at(region_, creator ? 0 : 1), ring_at(region_, ring_bytes, creator ? 0 : 1)) {
}

void RingRoute::start(std::shared_ptr<RouteSink> sink) {
    sink_ = std::move(sink);
    // 起こす 1 バイトは、起きた時点で役目が終わっている。この後の turn が輪を見る
    pipe_->listen({.received = [](std::string_view) {},
                   .closed =
                       [weak = weak_from_this()] {
                           if (const auto self = weak.lock()) self->peer_gone();
                       }});
    reactor_.add(shared_from_this());
}

bool RingRoute::write(std::string_view head, std::string_view body) {
    bool bell = false;
    bool too_much = false;
    bool cleared = false;
    {
        const auto lock = brief_lock(out_mutex_);
        if (shut_.load()) return false;
        std::size_t done = 0;
        if (pending_.empty()) {
            done = writer_.put(head);
            if (done == head.size()) done += writer_.put(body);
        }
        if (done < head.size() + body.size()) {
            if (done < head.size()) pending_.append(head.substr(done));
            pending_.append(body.substr(done > head.size() ? done - head.size() : 0));
            push_pending();
            too_much = pending_.size() - pending_at_ > max_buffered_ || writer_.broken();
        }
        const auto left = pending_.size() - pending_at_;
        cleared = buffered_.exchange(left) > 0 && left == 0;
        bell = writer_.reader_needs_bell();
    }
    if (bell) pipe_->ring_bell();
    // 溜まりをここで送り切った。知らせは I/O の糸から出す
    if (cleared) {
        reactor_.post([self = shared_from_this()] {
            if (const auto sink = self->sink_) sink->on_drained();
        });
    }
    if (!too_much) return true;
    shut("相手が読まない");
    return false;
}

/** 溜めた分を入るだけ書き、残るなら、空いたときに起こしてもらう印を立てる。 */
void RingRoute::push_pending() {
    while (!writer_.broken()) {
        pending_at_ += writer_.put(std::string_view(pending_).substr(pending_at_));
        if (pending_at_ == pending_.size()) {
            pending_.clear();
            pending_at_ = 0;
            return;
        }
        if (!writer_.ask_for_room()) break;
    }
    // 前の方が書き終わった分で膨らみ続けないよう、半分を超えたら詰める
    if (pending_at_ > pending_.size() / 2) pending_.erase(0, std::exchange(pending_at_, 0));
}

bool RingRoute::flush() {
    if (buffered_.load(std::memory_order_relaxed) == 0) return false;
    bool bell = false;
    std::size_t before = 0;
    std::size_t left = 0;
    {
        const auto lock = brief_lock(out_mutex_);
        before = buffered_.load();
        push_pending();
        left = pending_.size() - pending_at_;
        buffered_.store(left);
        bell = writer_.reader_needs_bell();
        if (writer_.broken()) shut("輪の位置の違反");
    }
    if (bell) pipe_->ring_bell();
    if (left == 0 && sink_) {
        const auto sink = sink_;
        sink->on_drained();
    }
    return left < before;
}

bool RingRoute::take_in() {
    std::size_t total = 0;
    while (sink_ && total < kFairShare) {
        const auto part = reader_.peek();
        if (part.empty()) break;
        const auto sink = sink_;
        sink->on_bytes(part);
        reader_.advance(part.size());
        if (reader_.writer_needs_bell()) pipe_->ring_bell();
        total += part.size();
    }
    if (reader_.broken()) shut("輪の位置の違反");
    return total > 0;
}

bool RingRoute::serve() {
    if (!sink_) return false;
    const bool read = take_in();
    return flush() || read;
}

bool RingRoute::before_sleep() {
    reader_.set_sleeping(true);
    return reader_.has_data();
}

void RingRoute::peer_gone() {
    // 落ちる前に書かれた分は、揃っているフレームまで渡す
    while (take_in()) {}
    shut("接続が切れた");
}

void RingRoute::shut(const std::string& reason) {
    if (shut_.exchange(true)) return;
    reactor_.post([self = shared_from_this(), reason] { self->finish(reason); });
}

void RingRoute::finish(const std::string& reason) {
    pipe_->close();
    reactor_.remove(this);
    if (const auto sink = std::exchange(sink_, nullptr)) sink->on_closed(reason);
}

} // namespace celeritas::detail
