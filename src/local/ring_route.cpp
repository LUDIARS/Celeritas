// Domain: local-route
#include "ring_route.hpp"

#include "../link/pause.hpp"

#include <lorica/contracts.hpp>
#include <portus/service_frame.hpp>

#include <algorithm>
#include <array>
#include <cstring>
#include <memory>
#include <span>
#include <utility>

namespace celeritas::detail {

namespace {

constexpr std::size_t kFairShare =
    std::size_t{256} * 1024;                // 1 本の接続が続けて読む量。ほかの接続を待たせない
constexpr std::size_t kControlOffset = 256; // 見出しの後の、位置を置く所
constexpr std::string_view kMagic = "CELERITAS-RING-2"; // wire v4: CRC-32C スロット外枠付き
constexpr std::size_t kSlotHeaderBytes = 2;             // slot_len:u16BE
constexpr std::size_t kSlotCrcBytes = 4;                // crc32c:u32BE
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

std::uint16_t read_u16_be(std::string_view in) noexcept {
    return static_cast<std::uint16_t>(
        (static_cast<std::uint16_t>(static_cast<std::uint8_t>(in[0])) << 8) |
        static_cast<std::uint8_t>(in[1]));
}

std::uint32_t read_u32_be(std::string_view in) noexcept {
    return (static_cast<std::uint32_t>(static_cast<std::uint8_t>(in[0])) << 24) |
           (static_cast<std::uint32_t>(static_cast<std::uint8_t>(in[1])) << 16) |
           (static_cast<std::uint32_t>(static_cast<std::uint8_t>(in[2])) << 8) |
           static_cast<std::uint32_t>(static_cast<std::uint8_t>(in[3]));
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

#ifdef CELERITAS_TEST_OBSERVE_CONNECTIONS
std::string_view RingRoute::region_nonce() const {
    return text_at(region_, kMagic.size(), RegionLayout::kNonceBytes);
}
#endif

bool RingRoute::write(std::string_view head, std::string_view body) {
    const std::size_t payload_size = head.size() + body.size();
    if (payload_size < 5 || payload_size > portus::kServiceFrameMaxWireBytes) return false;
    const std::array<char, kSlotHeaderBytes> slot_head{
        static_cast<char>((payload_size >> 8) & 0xFFU), static_cast<char>(payload_size & 0xFFU)};
    const std::string_view slot_head_view(slot_head.data(), slot_head.size());
    std::uint32_t crc = portus::crc32c_update(0xFFFFFFFFU, slot_head_view);
    crc = portus::crc32c_update(crc, head);
    crc = portus::crc32c_update(crc, body);
    crc ^= 0xFFFFFFFFU;
    const std::array<char, kSlotCrcBytes> slot_crc{
        static_cast<char>((crc >> 24) & 0xFFU), static_cast<char>((crc >> 16) & 0xFFU),
        static_cast<char>((crc >> 8) & 0xFFU), static_cast<char>(crc & 0xFFU)};
    const std::string_view slot_crc_view(slot_crc.data(), slot_crc.size());

    bool bell = false;
    bool too_much = false;
    bool cleared = false;
    {
        const auto lock = brief_lock(out_mutex_);
        if (shut_.load() || !leaving_.empty()) return false;
        const std::array<std::string_view, 4> parts{slot_head_view, head, body, slot_crc_view};
        if (pending_.empty()) {
            bool blocked = false;
            for (const auto part : parts) {
                if (part.empty()) continue;
                if (!blocked) {
                    const std::size_t done = writer_.put(part);
                    if (done < part.size()) {
                        pending_.append(part.substr(done));
                        blocked = true;
                    }
                } else {
                    pending_.append(part);
                }
            }
        } else {
            for (const auto part : parts) pending_.append(part);
        }
        if (!pending_.empty()) {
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
    std::string leaving;
    {
        const auto lock = brief_lock(out_mutex_);
        before = buffered_.load();
        push_pending();
        left = pending_.size() - pending_at_;
        buffered_.store(left);
        bell = writer_.reader_needs_bell();
        if (writer_.broken()) shut("輪の位置の違反");
        if (left == 0) leaving = leaving_;
    }
    if (bell) pipe_->ring_bell();
    if (left == 0 && sink_) {
        const auto sink = sink_;
        sink->on_drained();
    }
    if (!leaving.empty()) shut(leaving);
    return left < before;
}

bool RingRoute::take_in() {
    std::size_t total = 0;
    while (sink_ && total < kFairShare) {
        const auto part = reader_.peek();
        if (part.empty()) break;
        // 共有メモリの中身は自プロセスの rx_buf_ へ写し取ってから CRC-32C 検証と解釈を行う
        rx_buf_.append(part);
        reader_.advance(part.size());
        if (reader_.writer_needs_bell()) pipe_->ring_bell();
        total += part.size();

        while (sink_ && rx_buf_.size() - rx_pos_ >= kSlotHeaderBytes) {
            const std::string_view avail = std::string_view(rx_buf_).substr(rx_pos_);
            const std::size_t slot_len = read_u16_be(avail);
            if (slot_len < 5 || slot_len > portus::kServiceFrameMaxWireBytes) {
                shut("共有メモリの破損");
                return true;
            }
            const std::size_t slot_total = kSlotHeaderBytes + slot_len + kSlotCrcBytes;
            if (avail.size() < slot_total) break;
            const std::uint32_t expected_crc =
                portus::crc32c(avail.substr(0, kSlotHeaderBytes + slot_len));
            const std::uint32_t wire_crc =
                read_u32_be(avail.substr(kSlotHeaderBytes + slot_len, kSlotCrcBytes));
            if (expected_crc != wire_crc) {
                shut("共有メモリの破損");
                return true;
            }
            const std::string_view frame_bytes = avail.substr(kSlotHeaderBytes, slot_len);
            rx_pos_ += slot_total;
            const auto sink = sink_;
            sink->on_bytes(frame_bytes);
        }
        if (rx_pos_ == rx_buf_.size()) {
            rx_buf_.clear();
            rx_pos_ = 0;
        } else if (rx_pos_ > rx_buf_.size() / 2) {
            rx_buf_.erase(0, std::exchange(rx_pos_, 0));
        }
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

/** 輪に書いた分は、管が閉じた後でも相手が読み終える (peer_gone)。 */
void RingRoute::leave(const std::string& reason) {
    const auto lock = brief_lock(out_mutex_);
    if (shut_.load() || !leaving_.empty()) return;
    leaving_ = reason;
    if (pending_.empty()) shut(reason);
}

void RingRoute::finish(const std::string& reason) {
    pipe_->close();
    reactor_.remove(this);
    if (const auto sink = std::exchange(sink_, nullptr)) sink->on_closed(reason);
}

} // namespace celeritas::detail
