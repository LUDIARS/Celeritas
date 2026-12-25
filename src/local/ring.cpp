// Domain: local-route
#include "ring.hpp"

#include <lorica/contracts.hpp>

#include <algorithm>
#include <bit>
#include <cstring>

namespace celeritas::detail {

std::size_t RingWriter::room() {
    const std::size_t left = bytes_.size() - static_cast<std::size_t>(written_ - taken_seen_);
    if (left > 0) return left;
    const std::uint64_t taken = control_->taken.load(std::memory_order_acquire);
    // 読み手は、書いた所より先へも、前へ戻っても進めない
    if (taken < taken_seen_ || taken > written_) {
        broken_ = true;
        return 0;
    }
    taken_seen_ = taken;
    return bytes_.size() - static_cast<std::size_t>(written_ - taken_seen_);
}

std::size_t RingWriter::put(std::string_view data) {
    LORICA_PRE(std::has_single_bit(bytes_.size()));
    std::size_t done = 0;
    while (done < data.size()) {
        const std::size_t offset = static_cast<std::size_t>(written_) & (bytes_.size() - 1);
        const std::size_t size = std::min({data.size() - done, room(), bytes_.size() - offset});
        if (size == 0) break;
        std::memcpy(bytes_.subspan(offset, size).data(), data.substr(done, size).data(), size);
        written_ += size;
        done += size;
    }
    if (done > 0) control_->written.store(written_);
    return done;
}

bool RingWriter::ask_for_room() {
    control_->writer_sleeps.store(1);
    const std::uint64_t taken = control_->taken.load();
    return taken != taken_seen_;
}

std::string_view RingReader::peek() {
    LORICA_PRE(std::has_single_bit(bytes_.size()));
    const std::uint64_t written = control_->written.load(std::memory_order_acquire);
    if (written < taken_ || written - taken_ > bytes_.size()) {
        broken_ = true;
        return {};
    }
    const std::size_t offset = static_cast<std::size_t>(taken_) & (bytes_.size() - 1);
    const std::size_t size =
        std::min(static_cast<std::size_t>(written - taken_), bytes_.size() - offset);
    const auto part = bytes_.subspan(offset, size);
    // NOLINTNEXTLINE(cppcoreguidelines-pro-type-reinterpret-cast): 読み替え (§C2.5)
    return {reinterpret_cast<const char*>(part.data()), part.size()};
}

void RingReader::advance(std::size_t size) {
    taken_ += size;
    control_->taken.store(taken_);
}

} // namespace celeritas::detail
