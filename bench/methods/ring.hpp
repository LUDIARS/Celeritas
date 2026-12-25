// Domain: verification
#pragma once
// 共有メモリの、書き手 1 つ・読み手 1 つの輪。Thread-safety: 書き手 1 つと読み手 1 つから
// thread-safe
#include <algorithm>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <cstring>

namespace bench {

inline constexpr std::size_t kRingBytes = 1024 * 1024;

struct Ring {
    alignas(64) std::atomic<std::uint64_t> written;
    alignas(64) std::atomic<std::uint64_t> taken;
    alignas(64) std::atomic<std::uint32_t> reader_sleeps;
    alignas(64) std::atomic<std::uint32_t> writer_sleeps;
    alignas(64) char bytes[kRingBytes];

    std::size_t put(const char* data, std::size_t size) {
        const std::uint64_t at = written.load(std::memory_order_relaxed);
        const std::size_t room =
            kRingBytes - static_cast<std::size_t>(at - taken.load(std::memory_order_acquire));
        const std::size_t count = std::min(room, size);
        if (count == 0) return 0;
        const std::size_t offset = static_cast<std::size_t>(at % kRingBytes);
        const std::size_t first = std::min(count, kRingBytes - offset);
        std::memcpy(bytes + offset, data, first);
        std::memcpy(bytes, data + first, count - first);
        written.store(at + count, std::memory_order_release);
        return count;
    }
    std::size_t take(char* out, std::size_t capacity) {
        const std::uint64_t at = taken.load(std::memory_order_relaxed);
        const std::size_t available =
            static_cast<std::size_t>(written.load(std::memory_order_acquire) - at);
        const std::size_t count = std::min(available, capacity);
        if (count == 0) return 0;
        const std::size_t offset = static_cast<std::size_t>(at % kRingBytes);
        const std::size_t first = std::min(count, kRingBytes - offset);
        std::memcpy(out, bytes + offset, first);
        std::memcpy(out + first, bytes, count - first);
        taken.store(at + count, std::memory_order_release);
        return count;
    }
    bool empty() const {
        return written.load(std::memory_order_acquire) == taken.load(std::memory_order_relaxed);
    }
    bool full() const {
        return written.load(std::memory_order_relaxed) - taken.load(std::memory_order_acquire) ==
               kRingBytes;
    }
};

struct Segment {
    Ring to_server;
    Ring to_client;
};

} // namespace bench
