// Domain: local-route
// 2 つのプロセスで共有するメモリ (内部)。名前を付けないので、渡した相手のほかは開けない。
#pragma once

#include <cstddef>
#include <cstdint>
#include <optional>
#include <span>
#include <utility>

namespace celeritas::detail {

/** OS の番号。Linux ではファイル記述子、Windows では HANDLE の値。 */
using NativeHandle = std::intptr_t;

/** Thread-safety: thread-compatible */
class SharedRegion {
public:
    /** 0 で埋めた新しいメモリ。用意できなければ空。 */
    [[nodiscard]] static std::optional<SharedRegion> create(std::size_t size);
    /** 相手から受け取った番号を開く。番号の所有も受け取る。大きさが違う・後で縮められるなら空。 */
    [[nodiscard]] static std::optional<SharedRegion> adopt(NativeHandle handle, std::size_t size);

    SharedRegion(SharedRegion&& other) noexcept
        : handle_(std::exchange(other.handle_, kNone)), bytes_(std::exchange(other.bytes_, {})) {}
    SharedRegion& operator=(SharedRegion&& other) noexcept {
        std::swap(handle_, other.handle_);
        std::swap(bytes_, other.bytes_);
        return *this;
    }
    SharedRegion(const SharedRegion&) = delete;
    SharedRegion& operator=(const SharedRegion&) = delete;
    ~SharedRegion();

    [[nodiscard]] std::span<std::byte> bytes() const { return bytes_; }
    [[nodiscard]] NativeHandle handle() const { return handle_; }

private:
    static constexpr NativeHandle kNone = -1;
    SharedRegion(NativeHandle handle, std::span<std::byte> bytes)
        : handle_(handle), bytes_(bytes) {}

    NativeHandle handle_ = kNone;
    // NOLINTNEXTLINE(cpp-rules-C6.5): このクラスが持つメモリの全体 (§C6.5)
    std::span<std::byte> bytes_{};
};

} // namespace celeritas::detail
