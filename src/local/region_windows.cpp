// Domain: local-route
#include "region.hpp"

#include <windows.h>

namespace celeritas::detail {

namespace {

// NOLINTNEXTLINE(cppcoreguidelines-pro-type-reinterpret-cast): 読み替え (§C2.5)
HANDLE as_handle(NativeHandle value) { return reinterpret_cast<HANDLE>(value); }

std::span<std::byte> map(HANDLE section, std::size_t size) {
    // section より大きい範囲は開けないので、小さい物を渡されたらここで分かる
    void* at = ::MapViewOfFile(section, FILE_MAP_READ | FILE_MAP_WRITE, 0, 0, size);
    if (at == nullptr) return {};
    return {static_cast<std::byte*>(at), size};
}

} // namespace

std::optional<SharedRegion> SharedRegion::create(std::size_t size) {
    const auto wide = static_cast<std::uint64_t>(size);
    const HANDLE section = ::CreateFileMappingW(INVALID_HANDLE_VALUE, nullptr, PAGE_READWRITE,
                                                static_cast<DWORD>(wide >> 32U),
                                                static_cast<DWORD>(wide & 0xffffffffU), nullptr);
    if (section == nullptr) return std::nullopt;
    // NOLINTNEXTLINE(cppcoreguidelines-pro-type-reinterpret-cast): 読み替え (§C2.5)
    return adopt(reinterpret_cast<NativeHandle>(section), size);
}

std::optional<SharedRegion> SharedRegion::adopt(NativeHandle handle, std::size_t size) {
    if (handle == 0 || handle == kNone) return std::nullopt;
    SharedRegion region(handle, {});
    region.bytes_ = map(as_handle(handle), size);
    if (region.bytes_.empty()) return std::nullopt;
    return region;
}

SharedRegion::~SharedRegion() {
    if (!bytes_.empty()) ::UnmapViewOfFile(bytes_.data());
    if (handle_ != kNone) ::CloseHandle(as_handle(handle_));
}

} // namespace celeritas::detail
