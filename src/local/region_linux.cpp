// Domain: local-route
#include "region.hpp"

#include <fcntl.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <unistd.h>

namespace celeritas::detail {

namespace {

// 縮められると、触った側が SIGBUS で落ちる。両側が使い始める前に、大きさを変えられないようにする
constexpr int kSeals = F_SEAL_SHRINK | F_SEAL_GROW | F_SEAL_SEAL;

std::span<std::byte> map(int fd, std::size_t size) {
    void* at = ::mmap(nullptr, size, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
    if (at == MAP_FAILED) return {};
    return {static_cast<std::byte*>(at), size};
}

} // namespace

std::optional<SharedRegion> SharedRegion::create(std::size_t size) {
    const int fd = ::memfd_create("celeritas", MFD_CLOEXEC | MFD_ALLOW_SEALING);
    if (fd < 0) return std::nullopt;
    SharedRegion region(fd, {});
    if (::ftruncate(fd, static_cast<off_t>(size)) != 0 || ::fcntl(fd, F_ADD_SEALS, kSeals) != 0)
        return std::nullopt;
    region.bytes_ = map(fd, size);
    if (region.bytes_.empty()) return std::nullopt;
    return region;
}

std::optional<SharedRegion> SharedRegion::adopt(NativeHandle handle, std::size_t size) {
    const int fd = static_cast<int>(handle);
    if (fd < 0) return std::nullopt;
    SharedRegion region(fd, {});
    struct stat status{};
    if (::fstat(fd, &status) != 0 || status.st_size != static_cast<off_t>(size))
        return std::nullopt;
    const int seals = ::fcntl(fd, F_GET_SEALS);
    if (seals < 0 || (seals & kSeals) != kSeals) return std::nullopt;
    region.bytes_ = map(fd, size);
    if (region.bytes_.empty()) return std::nullopt;
    return region;
}

SharedRegion::~SharedRegion() {
    if (!bytes_.empty()) ::munmap(bytes_.data(), bytes_.size());
    if (handle_ != kNone) ::close(static_cast<int>(handle_));
}

} // namespace celeritas::detail
