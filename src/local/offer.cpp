// Domain: local-route
#include "offer.hpp"

#include "ring_route.hpp"

#include <celeritas/limits.hpp>
#include <lorica/byte_reader.hpp>

#include <cstddef>
#include <span>

namespace celeritas::detail {

namespace {

constexpr std::string_view kMark = "OFFR";
constexpr std::size_t kNumberBytes = 4 + 8;

void append_big_endian(std::string& out, std::uint64_t value, int bytes) {
    for (int i = bytes - 1; i >= 0; --i)
        out.push_back(static_cast<char>((value >> (8 * i)) & 0xffU));
}

} // namespace

std::string encode_offer(const RegionOffer& offer) {
    std::string out(kMark);
    append_big_endian(out, offer.ring_bytes, 4);
    append_big_endian(out, offer.token, 8);
    return out + offer.nonce;
}

std::optional<RegionOffer> decode_offer(std::string_view text) {
    if (text.size() != kMark.size() + kNumberBytes + RegionLayout::kNonceBytes ||
        !text.starts_with(kMark))
        return std::nullopt;
    text.remove_prefix(kMark.size());
    lorica::byte_reader in(std::as_bytes(std::span(text)));
    const auto ring_bytes = in.read_big_endian<std::uint32_t>();
    const auto token = in.read_big_endian<std::uint64_t>();
    if (!ring_bytes || !token || !valid(LocalTuning{.ring_bytes = *ring_bytes}))
        return std::nullopt;
    return RegionOffer{.ring_bytes = *ring_bytes,
                       .token = *token,
                       .nonce = std::string(text.substr(kNumberBytes))};
}

} // namespace celeritas::detail
