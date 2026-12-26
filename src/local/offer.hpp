// Domain: local-route
// 作った側がつないだ側へ渡す、共有メモリの在りか (内部)。TLS の中だけを通る。
#pragma once

#include <cstdint>
#include <optional>
#include <string>
#include <string_view>

namespace celeritas::detail {

struct RegionOffer {
    std::uint32_t ring_bytes = 0;
    std::uint64_t token = 0; // Pipe::hand_over が返した番号
    std::string nonce{};     // 共有メモリの先頭にも書いてある値
};

[[nodiscard]] std::string encode_offer(const RegionOffer& offer);
/** 形か、輪の大きさの範囲に合わなければ空。 */
[[nodiscard]] std::optional<RegionOffer> decode_offer(std::string_view text);

} // namespace celeritas::detail
