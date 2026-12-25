// Domain: verification
#include "local/offer.hpp"

#include <cstddef>
#include <cstdint>
#include <cstdlib>

extern "C" int LLVMFuzzerTestOneInput(const std::uint8_t* data, std::size_t size) {
    // NOLINTNEXTLINE(cppcoreguidelines-pro-type-reinterpret-cast): 読み替え (§C2.5)
    const std::string_view text(reinterpret_cast<const char*>(data), size);
    const auto offer = celeritas::detail::decode_offer(text);
    // 読めたものは、同じ形に書ける
    if (offer && celeritas::detail::encode_offer(*offer) != text) std::abort();
    return 0;
}
