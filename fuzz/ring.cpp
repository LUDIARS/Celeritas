// Domain: verification
// 相手が共有メモリの位置をどう書き換えても、輪の外を読み書きしないこと。
#include "local/ring.hpp"

#include <cstdint>
#include <cstring>
#include <memory>
#include <string>
#include <vector>

using namespace celeritas::detail;

extern "C" int LLVMFuzzerTestOneInput(const std::uint8_t* data, std::size_t size) {
    constexpr std::size_t kRing = 256;
    const auto control = std::make_unique<RingControl>();
    std::vector<std::byte> bytes(kRing);
    RingWriter writer(*control, bytes);
    RingReader reader(*control, bytes);
    std::size_t total = 0;
    // 9 バイトごとに、することを 1 つと 64 bit の値
    for (; size >= 9; data += 9, size -= 9) {
        std::uint64_t value = 0;
        std::memcpy(&value, data + 1, sizeof(value));
        switch (data[0] % 6) {
            case 0: total += writer.put(std::string(value % 600, 'x')); break;
            case 1:
                for (const char byte : reader.peek()) total += static_cast<unsigned char>(byte);
                break;
            case 2: {
                const auto part = reader.peek();
                reader.advance(part.empty() ? 0 : value % (part.size() + 1));
                break;
            }
            case 3: control->written = value; break;
            case 4: control->taken = value; break;
            default: total += writer.ask_for_room() ? 1 : 0; break;
        }
    }
    return total == ~std::size_t{0} ? 1 : 0;
}
