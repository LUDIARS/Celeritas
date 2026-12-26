// Domain: verification
#pragma once

#include <charconv>
#include <cstddef>
#include <span>
#include <stdexcept>
#include <string_view>

namespace celeritas::bench {

/** place 番目の引数の数。無ければ fallback。 */
inline std::size_t number_argument(std::span<char*> arguments, std::size_t place,
                                   std::size_t fallback) {
    if (place >= arguments.size()) return fallback;
    const std::string_view text(arguments[place]);
    std::size_t value = 0;
    const auto [end, problem] = std::from_chars(text.data(), text.data() + text.size(), value);
    if (problem != std::errc() || end != text.data() + text.size())
        throw std::invalid_argument("数でない引数");
    return value;
}

} // namespace celeritas::bench
