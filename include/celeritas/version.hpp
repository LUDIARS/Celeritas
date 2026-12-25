// Domain: library-skeleton
#pragma once

#include <string_view>

namespace celeritas {

// Version of the linked library, as MAJOR.MINOR.PATCH.
[[nodiscard]] std::string_view version() noexcept;

} // namespace celeritas
