// Domain: library-skeleton
#include "celeritas/version.hpp"

namespace celeritas {

// Kept equal to the CMake project version; the celeritas.version test checks it.
std::string_view version() noexcept { return "0.1.0"; }

} // namespace celeritas
