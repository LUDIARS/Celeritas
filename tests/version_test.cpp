// Domain: library-skeleton
// リンクした版が、CMake のプロジェクトの版と同じであることを確かめる。
#include "testkit/check.hpp"

#include <celeritas/version.hpp>

#include <string>

TEST_CASE("the version is the one of the CMake project") {
    const auto expected = std::to_string(CELERITAS_TEST_MAJOR) + "." +
                          std::to_string(CELERITAS_TEST_MINOR) + "." +
                          std::to_string(CELERITAS_TEST_PATCH);
    CHECK_EQ(std::string(celeritas::version()), expected);
}
