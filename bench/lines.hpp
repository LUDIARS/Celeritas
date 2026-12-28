// Domain: verification
// 本物の経路 1 本の両端。相互認証の後の ByteRoute を、Link を通さずに使う計測のため。
#pragma once

#include "link/route.hpp"

#include <chrono>
#include <cstddef>
#include <functional>
#include <memory>
#include <optional>
#include <string>

namespace celeritas::bench {

/** 送る側と受ける側。close は、両端の糸を止める。 */
struct Ends {
    std::shared_ptr<detail::ByteRoute> sender;
    std::shared_ptr<detail::ByteRoute> receiver;
    std::function<void()> close;
};

/** 別の PC との間の、遅い回線のまね。 */
struct SlowLine {
    std::size_t bytes_per_second = 0;   // 0 なら絞らない
    std::chrono::milliseconds pause{0}; // 途中で一度だけ、これだけ何も通さない
    std::size_t pause_after = 0;        // 通した量がこれを超えたら
};

/** 名前付きパイプか AF_UNIX。 */
[[nodiscard]] Ends open_pipe();
/** 共有メモリの輪。 */
[[nodiscard]] Ends open_ring();
/** TLS の上の WebSocket。line があれば、その回線を通す。 */
[[nodiscard]] Ends open_web_socket(const std::optional<SlowLine>& line = std::nullopt);

} // namespace celeritas::bench
