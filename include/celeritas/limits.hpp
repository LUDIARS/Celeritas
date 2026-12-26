// Domain: connection
// 接続 1 本ごとの上限と時間。両端と、どちらの経路でも同じものを使う。
#pragma once

#include <chrono>
#include <cstddef>

namespace celeritas {

struct ConnectionLimits {
    /** フレームの length の上限。超えるフレームは body を読まずに接続を切る。1 KiB 〜 16 MiB。 */
    std::size_t max_frame_length = std::size_t{1024} * 1024;
    /** 相手が読まずに溜まった送信待ちの上限 (bytes)。超えたら接続を切る。フレーム 2 つ分以上。 */
    std::size_t max_buffered = std::size_t{8} * 1024 * 1024;
    /** 相手を確かめ終えるまで。 */
    std::chrono::milliseconds handshake_timeout{5000};
    /** 最後に揃ったフレームからこの時間が経てば ping を送る。 */
    std::chrono::milliseconds ping_interval{30000};
    /** ping に pong が返るまで。過ぎたら接続を切る。 */
    std::chrono::milliseconds pong_timeout{10000};
};

/** 同じ PC の経路の調整。 */
struct LocalTuning {
    /** 片方向の輪の大きさ。2 の累乗で 64 KiB 〜 16 MiB。接続 1 本で、この 2 倍のメモリを使う。 */
    std::size_t ring_bytes = std::size_t{256} * 1024;
    /**
     * 最後の仕事から、眠らずに次を見張る時間。I/O の糸、働き手の糸 1 本、call で待つ糸に効く。
     * 続けて来る要求が速くなり、その間だけ CPU を使う。0 なら、すぐ眠る。1 ms まで。
     */
    std::chrono::microseconds spin{50};
};

/** 範囲の内か。始めるときに確かめる。 */
[[nodiscard]] bool valid(const ConnectionLimits& limits);
[[nodiscard]] bool valid(const LocalTuning& tuning);

} // namespace celeritas
