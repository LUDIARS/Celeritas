// Domain: connection
// 接続 1 本ごとの上限と時間。両端と、どちらの経路でも同じものを使う。
// 分割の決まり (同時の件数、再構築のバッファと期限、最小の fragment、最大の枚数) は wire の版の
// 定数で、ここには無い。片方だけが変えると、正しい相手を切ってしまうため。
#pragma once

#include <portus/service_frame.hpp>

#include <chrono>
#include <cstddef>

namespace celeritas {

struct ConnectionLimits {
    /**
     * こちらから送る論理メッセージの上限 (互換のため max_frame_length 名を維持。body 上限は
     * max_frame_length - 5)。1 KiB 〜 1 MiB。受け取る側の上限は、wire の版の定数 (1,048,571 B)。
     */
    std::size_t max_frame_length = std::size_t{1024} * 1024;
    /** 相手が読まずに溜まった送信待ちの上限 (bytes)。超えたら接続を切る。 */
    std::size_t max_buffered = std::size_t{8} * 1024 * 1024;
    /** 同じ PC 経路の物理フレーム目標 (length・CRC 込み、522 〜 32,767 B)。 */
    std::size_t local_frame_budget = portus::kServiceBudgetLocalMax;
    /** 別の PC (WSS/TLS 1.3) 経路の物理フレーム目標 (既定は TLS 1.3 1 レコード整合の 16,376 B)。 */
    std::size_t remote_frame_budget = portus::kServiceBudgetTlsRecord;
    /** 相手を確かめ終えるまで。 */
    std::chrono::milliseconds handshake_timeout{5000};
    /** 最後に揃ったフレームからこの時間が経てば ping を送る。 */
    std::chrono::milliseconds ping_interval{30000};
    /** ping に pong が返るまで。過ぎたら接続を切る。 */
    std::chrono::milliseconds pong_timeout{10000};
};

/** 同じ PC の経路の調整。 */
struct LocalTuning {
    /** 共有メモリ (CRC-32C スロット付き) の明示 opt-in。既定 false は共有メモリを確保せず認証済み
     * IPC を使う。 */
    bool shared_memory = false;
    /** 片方向の輪の大きさ (共有メモリ opt-in 時)。2 の累乗で 64 KiB 〜 16 MiB。接続 1 本で、この 2
     * 倍のメモリを使う。 */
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
