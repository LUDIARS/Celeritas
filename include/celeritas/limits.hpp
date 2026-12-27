// Domain: connection
// 接続 1 本ごとの上限と時間。両端と、どちらの経路でも同じものを使う。
#pragma once

#include <portus/service_frame.hpp>

#include <chrono>
#include <cstddef>

namespace celeritas {

struct ConnectionLimits {
    /** 論理メッセージの上限 (互換のため max_frame_length 名を維持。body 上限は max_frame_length - 5)。1 KiB 〜 16 MiB。 */
    std::size_t max_frame_length = std::size_t{1024} * 1024;
    /** 相手が読まずに溜まった送信待ちの上限 (bytes)。超えたら接続を切る。 */
    std::size_t max_buffered = std::size_t{8} * 1024 * 1024;
    /** 同じ PC 経路の物理フレーム目標 (length・CRC 込み、<= 32,767 B)。 */
    std::size_t local_frame_budget = portus::kServiceBudgetLocalMax;
    /** 別の PC (WSS/TLS 1.3) 経路の物理フレーム目標 (既定は TLS 1.3 1 レコード整合の 16,376 B)。 */
    std::size_t remote_frame_budget = portus::kServiceBudgetTlsRecord;
    /** 非最終チャンクの最小 fragment バイト数。 */
    std::size_t min_non_final_fragment = portus::kServiceFrameDefaultMinNonFinalFragment;
    /** 1 論理メッセージあたりの最大チャンク枚数。 */
    std::size_t max_chunks_per_message = portus::kServiceFrameDefaultMaxChunks;
    /** 1 接続あたりの同時チャンク再構築の上限件数。 */
    std::size_t max_reassemblies = portus::kServiceFrameDefaultMaxReassemblies;
    /** 1 接続あたりの総再構築バッファ上限 (bytes)。 */
    std::size_t max_reassembly_bytes = portus::kServiceFrameDefaultMaxReassemblyBytes;
    /** 未完チャンクの再構築期限。過ぎたら接続を切る。 */
    std::chrono::milliseconds reassembly_timeout{10000};
    /** 相手を確かめ終えるまで。 */
    std::chrono::milliseconds handshake_timeout{5000};
    /** 最後に揃ったフレームからこの時間が経てば ping を送る。 */
    std::chrono::milliseconds ping_interval{30000};
    /** ping に pong が返るまで。過ぎたら接続を切る。 */
    std::chrono::milliseconds pong_timeout{10000};
};

/** 同じ PC の経路の調整。 */
struct LocalTuning {
    /** 共有メモリ (CRC-32C スロット付き) の明示 opt-in。既定 false は共有メモリを確保せず認証済み IPC を使う。 */
    bool shared_memory = false;
    /** 片方向の輪の大きさ (共有メモリ opt-in 時)。2 の累乗で 64 KiB 〜 16 MiB。接続 1 本で、この 2 倍のメモリを使う。 */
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
