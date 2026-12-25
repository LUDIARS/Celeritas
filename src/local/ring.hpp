// Domain: local-route
// 共有メモリの上の、書き手 1 つ・読み手 1 つのバイトの輪 (内部)。
//
// 相手のプロセスも同じメモリに書けるので、相手の側の位置は毎回確かめ、範囲の外なら broken
// にする。自分の側の位置は
// 手元の値だけを使い、共有メモリから読み直さない。中身は、写し取ってから解釈する。
//
// 眠りと知らせ: 眠る側は「印を立てる → 位置をもう一度見る → 眠る」、進める側は「位置を進める →
// 印を見る → 知らせる」。 どれも seq_cst なので、両方が相手を見落とすことは無い。
#pragma once

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <span>
#include <string_view>

namespace celeritas::detail {

inline constexpr std::size_t kCacheLine = 64;

/** 共有メモリに置く、片方向の位置と印。 */
struct RingControl {
    alignas(kCacheLine) std::atomic<std::uint64_t> written;
    alignas(kCacheLine) std::atomic<std::uint64_t> taken;
    alignas(kCacheLine) std::atomic<std::uint32_t> reader_sleeps;
    alignas(kCacheLine) std::atomic<std::uint32_t> writer_sleeps;
};
static_assert(std::atomic<std::uint64_t>::is_always_lock_free &&
              std::atomic<std::uint32_t>::is_always_lock_free);
static_assert(sizeof(RingControl) == 4 * kCacheLine);
static_assert(offsetof(RingControl, taken) == kCacheLine);
static_assert(offsetof(RingControl, reader_sleeps) == 2 * kCacheLine);
static_assert(offsetof(RingControl, writer_sleeps) == 3 * kCacheLine);

/** 書く側。Thread-safety: 同時に呼ばない (呼ぶ側の錠で守る)。 */
class RingWriter {
public:
    RingWriter(RingControl& control, std::span<std::byte> bytes)
        : control_(&control), bytes_(bytes) {}

    /** 入るだけ書いて、書いた量を返す。 */
    std::size_t put(std::string_view data);
    [[nodiscard]] bool broken() const { return broken_; }
    /** 読み手が眠っていて、起こす必要があるか。true は一度だけ返る。 */
    [[nodiscard]] bool reader_needs_bell() {
        return control_->reader_sleeps.load() != 0 && control_->reader_sleeps.exchange(0) != 0;
    }
    /** 空きができたら知らせてもらう。もう空いていれば true (知らせを待たずに書く)。 */
    [[nodiscard]] bool ask_for_room();

private:
    [[nodiscard]] std::size_t room();

    RingControl* control_;
    // NOLINTNEXTLINE(cpp-rules-C6.5): 共有メモリの窓。寿命は RingRoute が持つ (§C6.5)
    std::span<std::byte> bytes_;
    std::uint64_t written_ = 0;
    std::uint64_t taken_seen_ = 0; // 最後に見た相手の位置。足りないときだけ見直す
    bool broken_ = false;
};

/** 読む側。Thread-safety: I/O の糸だけが触る。 */
class RingReader {
public:
    RingReader(RingControl& control, std::span<const std::byte> bytes)
        : control_(&control), bytes_(bytes) {}

    /** 届いている分のうち、続いた 1 かたまり。無ければ空。advance するまで上書きされない
     * (相手が正しければ)。 */
    [[nodiscard]] std::string_view peek();
    void advance(std::size_t size);
    [[nodiscard]] bool broken() const { return broken_; }
    [[nodiscard]] bool writer_needs_bell() {
        return control_->writer_sleeps.load() != 0 && control_->writer_sleeps.exchange(0) != 0;
    }
    [[nodiscard]] bool has_data() const { return control_->written.load() != taken_; }
    void set_sleeping(bool sleeping) { control_->reader_sleeps.store(sleeping ? 1 : 0); }

private:
    RingControl* control_;
    // NOLINTNEXTLINE(cpp-rules-C6.5): 共有メモリの窓。寿命は RingRoute が持つ (§C6.5)
    std::span<const std::byte> bytes_;
    std::uint64_t taken_ = 0;
    bool broken_ = false;
};

} // namespace celeritas::detail
