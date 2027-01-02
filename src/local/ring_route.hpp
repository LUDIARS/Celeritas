// Domain: local-route
// 同じ PC の共有メモリ経路 1 本 (内部、両端 opt-in 時のみ使用)。
// 両方向の輪と、眠った相手を起こす管を持つ。
//   各物理フレームをスロット外枠 (slot_len:u16BE | frame | crc32c:u32BE) で包み、
//   受信側は共有メモリから自プロセス領域へ写し取って CRC-32C を検証してから Link へ渡す。
//
// Thread-safety: ByteRoute と同じ
#pragma once

#include "../link/route.hpp"
#include "pipe.hpp"
#include "reactor.hpp"
#include "region.hpp"
#include "ring.hpp"

#include <atomic>
#include <cstddef>
#include <memory>
#include <mutex>
#include <string>
#include <string_view>

namespace celeritas::detail {

/** 共有メモリの中の並び。先頭の 1 ページに見出しと位置、その後に 2 本の輪。 */
struct RegionLayout {
    static constexpr std::size_t kHeaderBytes = 4096;
    static constexpr std::size_t kNonceBytes = 32;
    [[nodiscard]] static constexpr std::size_t size(std::size_t ring_bytes) {
        return kHeaderBytes + 2 * ring_bytes;
    }
};

/** 作った側が見出しを書く。 */
void prepare_region(const SharedRegion& region, std::string_view nonce);
/** 受け取った側が、確かめた相手から聞いた nonce と同じ物かを見る。 */
[[nodiscard]] bool region_matches(const SharedRegion& region, std::string_view nonce);

class RingRoute final : public ByteRoute,
                        public Served,
                        public std::enable_shared_from_this<RingRoute> {
public:
    /** creator は、共有メモリを作った側 (つながれた側) か。 */
    RingRoute(Reactor& reactor, std::shared_ptr<Pipe> pipe, SharedRegion region,
              std::size_t ring_bytes, bool creator, std::size_t max_buffered);

    void start(std::shared_ptr<RouteSink> sink) override;
    bool write(std::string_view head, std::string_view body) override;
    void shut(const std::string& reason) override;
    void leave(const std::string& reason) override;
    [[nodiscard]] std::size_t buffered() const override {
        return buffered_.load(std::memory_order_relaxed);
    }
    void post(std::function<void()> task) override { reactor_.post(std::move(task)); }
    void after(std::chrono::milliseconds delay, std::function<void()> task) override {
        reactor_.after(delay, std::move(task));
    }
    [[nodiscard]] std::string_view region_nonce() const;
    [[nodiscard]] Route route() const override { return Route::Local; }

    bool serve() override;
    bool before_sleep() override;
    void after_sleep() override { reader_.set_sleeping(false); }

private:
    bool take_in();
    bool flush();
    void push_pending();
    void peer_gone();
    void finish(const std::string& reason);

    Reactor& reactor_;
    const std::shared_ptr<Pipe> pipe_;
    const SharedRegion region_;
    const std::size_t max_buffered_;

    std::mutex out_mutex_; // writer_・pending_ と、閉じることとの競合を守る
    RingWriter writer_;
    std::string pending_;
    std::size_t pending_at_ = 0;
    std::string leaving_; // 空でなければ、輪に書き終えたら閉じる。その理由
    std::atomic<std::size_t> buffered_{0};
    std::atomic<bool> shut_{false};

    RingReader reader_; // I/O の糸だけが触る
    std::string rx_buf_;
    std::size_t rx_pos_ = 0;
    std::shared_ptr<RouteSink> sink_;
};

} // namespace celeritas::detail
