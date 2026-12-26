// Domain: session
// 検証とハンドラを動かす糸の束 (内部)。
// 仕事が途切れてからも 1 本だけは少しの間見張るので、続けて来る要求は、糸を起こす時間を待たない。
// Thread-safety: thread-safe。stop を仕事の中から呼ばない
#pragma once

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <deque>
#include <functional>
#include <mutex>
#include <thread>
#include <vector>

namespace celeritas::detail {

class Workers {
public:
    using Task = std::function<void()>;

    Workers(std::size_t threads, std::size_t max_queue, std::chrono::microseconds watch);
    ~Workers();
    Workers(const Workers&) = delete;
    Workers& operator=(const Workers&) = delete;

    /** 待ち行列が一杯か、止めた後なら false。task は例外を出さない。 */
    bool submit(Task task);
    /** 受け付けた仕事が終わるのを待つ。重ねて呼んでよい。 */
    void stop();

private:
    void run() noexcept;
    void watch_queue() const;

    const std::size_t max_queue_;
    const std::chrono::microseconds watch_;
    std::atomic<std::size_t> waiting_{0}; // queue_ の大きさ。見張る糸が、錠を取らずに見る
    std::mutex mutex_;                    // 下の全部を守る
    std::condition_variable changed_;
    std::deque<Task> queue_;
    bool watched_ = false; // 見張っている糸がある
    bool stopping_ = false;
    std::once_flag stopped_;
    std::vector<std::thread> threads_; // 最後に作る
};

} // namespace celeritas::detail
