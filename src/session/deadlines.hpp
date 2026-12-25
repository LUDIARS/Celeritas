// Domain: session
// 時刻が来たら関数を呼ぶ糸 1 本 (内部)。予定より早い時刻が足されたときだけ、糸を起こす。
// Thread-safety: thread-safe。関数はこの糸から、錠を持たずに順に呼ぶ。その中から stop を呼ばない
#pragma once

#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <functional>
#include <map>
#include <mutex>
#include <thread>
#include <utility>

namespace celeritas::detail {

class Deadlines {
public:
    using Clock = std::chrono::steady_clock;
    using Key = std::pair<Clock::time_point, std::uint64_t>;

    Deadlines();
    ~Deadlines();
    Deadlines(const Deadlines&) = delete;
    Deadlines& operator=(const Deadlines&) = delete;

    /** act は例外を出さない。止めた後は呼ばれない。 */
    Key add(Clock::time_point at, std::function<void()> act);
    void cancel(const Key& key);
    /** 動いている act が戻るのを待つ。重ねて呼んでよい。 */
    void stop();

private:
    void run() noexcept;

    std::mutex mutex_; // 下の全部を守る
    std::condition_variable changed_;
    std::map<Key, std::function<void()>> acts_;
    std::uint64_t last_ = 0;
    Clock::time_point planned_ = Clock::time_point::max(); // 糸が次に起きる時刻
    bool stopping_ = false;
    std::once_flag stopped_;
    std::thread thread_; // 最後に作る
};

} // namespace celeritas::detail
