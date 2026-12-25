// Domain: chain
// 時刻が来るか、知らせがあったときに step を呼ぶ糸 1 本 (内部)。
// Thread-safety: thread-safe。step は、この糸からだけ、重ならずに呼ばれる。step の中から stop
// を呼ばない。
#pragma once

#include <condition_variable>
#include <cstdint>
#include <functional>
#include <mutex>
#include <optional>
#include <thread>

namespace celeritas::detail {

/** 今の時刻。UNIX エポックのミリ秒。 */
using Clock = std::function<std::int64_t()>;

class Ticker {
public:
    /** 次に呼んでほしい時刻を返す。無ければ poke まで待つ。例外を出さない。 */
    using Step = std::function<std::optional<std::int64_t>()>;

    Ticker(Clock clock, Step step);
    ~Ticker();
    Ticker(const Ticker&) = delete;
    Ticker& operator=(const Ticker&) = delete;

    /** 早めに step を呼ばせる。 */
    void poke();
    /** 動いている step が終わるのを待つ。重ねて呼んでよい。 */
    void stop();

private:
    void run() noexcept;

    Clock clock_;
    Step step_;
    std::mutex mutex_; // poked_ と stopping_ を守る
    std::condition_variable changed_;
    bool poked_ = false;
    bool stopping_ = false;
    std::once_flag stopped_;
    std::thread thread_; // 最後に作る
};

} // namespace celeritas::detail
