// Domain: local-route
// 同じ PC の全接続を受け持つ糸 1 本 (内部)。
//   仕事がある間は眠らずに輪を回り、最後の仕事から spin
//   の間だけ見続けて、何も無ければ眠る。眠っている間は CPU を使わない。
//
// Thread-safety: post・stop はどの糸からでも呼べる。ほかは I/O の糸だけが呼ぶ (start の前を除く)。
#pragma once

#include "pipe.hpp"

#include <atomic>
#include <chrono>
#include <concepts>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <utility>
#include <vector>

namespace celeritas::detail {

/** 輪を持つ接続。I/O の糸から呼ぶ。 */
class Served {
public:
    Served() = default;
    virtual ~Served() = default;
    Served(const Served&) = delete;
    Served& operator=(const Served&) = delete;
    /** 送り受けを進める。何かしたら true。 */
    virtual bool serve() = 0;
    /** 眠る前に印を立てる。もう届いている物があれば true (眠らない)。 */
    virtual bool before_sleep() = 0;
    virtual void after_sleep() = 0;
};

class Reactor {
public:
    using Task = std::function<void()>;
    using Log = std::function<void(const std::string&)>;

    Reactor(std::chrono::microseconds spin, Log log);
    ~Reactor();
    Reactor(const Reactor&) = delete;
    Reactor& operator=(const Reactor&) = delete;

    /** 糸を始める。OS の仕組みを用意できなければ false。 */
    [[nodiscard]] bool start();
    /** last を I/O の糸で動かしてから止める。重ねて呼んでよい。 */
    void stop(Task last);

    void post(Task task);
    void after(std::chrono::milliseconds delay, Task task);
    [[nodiscard]] Poller& poller() { return *poller_; }
    void add(std::shared_ptr<Served> one);
    void remove(const Served* one);

private:
    using Clock = std::chrono::steady_clock;

    void run() noexcept;
    bool turn();
    bool run_tasks();
    bool run_timers();
    void sleep();
    void report_exception() const noexcept;
    template <std::invocable Act>
    void guard(Act&& act) const noexcept {
        try {
            std::forward<Act>(act)();
        } catch (...) {
            // 落ちた 1 つの仕事だけを失う。その接続は生存の確認で切れる
            report_exception();
        }
    }

    const std::chrono::microseconds spin_;
    const Log log_;
    std::unique_ptr<Poller> poller_;

    std::mutex mutex_; // tasks_ と stopped_ を守る
    std::vector<Task> tasks_;
    bool stopped_ = false;
    std::atomic<bool> has_tasks_{false};
    std::atomic<bool> asleep_{false};

    // I/O の糸だけが触る
    std::multimap<Clock::time_point, Task> timers_;
    std::vector<std::shared_ptr<Served>> served_;
    bool running_ = true;

    std::thread thread_; // 最後に作り、最初に止める
};

} // namespace celeritas::detail
