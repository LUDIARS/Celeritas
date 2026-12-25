// Domain: chain
#include "ticker.hpp"

#include <algorithm>
#include <chrono>
#include <utility>

namespace celeritas::detail {

namespace {
/** 時計が合わせ直されても、これより長くは寝過ごさない。 */
constexpr std::int64_t kLongestSleepMs = 10000;
} // namespace

Ticker::Ticker(Clock clock, Step step)
    : clock_(std::move(clock)), step_(std::move(step)), thread_([this] { run(); }) {}
Ticker::~Ticker() { stop(); }

void Ticker::poke() {
    {
        const std::lock_guard lock(mutex_);
        poked_ = true;
    }
    changed_.notify_one();
}

void Ticker::stop() {
    std::call_once(stopped_, [this] {
        {
            const std::lock_guard lock(mutex_);
            stopping_ = true;
        }
        changed_.notify_one();
        thread_.join();
    });
}

void Ticker::run() noexcept {
    std::unique_lock lock(mutex_);
    while (!stopping_) {
        poked_ = false;
        lock.unlock();
        const auto due = step_();
        const std::int64_t sleep =
            due ? std::clamp<std::int64_t>(*due - clock_(), 0, kLongestSleepMs) : kLongestSleepMs;
        lock.lock();
        changed_.wait_for(lock, std::chrono::milliseconds(sleep),
                          [this] { return poked_ || stopping_; });
    }
}

} // namespace celeritas::detail
