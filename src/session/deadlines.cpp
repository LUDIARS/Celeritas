// Domain: session
#include "deadlines.hpp"

#include "../link/pause.hpp"

namespace celeritas::detail {

Deadlines::Deadlines() : thread_([this] { run(); }) {}

Deadlines::~Deadlines() { stop(); }

Deadlines::Key Deadlines::add(Clock::time_point at, std::function<void()> act) {
    const auto lock = brief_lock(mutex_);
    const Key key{at, ++last_};
    if (stopping_) return key;
    acts_.emplace(key, std::move(act));
    if (at < planned_) {
        planned_ = at;
        changed_.notify_one();
    }
    return key;
}

void Deadlines::cancel(const Key& key) {
    const auto lock = brief_lock(mutex_);
    acts_.erase(key);
}

void Deadlines::stop() {
    std::call_once(stopped_, [this] {
        {
            const auto lock = brief_lock(mutex_);
            stopping_ = true;
            acts_.clear();
        }
        changed_.notify_one();
        thread_.join();
    });
}

/**
 * planned_ は、いつも一番早い予定より後にならない。予定が取り消されても planned_
 * は戻さず、その時刻に一度起きて見直す。
 * 出しては取り消される待ち上限のために、毎回この糸を起こさないため。
 */
void Deadlines::run() noexcept {
    std::unique_lock lock(mutex_);
    while (!stopping_) {
        const auto now = Clock::now();
        if (!acts_.empty() && acts_.begin()->first.first <= now) {
            const auto act = std::move(acts_.begin()->second);
            acts_.erase(acts_.begin());
            lock.unlock();
            act();
            lock.lock();
            continue;
        }
        if (planned_ <= now)
            planned_ = acts_.empty() ? Clock::time_point::max() : acts_.begin()->first.first;
        if (planned_ == Clock::time_point::max())
            changed_.wait(lock);
        else
            changed_.wait_until(lock, planned_);
    }
}

} // namespace celeritas::detail
