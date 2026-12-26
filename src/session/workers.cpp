// Domain: session
#include "workers.hpp"

#include "../link/pause.hpp"

#include <utility>

namespace celeritas::detail {

Workers::Workers(std::size_t threads, std::size_t max_queue, std::chrono::microseconds watch)
    : max_queue_(max_queue), watch_(watch) {
    threads_.reserve(threads);
    for (std::size_t n = 0; n < threads; ++n) threads_.emplace_back([this] { run(); });
}

Workers::~Workers() { stop(); }

bool Workers::submit(Task task) {
    bool wake = false;
    {
        const auto lock = brief_lock(mutex_);
        if (stopping_ || queue_.size() >= max_queue_) return false;
        queue_.push_back(std::move(task));
        waiting_.store(queue_.size());
        // 見張っている糸は、1 つ目を自分で取りに来る
        wake = !watched_ || queue_.size() > 1;
    }
    if (wake) changed_.notify_one();
    return true;
}

void Workers::stop() {
    std::call_once(stopped_, [this] {
        {
            const auto lock = brief_lock(mutex_);
            stopping_ = true;
        }
        changed_.notify_all();
        for (auto& thread : threads_) thread.join();
    });
}

void Workers::watch_queue() const {
    const auto until = std::chrono::steady_clock::now() + watch_;
    while (waiting_.load() == 0 && std::chrono::steady_clock::now() < until) pause_cpu();
}

void Workers::run() noexcept {
    bool rested = false; // 前の仕事の後に、もう見張った
    std::unique_lock lock(mutex_);
    for (;;) {
        if (!queue_.empty()) {
            {
                const auto task = std::move(queue_.front());
                queue_.pop_front();
                waiting_.store(queue_.size());
                lock.unlock();
                task();
            }
            lock.lock();
            rested = false;
        } else if (stopping_) {
            return;
        } else if (!watched_ && !rested) {
            watched_ = true;
            lock.unlock();
            watch_queue();
            lock.lock();
            watched_ = false;
            rested = true;
        } else {
            changed_.wait(lock);
        }
    }
}

} // namespace celeritas::detail
