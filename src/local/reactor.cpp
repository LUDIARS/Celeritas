// Domain: local-route
#include "reactor.hpp"

#include "../link/pause.hpp"

#include <algorithm>
#include <utility>

namespace celeritas::detail {

namespace {

constexpr std::chrono::milliseconds kLookAround{
    1};                            // 仕事が続く間も、切断や新しい接続をこの間隔で見る
constexpr int kLooksPerClock = 16; // 時計を読むのは、輪を何度か見てから

} // namespace

Reactor::Reactor(std::chrono::microseconds spin, Log log) : spin_(spin), log_(std::move(log)) {}

Reactor::~Reactor() { stop({}); }

bool Reactor::start() {
    poller_ = Poller::create();
    if (!poller_) return false;
    thread_ = std::thread([this] { run(); });
    return true;
}

void Reactor::stop(Task last) {
    if (!thread_.joinable()) return;
    post([this, last = std::move(last)] {
        if (last) last();
        // last が頼んだ後始末を済ませてから止める
        post([this] { running_ = false; });
    });
    thread_.join();
    const std::lock_guard lock(mutex_);
    stopped_ = true;
    tasks_.clear();
}

void Reactor::post(Task task) {
    {
        const std::lock_guard lock(mutex_);
        if (stopped_) return;
        tasks_.push_back(std::move(task));
        has_tasks_.store(true);
    }
    // 眠る側は、asleep_ を立ててから has_tasks_ を見る
    if (asleep_.load() && asleep_.exchange(false)) poller_->wake();
}

void Reactor::after(std::chrono::milliseconds delay, Task task) {
    timers_.emplace(Clock::now() + delay, std::move(task));
}

void Reactor::add(std::shared_ptr<Served> one) { served_.push_back(std::move(one)); }

void Reactor::remove(const Served* one) {
    std::erase_if(served_, [one](const auto& item) { return item.get() == one; });
}

void Reactor::report_exception() const noexcept {
    try {
        if (log_) log_("celeritas: I/O の仕事が例外で終わった");
    } catch (...) {
        // 記録できないことで、糸を止めない
        return;
    }
}

bool Reactor::run_tasks() {
    if (!has_tasks_.load(std::memory_order_acquire)) return false;
    std::vector<Task> batch;
    {
        const std::lock_guard lock(mutex_);
        batch.swap(tasks_);
        has_tasks_.store(false);
    }
    for (const auto& task : batch) guard(task);
    return !batch.empty();
}

bool Reactor::run_timers() {
    bool ran = false;
    const auto now = Clock::now();
    while (!timers_.empty() && timers_.begin()->first <= now) {
        const auto task = std::move(timers_.begin()->second);
        timers_.erase(timers_.begin());
        guard(task);
        ran = true;
    }
    return ran;
}

bool Reactor::turn() {
    bool busy = run_tasks();
    // 呼んだ先で増減するので、番号で回す
    for (std::size_t i = 0; i < served_.size(); ++i) {
        const auto one = served_[i];
        guard([&] { busy = one->serve() || busy; });
    }
    return busy;
}

void Reactor::sleep() {
    asleep_.store(true);
    bool ready = has_tasks_.load();
    for (const auto& one : served_) ready = one->before_sleep() || ready;
    std::optional<std::chrono::milliseconds> limit;
    if (ready) {
        limit = std::chrono::milliseconds(0);
    } else if (!timers_.empty()) {
        limit = std::max(
            std::chrono::ceil<std::chrono::milliseconds>(timers_.begin()->first - Clock::now()),
            std::chrono::milliseconds(0));
    }
    guard([&] { poller_->wait(limit); });
    asleep_.store(false);
    for (const auto& one : served_) one->after_sleep();
}

void Reactor::run() noexcept {
    auto last_work = Clock::now();
    auto last_look = last_work;
    while (running_) {
        bool busy = turn();
        for (int i = 1; !busy && spin_.count() > 0 && i < kLooksPerClock; ++i) {
            pause_cpu();
            busy = turn();
        }
        const auto now = Clock::now();
        if (!running_) break; // spin が 0 だと、止める仕事の後にそのまま眠ってしまう
        if (busy) last_work = now;
        if (now - last_look >= kLookAround) {
            last_look = now;
            guard([&] { poller_->wait(std::chrono::milliseconds(0)); });
            run_timers();
        } else if (now - last_work >= spin_) {
            sleep();
            run_timers();
            last_look = Clock::now();
            last_work = last_look;
        }
    }
    // poller の後始末が管を呼ぶので、接続を先に放す
    served_.clear();
    timers_.clear();
    poller_->stop_listening();
    poller_->settle();
}

} // namespace celeritas::detail
