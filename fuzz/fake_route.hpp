// Domain: verification
// 相手の居ない経路。送ったものは捨て、post と after はその場の列に積む。
#pragma once

#include "link/route.hpp"

#include <deque>
#include <functional>
#include <memory>
#include <string>
#include <utility>

namespace celeritas::fuzz {

class FakeRoute final : public detail::ByteRoute {
public:
    void start(std::shared_ptr<detail::RouteSink> sink) override { sink_ = std::move(sink); }
    bool write(std::string_view head, std::string_view body) override {
        sent += head.size() + body.size();
        return !shut_;
    }
    void shut(const std::string& reason) override {
        if (std::exchange(shut_, true)) return;
        reason_ = reason;
    }
    void leave(const std::string& reason) override { shut(reason); }
    [[nodiscard]] std::size_t buffered() const override { return 0; }
    void post(std::function<void()> task) override { tasks_.push_back(std::move(task)); }
    void after(std::chrono::milliseconds, std::function<void()>) override {}
    [[nodiscard]] Route route() const override { return Route::Local; }

    /** 1 回に届いた分を渡し、積まれた仕事を済ませる。 */
    void deliver(std::string_view bytes) {
        if (const auto sink = sink_) sink->on_bytes(bytes);
        settle();
    }
    void end() {
        shut("終わり");
        settle();
    }
    std::size_t sent = 0;

private:
    void settle() {
        while (!tasks_.empty()) {
            const auto task = std::move(tasks_.front());
            tasks_.pop_front();
            task();
        }
        if (!shut_) return;
        if (const auto sink = std::exchange(sink_, nullptr)) sink->on_closed(reason_);
    }
    std::shared_ptr<detail::RouteSink> sink_;
    std::deque<std::function<void()>> tasks_;
    std::string reason_;
    bool shut_ = false;
};

} // namespace celeritas::fuzz
