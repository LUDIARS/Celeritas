// Domain: local-route
// 同じ PC の既定経路 (内部)。相互認証済みの管 (Linux AF_UNIX / Windows Named Pipe) で
// 共有メモリを確保せずにフレームを運ぶ。
//
// Thread-safety: ByteRoute と同じ。Pipe の読み書きは Reactor の I/O の糸だけが行う。
#pragma once

#include "../link/route.hpp"
#include "pipe.hpp"
#include "reactor.hpp"

#include <atomic>
#include <cstddef>
#include <memory>
#include <mutex>
#include <string>
#include <string_view>

namespace celeritas::detail {

class PipeRoute final : public ByteRoute, public std::enable_shared_from_this<PipeRoute> {
public:
    PipeRoute(Reactor& reactor, std::shared_ptr<Pipe> pipe, std::size_t max_buffered,
              std::string initial_bytes = {});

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
    [[nodiscard]] Route route() const override { return Route::Local; }

private:
    void flush();
    void finish(const std::string& reason, bool sent_all = false);

    Reactor& reactor_;
    const std::shared_ptr<Pipe> pipe_;
    const std::size_t max_buffered_;

    std::mutex out_mutex_;
    std::string pending_;
    std::size_t pending_at_ = 0;
    bool flush_posted_ = false;
    std::string leaving_; // 空でなければ、送り終えたら閉じる。その理由
    std::atomic<std::size_t> buffered_{0};
    std::atomic<bool> shut_{false};

    // Reactor の I/O の糸だけが触る
    std::string initial_;
    bool watching_write_ = false;
    std::shared_ptr<RouteSink> sink_;
};

} // namespace celeritas::detail
