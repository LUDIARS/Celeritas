// Domain: remote-route
// TCP の接続を 1 回試す (内部)。名前は別の糸で引き、残りはループの糸で進める。
// Thread-safety: ループの糸だけが呼ぶ
#pragma once

#include <portus/event_loop.hpp>
#include <portus/thread_pool.hpp>

#include <chrono>
#include <cstdint>
#include <functional>
#include <memory>
#include <string>
#include <vector>

namespace celeritas::detail {

class Dialer : public std::enable_shared_from_this<Dialer> {
public:
    /** つながれば fd (受け取った側が閉じる)、だめなら kInvalidSocket と理由。1 回だけ呼ぶ。 */
    using Done = std::function<void(portus::socket_t fd, const std::string& reason)>;

    Dialer(portus::EventLoop& loop, std::string host, int port, std::chrono::milliseconds timeout,
           Done done);
    ~Dialer();
    Dialer(const Dialer&) = delete;
    Dialer& operator=(const Dialer&) = delete;

    void start(portus::ThreadPool& resolvers);
    /** done を呼ばずにやめる。 */
    void cancel();

private:
    void on_resolved(std::vector<portus::SockAddr> addresses, const std::string& problem);
    void try_next();
    void on_writable();
    void finish(portus::socket_t fd, const std::string& reason);
    void drop_socket();

    portus::EventLoop& loop_;
    const std::string host_;
    const int port_;
    const std::chrono::milliseconds timeout_;
    Done done_;
    std::vector<portus::SockAddr> addresses_;
    std::size_t next_ = 0;
    portus::socket_t fd_ = portus::kInvalidSocket;
    std::uint64_t timer_ = 0;
};

} // namespace celeritas::detail
