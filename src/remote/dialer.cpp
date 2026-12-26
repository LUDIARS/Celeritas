// Domain: remote-route
#include "dialer.hpp"

#include <exception>
#include <utility>

namespace celeritas::detail {

using portus::kInvalidSocket;

Dialer::Dialer(portus::EventLoop& loop, std::string host, int port,
               std::chrono::milliseconds timeout, Done done)
    : loop_(loop), host_(std::move(host)), port_(port), timeout_(timeout), done_(std::move(done)) {}

Dialer::~Dialer() {
    if (fd_ != kInvalidSocket) portus::close_socket(fd_);
}

void Dialer::start(portus::ThreadPool& resolvers) {
    const auto weak = weak_from_this();
    timer_ = loop_.set_timer(static_cast<int>(timeout_.count()), [weak] {
        const auto self = weak.lock();
        if (!self) return;
        self->timer_ = 0;
        self->finish(kInvalidSocket, "接続の時間切れ");
    });
    const bool queued = resolvers.submit([weak, &loop = loop_, host = host_, port = port_] {
        std::vector<portus::SockAddr> addresses;
        std::string problem;
        try {
            addresses = portus::resolve_tcp(host, port);
        } catch (const std::exception&) {
            problem = "名前を引けない";
        }
        loop.post([weak, addresses = std::move(addresses), problem = std::move(problem)] {
            if (const auto self = weak.lock()) self->on_resolved(addresses, problem);
        });
    });
    if (queued) return;
    loop_.post([weak] {
        if (const auto self = weak.lock()) self->finish(kInvalidSocket, "名前を引く仕事が多すぎる");
    });
}

void Dialer::cancel() {
    done_ = nullptr;
    finish(kInvalidSocket, {});
}

void Dialer::on_resolved(std::vector<portus::SockAddr> addresses, const std::string& problem) {
    if (!done_) return;
    if (!problem.empty()) return finish(kInvalidSocket, problem);
    addresses_ = std::move(addresses);
    try_next();
}

void Dialer::try_next() {
    while (next_ < addresses_.size()) {
        bool in_progress = false;
        fd_ = portus::start_connect(addresses_[next_++], &in_progress);
        if (fd_ == kInvalidSocket) continue;
        if (!in_progress) return finish(std::exchange(fd_, kInvalidSocket), {});
        loop_.add(fd_, portus::kWrite, [weak = weak_from_this()](unsigned) {
            if (const auto self = weak.lock()) self->on_writable();
        });
        return;
    }
    finish(kInvalidSocket, "つながらない");
}

void Dialer::on_writable() {
    if (portus::socket_error(fd_) != 0) {
        drop_socket();
        return try_next();
    }
    loop_.remove(fd_);
    finish(std::exchange(fd_, kInvalidSocket), {});
}

void Dialer::drop_socket() {
    if (fd_ == kInvalidSocket) return;
    loop_.remove(fd_);
    portus::close_socket(std::exchange(fd_, kInvalidSocket));
}

void Dialer::finish(portus::socket_t fd, const std::string& reason) {
    drop_socket();
    if (timer_ != 0) loop_.cancel_timer(std::exchange(timer_, 0));
    if (const auto done = std::exchange(done_, nullptr)) done(fd, reason);
}

} // namespace celeritas::detail
