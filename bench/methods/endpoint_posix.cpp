// Domain: verification
// Linux の方式。epoll と、非ブロッキングの送受信で回す
#include "endpoint.hpp"
#include "shared_ring.hpp"
#include "tls_stream.hpp"

#include <arpa/inet.h>
#include <fcntl.h>
#include <linux/futex.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <sys/epoll.h>
#include <sys/mman.h>
#include <sys/resource.h>
#include <sys/socket.h>
#include <sys/syscall.h>
#include <sys/un.h>
#include <unistd.h>

#include <concepts>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <errno.h>
#include <fstream>

namespace bench {

void fail(std::string_view what) {
    std::fprintf(stderr, "失敗: %s (errno %d)\n", std::string(what).c_str(), errno);
    std::exit(1);
}

double process_cpu_ms() {
    rusage usage{};
    getrusage(RUSAGE_SELF, &usage);
    const auto ms = [](const timeval& t) {
        return static_cast<double>(t.tv_sec) * 1000.0 + static_cast<double>(t.tv_usec) / 1000.0;
    };
    return ms(usage.ru_utime) + ms(usage.ru_stime);
}

void relax() {
#if defined(__x86_64__)
    __builtin_ia32_pause();
#endif
}

namespace {

std::vector<int> connect_sockets(const Setup& setup, bool tcp) {
    const int family = tcp ? AF_INET : AF_UNIX;
    sockaddr_in in{};
    sockaddr_un un{};
    un.sun_family = AF_UNIX;
    const std::string path = "/tmp/" + setup.name + ".sock";
    std::memcpy(un.sun_path, path.c_str(), path.size() + 1);
    in.sin_family = AF_INET;
    in.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    const std::string port_file = "/tmp/" + setup.name + ".port";
    const auto address = [&]() -> sockaddr* {
        // NOLINTNEXTLINE(cppcoreguidelines-pro-type-reinterpret-cast): 読み替え (§C2.5)
        return tcp ? reinterpret_cast<sockaddr*>(&in) : reinterpret_cast<sockaddr*>(&un);
    };
    const socklen_t size = tcp ? sizeof(in) : sizeof(un);

    std::vector<int> fds;
    if (setup.server) {
        const int listener = socket(family, SOCK_STREAM, 0);
        if (!tcp) unlink(path.c_str());
        if (bind(listener, address(), size) != 0 || listen(listener, 1024) != 0) fail("bind");
        if (tcp) {
            socklen_t length = sizeof(in);
            getsockname(listener, address(), &length);
            std::ofstream(port_file + ".tmp") << ntohs(in.sin_port);
            std::rename((port_file + ".tmp").c_str(), port_file.c_str());
        }
        for (std::size_t i = 0; i < setup.channels; ++i) {
            const int fd = accept(listener, nullptr, nullptr);
            if (fd < 0) fail("accept");
            fds.push_back(fd);
        }
        close(listener);
        unlink(tcp ? port_file.c_str() : path.c_str());
    } else {
        for (std::size_t i = 0; i < setup.channels; ++i) {
            int fd = -1;
            for (int attempt = 0; attempt < 2000; ++attempt) {
                if (tcp && in.sin_port == 0) {
                    int port = 0;
                    std::ifstream(port_file) >> port;
                    in.sin_port = htons(static_cast<std::uint16_t>(port));
                }
                fd = socket(family, SOCK_STREAM, 0);
                if (connect(fd, address(), size) == 0) break;
                close(fd);
                fd = -1;
                usleep(5000);
            }
            if (fd < 0) fail("connect");
            fds.push_back(fd);
        }
    }
    for (const int fd : fds) {
        const int on = 1;
        if (tcp) setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &on, sizeof(on));
        fcntl(fd, F_SETFL, fcntl(fd, F_GETFL) | O_NONBLOCK);
    }
    return fds;
}

class Epoll {
public:
    explicit Epoll(const std::vector<int>& fds) : epoll_(epoll_create1(0)) {
        for (std::size_t i = 0; i < fds.size(); ++i) {
            epoll_event event{};
            event.events = EPOLLIN | EPOLLRDHUP;
            event.data.u64 = i;
            epoll_ctl(epoll_, EPOLL_CTL_ADD, fds[i], &event);
        }
    }
    ~Epoll() { close(epoll_); }
    Epoll(const Epoll&) = delete;
    Epoll& operator=(const Epoll&) = delete;
    template <typename Fn>
        requires std::invocable<Fn&, std::size_t>
    void wait(Fn each) {
        epoll_event events[256];
        const int count = epoll_wait(epoll_, events, 256, -1);
        for (int i = 0; i < count; ++i) each(static_cast<std::size_t>(events[i].data.u64));
    }

private:
    int epoll_;
};

class SocketEndpoint final : public Endpoint {
public:
    explicit SocketEndpoint(std::vector<int> fds)
        : fds_(std::move(fds)), closed_(fds_.size()), epoll_(fds_) {}
    ~SocketEndpoint() override {
        for (const int fd : fds_) close(fd);
    }
    void send(std::size_t channel, const char* data, std::size_t size) override {
        while (size > 0) {
            const ssize_t count = ::send(fds_[channel], data, size, MSG_NOSIGNAL);
            if (count > 0) {
                data += count;
                size -= static_cast<std::size_t>(count);
            } else if (errno == EAGAIN) {
                pollfd wait{fds_[channel], POLLOUT, 0};
                poll(&wait, 1, -1);
            } else {
                closed_[channel] = 1;
                return;
            }
        }
    }
    std::size_t receive(std::size_t channel, char* out, std::size_t capacity) override {
        const ssize_t count = recv(fds_[channel], out, capacity, 0);
        if (count > 0) return static_cast<std::size_t>(count);
        if (count == 0 || errno != EAGAIN) closed_[channel] = 1;
        return 0;
    }
    void wait(std::vector<std::size_t>& ready) override {
        ready.clear();
        epoll_.wait([&](std::size_t i) { ready.push_back(i); });
    }
    bool closed(std::size_t channel) const override { return closed_[channel] != 0; }

private:
    std::vector<int> fds_;
    std::vector<char> closed_;
    Epoll epoll_;
};

// 眠った相手を AF_UNIX の 1 バイトで起こす。切れたことも同じ接続で分かる
class SocketBell final : public Bell {
public:
    explicit SocketBell(std::vector<int> fds)
        : fds_(std::move(fds)), closed_(fds_.size()), epoll_(fds_) {}
    ~SocketBell() override {
        for (const int fd : fds_) close(fd);
    }
    void ring(std::size_t channel) override { (void)!::send(fds_[channel], "!", 1, MSG_NOSIGNAL); }
    void sleep() override {
        epoll_.wait([&](std::size_t i) {
            char drain[64];
            const ssize_t count = recv(fds_[i], drain, sizeof(drain), 0);
            if (count == 0 || (count < 0 && errno != EAGAIN)) closed_[i] = 1;
        });
    }
    bool closed(std::size_t channel) const override { return closed_[channel] != 0; }
    bool detects_death() const override { return true; }

private:
    std::vector<int> fds_;
    std::vector<char> closed_;
    Epoll epoll_;
};

struct FutexPair {
    alignas(64) std::atomic<std::uint32_t> server;
    alignas(64) std::atomic<std::uint32_t> client;
};

// 片側に 1 つの futex。どの接続から鳴っても同じ物で起きる。相手が落ちても分からない
class FutexBell final : public Bell {
public:
    FutexBell(FutexPair* pair, bool server)
        : mine_(server ? pair->server : pair->client),
          theirs_(server ? pair->client : pair->server) {}
    void ring(std::size_t) override {
        theirs_.fetch_add(1);
        syscall(SYS_futex, &theirs_, FUTEX_WAKE, 1, nullptr, nullptr, 0);
    }
    void sleep() override {
        if (mine_.load() == seen_)
            syscall(SYS_futex, &mine_, FUTEX_WAIT, seen_, nullptr, nullptr, 0);
        seen_ = mine_.load();
    }
    bool closed(std::size_t) const override { return false; }
    bool detects_death() const override { return false; }

private:
    std::atomic<std::uint32_t>& mine_;
    std::atomic<std::uint32_t>& theirs_;
    std::uint32_t seen_ = 0;
};

template <typename T>
T* map_shared(const std::string& name, bool server) {
    const std::string path = "/" + name;
    int fd = -1;
    for (int attempt = 0; attempt < 2000 && fd < 0; ++attempt) {
        fd = shm_open(path.c_str(), server ? O_CREAT | O_RDWR : O_RDWR, 0600);
        if (fd < 0) usleep(5000);
    }
    if (fd < 0 || (server && ftruncate(fd, sizeof(T)) != 0)) fail("shm_open");
    while (lseek(fd, 0, SEEK_END) < static_cast<off_t>(sizeof(T))) usleep(1000);
    void* at = mmap(nullptr, sizeof(T), PROT_READ | PROT_WRITE, MAP_SHARED | MAP_POPULATE, fd, 0);
    if (at == MAP_FAILED) fail("mmap");
    close(fd);
    if (!server) shm_unlink(path.c_str());
    return static_cast<T*>(at);
}

std::unique_ptr<Endpoint> open_ring(const Setup& setup, bool bell_socket, int spin_us) {
    std::vector<Segment*> segments;
    for (std::size_t i = 0; i < setup.channels; ++i)
        segments.push_back(map_shared<Segment>(setup.name + "-" + std::to_string(i), setup.server));
    std::unique_ptr<Bell> bell;
    if (bell_socket)
        bell = std::make_unique<SocketBell>(connect_sockets(setup, false));
    else
        bell = std::make_unique<FutexBell>(
            map_shared<FutexPair>(setup.name + "-bell", setup.server), setup.server);
    return std::make_unique<SharedRingEndpoint>(std::move(segments), std::move(bell), setup.server,
                                                spin_us);
}

} // namespace

std::vector<std::string> method_names() {
    return {"tcp-tls13",           "tcp",           "unix",
            "ring-futex",          "ring-unixbell", "ring-unixbell-spin20",
            "ring-unixbell-spin50"};
}

std::unique_ptr<Endpoint> open_endpoint(const Setup& setup) {
    const std::string& method = setup.method;
    if (method == "tcp") return std::make_unique<SocketEndpoint>(connect_sockets(setup, true));
    if (method == "tcp-tls13")
        return wrap_tls(std::make_unique<SocketEndpoint>(connect_sockets(setup, true)), setup);
    if (method == "unix") return std::make_unique<SocketEndpoint>(connect_sockets(setup, false));
    if (method == "ring-futex") return open_ring(setup, false, 0);
    if (method == "ring-unixbell") return open_ring(setup, true, 0);
    if (method == "ring-unixbell-spin20") return open_ring(setup, true, 20);
    if (method == "ring-unixbell-spin50") return open_ring(setup, true, 50);
    fail("知らない方式");
}

} // namespace bench
