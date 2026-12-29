// Domain: local-route
#include "pipe.hpp"

#include <fcntl.h>
#include <sys/epoll.h>
#include <sys/eventfd.h>
#include <sys/file.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/un.h>
#include <unistd.h>

#include <array>
#include <cerrno>
#include <cstdlib>
#include <cstring>
#include <map>
#include <span>
#include <utility>
#include <vector>

namespace celeritas::detail {

namespace {

constexpr int kBacklog = 128;
constexpr std::size_t kReadBuffer = 32768; // 既定 IPC では最大 32 KiB 物理フレームを 1 回で読む
constexpr int kEventsAtOnce = 64;
constexpr std::uint64_t kWakeId = 0;
constexpr std::uint64_t kListenerId = 1;
constexpr std::chrono::milliseconds kAcceptRetry{100};

/** 自分だけが入れるフォルダの中の path。用意できなければ空。 */
std::string socket_path(const std::string& name) {
    const char* runtime = ::secure_getenv("XDG_RUNTIME_DIR");
    std::string folder = runtime != nullptr && *runtime == '/'
                             ? std::string(runtime) + "/celeritas"
                             : "/tmp/celeritas-" + std::to_string(::geteuid());
    if (::mkdir(folder.c_str(), S_IRWXU) != 0 && errno != EEXIST) return {};
    struct stat status{};
    // 先にほかの利用者が作ったフォルダや、リンクは使わない
    if (::lstat(folder.c_str(), &status) != 0 || !S_ISDIR(status.st_mode) ||
        status.st_uid != ::geteuid())
        return {};
    if ((status.st_mode & (S_IRWXG | S_IRWXO)) != 0) return {};
    std::string path = folder + "/" + name + ".sock";
    return path.size() < sizeof(sockaddr_un::sun_path) ? path : std::string();
}

sockaddr_un address_of(const std::string& path) {
    sockaddr_un address{};
    address.sun_family = AF_UNIX;
    std::memcpy(address.sun_path, path.c_str(), path.size() + 1);
    return address;
}

const sockaddr* generic(const sockaddr_un& address) {
    // NOLINTNEXTLINE(cppcoreguidelines-pro-type-reinterpret-cast): 読み替え (§C2.5)
    return reinterpret_cast<const sockaddr*>(&address);
}

bool same_user(int fd) {
    ucred peer{};
    socklen_t size = sizeof(peer);
    return ::getsockopt(fd, SOL_SOCKET, SO_PEERCRED, &peer, &size) == 0 && peer.uid == ::geteuid();
}

class UnixPipe final : public Pipe {
public:
    UnixPipe(int fd, int epoll, std::uint64_t id) : fd_(fd), epoll_(epoll), id_(id) {}
    UnixPipe(const UnixPipe&) = delete;
    UnixPipe& operator=(const UnixPipe&) = delete;
    ~UnixPipe() override {
        drop_received();
        if (outgoing_fd_ >= 0) ::close(outgoing_fd_);
        ::close(fd_);
    }

    void listen(PipeEvents events) override {
        const bool first = !events_;
        events_ = std::make_shared<PipeEvents>(std::move(events));
        if (!first) return;
        epoll_event event{};
        event.events = EPOLLIN | EPOLLRDHUP | (watching_write_ ? EPOLLOUT : 0U);
        event.data.u64 = id_;
        if (::epoll_ctl(epoll_, EPOLL_CTL_ADD, fd_, &event) != 0) fail();
    }
    bool write(std::string_view bytes) override {
        if (outgoing_fd_ >= 0) {
            const int fd = std::exchange(outgoing_fd_, -1);
            const bool sent = send_with(fd, bytes);
            ::close(fd);
            return sent;
        }
        return ::send(fd_, bytes.data(), bytes.size(), MSG_NOSIGNAL | MSG_DONTWAIT) ==
               static_cast<ssize_t>(bytes.size());
    }
    PipeWriteResult write_some(std::string_view bytes) override {
        if (bytes.empty()) return {};
        if (shut_) return {.written = 0, .would_block = false, .failed = true};
        const ssize_t sent = ::send(fd_, bytes.data(), bytes.size(), MSG_NOSIGNAL | MSG_DONTWAIT);
        if (sent > 0) {
            const auto count = static_cast<std::size_t>(sent);
            return {.written = count, .would_block = count < bytes.size(), .failed = false};
        }
        if (sent < 0 && (errno == EAGAIN || errno == EWOULDBLOCK || errno == EINTR))
            return {.written = 0, .would_block = true, .failed = false};
        return {.written = 0, .would_block = false, .failed = true};
    }
    void watch_writable(bool enabled) override {
        if (shut_ || watching_write_ == enabled) return;
        watching_write_ = enabled;
        if (!events_) return;
        epoll_event event{};
        event.events = EPOLLIN | EPOLLRDHUP | (enabled ? EPOLLOUT : 0U);
        event.data.u64 = id_;
        [[maybe_unused]] const int rc = ::epoll_ctl(epoll_, EPOLL_CTL_MOD, fd_, &event);
    }
    void ring_bell() noexcept override {
        const char bell = '!';
        // 送れないのは、前の知らせが溜まっているときか、相手がもう居ないとき
        [[maybe_unused]] const ssize_t sent = ::send(fd_, &bell, 1, MSG_NOSIGNAL | MSG_DONTWAIT);
    }
    void close() override {
        events_ = nullptr;
        watching_write_ = false;
        if (std::exchange(shut_, true)) return;
        ::epoll_ctl(epoll_, EPOLL_CTL_DEL, fd_, nullptr);
        ::shutdown(fd_, SHUT_RDWR);
    }
    [[nodiscard]] bool unsent() const override { return false; }
    // 渡した分は相手の受け口に入っているので、閉じても残る
    void leave() override { close(); }
    std::optional<std::uint64_t> hand_over(const SharedRegion& region) override {
        outgoing_fd_ = ::fcntl(static_cast<int>(region.handle()), F_DUPFD_CLOEXEC, 0);
        if (outgoing_fd_ < 0) return std::nullopt;
        return 0;
    }
    std::optional<SharedRegion> take_over(std::uint64_t, std::size_t size) override {
        if (received_.empty()) return std::nullopt;
        const int fd = received_.front();
        received_.erase(received_.begin());
        return SharedRegion::adopt(fd, size);
    }

    void on_ready(std::uint32_t ev) {
        if ((ev & EPOLLOUT) != 0U) {
            if (const auto events = events_; events && events->writable) events->writable();
        }
        if ((ev & (EPOLLIN | EPOLLRDHUP | EPOLLHUP | EPOLLERR)) == 0U) return;
        std::array<char, kReadBuffer> buffer{};
        for (;;) {
            const auto events = events_;
            if (!events) return;
            const ssize_t size = receive(buffer);
            if (size > 0) {
                events->received(std::string_view(buffer.data(), static_cast<std::size_t>(size)));
                if (static_cast<std::size_t>(size) < buffer.size()) return;
                continue;
            }
            if (size < 0 && (errno == EAGAIN || errno == EINTR)) return;
            return fail();
        }
    }

private:
    static constexpr std::size_t kControlBytes = CMSG_SPACE(sizeof(int));

    void fail() {
        const auto events = events_;
        close();
        if (events) events->closed();
    }
    void drop_received() {
        for (const int fd : std::exchange(received_, {})) ::close(fd);
    }
    bool send_with(int fd, std::string_view bytes) const {
        alignas(cmsghdr) std::array<char, kControlBytes> control{};
        // NOLINTNEXTLINE(cppcoreguidelines-pro-type-const-cast): sendmsg は書き換えない (§C2.5)
        iovec part{.iov_base = const_cast<char*>(bytes.data()), .iov_len = bytes.size()};
        msghdr message{};
        message.msg_iov = &part;
        message.msg_iovlen = 1;
        message.msg_control = control.data();
        message.msg_controllen = control.size();
        cmsghdr* header = CMSG_FIRSTHDR(&message);
        header->cmsg_level = SOL_SOCKET;
        header->cmsg_type = SCM_RIGHTS;
        header->cmsg_len = CMSG_LEN(sizeof(int));
        std::memcpy(CMSG_DATA(header), &fd, sizeof(fd));
        return ::sendmsg(fd_, &message, MSG_NOSIGNAL | MSG_DONTWAIT) ==
               static_cast<ssize_t>(bytes.size());
    }
    ssize_t receive(std::span<char> buffer) {
        alignas(cmsghdr) std::array<char, kControlBytes> control{};
        iovec part{.iov_base = buffer.data(), .iov_len = buffer.size()};
        msghdr message{};
        message.msg_iov = &part;
        message.msg_iovlen = 1;
        message.msg_control = control.data();
        message.msg_controllen = control.size();
        const ssize_t size = ::recvmsg(fd_, &message, MSG_DONTWAIT | MSG_CMSG_CLOEXEC);
        if (size <= 0) return size;
        for (cmsghdr* header = CMSG_FIRSTHDR(&message); header != nullptr;
             header = CMSG_NXTHDR(&message, header)) {
            if (header->cmsg_level != SOL_SOCKET || header->cmsg_type != SCM_RIGHTS ||
                header->cmsg_len != CMSG_LEN(sizeof(int)))
                continue;
            int fd = -1;
            std::memcpy(&fd, CMSG_DATA(header), sizeof(fd));
            // 使うのは 1 つだけ。前の物を残さない
            drop_received();
            received_.push_back(fd);
        }
        return size;
    }

    const int fd_;
    const int epoll_;
    const std::uint64_t id_;
    std::shared_ptr<PipeEvents> events_;
    std::vector<int> received_;
    int outgoing_fd_ = -1;
    bool watching_write_ = false;
    bool shut_ = false;
};

class EpollPoller final : public Poller {
public:
    EpollPoller(int epoll, int wake) : epoll_(epoll), wake_(wake) { watch(wake_, kWakeId); }
    EpollPoller(const EpollPoller&) = delete;
    EpollPoller& operator=(const EpollPoller&) = delete;
    ~EpollPoller() override {
        stop_listening();
        ::close(wake_);
        ::close(epoll_);
    }

    bool listen(const std::string& name,
                std::function<void(std::shared_ptr<Pipe>)> accepted) override {
        const std::string path = socket_path(name);
        if (path.empty()) return false;
        // 錠を持つ者だけが待ち受ける。残っている path
        // は、錠が取れれば、落ちた前の待ち受けの物なので消してよい
        lock_ = ::open((path + ".lock").c_str(), O_RDWR | O_CREAT | O_CLOEXEC | O_NOFOLLOW,
                       S_IRUSR | S_IWUSR);
        if (lock_ < 0 || ::flock(lock_, LOCK_EX | LOCK_NB) != 0) return give_up();
        ::unlink(path.c_str());
        listener_ = ::socket(AF_UNIX, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0);
        const auto address = address_of(path);
        if (listener_ < 0 || ::bind(listener_, generic(address), sizeof(address)) != 0 ||
            ::listen(listener_, kBacklog) != 0)
            return give_up();
        path_ = path;
        accepted_ = std::move(accepted);
        return watch(listener_, kListenerId);
    }
    void settle() override {} // 閉じたときに、名前も番号も空いている
    void stop_listening() override {
        if (!path_.empty()) ::unlink(std::exchange(path_, {}).c_str());
        give_up();
        accepted_ = nullptr;
    }
    Dialed dial(const std::string& name) override {
        const std::string path = socket_path(name);
        if (path.empty()) return {.pipe = nullptr, .failure = DialFailure::Failed};
        const int fd = ::socket(AF_UNIX, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0);
        if (fd < 0) return {.pipe = nullptr, .failure = DialFailure::Failed};
        const auto address = address_of(path);
        if (::connect(fd, generic(address), sizeof(address)) != 0) {
            const bool absent = errno == ENOENT || errno == ECONNREFUSED;
            ::close(fd);
            return {.pipe = nullptr, .failure = absent ? DialFailure::Absent : DialFailure::Failed};
        }
        if (!same_user(fd)) {
            ::close(fd);
            return {.pipe = nullptr, .failure = DialFailure::Stranger};
        }
        return {.pipe = adopt(fd), .failure = DialFailure::None};
    }

    void wait(std::optional<std::chrono::milliseconds> timeout) override {
        if (accept_paused_ && (!timeout || *timeout > kAcceptRetry)) timeout = kAcceptRetry;
        std::array<epoll_event, kEventsAtOnce> events{};
        const int limit = timeout ? static_cast<int>(timeout->count()) : -1;
        const int count = ::epoll_wait(epoll_, events.data(), kEventsAtOnce, limit);
        if (std::exchange(accept_paused_, false) && listener_ >= 0) watch(listener_, kListenerId);
        for (const auto& event :
             std::span(events).first(static_cast<std::size_t>(count > 0 ? count : 0))) {
            const std::uint64_t id =
                event.data.u64; // epoll_event は詰めた並びなので、参照を渡さず写す
            if (id == kWakeId) {
                std::uint64_t ignored = 0;
                [[maybe_unused]] const ssize_t size = ::read(wake_, &ignored, sizeof(ignored));
            } else if (id == kListenerId) {
                accept_all();
            } else if (const auto found = pipes_.find(id); found != pipes_.end()) {
                if (const auto pipe = found->second.lock())
                    pipe->on_ready(event.events);
                else
                    pipes_.erase(found);
            }
        }
    }
    void wake() noexcept override {
        const std::uint64_t one = 1;
        [[maybe_unused]] const ssize_t size = ::write(wake_, &one, sizeof(one));
    }

private:
    bool watch(int fd, std::uint64_t id) const {
        epoll_event event{};
        event.events = EPOLLIN;
        event.data.u64 = id;
        return ::epoll_ctl(epoll_, EPOLL_CTL_ADD, fd, &event) == 0;
    }
    bool give_up() {
        if (listener_ >= 0) ::close(std::exchange(listener_, -1));
        if (lock_ >= 0) ::close(std::exchange(lock_, -1));
        return false;
    }
    std::shared_ptr<UnixPipe> adopt(int fd) {
        std::erase_if(pipes_, [](const auto& item) { return item.second.expired(); });
        const auto id = ++last_id_;
        auto pipe = std::make_shared<UnixPipe>(fd, epoll_, id);
        pipes_.emplace(id, pipe);
        return pipe;
    }
    void accept_all() {
        while (listener_ >= 0) {
            const int fd = ::accept4(listener_, nullptr, nullptr, SOCK_NONBLOCK | SOCK_CLOEXEC);
            if (fd < 0) {
                if (errno == EINTR || errno == ECONNABORTED) continue;
                if (errno == EAGAIN) return;
                // 記述子の枯渇などで空回りしないよう、少し外す
                ::epoll_ctl(epoll_, EPOLL_CTL_DEL, listener_, nullptr);
                accept_paused_ = true;
                return;
            }
            if (!same_user(fd)) {
                ::close(fd);
                continue;
            }
            if (const auto accepted = accepted_) accepted(adopt(fd));
        }
    }

    const int epoll_;
    const int wake_;
    int listener_ = -1;
    int lock_ = -1;
    bool accept_paused_ = false;
    std::string path_;
    std::function<void(std::shared_ptr<Pipe>)> accepted_;
    std::map<std::uint64_t, std::weak_ptr<UnixPipe>> pipes_;
    std::uint64_t last_id_ = kListenerId;
};

} // namespace

std::unique_ptr<Poller> Poller::create() {
    const int epoll = ::epoll_create1(EPOLL_CLOEXEC);
    const int wake = ::eventfd(0, EFD_CLOEXEC | EFD_NONBLOCK);
    if (epoll < 0 || wake < 0) {
        if (epoll >= 0) ::close(epoll);
        if (wake >= 0) ::close(wake);
        return nullptr;
    }
    return std::make_unique<EpollPoller>(epoll, wake);
}

} // namespace celeritas::detail
