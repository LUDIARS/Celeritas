// Domain: local-route
#include "pipe.hpp"

#include <windows.h>
// windows.h の後でないと読めない
#include <aclapi.h>
#include <sddl.h>

#include <array>
#include <atomic>
#include <map>
#include <memory>
#include <mutex>
#include <span>
#include <utility>
#include <vector>

namespace celeritas::detail {

namespace {

constexpr DWORD kPipeBuffer = 64 * 1024;
constexpr std::size_t kReadBuffer = 16 * 1024;
constexpr std::size_t kWaitingInstances =
    4; // つなぎに来た相手を待たせないよう、空きを先に作っておく数
constexpr ULONG_PTR kWakeKey = 1;
constexpr ULONG_PTR kIoKey = 2;

struct HandleClose {
    using pointer = HANDLE;
    void operator()(HANDLE handle) const noexcept {
        if (handle != nullptr && handle != INVALID_HANDLE_VALUE) ::CloseHandle(handle);
    }
};
using UniqueHandle = std::unique_ptr<void, HandleClose>;

struct LocalRelease {
    void operator()(void* memory) const noexcept { ::LocalFree(memory); }
};

/** プロセスの利用者 (SID)。TOKEN_USER の中の SID を指すので、buffer ごと持つ。 */
class User {
public:
    static std::optional<User> of_process(HANDLE process) {
        HANDLE raw = nullptr;
        if (!::OpenProcessToken(process, TOKEN_QUERY, &raw)) return std::nullopt;
        const UniqueHandle token(raw);
        DWORD size = 0;
        ::GetTokenInformation(token.get(), TokenUser, nullptr, 0, &size);
        if (size < sizeof(TOKEN_USER)) return std::nullopt;
        User user;
        user.buffer_.resize(size);
        if (!::GetTokenInformation(token.get(), TokenUser, user.buffer_.data(), size, &size))
            return std::nullopt;
        return user;
    }
    static std::optional<User> of_process(DWORD id) {
        const UniqueHandle process(::OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION, FALSE, id));
        return process ? of_process(process.get()) : std::nullopt;
    }
    [[nodiscard]] PSID sid() const {
        TOKEN_USER user{};
        ::CopyMemory(&user, buffer_.data(), sizeof(user));
        return user.User.Sid;
    }
    [[nodiscard]] bool operator==(const User& other) const {
        return ::EqualSid(sid(), other.sid()) != FALSE;
    }

private:
    std::vector<std::byte> buffer_;
};

/** 自分だけがつなげる許可。ネットワーク越しの利用は、同じ利用者でも断る。 */
class OnlyMe {
public:
    static std::optional<OnlyMe> create(const User& me) {
        LPWSTR raw = nullptr;
        if (!::ConvertSidToStringSidW(me.sid(), &raw)) return std::nullopt;
        const std::unique_ptr<wchar_t, LocalRelease> text(raw);
        const std::wstring sid(text.get());
        const std::wstring rule = L"O:" + sid + L"D:P(D;;GA;;;NU)(A;;GA;;;" + sid + L")";
        PSECURITY_DESCRIPTOR descriptor = nullptr;
        if (!::ConvertStringSecurityDescriptorToSecurityDescriptorW(rule.c_str(), SDDL_REVISION_1,
                                                                    &descriptor, nullptr))
            return std::nullopt;
        OnlyMe made;
        made.descriptor_.reset(descriptor);
        return made;
    }
    [[nodiscard]] SECURITY_ATTRIBUTES attributes() const {
        SECURITY_ATTRIBUTES out{};
        out.nLength = sizeof(out);
        out.lpSecurityDescriptor = descriptor_.get();
        return out;
    }

private:
    std::unique_ptr<void, LocalRelease> descriptor_;
};

/** HANDLE の番号は 4 の倍数なので、最下位ビットを印に使える。 */
constexpr std::uint64_t kComeAndTake = 1;

HANDLE handle_of(NativeHandle number) {
    // NOLINTNEXTLINE(cppcoreguidelines-pro-type-reinterpret-cast): 読み替え (§C2.5)
    return reinterpret_cast<HANDLE>(number);
}
NativeHandle number_of(HANDLE handle) {
    // NOLINTNEXTLINE(cppcoreguidelines-pro-type-reinterpret-cast): 読み替え (§C2.5)
    return reinterpret_cast<NativeHandle>(handle);
}
/** 共有メモリの番号を、読み書きだけの許可で別のプロセスへ写す。 */
std::optional<HANDLE> copy_section(HANDLE from, HANDLE section, HANDLE to) {
    HANDLE copy = nullptr;
    if (!::DuplicateHandle(from, section, to, &copy, FILE_MAP_READ | FILE_MAP_WRITE, FALSE, 0))
        return std::nullopt;
    return copy;
}

std::wstring pipe_path(const std::string& name) {
    // name は英数字と - _ . だけなので、1 文字ずつ広げてよい
    return L"\\\\.\\pipe\\celeritas\\" + std::wstring(name.begin(), name.end());
}

/** IOCP に出した 1 つの待ち。完了が届くまで、keep が持ち主を生かす。 */
struct Waiting {
    OVERLAPPED overlapped{};
    std::function<void(bool ok, DWORD size)> done;
    std::shared_ptr<void> keep;
};

class NamedPipe final : public Pipe, public std::enable_shared_from_this<NamedPipe> {
public:
    NamedPipe(UniqueHandle handle, DWORD peer, std::shared_ptr<std::size_t> outstanding)
        : handle_(std::move(handle)),
          written_(::CreateEventW(nullptr, TRUE, FALSE, nullptr)),
          peer_(peer),
          outstanding_(std::move(outstanding)) {}
    ~NamedPipe() override { settle_bell(); }

    void listen(PipeEvents events) override {
        const bool first = !events_;
        events_ = std::make_shared<PipeEvents>(std::move(events));
        if (first) read();
    }
    bool write(std::string_view bytes) override {
        OVERLAPPED overlapped = quiet();
        DWORD size = 0;
        if (::WriteFile(handle_.get(), bytes.data(), static_cast<DWORD>(bytes.size()), &size,
                        &overlapped))
            return size == bytes.size();
        if (::GetLastError() != ERROR_IO_PENDING) return false;
        // 管に入りきらない。待たずにあきらめるが、取り消しが済むまでは overlapped を手放せない
        ::CancelIoEx(handle_.get(), &overlapped);
        return ::GetOverlappedResult(handle_.get(), &overlapped, &size, TRUE) &&
               size == bytes.size();
    }
    PipeWriteResult write_some(std::string_view bytes) override {
        if (bytes.empty()) return {};
        if (shut_ || !handle_) return {.written = 0, .would_block = false, .failed = true};
        if (writing_) return {.written = 0, .would_block = true, .failed = false};
        const std::size_t chunk = std::min<std::size_t>(bytes.size(), kPipeBuffer);
        write_buf_.assign(bytes.data(), chunk);
        write_waiting_.overlapped = OVERLAPPED{};
        write_waiting_.done = [this](bool ok, DWORD size) { on_write(ok, size); };
        write_waiting_.keep = shared_from_this();
        writing_ = true;
        ++*outstanding_;
        if (::WriteFile(handle_.get(), write_buf_.data(), static_cast<DWORD>(write_buf_.size()),
                        nullptr, &write_waiting_.overlapped) ||
            ::GetLastError() == ERROR_IO_PENDING) {
            return {.written = chunk, .would_block = chunk < bytes.size(), .failed = false};
        }
        writing_ = false;
        --*outstanding_;
        const auto keep = std::exchange(write_waiting_.keep, nullptr);
        return {.written = 0, .would_block = false, .failed = true};
    }
    void watch_writable(bool) override {}
    void ring_bell() noexcept override {
        const std::lock_guard lock(bell_mutex_);
        if (!handle_) return;
        // 前の 1 バイトがまだ入っていないなら、相手はそれで起きる
        if (bell_pending_ && !HasOverlappedIoCompleted(&bell_)) return;
        bell_ = quiet();
        DWORD size = 0;
        bell_pending_ = !::WriteFile(handle_.get(), &kBell, 1, &size, &bell_) &&
                        ::GetLastError() == ERROR_IO_PENDING;
    }
    void close() override { end(true); }
    [[nodiscard]] bool unsent() const override { return writing_; }
    void leave() override { end(false); }
    /** 相手のプロセスへ写す。相手の権限が上で開けないときは、自分の番号を伝えて取りに来てもらう。
     */
    std::optional<std::uint64_t> hand_over(const SharedRegion& region) override {
        const auto mine = region.handle();
        const UniqueHandle process(::OpenProcess(PROCESS_DUP_HANDLE, FALSE, peer_));
        if (!process) return static_cast<std::uint64_t>(mine) | kComeAndTake;
        const auto theirs = copy_section(::GetCurrentProcess(), handle_of(mine), process.get());
        if (!theirs) return std::nullopt;
        return static_cast<std::uint64_t>(number_of(*theirs));
    }
    std::optional<SharedRegion> take_over(std::uint64_t token, std::size_t size) override {
        const auto number = static_cast<NativeHandle>(token & ~kComeAndTake);
        if ((token & kComeAndTake) == 0) return SharedRegion::adopt(number, size);
        const UniqueHandle process(::OpenProcess(PROCESS_DUP_HANDLE, FALSE, peer_));
        if (!process) return std::nullopt;
        const auto copy = copy_section(process.get(), handle_of(number), ::GetCurrentProcess());
        if (!copy) return std::nullopt;
        return SharedRegion::adopt(number_of(*copy), size);
    }

    [[nodiscard]] HANDLE handle() const { return handle_.get(); }

private:
    static constexpr char kBell = '!';

    /** 相手の読み取り・書き込みを終わらせる。待っている完了が、最後の参照を放す。 */
    void end(bool drop_unread) {
        events_ = nullptr;
        if (std::exchange(shut_, true)) return;
        ::CancelIoEx(handle_.get(), nullptr);
        settle_bell();
        const std::lock_guard lock(bell_mutex_);
        // これを呼ぶと、相手がまだ読んでいない分も捨てられる。番号を閉じるだけなら、読み終わるまで残る
        if (drop_unread) ::DisconnectNamedPipe(handle_.get());
        if (!reading_ && !writing_) handle_.reset();
    }

    /** 完了を IOCP に積まない書き込み。最下位ビットを立てた event を使う (Windows の決まり)。 */
    [[nodiscard]] OVERLAPPED quiet() const {
        OVERLAPPED out{};
        // NOLINTNEXTLINE(cppcoreguidelines-pro-type-reinterpret-cast): 読み替え (§C2.5)
        out.hEvent = reinterpret_cast<HANDLE>(reinterpret_cast<ULONG_PTR>(written_.get()) | 1U);
        return out;
    }
    void settle_bell() {
        const std::lock_guard lock(bell_mutex_);
        if (!std::exchange(bell_pending_, false) || !handle_) return;
        DWORD ignored = 0;
        ::CancelIoEx(handle_.get(), &bell_);
        ::GetOverlappedResult(handle_.get(), &bell_, &ignored, TRUE);
    }
    void read() {
        if (shut_) return;
        waiting_.overlapped = OVERLAPPED{};
        waiting_.done = [this](bool ok, DWORD size) { on_read(ok, size); };
        waiting_.keep = shared_from_this();
        reading_ = true;
        ++*outstanding_;
        // すぐ読めたときも、完了は IOCP に積まれる
        if (::ReadFile(handle_.get(), buffer_.data(), static_cast<DWORD>(buffer_.size()), nullptr,
                       &waiting_.overlapped))
            return;
        if (::GetLastError() == ERROR_IO_PENDING) return;
        reading_ = false;
        --*outstanding_;
        const auto keep = std::exchange(waiting_.keep, nullptr);
        fail();
    }
    void on_read(bool ok, DWORD size) {
        reading_ = false;
        if (shut_) {
            const std::lock_guard lock(bell_mutex_);
            if (!writing_) handle_.reset();
            return;
        }
        if (!ok || size == 0) return fail();
        if (const auto events = events_) events->received(std::string_view(buffer_.data(), size));
        read();
    }
    void on_write(bool ok, DWORD size) {
        writing_ = false;
        if (shut_) {
            const std::lock_guard lock(bell_mutex_);
            if (!reading_) handle_.reset();
            return;
        }
        if (!ok || size != write_buf_.size()) return fail();
        if (const auto events = events_; events && events->writable) events->writable();
    }
    void fail() {
        const auto events = events_;
        close();
        if (events) events->closed();
    }

    UniqueHandle handle_;
    const UniqueHandle written_;
    const DWORD peer_;
    const std::shared_ptr<std::size_t> outstanding_;
    std::shared_ptr<PipeEvents> events_;
    Waiting waiting_;
    Waiting write_waiting_;
    std::string write_buf_;
    std::array<char, kReadBuffer> buffer_{};
    std::mutex bell_mutex_; // bell_ と、閉じることとの競合を守る
    OVERLAPPED bell_{};
    bool bell_pending_ = false;
    bool reading_ = false;
    bool writing_ = false;
    bool shut_ = false;
};

class PipePoller final : public Poller {
public:
    PipePoller(UniqueHandle port, User me, OnlyMe only_me)
        : port_(std::move(port)), me_(std::move(me)), only_me_(std::move(only_me)) {}
    ~PipePoller() override {
        stop_listening();
        settle();
    }

    bool listen(const std::string& name,
                std::function<void(std::shared_ptr<Pipe>)> accepted) override {
        path_ = pipe_path(name);
        accepted_ = std::move(accepted);
        listening_ = true;
        // 最初の 1 つは、ほかの誰も同じ名前で待ち受けていないときだけ作れる
        if (!offer(FILE_FLAG_FIRST_PIPE_INSTANCE)) {
            stop_listening();
            return false;
        }
        while (offers_.size() < kWaitingInstances && offer(0)) {}
        return true;
    }
    void stop_listening() override {
        listening_ = false;
        for (const auto& [number, one] : offers_)
            ::CancelIoEx(one->pipe.get(), &one->waiting.overlapped);
        accepted_ = nullptr;
    }
    /** 取り消した待ちの完了が全部届くまで、OVERLAPPED も管の番号も手放せない。番号が 1
     * つでも残ると、 同じ名前では待ち受けられない。 */
    void settle() override {
        while (*outstanding_ > 0) wait(std::chrono::milliseconds(100));
    }
    Dialed dial(const std::string& name) override {
        const auto path = pipe_path(name);
        // 相手が悪い物でも、こちらの権限を使わせない (身元を見せるだけ)
        constexpr DWORD kFlags =
            FILE_FLAG_OVERLAPPED | SECURITY_SQOS_PRESENT | SECURITY_IDENTIFICATION;
        UniqueHandle pipe;
        for (int attempt = 0; attempt < 3; ++attempt) {
            pipe.reset(::CreateFileW(path.c_str(), GENERIC_READ | GENERIC_WRITE, 0, nullptr,
                                     OPEN_EXISTING, kFlags, nullptr));
            if (pipe.get() != INVALID_HANDLE_VALUE) break;
            const DWORD error = ::GetLastError();
            if (error == ERROR_FILE_NOT_FOUND || error == ERROR_PATH_NOT_FOUND)
                return {.pipe = nullptr, .failure = DialFailure::Absent};
            if (error == ERROR_ACCESS_DENIED)
                return {.pipe = nullptr, .failure = DialFailure::Stranger};
            if (error != ERROR_PIPE_BUSY) return {.pipe = nullptr, .failure = DialFailure::Failed};
            // 空きは相手がすぐ足す。長くは待たない
            ::WaitNamedPipeW(path.c_str(), 20);
        }
        if (pipe.get() == INVALID_HANDLE_VALUE)
            return {.pipe = nullptr, .failure = DialFailure::Failed};
        ULONG server = 0;
        if (!owned_by_me(pipe.get()) || !::GetNamedPipeServerProcessId(pipe.get(), &server) ||
            User::of_process(server) != me_) {
            return {.pipe = nullptr, .failure = DialFailure::Stranger};
        }
        auto made = adopt(std::move(pipe), server);
        return {.pipe = made, .failure = made ? DialFailure::None : DialFailure::Failed};
    }

    void wait(std::optional<std::chrono::milliseconds> timeout) override {
        std::array<OVERLAPPED_ENTRY, 64> entries{};
        ULONG count = 0;
        const DWORD limit = timeout ? static_cast<DWORD>(timeout->count()) : INFINITE;
        if (!::GetQueuedCompletionStatusEx(port_.get(), entries.data(),
                                           static_cast<ULONG>(entries.size()), &count, limit,
                                           FALSE))
            return;
        for (const auto& entry : std::span(entries).first(count)) {
            if (entry.lpCompletionKey != kIoKey || entry.lpOverlapped == nullptr) continue;
            // NOLINTNEXTLINE(cppcoreguidelines-pro-type-reinterpret-cast): 読み替え (§C2.5)
            auto* waiting = reinterpret_cast<Waiting*>(entry.lpOverlapped);
            const auto keep = std::exchange(waiting->keep, nullptr);
            const auto done = std::exchange(waiting->done, nullptr);
            --*outstanding_;
            // Internal は、完了した I/O の NTSTATUS
            if (done) done(entry.lpOverlapped->Internal == 0, entry.dwNumberOfBytesTransferred);
        }
    }
    void wake() noexcept override {
        ::PostQueuedCompletionStatus(port_.get(), 0, kWakeKey, nullptr);
    }

private:
    /** つなぎに来る相手を待つ 1 つ。 */
    struct Offer {
        Waiting waiting;
        UniqueHandle pipe;
    };

    bool offer(DWORD extra) {
        auto attributes = only_me_.attributes();
        auto one = std::make_shared<Offer>();
        one->pipe.reset(::CreateNamedPipeW(
            path_.c_str(), PIPE_ACCESS_DUPLEX | FILE_FLAG_OVERLAPPED | extra,
            PIPE_TYPE_BYTE | PIPE_READMODE_BYTE | PIPE_WAIT | PIPE_REJECT_REMOTE_CLIENTS,
            PIPE_UNLIMITED_INSTANCES, kPipeBuffer, kPipeBuffer, 0, &attributes));
        if (one->pipe.get() == INVALID_HANDLE_VALUE) return false;
        if (::CreateIoCompletionPort(one->pipe.get(), port_.get(), kIoKey, 0) == nullptr)
            return false;
        const auto number = ++last_offer_;
        one->waiting.done = [this, number](bool ok, DWORD) { on_connected(number, ok); };
        one->waiting.keep = one;
        offers_.emplace(number, one);
        ++*outstanding_;
        if (::ConnectNamedPipe(one->pipe.get(), &one->waiting.overlapped)) return true;
        const DWORD error = ::GetLastError();
        if (error == ERROR_IO_PENDING) return true;
        // 作ってから待つまでの間に、もうつながった
        one->waiting.overlapped.Internal = 0;
        if (error == ERROR_PIPE_CONNECTED &&
            ::PostQueuedCompletionStatus(port_.get(), 0, kIoKey, &one->waiting.overlapped))
            return true;
        --*outstanding_;
        offers_.erase(number);
        one->waiting.keep = nullptr;
        return false;
    }
    void on_connected(std::uint64_t number, bool ok) {
        const auto found = offers_.find(number);
        if (found == offers_.end()) return;
        const auto one = found->second;
        offers_.erase(found);
        if (!listening_) return;
        while (offers_.size() < kWaitingInstances && offer(0)) {}
        if (!ok) return;
        ULONG client = 0;
        if (!::GetNamedPipeClientProcessId(one->pipe.get(), &client) ||
            User::of_process(client) != me_)
            return;
        auto pipe = std::make_shared<NamedPipe>(std::move(one->pipe), client, outstanding_);
        if (const auto accepted = accepted_) accepted(pipe);
    }
    std::shared_ptr<NamedPipe> adopt(UniqueHandle pipe, DWORD peer) {
        if (::CreateIoCompletionPort(pipe.get(), port_.get(), kIoKey, 0) == nullptr) return nullptr;
        return std::make_shared<NamedPipe>(std::move(pipe), peer, outstanding_);
    }
    [[nodiscard]] bool owned_by_me(HANDLE pipe) const {
        PSID owner = nullptr;
        PSECURITY_DESCRIPTOR raw = nullptr;
        if (::GetSecurityInfo(pipe, SE_KERNEL_OBJECT, OWNER_SECURITY_INFORMATION, &owner, nullptr,
                              nullptr, nullptr, &raw) != ERROR_SUCCESS)
            return false;
        const std::unique_ptr<void, LocalRelease> descriptor(raw);
        return owner != nullptr && ::EqualSid(owner, me_.sid()) != FALSE;
    }

    const UniqueHandle port_;
    const User me_;
    const OnlyMe only_me_;
    std::wstring path_;
    std::function<void(std::shared_ptr<Pipe>)> accepted_;
    std::map<std::uint64_t, std::shared_ptr<Offer>> offers_;
    std::uint64_t last_offer_ = 0;
    const std::shared_ptr<std::size_t> outstanding_ =
        std::make_shared<std::size_t>(0); // 完了がまだ届いていない I/O の数
    bool listening_ = false;
};

} // namespace

std::unique_ptr<Poller> Poller::create() {
    UniqueHandle port(::CreateIoCompletionPort(INVALID_HANDLE_VALUE, nullptr, 0, 1));
    auto me = User::of_process(::GetCurrentProcess());
    if (!port || !me) return nullptr;
    auto only_me = OnlyMe::create(*me);
    if (!only_me) return nullptr;
    return std::make_unique<PipePoller>(std::move(port), std::move(*me), std::move(*only_me));
}

} // namespace celeritas::detail
