// Domain: verification
// Windows の方式。名前付きパイプ・AF_UNIX・TCP はどれも IOCP で回し、同じ条件にする
#include "endpoint.hpp"
#include "shared_ring.hpp"
#include "tls_stream.hpp"

#include <winsock2.h>
#include <ws2tcpip.h>
#include <afunix.h>
#include <windows.h>

#include <algorithm>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <fstream>

namespace bench {

void fail(std::string_view what) {
    std::fprintf(stderr, "failed: %s (error %lu)\n", std::string(what).c_str(), GetLastError());
    std::exit(1);
}

double process_cpu_ms() {
    FILETIME created{};
    FILETIME exited{};
    FILETIME kernel{};
    FILETIME user{};
    GetProcessTimes(GetCurrentProcess(), &created, &exited, &kernel, &user);
    const auto ms = [](const FILETIME& t) {
        return static_cast<double>((static_cast<std::uint64_t>(t.dwHighDateTime) << 32) |
                                   t.dwLowDateTime) /
               10000.0;
    };
    return ms(kernel) + ms(user);
}

void relax() { YieldProcessor(); }

namespace {

std::string temp_path(const std::string& name) {
    char directory[MAX_PATH];
    const DWORD size = GetTempPathA(MAX_PATH, directory);
    return std::string(directory, size) + name;
}

// NOLINTNEXTLINE(cppcoreguidelines-pro-type-reinterpret-cast): 読み替え (§C2.5)
HANDLE as_handle(SOCKET fd) { return reinterpret_cast<HANDLE>(fd); }

std::vector<HANDLE> connect_sockets(const Setup& setup, bool tcp) {
    WSADATA data;
    WSAStartup(MAKEWORD(2, 2), &data);
    const int family = tcp ? AF_INET : AF_UNIX;
    sockaddr_in in{};
    sockaddr_un un{};
    un.sun_family = AF_UNIX;
    const std::string path = temp_path(setup.name + ".sock");
    std::memcpy(un.sun_path, path.c_str(), path.size() + 1);
    in.sin_family = AF_INET;
    in.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    const std::string port_file = temp_path(setup.name + ".port");
    const auto address = [&]() -> sockaddr* {
        // NOLINTNEXTLINE(cppcoreguidelines-pro-type-reinterpret-cast): 読み替え (§C2.5)
        return tcp ? reinterpret_cast<sockaddr*>(&in) : reinterpret_cast<sockaddr*>(&un);
    };
    const int size = tcp ? sizeof(in) : sizeof(un);
    const auto open = [&] {
        return WSASocketW(family, SOCK_STREAM, 0, nullptr, 0, WSA_FLAG_OVERLAPPED);
    };

    std::vector<SOCKET> fds;
    if (setup.server) {
        const SOCKET listener = open();
        if (!tcp) DeleteFileA(path.c_str());
        if (bind(listener, address(), size) != 0 || listen(listener, SOMAXCONN) != 0) fail("bind");
        if (tcp) {
            int length = sizeof(in);
            getsockname(listener, address(), &length);
            std::ofstream(port_file + ".tmp") << ntohs(in.sin_port);
            MoveFileA((port_file + ".tmp").c_str(), port_file.c_str());
        }
        for (std::size_t i = 0; i < setup.channels; ++i) {
            const SOCKET fd = accept(listener, nullptr, nullptr);
            if (fd == INVALID_SOCKET) fail("accept");
            fds.push_back(fd);
        }
        closesocket(listener);
        DeleteFileA(tcp ? port_file.c_str() : path.c_str());
    } else {
        for (std::size_t i = 0; i < setup.channels; ++i) {
            SOCKET fd = INVALID_SOCKET;
            for (int attempt = 0; attempt < 2000; ++attempt) {
                if (tcp && in.sin_port == 0) {
                    int port = 0;
                    std::ifstream(port_file) >> port;
                    in.sin_port = htons(static_cast<std::uint16_t>(port));
                }
                fd = open();
                if (connect(fd, address(), size) == 0) break;
                closesocket(fd);
                fd = INVALID_SOCKET;
                Sleep(5);
            }
            if (fd == INVALID_SOCKET) fail("connect");
            fds.push_back(fd);
        }
    }
    std::vector<HANDLE> handles;
    for (const SOCKET fd : fds) {
        const BOOL on = TRUE;
        if (tcp)
            // NOLINTNEXTLINE(cppcoreguidelines-pro-type-reinterpret-cast): 読み替え (§C2.5)
            setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, reinterpret_cast<const char*>(&on),
                       sizeof(on));
        handles.push_back(as_handle(fd));
    }
    return handles;
}

std::vector<HANDLE> connect_pipes(const Setup& setup, DWORD buffer) {
    const std::string path = "\\\\.\\pipe\\" + setup.name;
    std::vector<HANDLE> pipes;
    for (std::size_t i = 0; i < setup.channels; ++i) {
        if (setup.server) {
            const HANDLE pipe =
                CreateNamedPipeA(path.c_str(), PIPE_ACCESS_DUPLEX | FILE_FLAG_OVERLAPPED,
                                 PIPE_TYPE_BYTE | PIPE_READMODE_BYTE | PIPE_REJECT_REMOTE_CLIENTS,
                                 PIPE_UNLIMITED_INSTANCES, buffer, buffer, 0, nullptr);
            if (pipe == INVALID_HANDLE_VALUE) fail("CreateNamedPipe");
            OVERLAPPED overlapped{};
            overlapped.hEvent = CreateEventA(nullptr, TRUE, FALSE, nullptr);
            DWORD ignored = 0;
            if (!ConnectNamedPipe(pipe, &overlapped) && GetLastError() == ERROR_IO_PENDING)
                GetOverlappedResult(pipe, &overlapped, &ignored, TRUE);
            CloseHandle(overlapped.hEvent);
            pipes.push_back(pipe);
            continue;
        }
        HANDLE pipe = INVALID_HANDLE_VALUE;
        for (int attempt = 0; attempt < 20000 && pipe == INVALID_HANDLE_VALUE; ++attempt) {
            pipe = CreateFileA(
                path.c_str(), GENERIC_READ | GENERIC_WRITE, 0, nullptr, OPEN_EXISTING,
                FILE_FLAG_OVERLAPPED | SECURITY_SQOS_PRESENT | SECURITY_IDENTIFICATION, nullptr);
            if (pipe == INVALID_HANDLE_VALUE) Sleep(1);
        }
        if (pipe == INVALID_HANDLE_VALUE) fail("connect pipe");
        pipes.push_back(pipe);
    }
    return pipes;
}

// 1 つの IOCP で、全接続の読み取りを出しっぱなしにする
class Overlapped {
public:
    Overlapped(std::vector<HANDLE> handles, std::size_t buffer)
        : handles_(std::move(handles)),
          slots_(handles_.size()),
          written_(CreateEventA(nullptr, TRUE, FALSE, nullptr)) {
        port_ = CreateIoCompletionPort(INVALID_HANDLE_VALUE, nullptr, 0, 1);
        for (std::size_t i = 0; i < handles_.size(); ++i) {
            slots_[i].buffer.resize(buffer);
            if (CreateIoCompletionPort(handles_[i], port_, i, 0) == nullptr)
                fail("CreateIoCompletionPort");
            SetFileCompletionNotificationModes(
                handles_[i], FILE_SKIP_COMPLETION_PORT_ON_SUCCESS | FILE_SKIP_SET_EVENT_ON_HANDLE);
        }
    }
    ~Overlapped() {
        for (const HANDLE handle : handles_) CloseHandle(handle);
    }
    Overlapped(const Overlapped&) = delete;
    Overlapped& operator=(const Overlapped&) = delete;

    void write(std::size_t channel, const char* data, std::size_t size) {
        while (size > 0) {
            OVERLAPPED overlapped{};
            // 最下位ビットを立てると、完了が IOCP に積まれない
            // NOLINTNEXTLINE(cppcoreguidelines-pro-type-reinterpret-cast): 読み替え (§C2.5)
            overlapped.hEvent = reinterpret_cast<HANDLE>(reinterpret_cast<ULONG_PTR>(written_) | 1);
            DWORD count = 0;
            if (!WriteFile(handles_[channel], data, static_cast<DWORD>(size), &count,
                           &overlapped)) {
                if (GetLastError() != ERROR_IO_PENDING ||
                    !GetOverlappedResult(handles_[channel], &overlapped, &count, TRUE)) {
                    slots_[channel].closed = true;
                    return;
                }
            }
            data += count;
            size -= count;
        }
    }
    // 届いた分があれば渡し、使い切ったら次の読み取りを出す
    std::size_t take(std::size_t channel, char* out, std::size_t capacity) {
        Slot& slot = slots_[channel];
        if (slot.available == 0 && !slot.pending && !slot.closed) post(channel);
        if (slot.available == 0) return 0;
        const std::size_t count = std::min(capacity, slot.available);
        std::memcpy(out, slot.buffer.data() + slot.offset, count);
        slot.offset += count;
        slot.available -= count;
        return count;
    }
    void arm_all() {
        for (std::size_t i = 0; i < slots_.size(); ++i) {
            if (!slots_[i].pending && slots_[i].available == 0 && !slots_[i].closed) post(i);
        }
    }
    bool has(std::size_t channel) const {
        return slots_[channel].available > 0 || slots_[channel].closed;
    }
    bool closed(std::size_t channel) const {
        return slots_[channel].closed && slots_[channel].available == 0;
    }
    void sleep() {
        OVERLAPPED_ENTRY entries[256];
        ULONG count = 0;
        if (!GetQueuedCompletionStatusEx(port_, entries, 256, &count, INFINITE, FALSE))
            fail("GetQueuedCompletionStatusEx");
        for (ULONG i = 0; i < count; ++i) {
            const auto channel = static_cast<std::size_t>(entries[i].lpCompletionKey);
            Slot& slot = slots_[channel];
            slot.pending = false;
            DWORD size = 0;
            if (!GetOverlappedResult(handles_[channel], &slot.overlapped, &size, FALSE) ||
                size == 0)
                slot.closed = true;
            else
                arrived(slot, size);
        }
    }

private:
    struct Slot {
        OVERLAPPED overlapped{};
        std::vector<char> buffer;
        std::size_t offset = 0;
        std::size_t available = 0;
        bool pending = false;
        bool closed = false;
    };
    static void arrived(Slot& slot, std::size_t size) {
        slot.offset = 0;
        slot.available = size;
    }
    void post(std::size_t channel) {
        Slot& slot = slots_[channel];
        slot.overlapped = OVERLAPPED{};
        DWORD count = 0;
        if (ReadFile(handles_[channel], slot.buffer.data(), static_cast<DWORD>(slot.buffer.size()),
                     &count, &slot.overlapped)) {
            if (count == 0)
                slot.closed = true;
            else
                arrived(slot, count);
        } else if (GetLastError() == ERROR_IO_PENDING) {
            slot.pending = true;
        } else {
            slot.closed = true;
        }
    }

    std::vector<HANDLE> handles_;
    std::vector<Slot> slots_;
    HANDLE written_;
    HANDLE port_ = nullptr;
};

class OverlappedEndpoint final : public Endpoint {
public:
    OverlappedEndpoint(std::vector<HANDLE> handles, std::size_t channels)
        : io_(std::move(handles), 64 * 1024), channels_(channels) {}
    void send(std::size_t channel, const char* data, std::size_t size) override {
        io_.write(channel, data, size);
    }
    std::size_t receive(std::size_t channel, char* out, std::size_t capacity) override {
        return io_.take(channel, out, capacity);
    }
    void wait(std::vector<std::size_t>& ready) override {
        ready.clear();
        io_.arm_all();
        for (;;) {
            for (std::size_t i = 0; i < channels_; ++i) {
                if (io_.has(i)) ready.push_back(i);
            }
            if (!ready.empty()) return;
            io_.sleep();
        }
    }
    bool closed(std::size_t channel) const override { return io_.closed(channel); }

private:
    Overlapped io_;
    std::size_t channels_;
};

// 眠った相手をパイプの 1 バイトで起こす。切れたことも同じパイプで分かる
class PipeBell final : public Bell {
public:
    explicit PipeBell(std::vector<HANDLE> pipes)
        : count_(pipes.size()), io_(std::move(pipes), 64) {}
    void ring(std::size_t channel) override { io_.write(channel, "!", 1); }
    void sleep() override {
        io_.arm_all();
        for (;;) {
            bool rung = false;
            for (std::size_t i = 0; i < count_; ++i) {
                char drain[64];
                if (io_.take(i, drain, sizeof(drain)) > 0 || io_.closed(i)) rung = true;
            }
            if (rung) return;
            io_.sleep();
        }
    }
    bool closed(std::size_t channel) const override { return io_.closed(channel); }
    bool detects_death() const override { return true; }

private:
    std::size_t count_;
    Overlapped io_;
};

// 片側に 1 つの自動リセットのイベント。相手が落ちても分からない
class EventBell final : public Bell {
public:
    EventBell(const std::string& name, bool server)
        : mine_(CreateEventA(nullptr, FALSE, FALSE,
                             ("Local\\" + name + (server ? "-s" : "-c")).c_str())),
          theirs_(CreateEventA(nullptr, FALSE, FALSE,
                               ("Local\\" + name + (server ? "-c" : "-s")).c_str())) {}
    ~EventBell() override {
        CloseHandle(mine_);
        CloseHandle(theirs_);
    }
    void ring(std::size_t) override { SetEvent(theirs_); }
    void sleep() override { WaitForSingleObject(mine_, INFINITE); }
    bool closed(std::size_t) const override { return false; }
    bool detects_death() const override { return false; }

private:
    HANDLE mine_;
    HANDLE theirs_;
};

Segment* map_segment(const std::string& name) {
    const HANDLE mapping = CreateFileMappingA(INVALID_HANDLE_VALUE, nullptr, PAGE_READWRITE, 0,
                                              sizeof(Segment), ("Local\\" + name).c_str());
    if (mapping == nullptr) fail("CreateFileMapping");
    void* at = MapViewOfFile(mapping, FILE_MAP_ALL_ACCESS, 0, 0, sizeof(Segment));
    if (at == nullptr) fail("MapViewOfFile");
    return static_cast<Segment*>(at);
}

std::unique_ptr<Endpoint> open_ring(const Setup& setup, bool bell_pipe, int spin_us) {
    std::vector<Segment*> segments;
    for (std::size_t i = 0; i < setup.channels; ++i)
        segments.push_back(map_segment(setup.name + "-" + std::to_string(i)));
    std::unique_ptr<Bell> bell;
    if (bell_pipe)
        bell = std::make_unique<PipeBell>(connect_pipes(setup, 64));
    else
        bell = std::make_unique<EventBell>(setup.name + "-bell", setup.server);
    return std::make_unique<SharedRingEndpoint>(std::move(segments), std::move(bell), setup.server,
                                                spin_us);
}

} // namespace

std::vector<std::string> method_names() {
    return {"tcp-tls13",
            "tcp",
            "unix",
            "pipe",
            "ring-event",
            "ring-pipebell",
            "ring-pipebell-spin20",
            "ring-pipebell-spin50"};
}

std::unique_ptr<Endpoint> open_endpoint(const Setup& setup) {
    const std::string& method = setup.method;
    const auto stream = [&](std::vector<HANDLE> handles) {
        return std::make_unique<OverlappedEndpoint>(std::move(handles), setup.channels);
    };
    if (method == "tcp") return stream(connect_sockets(setup, true));
    if (method == "tcp-tls13") return wrap_tls(stream(connect_sockets(setup, true)), setup);
    if (method == "unix") return stream(connect_sockets(setup, false));
    if (method == "pipe") return stream(connect_pipes(setup, 64 * 1024));
    if (method == "ring-event") return open_ring(setup, false, 0);
    if (method == "ring-pipebell") return open_ring(setup, true, 0);
    if (method == "ring-pipebell-spin20") return open_ring(setup, true, 20);
    if (method == "ring-pipebell-spin50") return open_ring(setup, true, 50);
    fail("unknown method");
}

} // namespace bench
