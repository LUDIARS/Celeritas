// Domain: verification
#include "process.hpp"

#include "endpoint.hpp"

#include <chrono>
#include <thread>

#if defined(_WIN32)
#include <windows.h>
#else
#include <sys/wait.h>
#include <unistd.h>

#include <signal.h>
#endif

namespace bench {

void sleep_ms(int ms) { std::this_thread::sleep_for(std::chrono::milliseconds(ms)); }

#if defined(_WIN32)

struct Child::Impl {
    PROCESS_INFORMATION info{};
};

unsigned process_number() { return GetCurrentProcessId(); }

Child::Child(const std::vector<std::string>& arguments) : impl_(std::make_unique<Impl>()) {
    char path[MAX_PATH];
    GetModuleFileNameA(nullptr, path, MAX_PATH);
    std::string line = "\"" + std::string(path) + "\"";
    for (const std::string& argument : arguments) line += " " + argument;
    STARTUPINFOA startup{};
    startup.cb = sizeof(startup);
    if (!CreateProcessA(nullptr, line.data(), nullptr, nullptr, FALSE, 0, nullptr, nullptr,
                        &startup, &impl_->info))
        fail("CreateProcess");
}
Child::~Child() {
    join();
    CloseHandle(impl_->info.hThread);
    CloseHandle(impl_->info.hProcess);
}
void Child::kill() { TerminateProcess(impl_->info.hProcess, 1); }
void Child::join() { WaitForSingleObject(impl_->info.hProcess, INFINITE); }

#else

struct Child::Impl {
    pid_t pid = -1;
};

unsigned process_number() { return static_cast<unsigned>(getpid()); }

Child::Child(const std::vector<std::string>& arguments) : impl_(std::make_unique<Impl>()) {
    std::vector<std::string> copy{"/proc/self/exe"};
    copy.insert(copy.end(), arguments.begin(), arguments.end());
    std::vector<char*> raw;
    for (std::string& argument : copy) raw.push_back(argument.data());
    raw.push_back(nullptr);
    impl_->pid = fork();
    if (impl_->pid == 0) {
        execv("/proc/self/exe", raw.data());
        _exit(127);
    }
}
Child::~Child() { join(); }
void Child::kill() { ::kill(impl_->pid, SIGKILL); }
void Child::join() {
    if (impl_->pid > 0) waitpid(impl_->pid, nullptr, 0);
    impl_->pid = -1;
}

#endif

} // namespace bench
