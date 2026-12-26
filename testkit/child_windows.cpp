// Domain: verification
#include "child.hpp"

#include <windows.h>

#include <array>
#include <stdexcept>

namespace celeritas::test {

struct Child::Impl {
    PROCESS_INFORMATION info{};
};

Child::Child(const std::string& argument) : impl_(std::make_unique<Impl>()) {
    std::array<char, MAX_PATH> path{};
    GetModuleFileNameA(nullptr, path.data(), MAX_PATH);
    std::string line = "\"" + std::string(path.data()) + "\" " + argument;
    STARTUPINFOA startup{};
    startup.cb = sizeof(startup);
    if (!CreateProcessA(nullptr, line.data(), nullptr, nullptr, FALSE, 0, nullptr, nullptr,
                        &startup, &impl_->info))
        throw std::runtime_error("CreateProcess");
}
Child::~Child() {
    kill();
    CloseHandle(impl_->info.hThread);
    CloseHandle(impl_->info.hProcess);
}
void Child::kill() {
    TerminateProcess(impl_->info.hProcess, 1);
    WaitForSingleObject(impl_->info.hProcess, INFINITE);
}

} // namespace celeritas::test
