// Domain: verification
#include "child.hpp"

#include <sys/wait.h>
#include <unistd.h>

#include <array>
#include <csignal>
#include <stdexcept>

namespace celeritas::test {

struct Child::Impl {
    pid_t pid = -1;
};

Child::Child(const std::string& argument) : impl_(std::make_unique<Impl>()) {
    std::string program = "/proc/self/exe";
    std::string copy = argument;
    const std::array<char*, 3> raw{program.data(), copy.data(), nullptr};
    impl_->pid = fork();
    if (impl_->pid < 0) throw std::runtime_error("fork");
    if (impl_->pid == 0) {
        execv(program.c_str(), raw.data());
        _exit(127);
    }
}
Child::~Child() { kill(); }
void Child::kill() {
    if (impl_->pid <= 0) return;
    ::kill(impl_->pid, SIGKILL);
    waitpid(impl_->pid, nullptr, 0);
    impl_->pid = -1;
}

} // namespace celeritas::test
