// Domain: verification
#include "check.hpp"

#include <chrono>
#include <exception>
#include <iostream>

namespace celeritas::test {
std::vector<Case>& cases() {
    static std::vector<Case> all;
    return all;
}
std::map<std::string, void (*)(const std::string&)>& roles() {
    static std::map<std::string, void (*)(const std::string&)> all;
    return all;
}
} // namespace celeritas::test

int main(int argc, char** argv) {
    const std::string wanted = argc > 1 ? argv[1] : "";
    // 「@役:引数」なら、子のプロセスとして動く
    if (wanted.starts_with('@')) {
        const auto colon = wanted.find(':');
        celeritas::test::roles().at(wanted.substr(1, colon - 1))(wanted.substr(colon + 1));
        return 0;
    }
    int ran = 0;
    int failed = 0;
    for (const auto& test : celeritas::test::cases()) {
        if (!test.name.contains(wanted)) continue;
        ++ran;
        // 終わらない試験は外から止められるので、名前を先に出しておく
        std::cout << "# " << test.name << std::endl;
        const auto from = std::chrono::steady_clock::now();
        std::string problem;
        try {
            test.body();
        } catch (const std::exception& error) {
            problem = error.what();
        } catch (...) {
            problem = "unknown exception";
        }
        const auto took = std::chrono::duration_cast<std::chrono::milliseconds>(
                              std::chrono::steady_clock::now() - from)
                              .count();
        std::cout << (problem.empty() ? "ok" : "NG") << " - " << test.name << " (" << took << " ms)"
                  << std::endl;
        if (problem.empty()) continue;
        ++failed;
        std::cout << "  " << problem << std::endl;
    }
    std::cout << "# ran " << ran << ", failed " << failed << std::endl;
    return failed == 0 && ran > 0 ? 0 : 1;
}
