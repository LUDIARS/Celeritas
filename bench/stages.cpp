// Domain: verification
// 小さい往復 1 回の中で、どの糸の間の受け渡しに時間がかかるかを測る。
#include "arguments.hpp"
#include "testkit/station.hpp"

#include <algorithm>
#include <array>
#include <cstdio>
#include <cstdlib>

using namespace celeritas;
using namespace celeritas::test;
using namespace std::chrono_literals;
using namespace std::string_literals;

int main(int argc, char** argv) {
    using Clock = std::chrono::steady_clock;
    const std::span arguments(argv, static_cast<std::size_t>(argc));
    const auto rounds = static_cast<int>(celeritas::bench::number_argument(arguments, 1, 20000));
    const std::size_t bytes = celeritas::bench::number_argument(arguments, 2, 16);
    std::array<std::atomic<Clock::rep>, 6> at{};
    const auto mark = [&at](std::size_t place) {
        at[place].store(Clock::now().time_since_epoch().count(), std::memory_order_release);
    };
    Station provider("beta");
    provider.options.operations.clear();
    provider.on(
        kEcho,
        [&](Request&& request, const Reply& reply) {
            mark(3);
            reply.finish(cbor(request.params));
        },
        RunsOn::IoThread);
    provider.options.verify = [&](const Credentials& credentials) -> std::optional<Caller> {
        mark(2);
        return Caller{.service = credentials.connected_service, .subject = {}};
    };
    provider.open(Route::Local);
    Station caller("alpha");
    caller.open(Route::Local);
    const auto peer = caller.to(provider);
    (void)peer.call(outgoing(kEcho), 10s);
    const auto request = outgoing(kEcho, Json::object({{"text", std::string(bytes, 'x')}}));
    constexpr std::array kNames{"send", "to-provider", "decode", "answer-to-caller",
                                "to-waiting-thread"};
    std::array<std::vector<double>, 5> took;
    for (int n = 0; n < rounds; ++n) {
        std::atomic<bool> done = false;
        // 前の往復の後片付けが終わってから次を出す
        const auto next = Clock::now() + 10us;
        while (Clock::now() < next) {}
        mark(0);
        peer.send(request, 10s,
                  {.response =
                       [&](const Json&) {
                           mark(4);
                           done.store(true, std::memory_order_release);
                           return Next::Finished;
                       },
                   .error = {},
                   .push = {},
                   .lost = {}});
        mark(1);
        while (!done.load(std::memory_order_acquire)) {}
        mark(5);
        const auto stamp = [&at](std::size_t place) {
            return static_cast<double>(at[place].load(std::memory_order_acquire)) / 1000.0;
        };
        for (std::size_t i = 0; i < took.size(); ++i) took[i].push_back(stamp(i + 1) - stamp(i));
    }
    for (std::size_t i = 0; i < took.size(); ++i) {
        std::ranges::sort(took[i]);
        std::printf("%-18s p50 %7.2f  p90 %7.2f  p99 %7.2f us\n", kNames[i],
                    took[i][took[i].size() / 2], took[i][took[i].size() * 9 / 10],
                    took[i][took[i].size() * 99 / 100]);
    }
    return 0;
}
