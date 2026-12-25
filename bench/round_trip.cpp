// Domain: verification
// 公開の口 (Node と Peer) を通した往復の時間。1 つのプロセスに両端を置く。
//   使い方: celeritas_round_trip [回数]
#include "arguments.hpp"
#include "testkit/station.hpp"

#include <algorithm>
#include <array>
#include <cstdio>
#include <cstdlib>
#include <string>
#include <thread>
#include <vector>

using namespace celeritas;
using namespace celeritas::test;
using namespace std::chrono_literals;
using namespace std::string_literals;

namespace {

double percentile(std::vector<double>& sorted, double part) {
    return sorted[static_cast<std::size_t>(part * static_cast<double>(sorted.size() - 1))];
}

void measure(const Peer& peer, const std::string& title, std::size_t bytes, int rounds) {
    const auto request = outgoing(kEcho, Json::object({{"text", std::string(bytes, 'x')}}));
    std::vector<double> took;
    took.reserve(static_cast<std::size_t>(rounds));
    for (int n = 0; n < rounds; ++n) {
        const auto from = std::chrono::steady_clock::now();
        const auto answer = peer.call(request, 10s);
        took.push_back(
            std::chrono::duration<double, std::micro>(std::chrono::steady_clock::now() - from)
                .count());
        if (!answer.body) throw std::runtime_error("no answer: " + line_of(answer));
    }
    std::ranges::sort(took);
    std::printf("%s,%zu,%.1f,%.1f,%.1f\n", title.c_str(), bytes, percentile(took, 0.5),
                percentile(took, 0.99), took.back());
}

} // namespace

int main(int argc, char** argv) {
    const auto rounds = static_cast<int>(
        celeritas::bench::number_argument({argv, static_cast<std::size_t>(argc)}, 1, 20000));
    std::puts("route/runs_on,bytes,p50_us,p99_us,max_us");
    for (const auto route : {Route::Local, Route::Remote}) {
        for (const auto runs_on : {RunsOn::IoThread, RunsOn::Worker}) {
            Station provider("beta");
            provider.options.operations[0].runs_on = runs_on;
            // 試験の検証は証明書を毎回読むので、ここでは比べるだけにする
            provider.options.verify = [](const Credentials& credentials) -> std::optional<Caller> {
                return Caller{.service = credentials.connected_service, .subject = {}};
            };
            provider.open(route);
            Station caller("alpha");
            caller.open(Route::Local);
            const auto peer = caller.to(provider);
            const auto title = std::string(to_string(route)) + "/" +
                               (runs_on == RunsOn::IoThread ? "io_thread" : "worker");
            (void)peer.call(outgoing(kEcho), 10s);
            for (const std::size_t bytes :
                 {std::size_t{16}, std::size_t{16384}, std::size_t{262144}})
                measure(peer, title, bytes, bytes > 100000 ? rounds / 20 : rounds);
        }
    }
    return 0;
}
