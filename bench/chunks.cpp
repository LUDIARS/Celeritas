// Domain: verification
// 分割の版の定数 (同時 8 件・途切れ 10 秒・最小 512 B) が妥当かを、本物の経路で測る。
//   使い方: celeritas_chunks [速い経路で送る MiB] [遅い回線も測るなら 1]
//
// Celeritas は 1 件ずつ続けて送るので、同時の件数は計測のために自分で混ぜる。受け手は Portus の
// 再構築をそのまま使う。
#include "arguments.hpp"
#include "lines.hpp"

#include <portus/service_frame.hpp>

#include <algorithm>
#include <array>
#include <atomic>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <deque>
#include <map>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

using namespace celeritas;
using namespace celeritas::bench;
using namespace std::chrono_literals;
using Clock = std::chrono::steady_clock;
using Kind = portus::ServiceFrameKind;

namespace {

/** 分割しない小さなフレームの番号。body は送った時刻。 */
constexpr std::uint16_t kSmall = 60000;
constexpr std::size_t kSendAhead = std::size_t{256} * 1024;

double ms_between(Clock::time_point from, Clock::time_point to) {
    return std::chrono::duration<double, std::milli>(to - from).count();
}

/** 受け手。組み立てながら、チャンクの間と溜めた量を見る。Thread-safety: 結果は wait の後に読む */
class Watcher final : public detail::RouteSink {
public:
    explicit Watcher(std::size_t expected) : expected_(expected) {}
    void on_bytes(std::string_view bytes) override {
        reader_.append(bytes);
        while (auto frame = reader_.next()) {
            const auto now = Clock::now();
            if (frame->request_id == kSmall && !frame->chunked) {
                Clock::rep sent = 0;
                std::memcpy(&sent, frame->body.data(), sizeof(sent));
                small_ms.push_back(ms_between(Clock::time_point(Clock::duration(sent)), now));
                continue;
            }
            if (frame->chunked) {
                const auto [seen, first] = last_.try_emplace(frame->first_id, now);
                if (!first) gap_ms = std::max(gap_ms, ms_between(seen->second, now));
                seen->second = now;
                if (frame->next_id == 0) last_.erase(seen);
            }
            if (reassembler_.push(std::move(*frame), now)) ++whole_;
            most_buffered = std::max(most_buffered, reassembler_.buffered_bytes());
            if (reassembler_.failed()) cut = true;
            if (cut || whole_ == expected_) done_ = true;
        }
    }
    void on_drained() override {}
    void on_closed(const std::string&) override { done_ = true; }
    [[nodiscard]] bool done() const { return done_.load(); }

    double gap_ms = 0;
    std::size_t most_buffered = 0;
    std::vector<double> small_ms;
    std::atomic<bool> cut{false};

private:
    const std::size_t expected_;
    std::size_t whole_ = 0;
    std::map<std::uint16_t, Clock::time_point> last_;
    portus::ServiceFrameReader reader_{portus::kServiceFrameMaxWireBytes};
    portus::ServiceFrameReassembler reassembler_;
    std::atomic<bool> done_{false};
};

struct Plan {
    std::string route;
    std::size_t at_once = 1; // 同時に分割中の件数
    std::size_t budget = 0;  // 物理フレームの目標
    std::size_t size = 0;    // 1 件の大きさ
    std::size_t messages = 0;
    std::chrono::milliseconds small_every{2}; // 小さなフレームを混ぜる間隔
};

double part_of(std::vector<double>& sorted, double part) {
    if (sorted.empty()) return 0;
    return sorted[static_cast<std::size_t>(part * static_cast<double>(sorted.size() - 1))];
}

void run(const Plan& plan, const Ends& ends) {
    const auto near = std::make_shared<Watcher>(0);
    const auto far = std::make_shared<Watcher>(plan.messages);
    ends.sender->post([&] { ends.sender->start(near); });
    ends.receiver->post([&] { ends.receiver->start(far); });
    const std::string body(plan.size, 'x');
    const auto start = Clock::now();
    std::jthread small([&](const std::stop_token& stop) {
        while (!stop.stop_requested()) {
            const Clock::rep now = Clock::now().time_since_epoch().count();
            std::string text(sizeof(now), '\0');
            std::memcpy(text.data(), &now, sizeof(now));
            ends.sender->write(*portus::encode_service_frame(Kind::response, kSmall, text, true),
                               {});
            std::this_thread::sleep_for(plan.small_every);
        }
    });
    std::deque<std::deque<std::string>> under_way;
    std::size_t begun = 0;
    while (!far->done() && (begun < plan.messages || !under_way.empty())) {
        while (under_way.size() < plan.at_once && begun < plan.messages) {
            auto parts = *portus::encode_service_message(
                Kind::response, static_cast<std::uint16_t>(1 + begun++ % 50000), body, true,
                plan.budget);
            under_way.emplace_back(std::make_move_iterator(parts.begin()),
                                   std::make_move_iterator(parts.end()));
        }
        while (ends.sender->buffered() > kSendAhead && !far->done())
            std::this_thread::sleep_for(20us);
        auto parts = std::move(under_way.front());
        under_way.pop_front();
        ends.sender->write(parts.front(), {});
        parts.pop_front();
        if (!parts.empty()) under_way.push_back(std::move(parts));
    }
    while (!far->done()) std::this_thread::sleep_for(1ms);
    const auto took = ms_between(start, Clock::now());
    small.request_stop();
    small.join();
    ends.close();
    std::ranges::sort(far->small_ms);
    const auto sent = static_cast<double>(plan.size * plan.messages);
    std::printf("%s,%zu,%zu,%zu,%zu,%.3f,%.1f,%zu,%.2f,%.2f,%s\n", plan.route.c_str(), plan.at_once,
                plan.budget, plan.size, plan.messages, sent / 1000 / took, far->gap_ms,
                far->most_buffered / 1024, part_of(far->small_ms, 0.5),
                part_of(far->small_ms, 0.99), far->cut ? "cut" : "ok");
    std::fflush(stdout);
}

void fast_lines(std::size_t mebibytes) {
    constexpr std::size_t kSize = portus::kServiceFrameMaxLogicalBody;
    struct Named {
        const char* name;
        Ends (*open)();
        std::size_t budget;
    };
    const std::array routes{
        Named{"pipe", open_pipe, portus::kServiceBudgetLocalMax},
        Named{"shared memory", open_ring, portus::kServiceBudgetLocalMax},
        Named{"wss", [] { return open_web_socket(); }, portus::kServiceBudgetTlsRecord}};
    for (const auto& route : routes) {
        for (const std::size_t at_once : {1, 2, 4, 8})
            run({route.name, at_once, route.budget, kSize, mebibytes}, route.open());
        for (const std::size_t budget :
             {portus::kServiceBudgetMin, portus::kServiceBudgetIpv6Min,
              portus::kServiceBudgetEthernet, std::size_t{4096}, portus::kServiceBudgetTlsRecord})
            run({route.name, 1, budget, kSize, mebibytes}, route.open());
    }
}

/** チャンクの間は「同時の件数 × チャンクの大きさ ÷ 速さ」で延びる。 */
void slow_lines() {
    constexpr std::size_t kSize = std::size_t{96} * 1024;
    for (const std::size_t kbit : {1000, 256, 128, 64}) {
        for (const std::size_t at_once : {1, 8})
            run({"wss " + std::to_string(kbit) + " kbit/s", at_once,
                 portus::kServiceBudgetTlsRecord, kSize, 8, 200ms},
                open_web_socket(SlowLine{.bytes_per_second = kbit * 1000 / 8}));
    }
    // 送っている途中で回線が止まったとき。受け手は、次のチャンクが届いたときに見る
    for (const auto pause : {5s, 9s, 12s})
        run({"wss 1 Mbit/s, stops " + std::to_string(pause.count()) + " s", 1,
             portus::kServiceBudgetTlsRecord, kSize, 8, 200ms},
            open_web_socket(
                SlowLine{.bytes_per_second = 125'000, .pause = pause, .pause_after = 150'000}));
}

} // namespace

int main(int argc, char** argv) {
    const std::span arguments{argv, static_cast<std::size_t>(argc)};
    std::puts(
        "route,at_once,budget_B,message_B,messages,MB_per_s,longest_gap_ms,"
        "most_reassembly_KiB,small_p50_ms,small_p99_ms,result");
    fast_lines(number_argument(arguments, 1, 64));
    if (number_argument(arguments, 2, 0) == 1) slow_lines();
}
