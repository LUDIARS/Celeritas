// Domain: session
// wire v4 の決まり: 分割の件数、期限、大きさ。
#include "testkit/paper_line.hpp"

#include <memory>
#include <set>
#include <string>
#include <thread>
#include <vector>

using namespace celeritas;
using namespace celeritas::detail;
using namespace celeritas::test;
using namespace celeritas::test::paper;
using namespace std::chrono_literals;
using namespace std::string_literals;

TEST_CASE("a split message may take long, but not stop for ten seconds") {
    Asking asking;
    Line line(asking.outbound);
    asking.ask();
    const auto parts = split(Kind::response, 1, 6000);
    CHECK(parts.size() > 5);
    for (std::size_t n = 0; n + 1 < parts.size(); ++n) {
        line.route->deliver(parts[n]);
        line.route->pass(9s); // 全体では 10 秒を大きく超える
        CHECK_EQ(line.route->reason(), ""s);
    }
    line.route->pass(3s);
    CHECK_EQ(line.route->reason(), "チャンクの時間切れ"s);
}

TEST_CASE("the ninth split message under way is cut, and eight are not") {
    Asking asking;
    Line line(asking.outbound);
    for (std::uint16_t id = 1; id <= 9; ++id) {
        CHECK_EQ(line.route->reason(), ""s);
        // どちらの側が出した要求のものも、合わせて数える
        line.route->deliver(split(id % 2 == 0 ? Kind::request : Kind::response, id, 4000)[0]);
    }
    CHECK_EQ(line.route->reason(), "チャンクの違反"s);
}

TEST_CASE("many threads never have more than one split message under way") {
    Asking asking;
    Line line(asking.outbound);
    constexpr std::uint16_t kThreads = 12;
    constexpr std::size_t kSize = 200'000;
    {
        std::vector<std::jthread> threads;
        for (std::uint16_t id = 1; id <= kThreads; ++id) {
            threads.emplace_back([&line, id] {
                CHECK(line.link->send(Kind::response, id, std::string(kSize, 'x'), true));
                CHECK(line.link->send(Kind::push, static_cast<std::uint16_t>(100 + id), kEmptyMap,
                                      true));
            });
        }
    }
    std::set<std::uint16_t> under_way;
    int whole = 0;
    portus::ServiceFrameReassembler reassembler;
    for (auto& frame : frames_of(line.route->sent())) {
        if (frame.chunked) {
            under_way.insert(frame.first_id);
            CHECK_EQ(under_way.size(), std::size_t{1});
            if (frame.next_id == 0) under_way.erase(frame.first_id);
        }
        if (reassembler.push(std::move(frame))) ++whole;
        CHECK(!reassembler.failed());
    }
    CHECK_EQ(whole, 2 * kThreads);
}

TEST_CASE("the smallest budget still makes chunks that the other side takes") {
    ConnectionLimits limits{.local_frame_budget = 521};
    CHECK(!valid(limits));
    limits.local_frame_budget = 522;
    CHECK(valid(limits));
    limits.max_frame_length = std::size_t{1024} * 1024 + 1;
    CHECK(!valid(limits));

    const auto route = std::make_shared<PaperRoute>();
    const OnExit shut([&] { route->end(); });
    std::size_t got = 0;
    const auto link =
        std::make_shared<Link>(route, PeerIdentity{}, ConnectionLimits{.local_frame_budget = 522});
    link->open({.frame = [&](portus::ServiceFrame&& frame) { got = frame.body.size(); },
                .closed = [](const std::string&) {}});
    CHECK(link->send(Kind::response, 1, std::string(link->max_body(), 'x'), true));
    route->deliver(route->sent());
    CHECK_EQ(got, portus::kServiceFrameMaxLogicalBody);
    CHECK_EQ(route->reason(), ""s);
}
