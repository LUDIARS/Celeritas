// Domain: session
// wire v4 の決まり: 届け先を移した番号の使い直しと、送る順。
#include "testkit/paper_line.hpp"

#include <future>
#include <optional>
#include <string>
#include <thread>
#include <utility>

using namespace celeritas;
using namespace celeritas::detail;
using namespace celeritas::test;
using namespace celeritas::test::paper;
using namespace std::chrono_literals;
using namespace std::string_literals;

TEST_CASE("nothing starts on the old number once the destination has moved") {
    Asking asking;
    Line line(asking.outbound);
    line.route->deliver(request(1));
    std::promise<void> taking;
    std::promise<void> go;
    line.asked.at(0).pending(kEmptyMap, [&, first = true]() mutable {
        if (!std::exchange(first, false)) return std::optional<Push>();
        taking.set_value();
        go.get_future().wait();
        return std::optional(Push{.body = kEmptyMap, .last = false});
    });
    // 続きを取り出している最中に、別の糸が届け先を移して答える
    std::jthread io([&line] { line.route->settle(); });
    taking.get_future().wait();
    line.inbound->on_request({.kind = Kind::request,
                              .request_id = 2,
                              .end_stream = true,
                              .body = frames_of(request(2)).at(0).body});
    line.asked.at(0).release();
    line.asked.at(1).finish(kEmptyMap);
    go.set_value();
    io.join();
    CHECK_EQ(told_by(*line.route), " response1 response2."s);
}

TEST_CASE("a number is free again once both answers are in") {
    Asking asking;
    Line line(asking.outbound);
    // 続きを何度移しても、番号は溜まらない
    auto last = asking.ask();
    line.route->deliver(message(Kind::response, 1, false));
    for (std::uint16_t id = 2; id <= 1000; ++id) {
        last = asking.ask({last});
        line.route->deliver(message(Kind::response, id, false));
        CHECK_EQ(line.route->reason(), ""s);
    }
    line.route->deliver(message(Kind::push, 1000, true));
    line.route->sent();
    line.route->deliver(goaway(1));
    CHECK_EQ(told_by(*line.route), " goaway"s);
    CHECK_EQ(line.route->reason(), kFolded); // 使用中の番号が 1 つも残っていない
}

TEST_CASE("a moved number waits for its own answer, and for a push half way in") {
    Asking asking;
    Line line(asking.outbound);
    const auto first = asking.ask();
    const auto second = asking.ask({first});
    line.route->deliver(message(Kind::response, 2, false));
    line.route->deliver(goaway(1));
    asking.ask({second}); // 新しい要求は、この接続に出ない
    line.route->deliver(message(Kind::push, 2, true));
    CHECK_EQ(line.route->reason(), ""s); // 1 の応答がまだ
    line.route->deliver(message(Kind::response, 1, false));
    CHECK_EQ(line.route->reason(), kFolded);

    Asking other;
    Line half(other.outbound);
    const auto old = other.ask();
    half.route->deliver(message(Kind::response, 1, false));
    other.ask({old});
    auto push = split(Kind::push, 1, 1500);
    half.route->deliver(push.at(0));
    half.route->deliver(message(Kind::response, 2, true));
    half.route->deliver(goaway(1));
    CHECK_EQ(half.route->reason(), ""s); // 1 の push が組み立て途中
    half.route->deliver(push.at(1));
    CHECK_EQ(half.route->reason(), kFolded);
}

TEST_CASE("a push on a number that is free again is cut") {
    Asking asking;
    Line line(asking.outbound);
    const auto first = asking.ask();
    line.route->deliver(message(Kind::response, 1, false));
    asking.ask({first});
    line.route->deliver(message(Kind::push, 1, false)); // まだ移っていない
    line.route->deliver(message(Kind::response, 2, false));
    CHECK_EQ(line.route->reason(), ""s);
    line.route->deliver(message(Kind::push, 1, false));
    CHECK_EQ(line.route->reason(), "待っていない requestId の応答"s);
}

TEST_CASE("a push that follows on another connection is dropped, not cut") {
    Asking asking;
    Line before(asking.outbound);
    const auto first = asking.ask();
    before.route->deliver(message(Kind::response, 1, false));
    Line after(asking.outbound); // 新しい方から送る
    asking.ask({first});
    after.route->deliver(message(Kind::response, 1, false));
    before.route->deliver(message(Kind::push, 1, false));
    CHECK_EQ(before.route->reason(), ""s);
    before.route->deliver(goaway(1));
    CHECK_EQ(before.route->reason(), kFolded); // 移した要求は、終わったものとして数える
    CHECK_EQ(asking.leaving, 0);
}
