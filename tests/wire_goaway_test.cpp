// Domain: session
// wire v4 の決まり: goaway を返し合い、両方向を終えてから閉じる。
#include "testkit/paper_line.hpp"

#include <cstdint>
#include <string>

using namespace celeritas;
using namespace celeritas::detail;
using namespace celeritas::test;
using namespace celeritas::test::paper;
using namespace std::chrono_literals;
using namespace std::string_literals;

TEST_CASE("a connection folds only when both directions are over") {
    // 理由の番号は、知らない値も同じに扱う
    for (const std::uint16_t reason : {1, 2, 3, 999}) {
        Asking asking;
        Line line(asking.outbound);
        line.route->deliver(request(7));
        asking.ask();
        line.route->sent();
        line.route->deliver(goaway(reason));
        line.route->deliver(goaway(reason));
        CHECK_EQ(told_by(*line.route), " goaway"s); // 返すのは一度だけ
        line.route->deliver(message(Kind::response, 1, true));
        CHECK_EQ(line.route->reason(), ""s); // 相手の要求にまだ答えていない
        CHECK(line.asked.at(0).finish(kEmptyMap));
        line.route->settle();
        CHECK_EQ(told_by(*line.route), " response7."s);
        CHECK_EQ(line.route->reason(), kFolded);
        CHECK(line.route->left_gently());
    }
}

TEST_CASE("an answer still owed to us keeps the connection") {
    Asking asking;
    Line line(asking.outbound);
    asking.ask();
    line.route->deliver(goaway(3));
    CHECK_EQ(line.route->reason(), ""s);
    CHECK_EQ(asking.leaving, 0); // 応答がまだなら、移すものが無い
    line.route->deliver(message(Kind::response, 1, false));
    CHECK_EQ(asking.leaving, 1);
    CHECK_EQ(line.route->reason(), ""s); // 続きの push がまだ
    line.route->deliver(message(Kind::push, 1, true));
    CHECK_EQ(line.route->reason(), kFolded);
}

TEST_CASE("a request that crosses our goaway is answered") {
    Asking asking;
    Line line(asking.outbound);
    asking.outbound->wind_down(*line.link, portus::ServiceGoawayReason::planned_stop);
    asking.ask();
    CHECK_EQ(asking.dialed, 1); // 新しい要求は、新しい接続で出す
    line.route->deliver(request(5));
    const auto parts = *portus::encode_service_message(
        Kind::request, 6, frames_of(request(6)).at(0).body + std::string(3000, 'x'), true, 1152);
    line.route->deliver(parts.at(0));
    line.route->deliver(goaway(3));
    line.asked.at(0).finish(kEmptyMap);
    line.route->settle();
    CHECK_EQ(line.route->reason(), ""s); // 組み立て途中の要求がある
    for (std::size_t n = 1; n < parts.size(); ++n) line.route->deliver(parts[n]);
    CHECK_EQ(told_by(*line.route), " goaway response5. error6."s);
    CHECK_EQ(line.route->reason(), kFolded);
}

TEST_CASE("a connection low on numbers is replaced, and keeps what is under way") {
    Asking asking;
    Line line(asking.outbound);
    for (std::size_t n = 0; n < portus::kServiceRequestIdSoftLimit; ++n) {
        CHECK_EQ(asking.dialed, 0);
        asking.ask();
    }
    CHECK_EQ(asking.dialed, 1);
    const auto frames = frames_of(line.route->sent());
    CHECK_EQ(frames.size(), portus::kServiceRequestIdSoftLimit + 1);
    CHECK_EQ(frames.back().kind, Kind::goaway);
    CHECK_EQ(portus::decode_service_goaway(frames.back().body)->reason_code, std::uint16_t{1});
    line.route->deliver(goaway(1));
    CHECK_EQ(line.route->reason(), ""s);
    Line next(asking.outbound);
    asking.ask();
    CHECK_EQ(told_by(*next.route), " request1."s);
    for (std::size_t id = 1; id <= portus::kServiceRequestIdSoftLimit; ++id) {
        CHECK_EQ(line.route->reason(), ""s);
        line.route->deliver(message(Kind::response, static_cast<std::uint16_t>(id), true));
    }
    CHECK_EQ(line.route->reason(), kFolded);
}

TEST_CASE("local guarded replies wait for the writer and keep response and GOAWAY order") {
    Asking asking;
    Line line(asking.outbound);
    bool caller_finished = false;
    int decisions = 0;
    CHECK(line.link->send(Kind::response, 1, kEmptyMap, true, [&] {
        ++decisions;
        return caller_finished;
    }));
    CHECK_EQ(decisions, 0);
    CHECK(line.link->buffered() > 0);
    CHECK(line.link->send(Kind::response, 2, kEmptyMap));
    line.link->say_goaway(portus::ServiceGoawayReason::planned_stop);
    line.link->own_side_done();
    CHECK(told_by(*line.route).empty());

    caller_finished = true;
    line.route->deliver(goaway(1));
    CHECK_EQ(decisions, 1);
    CHECK_EQ(told_by(*line.route), " response1. response2. goaway"s);
    CHECK_EQ(line.link->buffered(), std::size_t{0});
    CHECK(line.route->left_gently());
}

TEST_CASE("a revoked local fragment and the following writes stay off the connection") {
    Asking asking;
    Line line(asking.outbound);
    int decisions = 0;
    CHECK(line.link->send(Kind::push, 1, std::string(4000, 'x'), true,
                          [&] { return ++decisions == 1; }));
    CHECK(line.link->send(Kind::response, 2, kEmptyMap));
    CHECK_EQ(decisions, 0);
    CHECK(line.route->sent().empty());

    line.route->settle();
    const auto expected = split(Kind::push, 1, 4000);
    CHECK_EQ(line.route->sent(), expected.front());
    CHECK_EQ(decisions, 2);
    CHECK(!line.route->reason().empty());
    CHECK(!line.link->generation()->open());
    CHECK_EQ(line.link->buffered(), std::size_t{0});
}
