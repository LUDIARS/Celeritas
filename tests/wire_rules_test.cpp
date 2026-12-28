// Domain: session
// wire v4 の決まりを、相手の居ない経路で 1 フレームずつ確かめる。
//   分割の件数と期限 / 届け先を移した番号 / goaway で畳む条件
#include "session/inbound.hpp"
#include "session/outbound.hpp"
#include "testkit/paper_route.hpp"
#include "testkit/station.hpp"

#include <algorithm>
#include <future>
#include <memory>
#include <optional>
#include <set>
#include <string>
#include <thread>
#include <vector>

using namespace celeritas;
using namespace celeritas::detail;
using namespace celeritas::test;
using namespace std::chrono_literals;
using namespace std::string_literals;
using Kind = portus::ServiceFrameKind;

namespace {

const std::string kEmptyMap = "\xa0";
const std::string kFolded = "goaway を返し合い、両方向を終えた";

/** 相手から届くメッセージ。 */
std::string message(Kind kind, std::uint16_t id, bool last, const std::string& body = kEmptyMap) {
    return *portus::encode_service_frame(kind, id, body, last);
}
std::vector<std::string> split(Kind kind, std::uint16_t id, std::size_t size) {
    return *portus::encode_service_message(kind, id, std::string(size, 'x'), true,
                                           portus::kServiceBudgetIpv6Min);
}
std::string goaway(std::uint16_t reason) {
    return *portus::encode_service_frame(
        Kind::goaway, 0,
        portus::encode_service_goaway({.last_accepted_id = 0, .reason_code = reason}), true);
}
std::string request(std::uint16_t id) {
    return message(Kind::request, id, true,
                   *portus::encode_service_request({.operation = 1,
                                                    .contract_version = 1,
                                                    .service_auth = "x",
                                                    .subject_auth = {},
                                                    .params = kEmptyMap}));
}
/** 送ったものを「種類 番号 最後か」の列にする。 */
std::string told_by(PaperRoute& route) {
    std::string out;
    for (const auto& frame : frames_of(route.sent())) {
        switch (frame.kind) {
            case Kind::request: out += " request"; break;
            case Kind::response: out += " response"; break;
            case Kind::error: out += " error"; break;
            case Kind::push: out += " push"; break;
            case Kind::goaway: out += " goaway"; continue;
            default: out += " other"; break;
        }
        out += std::to_string(frame.request_id) + (frame.end_stream ? "." : "");
    }
    return out;
}

/** 接続 1 本の両方の側。要求を出す側 (outbound) は、何本かで共有できる。 */
struct Line {
    explicit Line(std::shared_ptr<Outbound> shared) : outbound(std::move(shared)) {
        auto services = std::make_shared<Services>();
        services->operations.emplace(
            1, Operation{.number = 1,
                         .contract_versions = {1},
                         .errors = kErrors,
                         .handle = [this](Request&&, Reply reply) { asked.push_back(reply); },
                         .runs_on = RunsOn::IoThread});
        services->verify = [](const Credentials&) {
            return std::optional(Caller{.service = "peer", .subject = std::nullopt});
        };
        services->max_unanswered = 16;
        services->max_pending = 16;
        services->log = [](const std::string&) {};
        link = std::make_shared<Link>(
            route, PeerIdentity{.service = "peer", .key = {}},
            ConnectionLimits{.local_frame_budget = portus::kServiceBudgetIpv6Min,
                             .ping_interval = 1h,
                             .pong_timeout = 1h});
        inbound = std::make_shared<Inbound>(services, link);
        link->open({.frame =
                        [this](portus::ServiceFrame&& frame) {
                            if (frame.kind == Kind::request)
                                return inbound->on_request(std::move(frame));
                            outbound->on_frame(*link, frame);
                        },
                    .goaway = [this] { outbound->on_goaway(*link, false); },
                    .quiet = [this] { inbound->on_quiet(); },
                    .drained = [this] { inbound->on_drained(); },
                    .closed =
                        [this](const std::string& reason) {
                            inbound->on_closed();
                            outbound->detach(*link, reason);
                        }});
        outbound->attach(link);
    }
    ~Line() { route->end(); }
    Line(const Line&) = delete;
    Line& operator=(const Line&) = delete;

    const std::shared_ptr<PaperRoute> route = std::make_shared<PaperRoute>();
    const std::shared_ptr<Outbound> outbound;
    std::vector<Reply> asked; // 相手の要求。答えは試験が返す
    std::shared_ptr<Link> link;
    std::shared_ptr<Inbound> inbound;
};

struct Asking {
    Deadlines deadlines;
    int dialed = 0;
    int leaving = 0;
    const std::shared_ptr<Outbound> outbound = std::make_shared<Outbound>(
        deadlines, 65535, std::size_t{1024} * 1024, [this] { ++dialed; });

    /** 続きを待つ要求を出す。 */
    Outbound::Ticket ask(std::vector<Outbound::Ticket> replaces = {}) {
        return outbound->submit({.operation = 1,
                                 .contract_version = 1,
                                 .service_auth = "x",
                                 .subject_auth = {},
                                 .params = kEmptyMap},
                                1h,
                                {.response = [](const Json&) { return Next::Pending; },
                                 .error = {},
                                 .push = [](const Json&) { return Next::Pending; },
                                 .lost = {},
                                 .leaving = [this] { ++leaving; }},
                                std::move(replaces));
    }
};

} // namespace

//---- 分割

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

//---- 届け先を移した番号

TEST_CASE("nothing starts on the old number once the destination has moved") {
    Asking asking;
    Line line(asking.outbound);
    line.route->deliver(request(1));
    std::promise<void> taking;
    std::promise<void> go;
    line.asked.at(0).pending(kEmptyMap, [&, first = std::make_shared<bool>(true)] {
        if (!std::exchange(*first, false)) return std::optional<Push>();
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

//---- goaway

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
