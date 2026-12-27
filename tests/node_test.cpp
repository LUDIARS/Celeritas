// Domain: session
// 2 つの Node
// を実際の経路でつなぎ、どちらの経路でも同じに見えることを確かめる。ここは、要求と答えのやりとり。
#include "testkit/pair.hpp"

#include <thread>

using namespace celeritas;
using namespace celeritas::test;
using namespace std::chrono_literals;
using namespace std::string_literals;

ROUTE_CASE("a request is answered", route) {
    Pair pair;
    pair.open(route);
    const auto peer = pair.peer();
    CHECK(!peer.route());
    CHECK_EQ(line_of(peer.call(outgoing(kEcho, Json::object({{"n", 1}})), kUntilItComes)),
             "{\"n\":1}"s);
    CHECK(peer.route() == route);
    for (int n = 0; n < 1000; ++n)
        CHECK_EQ(line_of(peer.call(outgoing(kEcho, Json::object({{"n", n}})), kUntilItComes)),
                 "{\"n\":" + std::to_string(n) + "}");
}

ROUTE_CASE("the side that was dialed can ask over the same connection", route) {
    std::atomic<int> asked = 0;
    Pair pair;
    pair.provider.on(kWork, [&](Request&& request, const Reply& reply) {
        // 答える前に、逆向きに聞く
        const auto back =
            pair.provider.to(request.caller.service)
                .call(outgoing(kEcho, Json::object({{"from", "beta"}})), kUntilItComes);
        asked += 1;
        reply.finish(cbor(Json::object({{"heard", line_of(back)}})));
    });
    pair.open(route);
    CHECK_EQ(line_of(pair.peer().call(outgoing(kWork), kUntilItComes)),
             "{\"heard\":\"{\\\"from\\\":\\\"beta\\\"}\"}"s);
    CHECK_EQ(line_of(pair.provider.to("alpha").call(outgoing(kEcho, Json::object({{"n", 2}})),
                                                    kUntilItComes)),
             "{\"n\":2}"s);
    CHECK(pair.provider.to("alpha").route() == route);
    CHECK_EQ(line_of(pair.provider.to("gamma").call(outgoing(kEcho), kUntilItComes)), "not_sent"s);
}

ROUTE_CASE("both sides ask at once with the same numbers", route) {
    Pair pair;
    pair.open(route);
    CHECK_EQ(line_of(pair.peer().call(outgoing(kEcho), kUntilItComes)), "{}"s);
    std::atomic<int> wrong = 0;
    const auto ask = [&wrong](const Peer& peer, const std::string& who) {
        for (int n = 0; n < 500; ++n) {
            const auto params = Json::object({{"n", n}, {"who", who}});
            if (line_of(peer.call(outgoing(kEcho, params), kUntilItComes)) != params.dump())
                wrong += 1;
        }
    };
    {
        std::vector<std::jthread> threads;
        for (int n = 0; n < 4; ++n) {
            threads.emplace_back([&, n] { ask(pair.peer(), "alpha" + std::to_string(n)); });
            threads.emplace_back(
                [&, n] { ask(pair.provider.to("alpha"), "beta" + std::to_string(n)); });
        }
    }
    CHECK_EQ(wrong.load(), 0);
}

ROUTE_CASE("bodies of every size arrive whole", route) {
    Pair pair;
    pair.open(route);
    const auto peer = pair.peer();
    // 輪 (256 KiB) を超え、フレームの上限 (1 MiB) の手前まで
    for (const std::size_t size : {0, 1, 100, 4095, 65535, 65536, 262144, 262145, 1000000}) {
        std::string text(size, 'x');
        for (std::size_t at = 0; at < size; at += 97) text[at] = static_cast<char>('a' + at % 26);
        const auto answer =
            peer.call(outgoing(kEcho, Json::object({{"text", text}})), kUntilItComes);
        CHECK(answer.body && answer.body->at("text").as_string() == text);
    }
    auto large = outgoing(kEcho);
    large.params = std::string(1100000, 'x');
    CHECK_EQ(line_of(peer.call(large, kUntilItComes)), "not_sent"s);
    CHECK_EQ(line_of(peer.call(outgoing(kEcho), kUntilItComes)), "{}"s);
}

ROUTE_CASE("a pending answer is followed by pushes until the last one", route) {
    std::mutex mutex;
    int at = 0;
    std::optional<Reply> kept;
    Pair pair;
    pair.provider.on(kWork, [&](Request&&, Reply reply) {
        reply.pending(cbor(Json::object({{"at", 0}})), [&]() -> std::optional<Push> {
            const std::lock_guard lock(mutex);
            if (at == 0 || at > 3) return std::nullopt;
            const bool last = at == 3;
            auto body = cbor(last ? Json::object({{"at", at}, {"last", true}})
                                  : Json::object({{"at", at}}));
            at = last ? 4 : 0;
            return Push{.body = std::move(body), .last = last};
        });
        const std::lock_guard lock(mutex);
        kept = std::move(reply);
    });
    pair.open(route);
    Notes notes;
    pair.peer().send(outgoing(kWork), kUntilItComes, told(notes));
    CHECK_EQ(notes.next(), "response {\"at\":0}"s);
    CHECK(eventually([&] {
        const std::lock_guard lock(mutex);
        return kept.has_value();
    }));
    for (int n = 1; n <= 3; ++n) {
        {
            const std::lock_guard lock(mutex);
            CHECK(kept->open());
            at = n;
            kept->wake();
        }
        CHECK_EQ(notes.next(), n < 3 ? "push {\"at\":" + std::to_string(n) + "}"
                                     : "push {\"at\":3,\"last\":true}"s);
    }
    CHECK(eventually([&] { return !kept->open(); }));
    CHECK_EQ(line_of(pair.peer().call(outgoing(kEcho), kUntilItComes)), "{}"s);
    CHECK(notes.quiet());
}

TEST_CASE("shared memory opt-in works when both sides enable it and falls back to IPC on mismatch") {
    // 1. 両端 opt-in ON: 共有メモリ (CRC-32C スロット付き) で 100 KiB 以上のチャンク往復が通る
    {
        Pair pair;
        pair.provider.options.tuning.shared_memory = true;
        pair.caller.options.tuning.shared_memory = true;
        pair.open(Route::Local);
        const auto peer = pair.peer();
        const std::string big(120000, 's');
        const auto ans = peer.call(outgoing(kEcho, Json::object({{"blob", big}})), kUntilItComes);
        CHECK(ans.body && ans.body->at("blob").as_string() == big);
        CHECK(peer.route() == Route::Local);
    }
    // 2. 片端のみ ON (caller ON / provider OFF、および caller OFF / provider ON):
    //    共有メモリへ落とさず安全な IPC で成立する
    for (const bool caller_shm : {true, false}) {
        Pair pair;
        pair.caller.options.tuning.shared_memory = caller_shm;
        pair.provider.options.tuning.shared_memory = !caller_shm;
        pair.open(Route::Local);
        const auto peer = pair.peer();
        const std::string big(70000, 'm');
        const auto ans = peer.call(outgoing(kEcho, Json::object({{"blob", big}})), kUntilItComes);
        CHECK(ans.body && ans.body->at("blob").as_string() == big);
        CHECK(peer.route() == Route::Local);
    }
}

TEST_CASE("remote wss chunks large payloads cleanly at IPv6-min-MTU budget (1152B)") {
    Pair pair;
    pair.caller.options.connection.remote_frame_budget = portus::kServiceBudgetIpv6Min;
    pair.provider.options.connection.remote_frame_budget = portus::kServiceBudgetIpv6Min;
    pair.open(Route::Remote);
    const auto peer = pair.peer();
    const std::string big(80000, 'w');
    const auto ans = peer.call(outgoing(kEcho, Json::object({{"blob", big}})), kUntilItComes);
    CHECK(ans.body && ans.body->at("blob").as_string() == big);
    CHECK(peer.route() == Route::Remote);
}

