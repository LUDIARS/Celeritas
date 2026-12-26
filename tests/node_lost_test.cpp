// Domain: session
// 答えが来ないときに、要求がどこまで進んだかを正しく言うこと。
#include "testkit/pair.hpp"

using namespace celeritas;
using namespace celeritas::test;
using namespace std::chrono_literals;
using namespace std::string_literals;

ROUTE_CASE("a cut tells every waiting request how far it got, and the next one dials again",
           route) {
    Kept kept;
    Pair pair;
    pair.provider.on(kWork, [&](Request&& request, Reply reply) {
        if (request.params.at("follow").is_bool())
            reply.pending(cbor(Json::object({{"at", 0}})), [] { return std::nullopt; });
        kept.add(std::move(reply));
    });
    pair.open(route);
    const auto peer = pair.peer();
    Notes silent;
    Notes followed;
    peer.send(outgoing(kWork), kUntilItComes, told(silent));
    peer.send(outgoing(kWork, Json::object({{"follow", true}})), kUntilItComes, told(followed));
    CHECK_EQ(followed.next(), "response {\"at\":0}"s);
    const auto replies = kept.wait(2);
    pair.provider.accepts = false;
    pair.provider.node->recheck_peers();
    CHECK_EQ(silent.next(), "lost no_answer"s);
    CHECK_EQ(followed.next(), "lost interrupted"s);
    CHECK(eventually([&] { return !replies[0].open() && !replies[1].open(); }));
    CHECK_EQ(line_of(peer.call(outgoing(kEcho), kUntilItComes)), "not_sent"s);
    pair.provider.accepts = true;
    CHECK_EQ(line_of(peer.call(outgoing(kEcho), kUntilItComes)), "{}"s);
}

ROUTE_CASE("a service that comes back is found again", route) {
    Pair pair;
    pair.open(route);
    const auto peer = pair.peer();
    for (int round = 0; round < 5; ++round) {
        CHECK_EQ(line_of(peer.call(outgoing(kEcho), kUntilItComes)), "{}"s);
        pair.provider.close();
        CHECK(eventually([&] { return !peer.route(); }));
        CHECK_EQ(line_of(peer.call(outgoing(kEcho), kUntilItComes)), "not_sent"s);
        pair.provider.open(route);
    }
}

ROUTE_CASE("an answer that does not come in time is not waited for", route) {
    Kept kept;
    Pair pair;
    pair.provider.on(kWork, [&](Request&&, Reply reply) { kept.add(std::move(reply)); });
    pair.open(route);
    const auto peer = pair.peer();
    CHECK_EQ(line_of(peer.call(outgoing(kEcho), kUntilItComes)), "{}"s);
    const auto from = std::chrono::steady_clock::now();
    CHECK_EQ(line_of(peer.call(outgoing(kWork), 100ms)), "no_answer"s);
    // 答えは来ないので、戻ってきたこと自体が、待ち上限で切り上げたしるし
    CHECK(std::chrono::steady_clock::now() - from >= 95ms);
    // 遅れて来た答えは捨てる。接続は使い続ける
    CHECK(kept.wait(1)[0].finish(cbor(Json::object({{"late", true}}))));
    CHECK_EQ(line_of(peer.call(outgoing(kEcho), kUntilItComes)), "{}"s);
}

ROUTE_CASE("a forgotten request says nothing more", route) {
    Kept kept;
    Pair pair;
    pair.provider.on(kWork, [&](Request&&, Reply reply) { kept.add(std::move(reply)); });
    pair.open(route);
    const auto peer = pair.peer();
    Notes notes;
    const auto ticket = peer.send(outgoing(kWork), kUntilItComes, told(notes));
    const auto replies = kept.wait(1);
    CHECK(peer.forget(ticket) == Forgotten::MayHaveLeft);
    CHECK(replies[0].finish(cbor(Json::object())));
    CHECK_EQ(line_of(peer.call(outgoing(kEcho), kUntilItComes)), "{}"s);
    CHECK(notes.quiet());
}

TEST_CASE("a request forgotten while the connection is being made never leaves") {
    // TCP はつながるが、TLS の返事が来ない相手
    const SilentPeer silent;
    Station station("alpha");
    station.options.local = false;
    station.node = Node::start(station.options).node;
    const auto peer = silent.seen_from(*station.node);
    Notes notes;
    const auto ticket = peer.send(outgoing(kWork), kUntilItComes, told(notes));
    CHECK(peer.forget(ticket) == Forgotten::NeverLeft);
    CHECK(peer.forget(ticket) == Forgotten::Settled);
    CHECK(notes.quiet());
}
