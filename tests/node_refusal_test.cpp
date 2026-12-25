// Domain: session
// 断る理由ごとの答えと、確かめられない相手を入れないこと。
#include "testkit/pair.hpp"

using namespace celeritas;
using namespace celeritas::test;
using namespace std::chrono_literals;
using namespace std::string_literals;

ROUTE_CASE("each refusal has its own number", route) {
    Pair pair;
    pair.provider.on(kWork,
                     [](Request&&, const Reply&) { throw std::runtime_error(kPersonSecret); });
    pair.open(route);
    const auto peer = pair.peer();
    const auto ask = [&](Outgoing request) {
        return line_of(peer.call(std::move(request), kUntilItComes));
    };
    CHECK_EQ(ask(outgoing(0x7e00)), "refused 2"s);
    auto request = outgoing(kEcho);
    request.contract_version = 9;
    CHECK_EQ(ask(request), "refused " + std::to_string(kErrors.version_unsupported));
    for (const auto* secret : {"", "wrong", "throw"}) {
        request = outgoing(kEcho);
        request.service_auth = secret;
        CHECK_EQ(ask(request), "refused " + std::to_string(kErrors.unauthenticated));
    }
    CHECK_EQ(ask(outgoing(kEcho, Json::object(), "wrong person")),
             "refused " + std::to_string(kErrors.unauthenticated));
    CHECK_EQ(ask(outgoing(kEcho, Json::object(), kPersonSecret)), "{}"s);
    request = outgoing(kEcho);
    request.params = "\x01";
    CHECK_EQ(ask(request), "refused 1"s);
    CHECK_EQ(ask(outgoing(kWork)), "refused " + std::to_string(kErrors.unavailable));
    CHECK_EQ(ask(outgoing(kEcho)), "{}"s);
    CHECK(!pair.provider.log_text().contains("SECRET"));
    CHECK(!pair.caller.log_text().contains("SECRET"));
}

ROUTE_CASE("a request nobody answers is refused when its reply is dropped", route) {
    Pair pair;
    pair.provider.on(kWork, [](Request&&, const Reply&) {});
    pair.open(route);
    CHECK_EQ(line_of(pair.peer().call(outgoing(kWork), kUntilItComes)),
             "refused " + std::to_string(kErrors.unavailable));
}

ROUTE_CASE("a peer with an unknown key is not let in", route) {
    Pair pair;
    pair.caller.options.identity = identity_of("stranger");
    pair.open(route);
    CHECK_EQ(line_of(pair.peer().call(outgoing(kEcho), kUntilItComes)), "not_sent"s);
    CHECK_EQ(pair.provider.handled.load(), 0);
}

ROUTE_CASE("a listener with an unknown key is not trusted", route) {
    Pair pair;
    pair.provider.options.identity = identity_of("stranger");
    pair.open(route);
    CHECK_EQ(line_of(pair.peer().call(outgoing(kEcho), kUntilItComes)), "not_sent"s);
    CHECK_EQ(pair.provider.handled.load(), 0);
}

ROUTE_CASE("a listener that turns out to be another service gets nothing", route) {
    Pair pair;
    pair.open(route);
    auto address =
        PeerAddress{.service = "alpha", .local_name = pair.provider.options.local_name, .url = {}};
    if (route == Route::Remote)
        address.url = "wss://127.0.0.1:" + std::to_string(pair.provider.port);
    CHECK_EQ(line_of(pair.caller.node->peer(address).call(outgoing(kEcho), kUntilItComes)),
             "not_sent"s);
    CHECK_EQ(pair.provider.handled.load(), 0);
}

ROUTE_CASE("too many unanswered requests are refused, not queued", route) {
    Kept kept;
    Pair pair;
    pair.provider.options.max_unanswered = 4;
    pair.provider.on(
        kWork, [&](Request&&, Reply reply) { kept.add(std::move(reply)); }, RunsOn::IoThread);
    pair.open(route);
    const auto peer = pair.peer();
    Notes waiting;
    for (int n = 0; n < 4; ++n) peer.send(outgoing(kWork), kUntilItComes, told(waiting));
    CHECK_EQ(line_of(peer.call(outgoing(kWork), kUntilItComes)),
             "refused " + std::to_string(kErrors.busy) + " retryable");
    CHECK(waiting.quiet());
    for (const auto& reply : kept.wait(4)) reply.finish(cbor(Json::object({{"last", true}})));
    for (int n = 0; n < 4; ++n) CHECK_EQ(waiting.next(), "response {\"last\":true}"s);
}
