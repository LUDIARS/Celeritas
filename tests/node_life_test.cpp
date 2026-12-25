// Domain: session
// 接続と Node の始まりから終わりまで。
#include "testkit/pair.hpp"

#include <thread>

using namespace celeritas;
using namespace celeritas::test;
using namespace std::chrono_literals;
using namespace std::string_literals;

ROUTE_CASE("a peer that breaks the shape is cut off", route) {
    Pair pair;
    pair.open(route);
    const auto peer = pair.peer();
    CHECK_EQ(line_of(peer.call(outgoing(kEcho), kUntilItComes, [](const Json&) { return false; })),
             "no_answer"s);
    CHECK_EQ(line_of(peer.call(outgoing(kEcho), kUntilItComes)), "{}"s);
}

ROUTE_CASE("a quiet connection is kept by pings", route) {
    Pair pair;
    pair.caller.options.connection.ping_interval = 30ms;
    pair.open(route);
    const auto peer = pair.peer();
    CHECK_EQ(line_of(peer.call(outgoing(kEcho), kUntilItComes)), "{}"s);
    std::this_thread::sleep_for(400ms);
    CHECK(peer.route() == route);
    CHECK(!pair.caller.log_text().contains("閉じた"));
}

ROUTE_CASE("stop returns with work under way on both sides", route) {
    std::atomic<bool> entered = false;
    Pair pair;
    pair.provider.on(kWork, [&](Request&&, const Reply& reply) {
        entered = true;
        std::this_thread::sleep_for(50ms);
        reply.finish(cbor(Json::object()));
    });
    pair.open(route);
    Notes notes;
    pair.peer().send(outgoing(kWork), kUntilItComes, told(notes));
    CHECK(eventually([&] { return entered.load(); }));
    pair.provider.node->stop();
    CHECK_EQ(notes.next(), "lost no_answer"s);
    Notes second;
    const auto peer = pair.peer();
    pair.caller.node->stop();
    pair.caller.node->stop();
    peer.send(outgoing(kEcho), kUntilItComes, told(second));
    CHECK_EQ(second.next(), "lost not_sent"s);
    pair.caller.node = nullptr;
    peer.send(outgoing(kEcho), kUntilItComes, told(second));
    CHECK_EQ(second.next(), "lost not_sent"s);
}

TEST_CASE("the same PC is tried first, then the url") {
    Station provider("beta");
    provider.options.remote = RemoteListener{.address = "127.0.0.1", .port = 0};
    auto started = Node::start(provider.options);
    CHECK(started.node != nullptr);
    provider.node = std::move(started.node);
    Station caller("alpha");
    caller.open(Route::Local);
    const auto url = "wss://127.0.0.1:" + std::to_string(provider.node->remote_port());
    const auto near = caller.node->peer(
        {.service = "beta", .local_name = provider.options.local_name, .url = url});
    CHECK_EQ(line_of(near.call(outgoing(kEcho), kUntilItComes)), "{}"s);
    CHECK(near.route() == Route::Local);

    Station second("alpha");
    second.options.local_name += "-2";
    second.open(Route::Local);
    const auto far =
        second.node->peer({.service = "beta", .local_name = local_name_of("nobody"), .url = url});
    CHECK_EQ(line_of(far.call(outgoing(kEcho), kUntilItComes)), "{}"s);
    CHECK(far.route() == Route::Remote);
}

TEST_CASE("a name in use cannot be taken") {
    Station first("beta");
    first.open(Route::Local);
    Station second("beta");
    second.options.local = true;
    CHECK(Node::start(second.options).error == SetupError::Local);
    first.close();
    second.open(Route::Local);
}

TEST_CASE("options that cannot work are told at the start") {
    const auto error_with = [](const std::function<void(NodeOptions&)>& change) {
        Station station("beta");
        change(station.options);
        return Node::start(station.options).error;
    };
    CHECK(error_with([](NodeOptions& options) { options.service = "../x"; }) ==
          SetupError::Service);
    CHECK(error_with([](NodeOptions& options) { options.local_name = "a b"; }) ==
          SetupError::Service);
    CHECK(error_with([](NodeOptions& options) { options.peer_check = {}; }) ==
          SetupError::PeerCheck);
    CHECK(error_with([](NodeOptions& options) {
              options.identity.private_key_pem = identity_of("alpha").private_key_pem;
          }) == SetupError::Identity);
    CHECK(error_with([](NodeOptions& options) { options.connection.max_buffered = 1000; }) ==
          SetupError::Limits);
    CHECK(error_with([](NodeOptions& options) { options.tuning.ring_bytes = 100000; }) ==
          SetupError::Limits);
    CHECK(error_with([](NodeOptions& options) { options.workers = 0; }) == SetupError::Limits);
    CHECK(error_with([](NodeOptions& options) { options.verify = {}; }) == SetupError::Verifier);
    CHECK(error_with([](NodeOptions& options) {
              options.operations.push_back(options.operations[0]);
          }) == SetupError::Operations);
    CHECK(error_with([](NodeOptions& options) { options.operations[0].handle = {}; }) ==
          SetupError::Operations);
    CHECK(error_with([](NodeOptions& options) {
              options.remote = RemoteListener{.address = "not an address", .port = 0};
          }) == SetupError::Remote);
    CHECK(error_with([](NodeOptions&) {}) == SetupError::None);
}
