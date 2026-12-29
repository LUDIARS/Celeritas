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
    pair.provider.options.stop_drain = 0ms; // 待たずに切る
    pair.caller.options.stop_drain = 0ms;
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

namespace {
/** 先に揃った方が閉じるので、もう一方には「切れた」とだけ見える。 */
bool folded(Pair& pair) {
    return eventually([&pair] {
        return (pair.provider.log_text() + pair.caller.log_text()).contains("両方向を終えた");
    });
}

/** 答えを溜めている間に止め、受けた要求の答えが、最後の 1 バイトまで届くことを見る。 */
void answers_before_it_stops(Route route, bool shared_memory) {
    constexpr std::size_t kRequests = 8;
    Kept kept;
    std::atomic<std::size_t> whole = 0;
    std::atomic<int> lost = 0;
    const std::string big(900'000, 'x');
    Pair pair; // 上のものは、接続が閉じるときにも書かれる
    pair.provider.options.stop_drain = 1min;
    for (auto* station : {&pair.provider, &pair.caller})
        station->options.tuning.shared_memory = shared_memory;
    pair.provider.on(kWork, [&kept](Request&&, Reply reply) { kept.add(std::move(reply)); });
    pair.open(route);
    const auto port = pair.provider.port;
    for (std::size_t n = 0; n < kRequests; ++n) {
        pair.peer().send(outgoing(kWork), kUntilItComes,
                         {.response =
                              [&](const Json& body) {
                                  whole += body.at("blob").as_string() == big ? 1 : 0;
                                  return Next::Finished;
                              },
                          .lost = [&lost](Lost, const std::string&) { ++lost; }});
    }
    const auto replies = kept.wait(kRequests);
    std::jthread stopping([&pair] { pair.provider.node->stop(); });
    for (const auto& reply : replies) CHECK(reply.finish(cbor(Json::object({{"blob", big}}))));
    stopping.join();
    CHECK(eventually([&] { return whole + static_cast<std::size_t>(lost) == kRequests; }));
    CHECK_EQ(whole.load(), kRequests);
    CHECK(folded(pair));

    // 同じ名前で始まり直せば、次の要求でつながる
    pair.provider.close();
    pair.provider.port = port;
    pair.provider.open(route);
    CHECK_EQ(line_of(pair.peer().call(outgoing(kEcho), kUntilItComes)), "{}"s);
}
} // namespace

ROUTE_CASE("stop answers what it took, to the last byte", route) {
    answers_before_it_stops(route, false);
}

TEST_CASE("stop answers what it took, to the last byte [shared memory]") {
    answers_before_it_stops(Route::Local, true);
}

ROUTE_CASE("an idle connection folds at once", route) {
    Pair pair;
    pair.provider.options.stop_drain = 1min;
    pair.open(route);
    CHECK_EQ(line_of(pair.peer().call(outgoing(kEcho), kUntilItComes)), "{}"s);
    const auto start = std::chrono::steady_clock::now();
    pair.provider.node->stop();
    CHECK(std::chrono::steady_clock::now() - start < 30s);
    CHECK(folded(pair));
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

TEST_CASE("a stopped node gives its name back before it is gone") {
    Station first("beta");
    first.open(Route::Local);
    first.node->stop();
    Station second("beta");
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
