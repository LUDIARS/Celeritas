// Domain: session
// 別のプロセスとの通信と、相手が落ちたときの気づき方。
#include "testkit/child.hpp"
#include "testkit/station.hpp"

#include <chrono>
#include <thread>

using namespace celeritas;
using namespace celeritas::test;
using namespace std::chrono_literals;
using namespace std::string_literals;

namespace {

/** 子: beta として待ち受け、落とされるまで答え続ける。 */
void serve(const std::string&) {
    Kept kept;
    Station station("beta");
    station.on(kWork, [&kept](Request&& request, Reply reply) {
        if (request.params.at("follow").is_bool())
            reply.pending(cbor(Json::object({{"at", 0}})), [] { return std::nullopt; });
        kept.add(std::move(reply));
    });
    station.options.remote = RemoteListener{.address = "127.0.0.1", .port = 0};
    station.node = Node::start(station.options).node;
    // 自分の port を、親の側へ知らせる
    const auto parent =
        station.node->peer({.service = "alpha", .local_name = local_name_of("alpha"), .url = {}});
    (void)parent.call(outgoing(kEcho, Json::object({{"port", station.node->remote_port()}})),
                      kUntilItComes);
    while (parent.route()) std::this_thread::sleep_for(10ms); // 親が居なくなれば終わる
}
const bool registered = [] {
    roles()["serve"] = serve;
    return true;
}();

struct Parent {
    Parent() {
        alpha.options.operations.clear();
        alpha.on(kEcho, [this](Request&& request, const Reply& reply) {
            port = static_cast<int>(request.params.at("port").as_number());
            reply.finish(cbor(Json::object()));
        });
        alpha.open(Route::Local);
        beta = std::make_unique<Child>("@serve:");
        CHECK(eventually([this] { return port != 0; }));
    }
    std::atomic<int> port = 0;
    Station alpha{"alpha"};
    std::unique_ptr<Child> beta;
    /** 子からの接続とは別に、こちらからもつなげる。 */
    Peer peer(Route route) {
        PeerAddress address{.service = "beta", .local_name = local_name_of("beta"), .url = {}};
        if (route == Route::Remote)
            address = {.service = "beta",
                       .local_name = {},
                       .url = "wss://127.0.0.1:" + std::to_string(port),
                       .local = false};
        return alpha.node->peer(address);
    }
};

} // namespace

TEST_CASE("two processes ask each other over one connection") {
    Parent parent;
    const auto peer = parent.peer(Route::Local);
    CHECK(peer.route() == Route::Local);
    for (int n = 0; n < 2000; ++n)
        CHECK_EQ(line_of(peer.call(outgoing(kEcho, Json::object({{"n", n}})), kUntilItComes)),
                 "{\"n\":" + std::to_string(n) + "}");
}

ROUTE_CASE("a killed process is noticed at once", route) {
    Parent parent;
    // 親は別のプロセスで動く alpha として、route の側からつなぐ
    Station caller("alpha");
    caller.options.local = false;
    caller.node = Node::start(caller.options).node;
    PeerAddress address{.service = "beta",
                        .local_name = local_name_of("beta"),
                        .url = "wss://127.0.0.1:" + std::to_string(parent.port),
                        .local = route == Route::Local};
    const auto peer = caller.node->peer(address);
    Notes silent;
    Notes followed;
    peer.send(outgoing(kWork), kUntilItComes, told(silent));
    peer.send(outgoing(kWork, Json::object({{"follow", true}})), kUntilItComes, told(followed));
    CHECK_EQ(followed.next(), "response {\"at\":0}"s);
    CHECK(peer.route() == route);
    parent.beta->kill();
    // ping は 30 秒おきで、pong は 1 時間待つ。それより先に来るのは、切れたことが伝わったから
    CHECK_EQ(silent.next(), "lost no_answer"s);
    CHECK_EQ(followed.next(), "lost interrupted"s);
    // 落ちた相手の名前と port は、すぐに使い直せる
    CHECK_EQ(line_of(peer.call(outgoing(kEcho), kUntilItComes)), "not_sent"s);
    parent.port = 0;
    parent.beta = std::make_unique<Child>("@serve:");
    CHECK(eventually([&] { return parent.port != 0; }));
    CHECK_EQ(line_of(parent.peer(Route::Local).call(outgoing(kEcho), kUntilItComes)), "{}"s);
}
