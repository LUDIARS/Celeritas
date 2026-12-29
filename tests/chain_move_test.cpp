// Domain: chain
// 続きを待つ要求を、同じ接続の中でも、別の接続へも移せること。
#include "testkit/chain_case.hpp"

#include <atomic>
#include <string>
#include <thread>
#include <utility>
#include <vector>

using namespace celeritas;
using namespace celeritas::test;
using namespace celeritas::test::chain_case;
using namespace std::chrono_literals;
using namespace std::string_literals;

namespace {
/** 名前付きパイプの名前は、それで張った接続が全部閉じるまで空かない。 */
#ifdef _WIN32
constexpr bool kNameHeldByConnections = true;
#else
constexpr bool kNameHeldByConnections = false;
#endif
} // namespace

ROUTE_CASE("a long chain moves to the new connection when the old one folds", route) {
    Notes notes;
    Provider provider(route);
    // 古い接続が残っていても、同じ名前で始められるなら、チェーンは切れずに移る。Windows の同じ PC
    // の経路では始められないので、古い口が上限で閉じた後に、チェーンが新しい口で続くことを見る
    const bool side_by_side = !kNameHeldByConnections || route == Route::Remote;
    provider.station.options.stop_drain = side_by_side ? 1min : 200ms;
    provider.open();
    const Consumer client(provider);
    ChainClient chains(client.peer, quick());
    chains.start(scene_request(), watch(notes));
    CHECK_EQ(started(notes), "advanced 1=running 1.1=running"s);

    // 同じ受付台帳を、新しい口へ引き継ぐ。古い口は、続きを待つ要求が移り終わるまで待つ
    if (auto& remote = provider.station.options.remote) remote->port = provider.station.port;
    const auto old = std::move(provider.station.node);
    const auto start = std::chrono::steady_clock::now();
    std::jthread stopping([&old] { old->stop(); });
    CHECK(eventually([&provider] {
        auto next = Node::start(provider.station.options);
        if (!next.node) return false; // 名前か port がまだ空いていない
        provider.station.node = std::move(next.node);
        return true;
    }));
    stopping.join();
    CHECK(std::chrono::steady_clock::now() - start < 30s); // 上限まで待っていない
    provider.done("1.1");
    provider.finish();
    CHECK_EQ(notes.until("ended"), "ended finished succeeded {\"scenes\":5}"s);
}

ROUTE_CASE("reading the same chain over and over keeps the connection", route) {
    constexpr int kReads = 300; // 待つのをやめた番号の上限 (256) より多い
    Provider provider(route);
    provider.declaration.wait_ms = 1;
    provider.open();
    // 下の 3 つは、接続が閉じるときにも書かれる
    std::atomic<int> answered = 0;
    std::atomic<bool> over = false;
    std::atomic<int> failed = 0;
    Consumer client(provider);
    // 続きを読む側。どの要求の応答でも push でも、終わりの封筒なら終える
    const auto read = [&over](const Json& body) {
        if (portus::parse_chain_envelope(body).value->state == portus::ChainState::pending)
            return Next::Pending;
        over = true;
        return Next::Finished;
    };
    const auto send = [&](std::uint16_t operation, const Json& params,
                          std::vector<Peer::Ticket> replaces) {
        return client.peer.send(outgoing(operation, params), kUntilItComes,
                                {.response =
                                     [&, read](const Json& body) {
                                         ++answered;
                                         return read(body);
                                     },
                                 .error = [&failed](const Refused&) { ++failed; },
                                 .push = read,
                                 .lost = [&failed](Lost, const std::string&) { ++failed; }},
                                std::move(replaces));
    };
    const auto request = scene_request();
    auto params = request.params;
    params.set("ctx", portus::to_json(request.context));
    auto last = send(kScene, params, {});
    CHECK_EQ(provider.notes.next(), "begin c-81"s);
    {
        // 読み直すたびに届け先が移る。その間も、行を足して push を送らせる
        std::jthread adding([&provider](const std::stop_token& stop) {
            for (int n = 0; !stop.stop_requested() && n < 150; ++n) {
                CHECK(provider.chains->advance(kKey, [n](ChainTree& tree, std::int64_t now) {
                    const auto added =
                        tree.add(kKey.call, running("more-" + std::to_string(n)), now);
                    CHECK(tree.finish(added.unit, now) == ChainChange::ok);
                }));
                std::this_thread::sleep_for(200us);
            }
        });
        for (int n = 1; n <= kReads; ++n) {
            CHECK(eventually([&] { return answered >= n || failed > 0; }));
            CHECK_EQ(failed.load(), 0);
            const portus::ReadChainRequest again{
                .chain = kKey.chain, .call = kKey.call, .after_seq = 0};
            last = send(portus::kReadChainOperation, portus::to_json(again), {last});
        }
    }
    provider.done("1.1");
    provider.finish();
    CHECK(eventually([&] { return over.load() || failed > 0; }));
    CHECK_EQ(failed.load(), 0);
    CHECK(!client.station.log_text().contains("閉じた"));
}
