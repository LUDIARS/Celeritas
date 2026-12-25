// Domain: chain
// チェーンを実際の経路で始めて、終わりまで受け取る。
#include "testkit/chain_case.hpp"

using namespace celeritas;
using namespace celeritas::test;
using namespace celeritas::test::chain_case;
using namespace std::chrono_literals;
using namespace std::string_literals;

ROUTE_CASE("a chain that ends in time is answered once", route) {
    Provider provider(route);
    provider.declaration.wait_ms = kUntilItComes.count();
    provider.begin = [&provider](const ChainKey& key, const Request& request) {
        provider.chains->advance(key, [&](ChainTree& tree, std::int64_t now) {
            (void)tree.start(key.call, now);
            (void)tree.set_data(Json::object({{"scene", request.params.at("scene")}}), now);
            (void)tree.finish(key.call, now);
        });
    };
    Notes notes;
    provider.open();
    const Consumer client(provider);
    ChainClient chains(client.peer, quick());
    chains.start(scene_request(), watch(notes));
    CHECK_EQ(notes.next(), "advanced 1=succeeded"s);
    CHECK_EQ(notes.next(), "ended finished succeeded {\"scene\":\"s1\"}"s);
    client.station.node->stop();
    CHECK(notes.quiet());
}

ROUTE_CASE("a chain over its wait time answers pending, and the rest is pushed", route) {
    Provider provider(route);
    Notes notes;
    provider.open();
    const Consumer client(provider);
    ChainClient chains(client.peer, quick());
    chains.start(scene_request(), watch(notes));
    CHECK_EQ(started(notes), "advanced 1=running 1.1=running"s);
    provider.done("1.1");
    CHECK_EQ(notes.next(), "advanced 1=running 1.1=succeeded"s);
    provider.add("details"); // 開始だけの変化も、少し遅れて届く
    CHECK_EQ(notes.next(), "advanced 1=running 1.1=succeeded 1.2=running"s);
    provider.done("1.2");
    provider.finish();
    CHECK(notes.until("ended") == "ended finished succeeded {\"scenes\":5}");
    CHECK(!provider.chains->advance({.service = "alpha", .chain = "c-0", .call = "1"},
                                    [](ChainTree&, std::int64_t) {}));
}

ROUTE_CASE("after a cut the client reads the rest of the chain, and nothing runs twice", route) {
    Provider provider(route);
    Notes notes;
    provider.open();
    const Consumer client(provider);
    ChainClient chains(client.peer, quick());
    chains.start(scene_request(), watch(notes));
    CHECK_EQ(started(notes), "advanced 1=running 1.1=running"s);
    CHECK_EQ(provider.notes.next(), "begin c-81"s);
    for (int round = 2; round < 5; ++round) {
        provider.cut();
        provider.done("1." + std::to_string(round - 1));
        provider.add("more");
        const auto running_now = "1." + std::to_string(round) + "=running";
        for (auto line = notes.next(); !line.ends_with(running_now); line = notes.next())
            CHECK(line.starts_with("advanced"));
    }
    provider.done("1.4");
    provider.finish();
    CHECK(notes.until("ended") == "ended finished succeeded {\"scenes\":5}");
    CHECK(provider.notes.quiet());
}

ROUTE_CASE("the same request joins the running chain, and other content is a conflict", route) {
    Provider provider(route);
    Notes first;
    Notes second;
    Notes other;
    provider.open();
    const Consumer client(provider);
    ChainClient chains(client.peer, quick());
    chains.start(scene_request(), watch(first));
    CHECK_EQ(started(first), "advanced 1=running 1.1=running"s);
    chains.start(scene_request(), watch(second));
    CHECK_EQ(started(second), "advanced 1=running 1.1=running"s);
    auto changed = scene_request();
    changed.params = Json::object({{"scene", "s2"}});
    chains.start(std::move(changed), watch(other));
    CHECK_EQ(other.next(), "ended refused pending 1029"s); // CHAIN_CONFLICT
    provider.done("1.1");
    provider.finish();
    CHECK(second.until("ended") == "ended finished succeeded {\"scenes\":5}");
    CHECK_EQ(provider.notes.next(), "begin c-81"s);
    CHECK(provider.notes.quiet());
}

ROUTE_CASE("an envelope over one frame is sent in pieces", route) {
    Provider provider(route);
    Notes notes;
    provider.open();
    const Consumer client(provider);
    ChainClient chains(client.peer, quick());
    chains.start(scene_request(), watch(notes));
    CHECK_EQ(started(notes), "advanced 1=running 1.1=running"s);
    provider.chains->advance(kKey, [](ChainTree& tree, std::int64_t now) {
        for (int n = 0; n < 20; ++n) {
            const auto added = tree.add("1", running("part"), now);
            CHECK(tree.set_result(added.unit, Json::object({{"pad", std::string(15000, 'x')}})) ==
                  ChainChange::ok);
            CHECK(tree.finish(added.unit, now) == ChainChange::ok);
        }
    });
    provider.done("1.1");
    provider.finish();
    const auto last = [&] {
        std::string previous;
        for (auto line = notes.next();; line = notes.next()) {
            if (line.starts_with("ended") || line == "nothing") return previous + " / " + line;
            previous = line;
        }
    }();
    CHECK(last.contains("1.21=succeeded") &&
          last.ends_with("ended finished succeeded {\"scenes\":5}"));

    // 終わった後に全部を読み直しても、分けて届く
    Notes again;
    const Consumer other(provider);
    ChainClient late(other.peer, quick());
    late.start(scene_request(), watch(again));
    CHECK(again.until("ended") == "ended finished succeeded {\"scenes\":5}");
}
