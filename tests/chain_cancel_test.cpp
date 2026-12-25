// Domain: chain
// 取消と、知らせを受けるのをやめること。
#include "testkit/chain_case.hpp"

#include <mutex>
#include <thread>

using namespace celeritas;
using namespace celeritas::test;
using namespace celeritas::test::chain_case;
using namespace std::chrono_literals;
using namespace std::string_literals;

ROUTE_CASE("a cancel reaches the work, and the chain ends when it has stopped", route) {
    Provider provider(route);
    Notes notes;
    provider.open();
    const Consumer client(provider);
    ChainClient chains(client.peer, quick());
    ChainClient::Id id = 0;
    std::atomic<bool> asked = false;
    std::mutex ready;
    auto events = watch(notes);
    // ChainEvents の中から頼んでもよい
    events.advanced = [&](const portus::ChainCall&, const portus::ChainEnvelope&) {
        if (asked.exchange(true)) return;
        const std::lock_guard lock(ready); // start が番号を返す前に呼ばれることがある
        chains.cancel(id, "user-request");
    };
    {
        const std::lock_guard lock(ready);
        id = chains.start(scene_request(), std::move(events));
    }
    CHECK_EQ(notes.next(), "cancel requested"s);
    CHECK_EQ(provider.notes.next(), "begin c-81"s);
    CHECK_EQ(provider.notes.next(), "stop c-81 1.1"s);
    CHECK_EQ(provider.notes.next(), "stop c-81 1"s);
    provider.chains->advance(kKey, [](ChainTree& tree, std::int64_t now) {
        CHECK(tree.confirm_cancelled("1.1", portus::UnitEffect::none, now) == ChainChange::ok);
        CHECK(tree.confirm_cancelled("1", portus::UnitEffect::none, now) == ChainChange::ok);
    });
    CHECK_EQ(notes.next(), "ended finished cancelled"s);
}

ROUTE_CASE("a forgotten chain says nothing more, and the work goes on", route) {
    Provider provider(route);
    Notes notes;
    provider.open();
    const Consumer client(provider);
    ChainClient chains(client.peer, quick());
    const auto id = chains.start(scene_request(), watch(notes));
    CHECK_EQ(started(notes), "advanced 1=running 1.1=running"s);
    chains.forget(id);
    provider.done("1.1");
    provider.finish();
    Notes again;
    chains.start(scene_request(), watch(again));
    CHECK(again.until("ended") == "ended finished succeeded {\"scenes\":5}");
    CHECK(notes.quiet());
}

ROUTE_CASE("a cancel that overtakes its chain is asked again", route) {
    std::atomic<bool> held = true;
    Provider provider(route);
    const OnExit release([&held] { held = false; });
    provider.check = [&held](const Request&) -> std::optional<Refusal> {
        while (held) std::this_thread::sleep_for(1ms);
        return std::nullopt;
    };
    provider.open();
    Notes notes;
    const Consumer client(provider);
    ChainClient chains(client.peer, quick());
    const auto id = chains.start(scene_request(), watch(notes));
    CHECK(eventually([&] { return client.peer.route().has_value(); }));
    std::this_thread::sleep_for(50ms);
    chains.cancel(id, "user-request");
    std::this_thread::sleep_for(100ms);
    CHECK(notes.quiet());
    held = false;
    CHECK_EQ(notes.until("cancel"), "cancel requested"s);
}
