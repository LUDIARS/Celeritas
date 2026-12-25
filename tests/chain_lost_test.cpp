// Domain: chain
// 再起動、届かなかった要求、期限の後に、知っていることだけを言うこと。
#include "testkit/chain_case.hpp"

#include <memory>
#include <mutex>
#include <thread>
#include <vector>

using namespace celeritas;
using namespace celeritas::test;
using namespace celeritas::test::chain_case;
using namespace std::chrono_literals;
using namespace std::string_literals;

ROUTE_CASE("a durable chain is saved before it is told, and a failed save is tried again", route) {
    std::mutex mutex;
    std::vector<portus::ChainRecord> saved;
    std::atomic<bool> works = false;
    std::atomic<int> tries = 0;
    Notes notes;
    portus::ChainRecord last;
    {
        Provider provider(route);
        provider.declaration.durable = true;
        provider.options.save = [&](const portus::ChainRecord& record) {
            tries += 1;
            if (!works) return false;
            const std::lock_guard lock(mutex);
            saved.push_back(record);
            return true;
        };
        provider.open();
        const Consumer client(provider);
        ChainClient chains(client.peer, quick());
        auto request = scene_request();
        request.durable = true;
        const auto id = chains.start(std::move(request), watch(notes));
        while (tries == 0) std::this_thread::sleep_for(1ms);
        std::this_thread::sleep_for(200ms); // 規定時間は過ぎたが、まだ何も書けていない
        CHECK(notes.quiet());
        works = true;
        CHECK_EQ(started(notes), "advanced 1=running 1.1=running"s);
        chains.cancel(id, "user-request");
        CHECK(notes.until("cancel") == "cancel requested");
        const std::lock_guard lock(mutex);
        last = saved.back();
        CHECK(!last.cancel_id.empty());
    }
    // 再起動の後は、途中だったチェーンを interrupted で終えて、読み直しに答える
    Provider restarted(route);
    restarted.declaration.durable = true;
    restarted.options.save = [](const portus::ChainRecord&) { return true; };
    restarted.open();
    CHECK(restarted.chains->restore(last, restarted.declaration));
    CHECK(!restarted.chains->restore(last, restarted.declaration));
    Notes after;
    const Consumer client(restarted);
    ChainClient chains(client.peer, quick());
    chains.start(scene_request(), watch(after));
    CHECK(after.until("ended").starts_with("ended finished failed"));
    CHECK(restarted.notes.quiet());
}

ROUTE_CASE("a chain lost in a restart is unknown, and is not run again on its own", route) {
    Notes notes;
    auto first = std::make_unique<Provider>(route);
    first->open();
    const Consumer client(*first);
    const auto port = first->station.port;
    ChainClient chains(client.peer, quick());
    chains.start(scene_request(), watch(notes));
    CHECK_EQ(started(notes), "advanced 1=running 1.1=running"s);
    first.reset();
    Provider second(route);
    second.station.port = port;
    second.open();
    CHECK_EQ(notes.next(), "ended unknown pending 1031"s); // CHAIN_NOT_FOUND
    CHECK(second.notes.quiet());
}

ROUTE_CASE("a request that never left is sent once the service is up", route) {
    Provider provider(route);
    provider.station.open(route);
    provider.station.close(); // port だけを決めて、居なくする
    Notes notes;
    const Consumer client(provider);
    ChainClient chains(client.peer, quick());
    chains.start(scene_request(), watch(notes));
    std::this_thread::sleep_for(100ms);
    CHECK(notes.quiet());
    provider.open();
    CHECK_EQ(started(notes), "advanced 1=running 1.1=running"s);

    // 期限までに届かなければ、副作用は無いと分かる。
    // 上の client は切れた後もつなぎ直すので、届いたかどうかが分からなくなる。使い回さない
    provider.station.close();
    const Consumer another(provider);
    Notes never;
    ChainClient lost(
        another.peer,
        {.first_retry_ms = 20, .longest_retry_ms = 50, .give_up_ms = 200, .now_ms = {}});
    auto request = scene_request();
    request.timing = {.wait_ms = 50, .timeout_ms = 100, .margin_ms = 50};
    lost.start(std::move(request), watch(never));
    CHECK_EQ(never.next(), "ended not_sent pending"s);
}

TEST_CASE("a chain given up while still connecting is not sent") {
    // 断られたと分かるまでの長さは OS で違う。つなぐ途中で期限が来ても、送っていないと言い切れる
    const SilentPeer silent;
    Station station("alpha");
    station.options.local = false;
    station.node = Node::start(station.options).node;
    Notes notes;
    ChainClient chains(
        silent.seen_from(*station.node),
        {.first_retry_ms = 20, .longest_retry_ms = 50, .give_up_ms = 200, .now_ms = {}});
    auto request = scene_request();
    // 期限が、応答を待つ間に来る
    request.timing = {.wait_ms = kUntilItComes.count(), .timeout_ms = 100, .margin_ms = 50};
    chains.start(std::move(request), watch(notes));
    CHECK_EQ(notes.next(), "ended not_sent pending"s);
}

TEST_CASE("a chain given up while its loss is on the way waits for it") {
    auto silent = std::make_unique<SilentPeer>();
    std::atomic<bool> held = true;
    std::atomic<bool> losing = false;
    Station station("alpha");
    station.options.local = false;
    station.node = Node::start(station.options).node;
    const auto peer = silent->seen_from(*station.node);
    // つなげなかった知らせは、出した順に伝わる。先に出した要求の知らせで、次のチェーンの分を止めておく
    const OnExit release([&held] { held = false; });
    peer.send(outgoing(kScene), kUntilItComes,
              {.response = {}, .error = {}, .push = {}, .lost = [&](Lost, const std::string&) {
                   losing = true;
                   while (held) std::this_thread::sleep_for(1ms);
               }});
    Notes notes;
    ChainClient chains(
        peer, {.first_retry_ms = 20, .longest_retry_ms = 50, .give_up_ms = 200, .now_ms = {}});
    auto request = scene_request();
    request.timing = {.wait_ms = kUntilItComes.count(), .timeout_ms = 100, .margin_ms = 50};
    chains.start(std::move(request), watch(notes));
    std::this_thread::sleep_for(100ms); // 要求が、つなぐのを待つ列に並ぶまで
    silent.reset();
    CHECK(eventually([&] { return losing.load(); }));
    std::this_thread::sleep_for(500ms); // 期限は過ぎたが、送ったかどうかの知らせがまだ来ない
    held = false;
    CHECK_EQ(notes.next(), "ended not_sent pending"s);
}
