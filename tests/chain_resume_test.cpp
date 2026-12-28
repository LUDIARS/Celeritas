// Domain: chain
// 保存したチェーンを、再起動の後に続けること。
#include "testkit/chain_case.hpp"

#include <atomic>
#include <functional>
#include <memory>
#include <mutex>
#include <string>
#include <thread>

using namespace celeritas;
using namespace celeritas::test;
using namespace celeritas::test::chain_case;
using namespace std::chrono_literals;
using namespace std::string_literals;

namespace {

/** 最後に保存した記録。Thread-safety: thread-safe */
class Shelf {
public:
    std::function<bool(const portus::ChainRecord&)> save() {
        return [this](const portus::ChainRecord& record) {
            const std::lock_guard lock(mutex_);
            last_ = record;
            return true;
        };
    }
    portus::ChainRecord last() const {
        const std::lock_guard lock(mutex_);
        return last_;
    }

private:
    mutable std::mutex mutex_;
    portus::ChainRecord last_;
};

void make_durable(Provider& provider, Shelf& shelf) {
    provider.declaration.durable = true;
    provider.options.save = shelf.save();
}

ChainRequest durable_request() {
    auto out = scene_request();
    out.durable = true;
    return out;
}

/** 単位 1.1 が動いている所で止まったサービスの記録。 */
portus::ChainRecord stopped_halfway(Route route) {
    Shelf shelf;
    Provider provider(route);
    make_durable(provider, shelf);
    provider.open();
    const Consumer client(provider);
    Notes notes;
    ChainClient chains(client.peer, quick());
    chains.start(durable_request(), watch(notes));
    CHECK_EQ(started(notes), "advanced 1=running 1.1=running"s);
    return shelf.last();
}

bool finished(Provider& provider) {
    bool out = false;
    CHECK(provider.chains->advance(
        kKey, [&out](ChainTree& tree, std::int64_t) { out = tree.finished(); }));
    return out;
}

} // namespace

ROUTE_CASE("a durable chain goes on after a restart, and reaches the one who asked", route) {
    Notes notes;
    Shelf shelf;
    auto first = std::make_unique<Provider>(route);
    make_durable(*first, shelf);
    first->open();
    const Consumer client(*first);
    const auto port = first->station.port;
    ChainClient chains(client.peer, quick());
    chains.start(durable_request(), watch(notes));
    CHECK_EQ(started(notes), "advanced 1=running 1.1=running"s);
    first.reset();

    Provider second(route);
    second.station.port = port;
    make_durable(second, shelf);
    second.prepare();
    CHECK(second.chains->restore(shelf.last(), second.declaration, portus::ChainRestore::resume));
    CHECK(!finished(second));
    second.open();
    second.done("1.1");
    second.finish();
    CHECK_EQ(notes.until("ended"), "ended finished succeeded {\"scenes\":5}"s);
    CHECK(second.notes.quiet()); // begin はもう一度呼ばれない
    CHECK(shelf.last().finished_at_ms.has_value());
}

ROUTE_CASE("a long chain moves to the new connection when the old one folds", route) {
    Notes notes;
    Provider provider(route);
    provider.station.options.stop_drain = 1min;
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

TEST_CASE("a restored chain is interrupted unless the service says to go on") {
    const auto record = stopped_halfway(Route::Local);
    Shelf shelf;
    Provider provider(Route::Local);
    make_durable(provider, shelf);
    provider.prepare();
    CHECK(provider.chains->restore(record, provider.declaration));
    CHECK(finished(provider));
}

TEST_CASE("a cancelled chain does not go on after a restart") {
    auto record = stopped_halfway(Route::Local);
    record.cancel_id = "x-1";
    Shelf shelf;
    Provider provider(Route::Local);
    make_durable(provider, shelf);
    provider.prepare();
    CHECK(provider.chains->restore(record, provider.declaration, portus::ChainRestore::resume));
    CHECK(finished(provider));
}

TEST_CASE("a resumed chain still ends at its own deadline") {
    const auto record = stopped_halfway(Route::Local);
    Shelf shelf;
    std::atomic<std::int64_t> now = record.deadline_ms - 100;
    Provider provider(Route::Local);
    make_durable(provider, shelf);
    provider.options.now_ms = [&now] { return now.load(); };
    provider.prepare();
    CHECK(provider.chains->restore(record, provider.declaration, portus::ChainRestore::resume));
    now = record.deadline_ms;
    // こちらからは触らない。期限で終わったことが、保存される
    CHECK(eventually([&shelf] { return shelf.last().finished_at_ms.has_value(); }));
    CHECK(shelf.last().envelope.state == portus::ChainState::timed_out);
}

ROUTE_CASE("a chain built again after a restart takes new units, and goes on where it was", route) {
    Notes notes;
    Shelf shelf;
    auto first = std::make_unique<Provider>(route);
    make_durable(*first, shelf);
    first->declaration.required_units = 3;
    first->open();
    const Consumer client(*first);
    const auto port = first->station.port;
    ChainClient chains(client.peer, quick());
    chains.start(durable_request(), watch(notes));
    CHECK_EQ(started(notes), "advanced 1=running 1.1=running"s);
    first.reset();

    const auto build = [](ChainTree& tree, std::int64_t now) {
        CHECK(tree.start("1", now) == ChainChange::ok);
        CHECK(tree.add("1", running("work"), now).change == ChainChange::ok);
        CHECK(tree.finish("1.1", now) == ChainChange::ok); // 止まっている間に終わっていた
        CHECK(tree.add("1", running("next"), now).change == ChainChange::ok);
    };
    Provider second(route);
    second.station.port = port;
    make_durable(second, shelf);
    second.declaration.required_units = 3;
    second.prepare();
    CHECK(second.chains->rebuild(shelf.last(), second.declaration, build));
    second.open();
    second.done("1.2");
    second.finish();
    CHECK_EQ(notes.until("ended"), "ended finished succeeded {\"scenes\":5}"s);
    CHECK(second.notes.quiet());
}

TEST_CASE("a chain that can not be built again is left to restore") {
    const auto record = stopped_halfway(Route::Local);
    Shelf shelf;
    Provider provider(Route::Local);
    make_durable(provider, shelf);
    provider.prepare();
    // 保存した単位 1.1 が無い
    CHECK(!provider.chains->rebuild(record, provider.declaration, [](ChainTree&, std::int64_t) {}));
    CHECK(provider.chains->restore(record, provider.declaration));
    CHECK(finished(provider));
}
