// Domain: chain
// 保存したチェーンを、再起動の後に続けること。
#include "testkit/chain_case.hpp"

#include <atomic>
#include <functional>
#include <memory>
#include <mutex>
#include <string>

using namespace celeritas;
using namespace celeritas::test;
using namespace celeritas::test::chain_case;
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
