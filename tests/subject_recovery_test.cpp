// Domain: verification
#include "testkit/chain_case.hpp"

#include <atomic>
#include "subject_transport.hpp"
#include <future>

using namespace celeritas;
using namespace celeritas::test;
using namespace celeritas::test::chain_case;
using namespace std::chrono_literals;

ROUTE_CASE("service chain rereads its own terminal after sibling authorization ends", route) {
    std::atomic<int> begins{0}, reads{0};
    std::atomic<bool> cancelled{false}, same_generation{false}, new_generation{false};
    std::weak_ptr<const ConnectionState> original, recovered;
    std::mutex mutex;
    Notes progress;
    SubjectTransport transport(route == Route::Local);
    Provider provider(route);
    provider.begin = [&, begin = provider.begin](const auto& key, const auto& req) {
        ++begins;
        begin(key, req);
    };
    auto& options = provider.station.options;
    const bool shared = route == Route::Local && use_subject_shared_memory();
    options.tuning.shared_memory = shared;
    options.verify = [&, verify = options.verify](const Credentials& c) {
        auto caller = verify(c);
        if (!caller) return caller;
        const std::lock_guard lock(mutex);
        if (c.operation == kScene) original = c.connection;
        if (c.operation == portus::kReadChainOperation) {
            ++reads;
            new_generation = original.owner_before(c.connection) || c.connection.owner_before(original);
            if (new_generation) recovered = c.connection;
        }
        if (c.operation == kWork) {
            same_generation = original.lock() == c.connection.lock() && c.connection_open();
            caller->authorize = [&](SubjectUse) { return !cancelled.load(); };
        }
        return caller;
    };
    provider.station.on(kWork, [&](Request&&, Reply reply) {
        cancelled = true;
        reply.finish(cbor(Json::object()));
    });
    provider.open();
    Station client("alpha");
    client.options.local = false;
    client.options.tuning.shared_memory = shared;
    client.node = Node::start(client.options).node;
    CHECK(client.node);
    const auto peer = route == Route::Local ? client.to(provider.station)
                                            : client.node->peer({.service = "beta",
        .url = "wss://127.0.0.1:" + std::to_string(provider.station.port), .local = false});
    ChainClient chains(peer, quick());
    chains.start(scene_request(), watch(progress));
    CHECK(started(progress) == "advanced 1=running 1.1=running");
    const auto denied = peer.call(outgoing(kWork, Json::object(), kPersonSecret), 4s);
    CHECK(!denied.body && denied.lost == Lost::NoAnswer);
    CHECK(same_generation);
    CHECK(eventually([&] { return reads.load() > 0 && new_generation.load(); }));
    provider.done("1.1");
    provider.finish();
    CHECK(progress.until("ended") == "ended finished succeeded {\"scenes\":5}");
    CHECK(begins == 1);
    CHECK(progress.quiet());
    if (route == Route::Local) {
        client.close();
        provider.station.close();
        CHECK(transport.matches(shared));
        CHECK(transport.observed_accept(original));
        CHECK(transport.observed_accept(recovered));
    }
}
