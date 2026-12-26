// Domain: chain
// 仕事の側の事情で終わるチェーンと、別のチェーンを呼ぶチェーン。
#include "testkit/chain_case.hpp"

#include <memory>

using namespace celeritas;
using namespace celeritas::test;
using namespace celeritas::test::chain_case;
using namespace std::chrono_literals;
using namespace std::string_literals;

ROUTE_CASE("a chain past its deadline is told as timed out", route) {
    Provider provider(route);
    provider.declaration.timeout_ms = 400;
    Notes notes;
    provider.open();
    const Consumer client(provider);
    ChainClient chains(client.peer, quick());
    chains.start(scene_request(), watch(notes));
    CHECK_EQ(notes.until("ended"), "ended finished timed_out"s);
}

ROUTE_CASE("a begin that throws ends the chain instead of leaving it to time out", route) {
    Provider provider(route);
    provider.begin = [](const ChainKey&, const Request&) { throw std::runtime_error("SECRET"); };
    Notes notes;
    provider.open();
    const Consumer client(provider);
    ChainClient chains(client.peer, quick());
    chains.start(scene_request(), watch(notes));
    CHECK(notes.until("ended") == "ended finished failed");
}

/** 頼んだ側にも、自分のチェーンがある。つないだのは alpha だけで、beta は同じ接続で alpha を呼ぶ。
 */
ROUTE_CASE("a chain calls another chain back over the same connection", route) {
    // alpha の側: 部品を作るチェーン
    ChainService parts({});
    Station consumer("alpha");
    consumer.options.local = false;
    portus::ChainOperation make = declared();
    make.operation = 0x7f20;
    make.root_name = "part";
    for (auto& operation :
         parts.operations({{.declaration = make,
                            .errors = kErrors,
                            .not_compared = {},
                            .check = {},
                            .begin =
                                [&parts](const ChainKey& key, const Request&) {
                                    parts.advance(key, [&](ChainTree& tree, std::int64_t now) {
                                        (void)tree.start(key.call, now);
                                        (void)tree.set_data(Json::object({{"part", 7}}), now);
                                        (void)tree.finish(key.call, now);
                                    });
                                },
                            .runs_on = RunsOn::IoThread}})) {
        consumer.options.operations.push_back(std::move(operation));
    }

    std::unique_ptr<ChainClient> back;
    Provider provider(route);
    provider.begin = [&](const ChainKey& key, const Request&) {
        std::string unit;
        provider.chains->advance(key, [&](ChainTree& tree, std::int64_t now) {
            (void)tree.start(key.call, now);
            portus::UnitSpec call = running("call-part");
            call.req = portus::UnitRequest{
                .to = "alpha", .operation = "MakePart", .input = Json::object()};
            call.call_unit_limit = 8;
            unit = tree.add(key.call, call, now).unit;
        });
        ChainRelay relay;
        relay.unit = unit;
        relay.request = scene_request();
        relay.request.operation = make.operation;
        relay.filter = [](portus::ChainUnit&) {};
        relay.after = [unit, key](ChainTree& tree, std::int64_t now) {
            const auto* row = tree.find(unit);
            if (row == nullptr || !portus::is_terminal(row->status)) return;
            (void)tree.set_data(Json::object({{"got", portus::to_string(row->status)}}), now);
            (void)tree.finish(key.call, now);
        };
        CHECK(relay_chain(*provider.chains, key, *back, std::move(relay)).has_value());
        CHECK(!relay_chain(*provider.chains, key, *back, {}).has_value());
    };
    provider.open();
    back = std::make_unique<ChainClient>(provider.station.to("alpha"), quick());
    consumer.node = Node::start(consumer.options).node;
    Notes notes;
    ChainClient chains(consumer.to(provider.station), quick());
    chains.start(scene_request(), watch(notes));
    CHECK_EQ(notes.until("ended"), "ended finished succeeded {\"got\":\"succeeded\"}"s);
    // begin が終わるのを待ってから壊す
    provider.station.close();
    back->stop();
}

TEST_CASE("what has not been saved yet is saved before the service stops") {
    std::atomic<bool> works = false;
    std::atomic<int> tries = 0;
    std::atomic<bool> ended = false;
    Provider provider(Route::Local);
    provider.declaration.durable = true;
    provider.options.save = [&](const portus::ChainRecord& record) {
        tries += 1;
        if (works) ended = record.finished_at_ms.has_value();
        return works.load();
    };
    provider.open();
    const Consumer client(provider);
    ChainClient chains(client.peer, quick());
    auto request = scene_request();
    request.durable = true;
    chains.start(std::move(request), {});
    CHECK_EQ(provider.notes.next(), "begin c-81"s);
    provider.done("1.1");
    provider.finish();
    CHECK(eventually([&tries] { return tries > 0; })); // 書けなかったので、1 秒後にやり直すところ
    works = true;
    provider.station.close();
    provider.chains->stop();
    CHECK(ended.load());
    const int written = tries;
    CHECK(!provider.chains->advance(kKey, [](ChainTree&, std::int64_t) { CHECK(false); }));
    provider.chains->stop();
    CHECK_EQ(tries.load(), written);
}

TEST_CASE("a service whose store is broken still stops") {
    std::atomic<bool> gave_up = false;
    Provider provider(Route::Local);
    provider.declaration.durable = true;
    provider.options.save = [](const portus::ChainRecord&) { return false; };
    provider.options.log = [&gave_up](const std::string& line) {
        if (line.starts_with("celeritas: 止めるとき")) gave_up = true;
    };
    provider.open();
    const Consumer client(provider);
    ChainClient chains(client.peer, quick());
    auto request = scene_request();
    request.durable = true;
    chains.start(std::move(request), {});
    CHECK_EQ(provider.notes.next(), "begin c-81"s);
    provider.station.close();
    provider.chains->stop();
    CHECK(gave_up.load());
}
