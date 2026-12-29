// Domain: chain
// チェーンが終わる所と、同じチェーンの読み直しが重なっても、接続が切れないこと。
#include "session/reply.hpp"
#include "testkit/chain_case.hpp"
#include "testkit/paper_line.hpp"

#include <atomic>
#include <future>
#include <memory>
#include <string>
#include <thread>

using namespace celeritas;
using namespace celeritas::test;
using namespace celeritas::test::chain_case;
using namespace std::string_literals;

ROUTE_CASE("reading a chain as it ends keeps the connection", route) {
    Provider provider(route);
    provider.declaration.wait_ms = 1;
    auto& options = provider.station.options;
    options.workers = 1; // 読み直しに答え終えたことを、次の要求が動いたことで知る
    std::promise<void> read_now;
    std::promise<void> send_now;
    options.verify = [verify = options.verify,
                      go = read_now.get_future().share()](const Credentials& credentials) {
        if (credentials.operation == portus::kReadChainOperation) go.wait();
        return verify(credentials);
    };
    // 送る糸を止めて、最後の push を、取り出す前のまま待たせる
    provider.station.on(
        kWork,
        [&notes = provider.notes, go = send_now.get_future().share()](Request&&,
                                                                      const Reply& reply) {
            notes.add("held");
            go.wait();
            reply.finish(cbor(Json::object()));
        },
        RunsOn::IoThread);
    constexpr std::uint16_t kAfterRead = 0x7f03;
    provider.station.on(kAfterRead, [&notes = provider.notes](Request&&, const Reply& reply) {
        notes.add("read");
        reply.finish(cbor(Json::object()));
    });
    provider.open();
    Consumer client(provider);
    const Notes notes;
    const auto events = [&notes](const std::string& name) {
        const auto read = [notes, name](const Json& body) {
            const auto state = portus::parse_chain_envelope(body).value->state;
            notes.add(name + " " + portus::to_string(state));
            return state == portus::ChainState::pending ? Next::Pending : Next::Finished;
        };
        return Events{
            .response = read, .push = read, .lost = [notes, name](Lost, const std::string& reason) {
                notes.add(name + " lost " + reason);
            }};
    };
    const auto request = scene_request();
    auto params = request.params;
    params.set("ctx", portus::to_json(request.context));
    const auto first = client.peer.send(outgoing(kScene, params), kUntilItComes, events("first"));
    CHECK_EQ(provider.notes.next(), "begin c-81"s);
    CHECK_EQ(notes.next(), "first pending"s);
    const portus::ReadChainRequest again{.chain = kKey.chain, .call = kKey.call, .after_seq = 0};
    client.peer.send(outgoing(portus::kReadChainOperation, portus::to_json(again)), kUntilItComes,
                     events("again"), {first});
    client.peer.send(outgoing(kAfterRead), kUntilItComes, {});
    client.peer.send(outgoing(kWork), kUntilItComes, {});
    CHECK_EQ(provider.notes.next(), "held"s);
    CHECK(provider.chains->advance(kKey, [](ChainTree& tree, std::int64_t now) {
        CHECK(tree.set_result("1.1", Json::object()) == ChainChange::ok);
        CHECK(tree.finish("1.1", now) == ChainChange::ok);
        CHECK(tree.set_data(Json::object(), now) == ChainChange::ok);
        CHECK(tree.finish(kKey.call, now) == ChainChange::ok);
    }));
    read_now.set_value();
    CHECK_EQ(provider.notes.next(), "read"s);
    send_now.set_value();
    CHECK_EQ(notes.next(), "again succeeded"s);
    CHECK_EQ(line_of(client.peer.call(outgoing(kEcho), kUntilItComes)), "{}"s);
    CHECK_EQ(client.station.log_text(), ""s);
}

TEST_CASE("the last push gives way even after it has been taken") {
    paper::Asking asking;
    paper::Line line(asking.outbound);
    ChainServiceOptions options;
    options.max_frame_length = 65536;
    ChainService chains(options);
    const auto operations =
        chains.operations({{.declaration = declared(),
                            .errors = kErrors,
                            .not_compared = {},
                            .check = {},
                            .begin = [&chains](const ChainKey& key, const Request&) {
                                chains.advance(key, [&key](ChainTree& tree, std::int64_t now) {
                                    CHECK(tree.start(key.call, now) == ChainChange::ok);
                                });
                            }}});
    // 接続から取り出す所を試験が受け持つので、要求も手で作る
    const auto ask = [&](std::uint16_t id, std::uint16_t operation, const Json& params) {
        auto exchange = std::make_shared<detail::Inbound::Exchange>(id, kErrors);
        const Reply reply(std::make_shared<Reply::State>(line.inbound, exchange));
        std::ranges::find(operations, operation, &Operation::number)
            ->handle({.caller = {.service = kKey.service, .subject = std::nullopt},
                      .operation = operation,
                      .contract_version = 1,
                      .params = params,
                      .received_at = std::chrono::steady_clock::now()},
                     reply);
        return exchange;
    };
    const auto request = scene_request();
    auto params = request.params;
    params.set("ctx", portus::to_json(request.context));
    const auto read = portus::to_json(
        portus::ReadChainRequest{.chain = kKey.chain, .call = kKey.call, .after_seq = 0});
    const auto begun = ask(1, kScene, params);
    const auto waiting = ask(2, portus::kReadChainOperation, read);
    CHECK(chains.advance(kKey, [](ChainTree& tree, std::int64_t now) {
        CHECK(tree.set_data(Json::object({{"scenes", 5}}), now) == ChainChange::ok);
        CHECK(tree.finish(kKey.call, now) == ChainChange::ok);
    }));
    const auto source = waiting->source;
    CHECK((*source)()->last); // 取り出したが、まだ送っていない
    CHECK(waiting->open);
    ask(3, portus::kReadChainOperation, read);
    CHECK(!waiting->open); // もう送れない
    line.route->settle();
    CHECK_EQ(paper::told_by(*line.route), " response2 response1. response3."s);
    chains.stop();
}

ROUTE_CASE("chains that end while they are read never cut the connection", route) {
    constexpr int kChains = 100;
    Provider provider(route);
    provider.declaration.wait_ms = 1;
    provider.open();
    // 下の 3 つは、接続が閉じるときにも書かれる
    std::atomic<int> begun = 0;
    std::atomic<int> ended = 0;
    std::atomic<bool> cut = false;
    Consumer client(provider);
    const auto lost = [&cut](Lost, const std::string&) { cut = true; };
    const auto read = [&ended](const Json& body) {
        if (portus::parse_chain_envelope(body).value->state == portus::ChainState::pending)
            return Next::Pending;
        ++ended;
        return Next::Finished;
    };
    for (int n = 1; n <= kChains; ++n) {
        auto request = scene_request();
        request.context.chain = "c-" + std::to_string(n);
        auto params = request.params;
        params.set("ctx", portus::to_json(request.context));
        const auto first = client.peer.send(outgoing(kScene, params), kUntilItComes,
                                            {.response =
                                                 [&begun](const Json&) {
                                                     ++begun;
                                                     return Next::Pending;
                                                 },
                                             .lost = lost});
        CHECK(eventually([&] { return begun >= n || cut; }));
        CHECK(!cut);
        CHECK_EQ(provider.notes.next(), "begin " + request.context.chain);
        const ChainKey key{.service = kKey.service, .chain = request.context.chain, .call = "1"};
        // 終わりの push を取り出して送る所と、読み直しに答える所を、重ねる
        std::jthread finishing([&provider, &key] {
            provider.done("1.1", key);
            provider.finish(key);
        });
        const portus::ReadChainRequest again{.chain = key.chain, .call = key.call, .after_seq = 0};
        client.peer.send(outgoing(portus::kReadChainOperation, portus::to_json(again)),
                         kUntilItComes, {.response = read, .push = read, .lost = lost}, {first});
        CHECK(eventually([&] { return ended >= n || cut; }));
        finishing.join();
        CHECK(!client.station.log_text().contains("閉じた"));
    }
    CHECK_EQ(line_of(client.peer.call(outgoing(kEcho), kUntilItComes)), "{}"s);
}
