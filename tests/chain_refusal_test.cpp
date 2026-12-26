// Domain: chain
// 断ることと、ほかの相手にチェーンの有無を教えないこと。
#include "testkit/chain_case.hpp"

#include <atomic>
#include <memory>

using namespace celeritas;
using namespace celeritas::test;
using namespace celeritas::test::chain_case;
using namespace std::chrono_literals;
using namespace std::string_literals;

ROUTE_CASE("what the service does not allow is refused before anything starts", route) {
    Provider provider(route);
    provider.check = [](const Request& request) -> std::optional<Refusal> {
        if (request.params.at("scene").as_string() == "secret")
            return Refusal{.code = 0x7f09, .message = "no"};
        return std::nullopt;
    };
    Notes notes;
    provider.open();
    const Consumer client(provider);
    ChainClient chains(client.peer, quick());
    auto refused = scene_request();
    refused.params = Json::object({{"scene", "secret"}});
    chains.start(std::move(refused), watch(notes));
    CHECK_EQ(notes.next(), "ended refused pending 32521"s);
    const auto raw = client.peer.call({.operation = kScene,
                                       .contract_version = 1,
                                       .service_auth = kServiceSecret,
                                       .subject_auth = {},
                                       .params = cbor(Json::object({{"scene", "s1"}}))},
                                      kUntilItComes);
    CHECK(raw.refused && raw.refused->code == 0x0403); // ctx が無い
    CHECK(provider.notes.quiet());
}

ROUTE_CASE("ReadChain and CancelChain do not tell others that a chain exists", route) {
    Provider provider(route);
    Notes notes;
    provider.open();
    const Consumer client(provider);
    ChainClient chains(client.peer, quick());
    chains.start(scene_request(kPersonSecret), watch(notes));
    CHECK_EQ(started(notes), "advanced 1=running 1.1=running"s);
    const auto ask_code = [&](std::uint16_t operation, const Json& params) {
        const auto answer = client.peer.call({.operation = operation,
                                              .contract_version = 1,
                                              .service_auth = kServiceSecret,
                                              .subject_auth = {},
                                              .params = cbor(params)},
                                             kUntilItComes);
        return answer.refused ? answer.refused->code : 0;
    };
    // 同じサービスでも、利用者が違う
    CHECK_EQ(ask_code(0x0401, Json::object({{"chain", "c-81"}, {"call", "1"}, {"afterSeq", 0}})),
             0x0407);
    CHECK_EQ(
        ask_code(0x0402,
                 Json::object(
                     {{"chain", "c-81"}, {"call", "1"}, {"cancelId", "x"}, {"reason", "stop"}})),
        0x0407);
    CHECK_EQ(ask_code(0x0401, Json::object({{"chain", "c-81"}})), 0x0403);
    CHECK_EQ(ask_code(0x0402, Json::object()), 0x0403);
    provider.done("1.1");
    provider.finish();
    CHECK(notes.until("ended") == "ended finished succeeded {\"scenes\":5}");
}

ROUTE_CASE("a revoked user gets the end of the chain and nothing else", route) {
    Provider provider(route);
    provider.options.host.subject_valid = [&provider](const std::string&) {
        return provider.subject_valid.load();
    };
    Notes notes;
    provider.open();
    const Consumer client(provider);
    ChainClient chains(client.peer, quick());
    chains.start(scene_request(kPersonSecret), watch(notes));
    CHECK_EQ(started(notes), "advanced 1=running 1.1=running"s);
    provider.subject_valid = false;
    provider.chains->revoke_subject("person-1");
    CHECK_EQ(provider.notes.next(), "begin c-81"s);
    CHECK_EQ(provider.notes.next(), "stop c-81 1.1"s);
    provider.chains->advance(kKey, [](ChainTree& tree, std::int64_t now) {
        CHECK(tree.set_result("1.1", Json::object({{"private", true}})) == ChainChange::ok);
        (void)tree.confirm_cancelled("1.1", portus::UnitEffect::none, now);
        (void)tree.confirm_cancelled("1", portus::UnitEffect::none, now);
    });
    CHECK_EQ(notes.next(), "advanced 1=failed 1.1=running"s);
    CHECK_EQ(notes.next(), "ended finished failed"s);
}

ROUTE_CASE("a user has work until the end of the chain is sent", route) {
    std::atomic<bool> held = false;
    Provider provider(route);
    // 接続の I/O の糸を止めて、続きが積まれたまま送られない所を作る
    provider.station.on(
        kWork,
        [&held](Request&&, const Reply& reply) {
            held = true;
            held.wait(true);
            reply.finish(cbor(Json::object()));
        },
        RunsOn::IoThread);
    provider.open();
    const OnExit release([&held] {
        held = false;
        held.notify_all();
    });
    Notes notes;
    const Consumer client(provider);
    ChainClient chains(client.peer, quick());
    CHECK(!provider.chains->has_work_for("person-1"));
    chains.start(scene_request(kPersonSecret), watch(notes));
    CHECK_EQ(started(notes), "advanced 1=running 1.1=running"s);
    CHECK(provider.chains->has_work_for("person-1"));
    CHECK(!provider.chains->has_work_for("person-2"));

    client.peer.send(outgoing(kWork), kUntilItComes, {});
    CHECK(eventually([&held] { return held.load(); }));
    // 一度に終えると、残りは最後の 1 行だけになり、台帳はもう渡し終えている
    provider.chains->advance(kKey, [](ChainTree& tree, std::int64_t now) {
        CHECK(tree.finish("1.1", now) == ChainChange::ok);
        CHECK(tree.set_data(Json::object({{"scenes", 5}}), now) == ChainChange::ok);
        CHECK(tree.finish("1", now) == ChainChange::ok);
    });
    CHECK(provider.chains->has_work_for("person-1")); // まだ送っていない
    held = false;
    held.notify_all();
    CHECK_EQ(notes.until("ended"), "ended finished succeeded {\"scenes\":5}"s);
    CHECK(eventually([&provider] { return !provider.chains->has_work_for("person-1"); }));
}

ROUTE_CASE("a provider that breaks the contract is given up on", route) {
    Provider provider(route);
    for (const auto number : {kScene, portus::kReadChainOperation}) {
        provider.station.on(number, [](Request&&, const Reply& reply) {
            reply.finish(cbor(Json::object({{"not", "an envelope"}})));
        });
    }
    provider.station.open(route);
    Notes notes;
    const Consumer client(provider);
    ChainClient chains(client.peer, quick());
    chains.start(scene_request(), watch(notes));
    CHECK_EQ(notes.next(), "ended unknown pending"s);
    CHECK_EQ(provider.station.handled.load(), 3);
}

ROUTE_CASE("a durable operation without a store does not start", route) {
    Provider provider(route);
    provider.declaration.durable = true;
    provider.chains = std::make_unique<ChainService>(provider.options);
    provider.station.options.operations =
        provider.chains->operations({{.declaration = provider.declaration,
                                      .errors = kErrors,
                                      .not_compared = {},
                                      .check = {},
                                      .begin = provider.begin}});
    CHECK(Node::start(provider.station.options).error == SetupError::Operations);
}
