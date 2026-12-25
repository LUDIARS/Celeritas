// Domain: chain
// 受付台帳を載せた Node と、確かめ直しをする ChainClient
// を、両方の経路でつなぎ、同じ結果になることを確かめる。
#include "testkit/station.hpp"

#include <celeritas/chain_client.hpp>
#include <celeritas/chain_relay.hpp>
#include <celeritas/chain_service.hpp>

#include <span>
#include <thread>

using namespace celeritas;
using namespace celeritas::test;
using namespace std::chrono_literals;
using namespace std::string_literals;
using portus::ChainChange;
using portus::ChainKey;
using portus::ChainTree;

namespace {

constexpr std::uint16_t kScene = 0x7f10;
const ChainKey kKey{.service = "alpha", .chain = "c-81", .call = "1"};

portus::ChainOperation declared() {
    portus::ChainOperation out;
    out.operation = kScene;
    out.root_name = "scene-structure";
    out.wait_ms = 100;
    out.timeout_ms = kUntilItComes.count();
    out.cancellable = true;
    out.read_only = true;
    return out;
}

portus::UnitSpec running(std::string name) {
    portus::UnitSpec out;
    out.name = std::move(name);
    out.start = true;
    return out;
}

/** 受け側ひとそろい。begin は根を始めて、単位 1.1 を動かすだけ。残りは試験が advance で進める。 */
struct Provider {
    Notes notes;
    std::atomic<bool> subject_valid = true;
    ChainServiceOptions options;
    portus::ChainOperation declaration = declared();
    std::function<std::optional<Refusal>(const Request&)> check;
    std::function<void(const ChainKey&, const Request&)> begin;
    std::unique_ptr<ChainService> chains;
    const Route route;
    Station station{"beta"};

    explicit Provider(Route chosen) : route(chosen) {
        station.options.connection.max_frame_length = 65536;
        options.max_frame_length = 65536;
        options.stop = [this](const ChainKey& key, std::span<const std::string> units) {
            for (const auto& unit : units) notes.add("stop " + key.chain + " " + unit);
        };
        begin = [this](const ChainKey& key, const Request&) {
            chains->advance(key, [&key](ChainTree& tree, std::int64_t now) {
                CHECK(tree.start(key.call, now) == ChainChange::ok);
                CHECK(tree.add(key.call, running("work"), now).change == ChainChange::ok);
            });
            notes.add("begin " + key.chain);
        };
    }
    void open() {
        chains = std::make_unique<ChainService>(options);
        for (auto& operation : chains->operations({{.declaration = declaration,
                                                    .errors = kErrors,
                                                    .not_compared = {},
                                                    .check = check,
                                                    .begin = begin}}))
            station.options.operations.push_back(std::move(operation));
        station.open(route);
    }
    /** 張ってある接続を切り、また受け付ける。 */
    void cut() {
        station.accepts = false;
        station.node->recheck_peers();
        CHECK(eventually([this] { return !station.to("alpha").route(); }));
        station.accepts = true;
    }
    void add(const std::string& name, const ChainKey& key = kKey) {
        CHECK(chains->advance(key, [&](ChainTree& tree, std::int64_t now) {
            CHECK(tree.add(key.call, running(name), now).change == ChainChange::ok);
        }));
    }
    void done(const std::string& unit, const ChainKey& key = kKey) {
        CHECK(chains->advance(key, [&](ChainTree& tree, std::int64_t now) {
            CHECK(tree.set_result(unit, Json::object({{"by", unit}})) == ChainChange::ok);
            CHECK(tree.finish(unit, now) == ChainChange::ok);
        }));
    }
    void finish(const ChainKey& key = kKey, const Json& data = Json::object({{"scenes", 5}})) {
        CHECK(chains->advance(key, [&](ChainTree& tree, std::int64_t now) {
            CHECK(tree.set_data(data, now) == ChainChange::ok);
            CHECK(tree.finish(key.call, now) == ChainChange::ok);
        }));
    }
    ~Provider() { station.close(); }
    Provider(const Provider&) = delete;
    Provider& operator=(const Provider&) = delete;
};

/** 呼ぶ側。待ち受けない。 */
struct Consumer {
    explicit Consumer(const Provider& provider) : peer(open().to(provider.station)) {}
    Station station{"alpha"};
    Peer peer;

private:
    Station& open() {
        station.options.local = false;
        station.options.connection.max_frame_length = 65536;
        station.node = Node::start(station.options).node;
        return station;
    }
};

ChainRequest scene_request(std::string subject = {}) {
    ChainRequest out;
    out.operation = kScene;
    out.params = Json::object({{"scene", "s1"}});
    out.context.chain = kKey.chain;
    out.timing = {
        .wait_ms = 100, .timeout_ms = kUntilItComes.count(), .margin_ms = kUntilItComes.count()};
    out.credentials = [subject](std::uint16_t) {
        return ChainCredentials{.service_auth = kServiceSecret, .subject_auth = subject};
    };
    return out;
}

std::string line_of(const portus::ChainCall& call) {
    std::string out;
    for (const auto& [unit, row] : call.units())
        out += " " + unit + "=" + portus::to_string(row.status);
    return out;
}
ChainEvents watch(const Notes& notes) {
    return {
        .advanced = [notes](
                        const portus::ChainCall& call,
                        const portus::ChainEnvelope&) { notes.add("advanced" + line_of(call)); },
        .ended =
            [notes](const portus::ChainCall& call, ChainEnd end,
                    const std::optional<Refused>& refused) {
                notes.add("ended " + std::string(to_string(end)) + " " +
                          portus::to_string(call.state()) +
                          (refused ? " " + std::to_string(refused->code) : "") +
                          (call.data() ? " " + call.data()->dump() : ""));
            },
        .cancel_answered =
            [notes](const std::optional<portus::CancelChainReply>& reply,
                    const std::optional<Refused>& refused) {
                notes.add("cancel " + (reply ? std::string(portus::to_string(reply->disposition))
                                             : "refused " + std::to_string(refused->code)));
            }};
}
/** 最初の知らせ。begin が進む前に規定時間が過ぎると、受け付けただけの封筒が先に来る。 */
std::string started(const Notes& notes) {
    for (;;) {
        auto line = notes.next();
        if (line != "advanced 1=accepted") return line;
    }
}
ChainClientOptions quick() {
    return {.first_retry_ms = 20,
            .longest_retry_ms = 200,
            .give_up_ms = kUntilItComes.count(),
            .now_ms = {}};
}

} // namespace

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
