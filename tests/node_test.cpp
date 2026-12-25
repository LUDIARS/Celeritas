// Domain: session
// 2 つの Node を実際の経路でつなぎ、どちらの経路でも同じに見えることを確かめる。
#include "testkit/station.hpp"

#include <set>
#include <thread>

using namespace celeritas;
using namespace celeritas::test;
using namespace std::chrono_literals;
using namespace std::string_literals;

namespace {
/** 受ける側 (beta) と、呼ぶ側 (alpha)。alpha は待ち受けない。 */
struct Pair {
    Station provider{"beta"};
    Station caller{"alpha"};
    void open(Route route) {
        provider.open(route);
        caller.options.local = false;
        open_caller();
    }
    void open_caller() {
        auto started = Node::start(caller.options);
        CHECK(started.node != nullptr);
        caller.node = std::move(started.node);
    }
    Peer peer() const { return caller.to(provider); }
};
} // namespace

ROUTE_CASE("a request is answered", route) {
    Pair pair;
    pair.open(route);
    const auto peer = pair.peer();
    CHECK(!peer.route());
    CHECK_EQ(line_of(peer.call(outgoing(kEcho, Json::object({{"n", 1}})), kUntilItComes)),
             "{\"n\":1}"s);
    CHECK(peer.route() == route);
    for (int n = 0; n < 1000; ++n)
        CHECK_EQ(line_of(peer.call(outgoing(kEcho, Json::object({{"n", n}})), kUntilItComes)),
                 "{\"n\":" + std::to_string(n) + "}");
}

ROUTE_CASE("the side that was dialed can ask over the same connection", route) {
    std::atomic<int> asked = 0;
    Pair pair;
    pair.provider.on(kWork, [&](Request&& request, const Reply& reply) {
        // 答える前に、逆向きに聞く
        const auto back =
            pair.provider.to(request.caller.service)
                .call(outgoing(kEcho, Json::object({{"from", "beta"}})), kUntilItComes);
        asked += 1;
        reply.finish(cbor(Json::object({{"heard", line_of(back)}})));
    });
    pair.open(route);
    CHECK_EQ(line_of(pair.peer().call(outgoing(kWork), kUntilItComes)),
             "{\"heard\":\"{\\\"from\\\":\\\"beta\\\"}\"}"s);
    CHECK_EQ(line_of(pair.provider.to("alpha").call(outgoing(kEcho, Json::object({{"n", 2}})),
                                                    kUntilItComes)),
             "{\"n\":2}"s);
    CHECK(pair.provider.to("alpha").route() == route);
    CHECK_EQ(line_of(pair.provider.to("gamma").call(outgoing(kEcho), kUntilItComes)), "not_sent"s);
}

ROUTE_CASE("both sides ask at once with the same numbers", route) {
    Pair pair;
    pair.open(route);
    CHECK_EQ(line_of(pair.peer().call(outgoing(kEcho), kUntilItComes)), "{}"s);
    std::atomic<int> wrong = 0;
    const auto ask = [&wrong](const Peer& peer, const std::string& who) {
        for (int n = 0; n < 500; ++n) {
            const auto params = Json::object({{"n", n}, {"who", who}});
            if (line_of(peer.call(outgoing(kEcho, params), kUntilItComes)) != params.dump())
                wrong += 1;
        }
    };
    {
        std::vector<std::jthread> threads;
        for (int n = 0; n < 4; ++n) {
            threads.emplace_back([&, n] { ask(pair.peer(), "alpha" + std::to_string(n)); });
            threads.emplace_back(
                [&, n] { ask(pair.provider.to("alpha"), "beta" + std::to_string(n)); });
        }
    }
    CHECK_EQ(wrong.load(), 0);
}

ROUTE_CASE("bodies of every size arrive whole", route) {
    Pair pair;
    pair.open(route);
    const auto peer = pair.peer();
    // 輪 (256 KiB) を超え、フレームの上限 (1 MiB) の手前まで
    for (const std::size_t size : {0, 1, 100, 4095, 65535, 65536, 262144, 262145, 1000000}) {
        std::string text(size, 'x');
        for (std::size_t at = 0; at < size; at += 97) text[at] = static_cast<char>('a' + at % 26);
        const auto answer =
            peer.call(outgoing(kEcho, Json::object({{"text", text}})), kUntilItComes);
        CHECK(answer.body && answer.body->at("text").as_string() == text);
    }
    auto large = outgoing(kEcho);
    large.params = std::string(1100000, 'x');
    CHECK_EQ(line_of(peer.call(large, kUntilItComes)), "not_sent"s);
    CHECK_EQ(line_of(peer.call(outgoing(kEcho), kUntilItComes)), "{}"s);
}

ROUTE_CASE("a pending answer is followed by pushes until the last one", route) {
    std::mutex mutex;
    int at = 0;
    std::optional<Reply> kept;
    Pair pair;
    pair.provider.on(kWork, [&](Request&&, Reply reply) {
        reply.pending(cbor(Json::object({{"at", 0}})), [&]() -> std::optional<Push> {
            const std::lock_guard lock(mutex);
            if (at == 0 || at > 3) return std::nullopt;
            const bool last = at == 3;
            auto body = cbor(last ? Json::object({{"at", at}, {"last", true}})
                                  : Json::object({{"at", at}}));
            at = last ? 4 : 0;
            return Push{.body = std::move(body), .last = last};
        });
        const std::lock_guard lock(mutex);
        kept = std::move(reply);
    });
    pair.open(route);
    Notes notes;
    pair.peer().send(outgoing(kWork), kUntilItComes, told(notes));
    CHECK_EQ(notes.next(), "response {\"at\":0}"s);
    CHECK(eventually([&] {
        const std::lock_guard lock(mutex);
        return kept.has_value();
    }));
    for (int n = 1; n <= 3; ++n) {
        {
            const std::lock_guard lock(mutex);
            CHECK(kept->open());
            at = n;
            kept->wake();
        }
        CHECK_EQ(notes.next(), n < 3 ? "push {\"at\":" + std::to_string(n) + "}"
                                     : "push {\"at\":3,\"last\":true}"s);
    }
    CHECK(eventually([&] { return !kept->open(); }));
    CHECK_EQ(line_of(pair.peer().call(outgoing(kEcho), kUntilItComes)), "{}"s);
    CHECK(notes.quiet());
}

ROUTE_CASE("each refusal has its own number", route) {
    Pair pair;
    pair.provider.on(kWork,
                     [](Request&&, const Reply&) { throw std::runtime_error(kPersonSecret); });
    pair.open(route);
    const auto peer = pair.peer();
    const auto ask = [&](Outgoing request) {
        return line_of(peer.call(std::move(request), kUntilItComes));
    };
    CHECK_EQ(ask(outgoing(0x7e00)), "refused 2"s);
    auto request = outgoing(kEcho);
    request.contract_version = 9;
    CHECK_EQ(ask(request), "refused " + std::to_string(kErrors.version_unsupported));
    for (const auto* secret : {"", "wrong", "throw"}) {
        request = outgoing(kEcho);
        request.service_auth = secret;
        CHECK_EQ(ask(request), "refused " + std::to_string(kErrors.unauthenticated));
    }
    CHECK_EQ(ask(outgoing(kEcho, Json::object(), "wrong person")),
             "refused " + std::to_string(kErrors.unauthenticated));
    CHECK_EQ(ask(outgoing(kEcho, Json::object(), kPersonSecret)), "{}"s);
    request = outgoing(kEcho);
    request.params = "\x01";
    CHECK_EQ(ask(request), "refused 1"s);
    CHECK_EQ(ask(outgoing(kWork)), "refused " + std::to_string(kErrors.unavailable));
    CHECK_EQ(ask(outgoing(kEcho)), "{}"s);
    CHECK(!pair.provider.log_text().contains("SECRET"));
    CHECK(!pair.caller.log_text().contains("SECRET"));
}

ROUTE_CASE("a request nobody answers is refused when its reply is dropped", route) {
    Pair pair;
    pair.provider.on(kWork, [](Request&&, const Reply&) {});
    pair.open(route);
    CHECK_EQ(line_of(pair.peer().call(outgoing(kWork), kUntilItComes)),
             "refused " + std::to_string(kErrors.unavailable));
}

ROUTE_CASE("a peer with an unknown key is not let in", route) {
    Pair pair;
    pair.caller.options.identity = identity_of("stranger");
    pair.open(route);
    CHECK_EQ(line_of(pair.peer().call(outgoing(kEcho), kUntilItComes)), "not_sent"s);
    CHECK_EQ(pair.provider.handled.load(), 0);
}

ROUTE_CASE("a listener with an unknown key is not trusted", route) {
    Pair pair;
    pair.provider.options.identity = identity_of("stranger");
    pair.open(route);
    CHECK_EQ(line_of(pair.peer().call(outgoing(kEcho), kUntilItComes)), "not_sent"s);
    CHECK_EQ(pair.provider.handled.load(), 0);
}

ROUTE_CASE("a listener that turns out to be another service gets nothing", route) {
    Pair pair;
    pair.open(route);
    auto address =
        PeerAddress{.service = "alpha", .local_name = pair.provider.options.local_name, .url = {}};
    if (route == Route::Remote)
        address.url = "wss://127.0.0.1:" + std::to_string(pair.provider.port);
    CHECK_EQ(line_of(pair.caller.node->peer(address).call(outgoing(kEcho), kUntilItComes)),
             "not_sent"s);
    CHECK_EQ(pair.provider.handled.load(), 0);
}

ROUTE_CASE("a cut tells every waiting request how far it got, and the next one dials again",
           route) {
    Kept kept;
    Pair pair;
    pair.provider.on(kWork, [&](Request&& request, Reply reply) {
        if (request.params.at("follow").is_bool())
            reply.pending(cbor(Json::object({{"at", 0}})), [] { return std::nullopt; });
        kept.add(std::move(reply));
    });
    pair.open(route);
    const auto peer = pair.peer();
    Notes silent;
    Notes followed;
    peer.send(outgoing(kWork), kUntilItComes, told(silent));
    peer.send(outgoing(kWork, Json::object({{"follow", true}})), kUntilItComes, told(followed));
    CHECK_EQ(followed.next(), "response {\"at\":0}"s);
    const auto replies = kept.wait(2);
    pair.provider.accepts = false;
    pair.provider.node->recheck_peers();
    CHECK_EQ(silent.next(), "lost no_answer"s);
    CHECK_EQ(followed.next(), "lost interrupted"s);
    CHECK(eventually([&] { return !replies[0].open() && !replies[1].open(); }));
    CHECK_EQ(line_of(peer.call(outgoing(kEcho), kUntilItComes)), "not_sent"s);
    pair.provider.accepts = true;
    CHECK_EQ(line_of(peer.call(outgoing(kEcho), kUntilItComes)), "{}"s);
}

ROUTE_CASE("a service that comes back is found again", route) {
    Pair pair;
    pair.open(route);
    const auto peer = pair.peer();
    for (int round = 0; round < 5; ++round) {
        CHECK_EQ(line_of(peer.call(outgoing(kEcho), kUntilItComes)), "{}"s);
        pair.provider.close();
        CHECK(eventually([&] { return !peer.route(); }));
        CHECK_EQ(line_of(peer.call(outgoing(kEcho), kUntilItComes)), "not_sent"s);
        pair.provider.open(route);
    }
}

ROUTE_CASE("an answer that does not come in time is not waited for", route) {
    Kept kept;
    Pair pair;
    pair.provider.on(kWork, [&](Request&&, Reply reply) { kept.add(std::move(reply)); });
    pair.open(route);
    const auto peer = pair.peer();
    CHECK_EQ(line_of(peer.call(outgoing(kEcho), kUntilItComes)), "{}"s);
    const auto from = std::chrono::steady_clock::now();
    CHECK_EQ(line_of(peer.call(outgoing(kWork), 100ms)), "no_answer"s);
    // 答えは来ないので、戻ってきたこと自体が、待ち上限で切り上げたしるし
    CHECK(std::chrono::steady_clock::now() - from >= 95ms);
    // 遅れて来た答えは捨てる。接続は使い続ける
    CHECK(kept.wait(1)[0].finish(cbor(Json::object({{"late", true}}))));
    CHECK_EQ(line_of(peer.call(outgoing(kEcho), kUntilItComes)), "{}"s);
}

ROUTE_CASE("a forgotten request says nothing more", route) {
    Kept kept;
    Pair pair;
    pair.provider.on(kWork, [&](Request&&, Reply reply) { kept.add(std::move(reply)); });
    pair.open(route);
    const auto peer = pair.peer();
    Notes notes;
    const auto ticket = peer.send(outgoing(kWork), kUntilItComes, told(notes));
    const auto replies = kept.wait(1);
    CHECK(peer.forget(ticket) == Forgotten::MayHaveLeft);
    CHECK(replies[0].finish(cbor(Json::object())));
    CHECK_EQ(line_of(peer.call(outgoing(kEcho), kUntilItComes)), "{}"s);
    CHECK(notes.quiet());
}

TEST_CASE("a request forgotten while the connection is being made never leaves") {
    // TCP はつながるが、TLS の返事が来ない相手
    const SilentPeer silent;
    Station station("alpha");
    station.options.local = false;
    station.node = Node::start(station.options).node;
    const auto peer = silent.seen_from(*station.node);
    Notes notes;
    const auto ticket = peer.send(outgoing(kWork), kUntilItComes, told(notes));
    CHECK(peer.forget(ticket) == Forgotten::NeverLeft);
    CHECK(peer.forget(ticket) == Forgotten::Settled);
    CHECK(notes.quiet());
}

ROUTE_CASE("too many unanswered requests are refused, not queued", route) {
    Kept kept;
    Pair pair;
    pair.provider.options.max_unanswered = 4;
    pair.provider.on(
        kWork, [&](Request&&, Reply reply) { kept.add(std::move(reply)); }, RunsOn::IoThread);
    pair.open(route);
    const auto peer = pair.peer();
    Notes waiting;
    for (int n = 0; n < 4; ++n) peer.send(outgoing(kWork), kUntilItComes, told(waiting));
    CHECK_EQ(line_of(peer.call(outgoing(kWork), kUntilItComes)),
             "refused " + std::to_string(kErrors.busy) + " retryable");
    CHECK(waiting.quiet());
    for (const auto& reply : kept.wait(4)) reply.finish(cbor(Json::object({{"last", true}})));
    for (int n = 0; n < 4; ++n) CHECK_EQ(waiting.next(), "response {\"last\":true}"s);
}

ROUTE_CASE("a peer that breaks the shape is cut off", route) {
    Pair pair;
    pair.open(route);
    const auto peer = pair.peer();
    CHECK_EQ(line_of(peer.call(outgoing(kEcho), kUntilItComes, [](const Json&) { return false; })),
             "no_answer"s);
    CHECK_EQ(line_of(peer.call(outgoing(kEcho), kUntilItComes)), "{}"s);
}

ROUTE_CASE("a quiet connection is kept by pings", route) {
    Pair pair;
    pair.caller.options.connection.ping_interval = 30ms;
    pair.open(route);
    const auto peer = pair.peer();
    CHECK_EQ(line_of(peer.call(outgoing(kEcho), kUntilItComes)), "{}"s);
    std::this_thread::sleep_for(400ms);
    CHECK(peer.route() == route);
    CHECK(!pair.caller.log_text().contains("閉じた"));
}

ROUTE_CASE("stop returns with work under way on both sides", route) {
    std::atomic<bool> entered = false;
    Pair pair;
    pair.provider.on(kWork, [&](Request&&, const Reply& reply) {
        entered = true;
        std::this_thread::sleep_for(50ms);
        reply.finish(cbor(Json::object()));
    });
    pair.open(route);
    Notes notes;
    pair.peer().send(outgoing(kWork), kUntilItComes, told(notes));
    CHECK(eventually([&] { return entered.load(); }));
    pair.provider.node->stop();
    CHECK_EQ(notes.next(), "lost no_answer"s);
    Notes second;
    const auto peer = pair.peer();
    pair.caller.node->stop();
    pair.caller.node->stop();
    peer.send(outgoing(kEcho), kUntilItComes, told(second));
    CHECK_EQ(second.next(), "lost not_sent"s);
    pair.caller.node = nullptr;
    peer.send(outgoing(kEcho), kUntilItComes, told(second));
    CHECK_EQ(second.next(), "lost not_sent"s);
}

TEST_CASE("the same PC is tried first, then the url") {
    Station provider("beta");
    provider.options.remote = RemoteListener{.address = "127.0.0.1", .port = 0};
    auto started = Node::start(provider.options);
    CHECK(started.node != nullptr);
    provider.node = std::move(started.node);
    Station caller("alpha");
    caller.open(Route::Local);
    const auto url = "wss://127.0.0.1:" + std::to_string(provider.node->remote_port());
    const auto near = caller.node->peer(
        {.service = "beta", .local_name = provider.options.local_name, .url = url});
    CHECK_EQ(line_of(near.call(outgoing(kEcho), kUntilItComes)), "{}"s);
    CHECK(near.route() == Route::Local);

    Station second("alpha");
    second.options.local_name += "-2";
    second.open(Route::Local);
    const auto far =
        second.node->peer({.service = "beta", .local_name = local_name_of("nobody"), .url = url});
    CHECK_EQ(line_of(far.call(outgoing(kEcho), kUntilItComes)), "{}"s);
    CHECK(far.route() == Route::Remote);
}

TEST_CASE("a name in use cannot be taken") {
    Station first("beta");
    first.open(Route::Local);
    Station second("beta");
    second.options.local = true;
    CHECK(Node::start(second.options).error == SetupError::Local);
    first.close();
    second.open(Route::Local);
}

TEST_CASE("options that cannot work are told at the start") {
    const auto error_with = [](const std::function<void(NodeOptions&)>& change) {
        Station station("beta");
        change(station.options);
        return Node::start(station.options).error;
    };
    CHECK(error_with([](NodeOptions& options) { options.service = "../x"; }) ==
          SetupError::Service);
    CHECK(error_with([](NodeOptions& options) { options.local_name = "a b"; }) ==
          SetupError::Service);
    CHECK(error_with([](NodeOptions& options) { options.peer_check = {}; }) ==
          SetupError::PeerCheck);
    CHECK(error_with([](NodeOptions& options) {
              options.identity.private_key_pem = identity_of("alpha").private_key_pem;
          }) == SetupError::Identity);
    CHECK(error_with([](NodeOptions& options) { options.connection.max_buffered = 1000; }) ==
          SetupError::Limits);
    CHECK(error_with([](NodeOptions& options) { options.tuning.ring_bytes = 100000; }) ==
          SetupError::Limits);
    CHECK(error_with([](NodeOptions& options) { options.workers = 0; }) == SetupError::Limits);
    CHECK(error_with([](NodeOptions& options) { options.verify = {}; }) == SetupError::Verifier);
    CHECK(error_with([](NodeOptions& options) {
              options.operations.push_back(options.operations[0]);
          }) == SetupError::Operations);
    CHECK(error_with([](NodeOptions& options) { options.operations[0].handle = {}; }) ==
          SetupError::Operations);
    CHECK(error_with([](NodeOptions& options) {
              options.remote = RemoteListener{.address = "not an address", .port = 0};
          }) == SetupError::Remote);
    CHECK(error_with([](NodeOptions&) {}) == SetupError::None);
}
