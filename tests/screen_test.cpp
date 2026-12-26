// Domain: chain
// 画面からの要求が、サービスからの要求と同じ台帳に入り、AIFormat protocol/chain-carriage.md
// の形で答えが返ること。
#include "testkit/screen_case.hpp"

#include <memory>
#include <vector>

using namespace celeritas;
using namespace celeritas::test;
using namespace celeritas::test::screen_case;
using namespace std::chrono_literals;
using namespace std::string_literals;

TEST_CASE("a screen starts a chain over HTTPS and gets the answer in time") {
    Service service;
    service.scene.declaration.wait_ms = kUntilItComes.count();
    service.scene.begin = [&service](const ChainKey& key, const Request& request) {
        CHECK_EQ(request.caller.service, "browser"s);
        CHECK(request.caller.subject == "user-1");
        service.chains->advance(key, [&](ChainTree& tree, std::int64_t now) {
            (void)tree.start(key.call, now);
            (void)tree.set_data(Json::object({{"scene", request.params.at("scene")}}), now);
            (void)tree.finish(key.call, now);
        });
    };
    service.open();
    Screen screen(service);
    CHECK_EQ(screen.post(), "post 200 succeeded 1=succeeded {\"scene\":\"s1\"}"s);
    CHECK_EQ(screen.get(), "get 200 succeeded 1=succeeded {\"scene\":\"s1\"}"s);
    CHECK(screen.http.quiet());
    service.chains->stop();
}

TEST_CASE("what goes past the wait time is pushed to the WebSocket, and a GET does not move it") {
    Service service;
    service.open();
    Screen screen(service);
    screen.connect();
    CHECK_EQ(screen.post(), "post 200 pending 1.1=running 1=running"s);
    CHECK(screen.read(7));
    CHECK_EQ(screen.socket.next(), "chain.response 7 pending 1.1=running 1=running"s);
    CHECK_EQ(screen.get(), "get 200 pending 1.1=running 1=running"s);
    service.finish();
    CHECK_EQ(screen.socket.next(),
             "chain.push 7 succeeded 1.1=succeeded 1=succeeded {\"scenes\":5}"s);
    // 終端を受け取ったので、同じ requestId をまた使える
    CHECK(screen.read(7));
    CHECK_EQ(screen.socket.next(),
             "chain.response 7 succeeded 1.1=succeeded 1=succeeded {\"scenes\":5}"s);
    CHECK(screen.http.quiet());
    CHECK(screen.socket.quiet());
    service.chains->stop();
    CHECK_EQ(screen.socket.next(), "close 停止した"s);
}

TEST_CASE("a repeated start runs once, and another user can not see the chain") {
    Service service;
    service.open();
    Screen screen(service);
    Screen other(service, "user-2");
    CHECK_EQ(screen.post(), "post 200 pending 1.1=running 1=running"s);
    CHECK_EQ(screen.post(), "post 200 pending 1.1=running 1=running"s);
    CHECK_EQ(service.notes.next(), "begin browser user-1 s-1"s);
    CHECK(service.notes.quiet());
    CHECK_EQ(screen.post(R"({"scene":"s2","ctx":{"chain":"s-1","call":"1","unitLimit":256}})"),
             "post 409 CHAIN_CONFLICT"s);
    CHECK_EQ(other.post(), "post 409 CHAIN_CONFLICT"s);
    CHECK_EQ(other.get(), "get 404 CHAIN_NOT_FOUND"s);
    CHECK_EQ(other.get("afterSeq=0", "s-9"), "get 404 CHAIN_NOT_FOUND"s);
    CHECK_EQ(other.cancel(), "cancel 404 CHAIN_NOT_FOUND"s);
    other.connect();
    CHECK(other.read(1));
    CHECK_EQ(other.socket.next(), "chain.error 1 CHAIN_NOT_FOUND"s);
    service.chains->stop();
}

TEST_CASE("a refusal keeps the name and the status of the API definition") {
    Service service;
    service.scene.screen_errors = {{.code = 0x7f09, .status = 409, .name = "SCENE_LOCKED"}};
    service.scene.check = [](const Request& request) -> std::optional<Refusal> {
        const auto scene = request.params.at("scene").as_string();
        if (scene == "locked") return Refusal{.code = 0x7f09, .retryable = true, .message = "no"};
        if (scene == "secret") return Refusal{.code = 0x0404, .message = "no"};
        if (scene == "full") return Refusal{.code = 0x040a, .message = "no"};
        if (scene == "odd") return Refusal{.code = 0x7f0a, .message = "no"};
        if (scene == "throws") throw std::runtime_error("secret value");
        return std::nullopt;
    };
    service.open();
    Screen screen(service);
    const auto body = [](const std::string& scene) {
        return R"({"scene":")" + scene + R"(","ctx":{"chain":"s-1","call":"1","unitLimit":256}})";
    };
    CHECK_EQ(screen.post(body("locked")), "post 409 SCENE_LOCKED retryable"s);
    CHECK_EQ(screen.post(body("secret")), "post 403 CHAIN_FORBIDDEN"s);
    CHECK_EQ(screen.post(body("full")), "post 429 CHAIN_BUSY retryable"s);
    CHECK(service.notes.quiet());
    CHECK_EQ(screen.post(body("odd")), "post 503 CHAIN_UNAVAILABLE retryable"s);
    CHECK(service.notes.next().find("screen_errors") != std::string::npos);
    CHECK_EQ(screen.post(body("throws")), "post 503 CHAIN_UNAVAILABLE retryable"s);
    CHECK(service.notes.next().find("secret value") == std::string::npos);
    CHECK_EQ(screen.post(R"({"scene":"s1"})"), "post 400 CHAIN_INVALID_ARGUMENT"s);
    CHECK_EQ(screen.post(R"({"scene":0.5,"ctx":{"chain":"s-1","call":"1","unitLimit":256}})"),
             "post 400 CHAIN_INVALID_ARGUMENT"s);
    CHECK_EQ(screen.get("afterSeq=x"), "get 400 CHAIN_INVALID_ARGUMENT"s);
    CHECK_EQ(screen.cancel(R"({"chain":"s-2","cancelId":"x"})"),
             "cancel 400 CHAIN_INVALID_ARGUMENT"s);
    CHECK(screen.post(kBody, 0x7f11).starts_with("post 503 CHAIN_UNAVAILABLE"));
    service.chains->stop();
}

ROUTE_CASE("services and screens share one operation, and a service can not pose as a screen",
           route) {
    Service service;
    service.open();
    Station provider("beta", {"alpha", "browser"});
    provider.options.connection.max_frame_length = 65536;
    provider.options.operations = std::move(service.operations);
    provider.open(route);
    const auto ask = [&](const std::string& who, const Notes& notes) {
        auto station = std::make_unique<Station>(who, std::vector<std::string>{"beta"});
        station->options.local = false;
        station->options.connection.max_frame_length = 65536;
        station->node = Node::start(station->options).node;
        auto client = std::make_unique<ChainClient>(station->to(provider), ChainClientOptions{});
        ChainRequest request;
        request.operation = kScene;
        request.params = Json::object({{"scene", "s1"}});
        request.context.chain = "s-1";
        request.timing = {
            .wait_ms = 50, .timeout_ms = kUntilItComes.count(), .margin_ms = kUntilItComes.count()};
        request.credentials = [](std::uint16_t) {
            return ChainCredentials{.service_auth = kServiceSecret, .subject_auth = {}};
        };
        client->start(std::move(request),
                      {.advanced = [notes](const portus::ChainCall&,
                                           const portus::ChainEnvelope&) { notes.add("advanced"); },
                       .ended =
                           [notes](const portus::ChainCall&, ChainEnd end,
                                   const std::optional<Refused>& refused) {
                               notes.add("ended " + std::string(to_string(end)) +
                                         (refused ? " " + std::to_string(refused->code) : ""));
                           },
                       .cancel_answered = {}});
        return std::pair(std::move(station), std::move(client));
    };
    Screen screen(service);
    CHECK_EQ(screen.post(), "post 200 pending 1.1=running 1=running"s);
    CHECK_EQ(service.notes.next(), "begin browser user-1 s-1"s);
    Notes from_service;
    const auto alpha = ask("alpha", from_service);
    CHECK_EQ(from_service.next(), "advanced"s);
    CHECK_EQ(service.notes.next(), "begin alpha nobody s-1"s); // 同じ chain でも別のチェーン
    Notes from_poser;
    const auto poser = ask("browser", from_poser);
    CHECK_EQ(from_poser.next(), "ended refused " + std::to_string(kErrors.unauthenticated));
    service.finish({.service = "alpha", .chain = "s-1", .call = "1"});
    CHECK_EQ(from_service.until("ended"), "ended finished"s);
    CHECK_EQ(screen.get(), "get 200 pending 1.1=running 1=running"s);
    provider.close();
    service.chains->stop();
}
