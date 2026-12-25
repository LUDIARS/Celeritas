// Domain: chain
// 画面からの要求が、サービスからの要求と同じ台帳に入り、AIFormat protocol/chain-carriage.md
// の形で答えが返ることを確かめる。HTTP と WebSocket の代わりに、関数を直に呼ぶ。
#include "testkit/station.hpp"

#include <celeritas/chain_client.hpp>
#include <celeritas/chain_service.hpp>
#include <portus/util.hpp>

#include <future>
#include <set>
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
const ChainKey kKey{.service = "browser", .chain = "s-1", .call = "1"};
const std::string kBody = R"({"scene":"s1","ctx":{"chain":"s-1","call":"1","unitLimit":256}})";

portus::UnitSpec running(std::string name) {
    portus::UnitSpec out;
    out.name = std::move(name);
    out.start = true;
    return out;
}

/** 封筒を短く書く: "pending 1.1=running 1=running {data}" */
std::string brief(const Json& envelope) {
    std::string out = envelope.at("chainState").as_string();
    std::set<std::string> rows; // 並びは seq の順なので、単位の順に直す
    for (const auto& row : envelope.at("trace").items())
        rows.insert(" " + row.at("unit").as_string() + "=" + row.at("status").as_string());
    for (const auto& row : rows) out += row;
    if (envelope.find("data") != nullptr) out += " " + envelope.at("data").dump();
    return out;
}

/** 止めておける時計。begin が進む前に規定時間が過ぎて、早い封筒が返るのを防ぐ。 */
class Clock {
public:
    std::int64_t now() const {
        const auto held = held_.load();
        return held != 0 ? held : portus::now_ms();
    }
    void hold() { held_ = portus::now_ms(); }
    void go() { held_ = 0; }

private:
    std::atomic<std::int64_t> held_ = 0;
};

struct Service {
    Notes notes;
    Clock clock;
    std::atomic<bool> valid = true;
    ChainServiceOptions options;
    ChainEntrance scene;
    std::unique_ptr<ChainService> chains;
    std::vector<Operation> operations;

    Service() {
        options.max_frame_length = 65536;
        options.stop = [this](const ChainKey& key, std::span<const std::string> units) {
            for (const auto& unit : units) notes.add("stop " + key.chain + " " + unit);
        };
        options.log = [this](const std::string& line) { notes.add("log " + line); };
        options.now_ms = [this] { return clock.now(); };
        scene.declaration.operation = kScene;
        scene.declaration.root_name = "scene-structure";
        scene.declaration.wait_ms = 50;
        scene.declaration.timeout_ms = kUntilItComes.count();
        scene.declaration.cancellable = true;
        scene.declaration.read_only = true;
        scene.errors = kErrors;
        scene.open_to = OpenTo::Both;
        scene.begin = [this](const ChainKey& key, const Request& request) {
            notes.add("begin " + request.caller.service + " " +
                      request.caller.subject.value_or("nobody") + " " + key.chain);
            chains->advance(key, [&key](ChainTree& tree, std::int64_t now) {
                CHECK(tree.start(key.call, now) == ChainChange::ok);
                CHECK(tree.add(key.call, running("work"), now).change == ChainChange::ok);
            });
        };
    }
    void open() {
        chains = std::make_unique<ChainService>(options);
        operations = chains->operations({scene});
    }
    void finish(const ChainKey& key = kKey) {
        CHECK(chains->advance(key, [&key](ChainTree& tree, std::int64_t now) {
            CHECK(tree.finish(key.call + ".1", now) == ChainChange::ok);
            CHECK(tree.set_data(Json::object({{"scenes", 5}}), now) == ChainChange::ok);
            CHECK(tree.finish(key.call, now) == ChainChange::ok);
        }));
    }
};

/** 画面 1 つ。HTTPS の答えと WebSocket のメッセージを、短い行にして残す。 */
struct Screen {
    explicit Screen(Service& to, std::string who = "user-1")
        : service(to), subject(std::move(who)) {}

    ScreenAnswer answer(const std::string& name) {
        return [http = http, name](portus::ChainHttpAnswer&& got) {
            const auto body = Json::parse(got.body);
            std::string line = name + " " + std::to_string(got.status) + " ";
            if (const auto* error = body.find("error"))
                line += error->at("code").as_string() +
                        (error->at("retryable").as_bool() ? " retryable" : "");
            else
                line += body.find("trace") != nullptr ? brief(body) : body.dump();
            http.add(line);
        };
    }
    std::string post(const std::string& body = kBody, std::uint16_t operation = kScene) {
        service.clock.hold();
        service.chains->start_from_screen(operation, body, subject, answer("post"));
        service.clock.go();
        return http.next();
    }
    std::string get(const std::string& query = "afterSeq=0", const std::string& chain = "s-1") {
        service.chains->read_from_screen(chain, "1", query, subject, answer("get"));
        return http.next();
    }
    std::string cancel(const std::string& body = R"({"cancelId":"x-1","reason":"user-request"})") {
        service.chains->cancel_from_screen("s-1", "1", body, subject, answer("cancel"));
        return http.next();
    }
    void connect() {
        connection = service.chains->connect_screen(
            subject,
            {.send =
                 [socket = socket](const std::string& text) {
                     const auto message = Json::parse(text);
                     const auto type = message.at("type").as_string();
                     std::string line =
                         type + " " +
                         std::to_string(static_cast<int>(message.at("requestId").as_number())) +
                         " ";
                     if (message.find("envelope") != nullptr)
                         line += brief(message.at("envelope"));
                     else if (message.find("cancel") != nullptr)
                         line += message.at("cancel").at("disposition").as_string();
                     else
                         line += message.at("code").as_string();
                     socket.add(line);
                 },
             .close = [socket =
                           socket](const std::string& reason) { socket.add("close " + reason); }});
    }
    bool read(int id, const std::string& chain = "s-1") const {
        return connection.receive(Json::object({{"type", "chain.read"},
                                                {"requestId", id},
                                                {"chain", chain},
                                                {"call", "1"},
                                                {"afterSeq", 0}})
                                      .dump());
    }

    Service& service;
    std::string subject;
    Notes http;
    Notes socket;
    ScreenConnection connection; // 最後に作る。先に壊れて、上の Notes に書かれなくなる
};

} // namespace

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

TEST_CASE("a screen cancels over HTTPS or over the WebSocket") {
    Service service;
    service.open();
    Screen screen(service);
    screen.connect();
    CHECK_EQ(screen.post(), "post 200 pending 1.1=running 1=running"s);
    CHECK_EQ(service.notes.next(), "begin browser user-1 s-1"s);
    CHECK(screen.read(1));
    CHECK_EQ(screen.socket.next(), "chain.response 1 pending 1.1=running 1=running"s);
    CHECK(screen.cancel().starts_with(R"(cancel 200 {"disposition":"requested")"));
    CHECK_EQ(service.notes.next(), "stop s-1 1.1"s);
    CHECK(screen.connection.receive(
        R"({"type":"chain.cancel","requestId":2,"chain":"s-1","call":"1","cancelId":"x-2","reason":"user-request"})"));
    CHECK_EQ(screen.socket.until("chain.response 2"), "chain.response 2 already-requested"s);
    CHECK(service.chains->advance(kKey, [](ChainTree& tree, std::int64_t now) {
        CHECK(tree.confirm_cancelled("1.1", portus::UnitEffect::none, now) == ChainChange::ok);
        CHECK(tree.confirm_cancelled("1", portus::UnitEffect::none, now) == ChainChange::ok);
    }));
    CHECK_EQ(screen.socket.until("chain.push 1 cancelled"),
             "chain.push 1 cancelled 1.1=cancelled 1=cancelled"s);
    service.chains->stop();
}

TEST_CASE("a durable chain of a screen is saved before the screen hears of it") {
    std::atomic<bool> works = false;
    std::atomic<int> tries = 0;
    Service service;
    service.scene.declaration.durable = true;
    service.scene.declaration.read_only = false;
    service.options.save = [&](const portus::ChainRecord& record) {
        CHECK_EQ(record.key.service, "browser"s);
        tries += 1;
        return works.load();
    };
    service.open();
    Screen screen(service);
    service.chains->start_from_screen(kScene, kBody, "user-1", screen.answer("post"));
    while (tries == 0) std::this_thread::sleep_for(1ms);
    std::this_thread::sleep_for(150ms);
    CHECK(screen.http.quiet());
    works = true;
    CHECK_EQ(screen.http.next(), "post 200 pending 1.1=running 1=running"s);
    works = false;
    service.chains->cancel_from_screen("s-1", "1", R"({"cancelId":"x","reason":"user-request"})",
                                       "user-1", screen.answer("cancel"));
    CHECK(screen.http.quiet());
    works = true;
    CHECK(screen.http.next().starts_with(R"(cancel 200 {"disposition":"requested")"));
    service.chains->stop();
}

TEST_CASE("a WebSocket keeps other messages to itself and is closed when the rules are broken") {
    Service service;
    service.open();
    Screen screen(service);
    CHECK_EQ(screen.post(), "post 200 pending 1.1=running 1=running"s);
    screen.connect();
    CHECK(!screen.connection.receive(R"({"type":"cursor","x":0.5})"));
    CHECK(!screen.connection.receive("not json"));
    CHECK(screen.connection.receive(R"({"type":"chain.read","requestId":3})"));
    CHECK_EQ(screen.socket.next(), "chain.error 3 CHAIN_INVALID_ARGUMENT"s);
    CHECK(screen.read(1));
    CHECK_EQ(screen.socket.next(), "chain.response 1 pending 1.1=running 1=running"s);
    CHECK(screen.read(1)); // まだ push を待っている番号
    CHECK(screen.socket.next().starts_with("close "));
    CHECK(screen.read(2));
    service.finish();
    CHECK(screen.socket.quiet()); // 切った後は、何も送らない

    screen.connect();
    CHECK(screen.connection.receive(R"({"type":"chain.start","requestId":1})"));
    CHECK(screen.socket.next().starts_with("close "));
    screen.connect();
    screen.connection.leave();
    CHECK(screen.read(1)); // チェーンのものだとだけ分かる
    CHECK(screen.socket.quiet());
    CHECK_EQ(screen.get(), "get 200 succeeded 1.1=succeeded 1=succeeded {\"scenes\":5}"s);
    service.chains->stop();
}

TEST_CASE("a revoked user is cut off, and others are not") {
    Service service;
    service.options.host.subject_valid = [&service](const std::string& subject) {
        return subject != "user-1" || service.valid;
    };
    service.open();
    Screen screen(service);
    Screen other(service, "user-2");
    Screen nobody(service, "");
    for (auto* one : {&screen, &other, &nobody}) one->connect();
    CHECK_EQ(screen.post(), "post 200 pending 1.1=running 1=running"s);
    CHECK(screen.read(1));
    CHECK_EQ(screen.socket.next(), "chain.response 1 pending 1.1=running 1=running"s);
    service.valid = false;
    service.chains->revoke_subject("user-1");
    CHECK(screen.socket.next().starts_with("close "));
    screen.connect(); // 失効したまま、またつないだ
    CHECK(screen.read(1));
    CHECK(screen.socket.next().starts_with("close "));
    CHECK(!screen.get().starts_with("get 200 pending 1.1=running 1=running"));
    CHECK(other.socket.quiet());
    service.chains->revoke_all_subjects();
    CHECK(other.socket.next().starts_with("close "));
    CHECK(nobody.read(1, "s-9"));
    CHECK_EQ(nobody.socket.next(), "chain.error 1 CHAIN_NOT_FOUND"s);
    service.chains->stop();
}

TEST_CASE("a quiet WebSocket is cut when the proof of its user runs out") {
    Service service;
    service.options.screen_check_ms = 30;
    service.options.host.subject_valid = [&service](const std::string& subject) {
        return subject != "user-1" || service.valid;
    };
    service.open();
    Screen screen(service);
    Screen other(service, "user-2");
    screen.connect();
    other.connect();
    std::this_thread::sleep_for(150ms);
    CHECK(screen.socket.quiet());
    service.valid = false; // 誰も revoke_subject を呼ばない
    CHECK(screen.socket.next().starts_with("close "));
    std::this_thread::sleep_for(100ms);
    CHECK(other.socket.quiet());
    service.chains->stop();
}

TEST_CASE("an envelope over one answer is read on with afterSeq") {
    std::size_t rows = 0;
    std::string state;
    int answers = 0;
    std::mutex mutex;
    std::condition_variable changed;
    double seq = 0;
    int seen = 0;
    Service service;
    service.options.max_frame_length = 8192;
    service.scene.begin = [&service](const ChainKey& key, const Request&) {
        service.chains->advance(key, [&key](ChainTree& tree, std::int64_t now) {
            (void)tree.start(key.call, now);
            for (int n = 1; n <= 40; ++n) {
                (void)tree.add(key.call, running("work"), now);
                const auto unit = key.call + "." + std::to_string(n);
                (void)tree.set_result(unit, Json::object({{"text", std::string(500, 'x')}}));
                (void)tree.finish(unit, now);
            }
            CHECK(tree.set_data(Json::object({{"scenes", 40}}), now) == ChainChange::ok);
            CHECK(tree.finish(key.call, now) == ChainChange::ok);
        });
    };
    service.open();
    const ScreenAnswer take = [&](portus::ChainHttpAnswer&& got) {
        const std::lock_guard lock(mutex);
        CHECK(got.body.size() <= 8192);
        const auto envelope = Json::parse(got.body);
        rows += envelope.at("trace").items().size();
        state = envelope.at("chainState").as_string();
        seq = envelope.at("seq").as_number();
        ++answers;
        changed.notify_one();
    };
    service.chains->start_from_screen(kScene, kBody, "user-1", take);
    std::unique_lock lock(mutex);
    for (;;) {
        CHECK(changed.wait_for(lock, kUntilItComes, [&] { return answers > seen; }));
        seen = answers;
        if (state != "pending" || answers > 50) break;
        const auto query = "afterSeq=" + std::to_string(static_cast<long long>(seq));
        lock.unlock();
        service.chains->read_from_screen("s-1", "1", query, "user-1", take);
        lock.lock();
    }
    CHECK_EQ(state, "succeeded"s);
    CHECK(answers > 2);
    CHECK(rows >= 41);
    lock.unlock();
    service.chains->stop();
}

TEST_CASE("every waiting screen is answered when the service stops") {
    Service service;
    service.scene.declaration.wait_ms = kUntilItComes.count();
    service.open();
    Screen screen(service);
    screen.connect();
    service.chains->start_from_screen(kScene, kBody, "user-1", screen.answer("post"));
    CHECK(screen.http.quiet());
    service.chains->stop();
    CHECK(screen.http.next().starts_with("post 503 CHAIN_UNAVAILABLE"));
    CHECK_EQ(screen.socket.next(), "close 停止した"s);
    CHECK(screen.get().starts_with("get 503 CHAIN_UNAVAILABLE"));
    screen.connect();
    CHECK_EQ(screen.socket.next(), "close 停止した"s);
    service.chains.reset();
    CHECK(screen.read(1)); // もう無い ChainService に触らない
    CHECK(!screen.connection.receive("{}"));
}

TEST_CASE("an operation for screens only is not offered to services") {
    Service service;
    service.scene.open_to = OpenTo::Screens;
    service.open();
    CHECK_EQ(service.operations.size(), std::size_t{2}); // ReadChain と CancelChain
    Screen screen(service);
    CHECK_EQ(screen.post(), "post 200 pending 1.1=running 1=running"s);
    service.scene.declaration.durable = true; // save が無い
    const auto incomplete = service.chains->operations({service.scene});
    CHECK(incomplete.size() == 3 && !incomplete.front().handle);
    service.chains->stop();
}

TEST_CASE("screens come and go while chains run") {
    Service service;
    service.scene.declaration.wait_ms = 1;
    service.scene.begin = [&service](const ChainKey& key, const Request&) {
        service.chains->advance(key, [&key](ChainTree& tree, std::int64_t now) {
            (void)tree.start(key.call, now);
            (void)tree.add(key.call, running("work"), now);
        });
    };
    service.open();
    std::atomic<int> ended = 0;
    std::vector<std::future<void>> users;
    for (int who = 0; who < 4; ++who) {
        users.push_back(std::async(std::launch::async, [&service, &ended, who] {
            const auto subject = "user-" + std::to_string(who);
            for (int n = 0; n < 50; ++n) {
                const auto chain = std::to_string(who) + "-" + std::to_string(n);
                Screen screen(service, subject);
                service.chains->start_from_screen(
                    kScene, R"({"ctx":{"chain":")" + chain + R"(","call":"1","unitLimit":256}})",
                    subject, screen.answer("post"));
                CHECK(screen.http.next().starts_with("post 200 "));
                screen.connect();
                CHECK(screen.read(1, chain));
                service.finish({.service = "browser", .chain = chain, .call = "1"});
                for (auto line = screen.socket.next();; line = screen.socket.next()) {
                    CHECK(line.starts_with("chain."));
                    if (line.find(" succeeded ") != std::string::npos) break;
                }
                ended += 1;
                // 最後の呼び出しと入れ違いにならないよう、ここの糸を空にしてから離れる
                screen.connection.leave();
                CHECK(screen.get("afterSeq=0", chain).starts_with("get 200 succeeded"));
            }
        }));
    }
    for (auto& user : users) user.get();
    CHECK_EQ(ended.load(), 200);
    service.chains->stop();
}
