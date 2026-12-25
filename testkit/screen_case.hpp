// Domain: verification
// 画面の代わりに関数を直に呼ぶ側と、受ける側。画面からの要求の試験が共有する。
#pragma once

#include "station.hpp"

#include <celeritas/chain_client.hpp>
#include <celeritas/chain_service.hpp>
#include <portus/util.hpp>

#include <set>
#include <span>

namespace celeritas::test::screen_case {

using portus::ChainChange;
using portus::ChainKey;
using portus::ChainTree;

inline constexpr std::uint16_t kScene = 0x7f10;
inline const ChainKey kKey{.service = "browser", .chain = "s-1", .call = "1"};
inline const std::string kBody =
    R"({"scene":"s1","ctx":{"chain":"s-1","call":"1","unitLimit":256}})";

inline portus::UnitSpec running(std::string name) {
    portus::UnitSpec out;
    out.name = std::move(name);
    out.start = true;
    return out;
}

/** 封筒を短く書く: "pending 1.1=running 1=running {data}" */
inline std::string brief(const Json& envelope) {
    std::string out = envelope.at("chainState").as_string();
    std::set<std::string> rows; // 並びは seq の順なので、単位の順に直す
    for (const auto& row : envelope.at("trace").items())
        rows.insert(" " + row.at("unit").as_string() + "=" + row.at("status").as_string());
    for (const auto& row : rows) out += row;
    if (envelope.find("data") != nullptr) out += " " + envelope.at("data").dump();
    return out;
}

/** 止めておける時計。begin が進む前に規定時間が過ぎて、早い封筒が返るのを防ぐ。
 * Thread-safety: thread-safe */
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

} // namespace celeritas::test::screen_case
