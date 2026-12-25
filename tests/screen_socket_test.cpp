// Domain: chain
// 画面の WebSocket の決まりと、失効、たくさんの画面。
#include "testkit/screen_case.hpp"

#include <condition_variable>
#include <future>
#include <mutex>
#include <thread>
#include <vector>

using namespace celeritas;
using namespace celeritas::test;
using namespace celeritas::test::screen_case;
using namespace std::chrono_literals;
using namespace std::string_literals;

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
