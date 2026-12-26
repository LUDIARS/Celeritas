// Domain: chain
// 画面からの取消と、保存、ChainService を止めたとき。
#include "testkit/screen_case.hpp"

#include <thread>

using namespace celeritas;
using namespace celeritas::test;
using namespace celeritas::test::screen_case;
using namespace std::chrono_literals;
using namespace std::string_literals;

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
