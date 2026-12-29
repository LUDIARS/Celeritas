// Domain: chain
// チェーンが終わる所と読み直しが重なっても、画面へは、積んだ順に届くこと。
#include "testkit/screen_case.hpp"

#include <future>
#include <string>

using namespace celeritas::test;
using namespace celeritas::test::screen_case;
using namespace std::string_literals;

TEST_CASE("a chain read as it ends is told to the screen in order") {
    Service service;
    service.open();
    Screen screen(service);
    CHECK_EQ(screen.post(), "post 200 pending 1.1=running 1=running"s);
    screen.connect();
    CHECK(screen.read(1));
    CHECK_EQ(screen.socket.next(), "chain.response 1 pending 1.1=running 1=running"s);
    // 画面へ送る糸を止めて、終わりの push を待たせている間に、読み直させる
    std::promise<void> held;
    std::promise<void> go;
    service.chains->read_from_screen("s-1", "1", "afterSeq=0", "user-1",
                                     [&held, going = go.get_future().share()](const auto&) {
                                         held.set_value();
                                         going.wait();
                                     });
    held.get_future().wait();
    service.finish();
    CHECK(screen.read(2));
    CHECK(screen.socket.quiet());
    go.set_value();
    CHECK_EQ(screen.socket.next(),
             "chain.push 1 succeeded 1.1=succeeded 1=succeeded {\"scenes\":5}"s);
    CHECK_EQ(screen.socket.next(),
             "chain.response 2 succeeded 1.1=succeeded 1=succeeded {\"scenes\":5}"s);
    CHECK(screen.read(1)); // 使い終えた番号は、また使える
    CHECK_EQ(screen.socket.next(),
             "chain.response 1 succeeded 1.1=succeeded 1=succeeded {\"scenes\":5}"s);
    service.chains->stop();
}
