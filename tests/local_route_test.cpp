// Domain: local-route
// 同じ PC の管の経路。相互認証が済んだ後の、フレームの運び方と閉じ方。
#include "local/pipe_route.hpp"
#include "testkit/station.hpp"

#include <atomic>
#include <future>
#include <memory>
#include <mutex>
#include <string>

using namespace celeritas;
using namespace celeritas::detail;
using namespace celeritas::test;
using namespace std::chrono_literals;
using namespace std::string_literals;

namespace {

/** 届いたバイト列と、閉じた理由を控える。Thread-safety: thread-safe */
class Listener final : public RouteSink {
public:
    void on_bytes(std::string_view bytes) override {
        const std::lock_guard lock(mutex_);
        got_.append(bytes);
    }
    void on_drained() override {}
    void on_closed(const std::string&) override { closed_ = true; }
    /** 閉じるのを待って、届いた全部を返す。 */
    std::string wait() {
        CHECK(eventually([this] { return closed_.load(); }));
        const std::lock_guard lock(mutex_);
        return got_;
    }

private:
    std::mutex mutex_;
    std::string got_;
    std::atomic<bool> closed_{false};
};

/** つながった管の両端。 */
struct Joined {
    Joined() {
        CHECK(reactor.start());
        std::promise<void> ready;
        reactor.post([&] {
            (void)reactor.poller().listen(name, [&](std::shared_ptr<Pipe> pipe) {
                accepted = std::move(pipe);
                ready.set_value();
            });
            dialed = reactor.poller().dial(name).pipe;
        });
        ready.get_future().wait();
    }
    ~Joined() { reactor.stop({}); }
    Joined(const Joined&) = delete;
    Joined& operator=(const Joined&) = delete;

    const std::string name = local_name_of("pipe");
    Reactor reactor{0us, [](const std::string&) {}};
    std::shared_ptr<Pipe> accepted;
    std::shared_ptr<Pipe> dialed;
};

} // namespace

TEST_CASE("frames go over the pipe as they are, and all of them before it closes") {
    constexpr std::size_t kMuch = std::size_t{8} * 1024 * 1024;
    const std::string frame =
        *portus::encode_service_frame(portus::ServiceFrameKind::response, 7, "plain words", true);
    // どちらの端が閉じても、相手は最後まで読める
    for (const bool acceptor_leaves : {true, false}) {
        Joined joined;
        const auto route = std::make_shared<PipeRoute>(
            joined.reactor, acceptor_leaves ? joined.accepted : joined.dialed, 2 * kMuch);
        const auto other = acceptor_leaves ? joined.dialed : joined.accepted;
        const auto near = std::make_shared<Listener>();
        const auto far = std::make_shared<Listener>();
        const auto reading = std::make_shared<PipeRoute>(joined.reactor, other, kMuch);
        joined.reactor.post([&] { route->start(near); });
        CHECK(route->write(frame, {}));
        CHECK(route->write(std::string(kMuch, 'x'), {}));
        route->leave("終わり");
        CHECK(!route->write(frame, {}));
        std::this_thread::sleep_for(20ms); // 相手が読み始めるのは、送る側が詰まってから
        joined.reactor.post([&] { reading->start(far); });
        const auto got = far->wait();
        CHECK_EQ(got.size(), frame.size() + kMuch);
        CHECK(got.starts_with(frame)); // 相互認証の後は、暗号化しない
        near->wait();
    }
}
