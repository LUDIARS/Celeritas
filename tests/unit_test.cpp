// Domain: local-route
// 入出力の無い部品と、相手が壊した値の扱い。
#include "local/handshake.hpp"
#include "local/offer.hpp"
#include "local/region.hpp"
#include "local/ring.hpp"
#include "local/ring_route.hpp"
#include "remote/remote_host.hpp"
#include "session/deadlines.hpp"
#include "session/workers.hpp"
#include "testkit/station.hpp"

#include <algorithm>
#include <cstdint>
#include <memory>
#include <random>
#include <thread>

using namespace celeritas;
using namespace celeritas::detail;
using namespace celeritas::test;
using namespace std::chrono_literals;
using namespace std::string_literals;

namespace {
struct Ring {
    explicit Ring(std::size_t size)
        : bytes(size), writer(*control, bytes), reader(*control, bytes) {}
    std::vector<std::byte> bytes;
    std::unique_ptr<RingControl> control = std::make_unique<RingControl>();
    RingWriter writer;
    RingReader reader;
};
char at(std::uint64_t place) { return static_cast<char>((place * 31 + (place >> 8)) & 0xff); }
} // namespace

TEST_CASE("a ring carries bytes in order between two threads") {
    Ring ring(4096);
    constexpr std::uint64_t kTotal = 8'000'000;
    std::jthread writing([&ring] {
        std::mt19937 dice(1);
        std::string part;
        for (std::uint64_t sent = 0; sent < kTotal;) {
            part.resize(std::min<std::uint64_t>(1 + dice() % 6000, kTotal - sent));
            for (std::size_t n = 0; n < part.size(); ++n) part[n] = at(sent + n);
            for (std::string_view left = part; !left.empty();)
                left.remove_prefix(ring.writer.put(left));
            sent += part.size();
        }
    });
    std::uint64_t got = 0;
    std::uint64_t wrong = 0;
    while (got < kTotal) {
        const auto part = ring.reader.peek();
        for (const char byte : part) wrong += byte == at(got++) ? 0 : 1;
        ring.reader.advance(part.size());
    }
    CHECK_EQ(wrong, std::uint64_t{0});
    CHECK(!ring.writer.broken() && !ring.reader.broken());
}

TEST_CASE("a side that sleeps is always woken") {
    Ring ring(4096);
    std::atomic<int> bells = 0;
    std::atomic<bool> done = false;
    std::jthread writing([&] {
        for (int n = 0; n < 20000; ++n) {
            while (ring.writer.put("x") == 0) std::this_thread::yield();
            if (ring.writer.reader_needs_bell()) {
                bells += 1;
                bells.notify_one();
            }
        }
        done = true;
    });
    std::size_t got = 0;
    int heard = 0;
    while (got < 20000) {
        ring.reader.set_sleeping(true);
        if (!ring.reader.has_data()) {
            // 起こされるまで眠る。見落とせば、ここで止まる
            bells.wait(heard);
        }
        ring.reader.set_sleeping(false);
        heard = bells.load();
        for (auto part = ring.reader.peek(); !part.empty(); part = ring.reader.peek()) {
            got += part.size();
            ring.reader.advance(part.size());
        }
    }
    CHECK_EQ(got, std::size_t{20000});
}

TEST_CASE("positions that cannot be are not followed") {
    for (const std::uint64_t written :
         {std::uint64_t{4097}, std::uint64_t{1} << 40, ~std::uint64_t{0}}) {
        Ring ring(4096);
        ring.control->written = written;
        CHECK(ring.reader.peek().empty());
        CHECK(ring.reader.broken());
    }
    {
        Ring ring(4096);
        CHECK_EQ(ring.writer.put(std::string(100, 'x')), std::size_t{100});
        ring.reader.advance(ring.reader.peek().size());
        ring.control->written = 50; // 前へ戻った
        CHECK(ring.reader.peek().empty() && ring.reader.broken());
    }
    for (const std::uint64_t taken : {std::uint64_t{4097}, ~std::uint64_t{0}}) {
        Ring ring(4096);
        CHECK_EQ(ring.writer.put(std::string(5000, 'x')), std::size_t{4096});
        ring.control->taken = taken;
        CHECK_EQ(ring.writer.put("x"), std::size_t{0});
        CHECK(ring.writer.broken());
    }
}

TEST_CASE("shared memory is told only in one shape") {
    const RegionOffer offer{.ring_bytes = 65536,
                            .token = 0x1122334455667788,
                            .nonce = std::string(RegionLayout::kNonceBytes, 'n')};
    const auto text = encode_offer(offer);
    const auto read = decode_offer(text);
    CHECK(read && read->ring_bytes == offer.ring_bytes && read->token == offer.token &&
          read->nonce == offer.nonce);
    CHECK(!decode_offer(text + "x"));
    CHECK(!decode_offer(text.substr(1)));
    CHECK(!decode_offer(""));
    for (const std::uint32_t size : {0U, 65537U, 32768U, 0x80000000U})
        CHECK(!decode_offer(encode_offer({.ring_bytes = size, .token = 1, .nonce = offer.nonce})));
}

TEST_CASE("a shared region is the same memory on both sides, and its size cannot be lied about") {
    const auto size = RegionLayout::size(65536);
    auto made = SharedRegion::create(size);
    CHECK(made.has_value() && made->bytes().size() == size);
    CHECK(
        std::ranges::all_of(made->bytes(), [](std::byte value) { return value == std::byte{0}; }));
    prepare_region(*made, std::string(RegionLayout::kNonceBytes, 'n'));
    CHECK(region_matches(*made, std::string(RegionLayout::kNonceBytes, 'n')));
    CHECK(!region_matches(*made, std::string(RegionLayout::kNonceBytes, 'm')));
    CHECK(!SharedRegion::adopt(-1, size));
}

TEST_CASE("only wss urls are dialed") {
    const auto port_of = [](const std::string& url) {
        const auto target = parse_target(url);
        return target ? target->host + ":" + std::to_string(target->port) + target->path : "none"s;
    };
    CHECK_EQ(port_of("wss://box.example:9443/x"), "box.example:9443/x"s);
    CHECK_EQ(port_of("wss://box.example"), "box.example:443/"s);
    CHECK_EQ(port_of("wss://[::1]:9443"), "::1:9443/"s);
    for (const auto* url :
         {"ws://box.example", "https://box.example", "box.example:1", "", "wss://",
          "wss://user:pw@box.example", "wss://box.example:99999", "wss://box.example/\r\nX: y"})
        CHECK_EQ(port_of(url), "none"s);
}

TEST_CASE("deadlines come in the order of their times, and cancelled ones do not") {
    Deadlines deadlines;
    Notes notes;
    const auto now = std::chrono::steady_clock::now();
    deadlines.add(now + 60ms, [&notes] { notes.add("late"); });
    const auto cancelled = deadlines.add(now + 40ms, [&notes] { notes.add("cancelled"); });
    deadlines.add(now + 20ms, [&notes] { notes.add("early"); });
    deadlines.cancel(cancelled);
    CHECK_EQ(notes.next(), "early"s);
    CHECK_EQ(notes.next(), "late"s);
    deadlines.add(now + 1h, [&notes] { notes.add("never"); });
    deadlines.stop();
    deadlines.add(now, [&notes] { notes.add("never"); });
    std::this_thread::sleep_for(20ms);
    CHECK(notes.quiet());
}

TEST_CASE("workers run everything they took, also while stopping") {
    for (const auto watch : {0us, 50us}) {
        std::atomic<int> ran = 0;
        Workers workers(3, 100, watch);
        int taken = 0;
        for (int n = 0; n < 5000; ++n) {
            taken += workers.submit([&ran] { ran += 1; }) ? 1 : 0;
            if (n % 500 == 0) std::this_thread::sleep_for(1ms); // 眠らせてから起こす
        }
        workers.stop();
        CHECK_EQ(ran.load(), taken);
        CHECK(!workers.submit([] {}));
    }
}

TEST_CASE("a slow job does not hold back the others") {
    std::atomic<bool> let_go = false;
    std::atomic<bool> second = false;
    Workers workers(2, 100, 50us); // 先に壊れて、仕事が終わるのを待つ
    CHECK(workers.submit([&] {
        while (!let_go) std::this_thread::sleep_for(1ms);
    }));
    CHECK(workers.submit([&] { second = true; }));
    CHECK(eventually([&] { return second.load(); }));
    let_go = true;
}
