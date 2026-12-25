// Domain: local-route
#include "local_host.hpp"

#include "offer.hpp"
#include "ring_route.hpp"

#include <portus/crypto.hpp>

#include <cstdint>
#include <utility>

namespace celeritas::detail {

namespace {

constexpr std::string_view kTaken = "TAKE";

} // namespace

/** 確かめる途中の 1 本。 */
class LocalHost::Entry : public std::enable_shared_from_this<LocalHost::Entry> {
public:
    using Done = std::function<void(std::shared_ptr<Link> link, const std::string& reason)>;

    Entry(LocalHost& host, std::shared_ptr<Pipe> pipe, bool creator, Done done)
        : host_(host),
          pipe_(std::move(pipe)),
          creator_(creator),
          handshake_(creator ? host.tls_.server : host.tls_.client),
          done_(std::move(done)) {}

    void start() {
        host_.reactor_.after(host_.limits_.handshake_timeout, [weak = weak_from_this()] {
            if (const auto self = weak.lock()) self->fail("相手を確かめる時間切れ");
        });
        pipe_->listen({.received =
                           [weak = weak_from_this()](std::string_view bytes) {
                               if (const auto self = weak.lock()) self->on_bytes(bytes);
                           },
                       .closed =
                           [weak = weak_from_this()] {
                               if (const auto self = weak.lock())
                                   self->fail("確かめる途中で切れた");
                           }});
        on_bytes({});
    }
    void fail(const std::string& reason) {
        if (!done_) return;
        const auto self = shared_from_this();
        const auto done = std::exchange(done_, nullptr);
        host_.drop(self);
        pipe_->close();
        done(nullptr, reason);
    }

private:
    void on_bytes(std::string_view bytes) {
        if (!done_) return;
        const auto state = handshake_.advance(bytes);
        const bool sent = send_output();
        if (state == Handshake::State::Failed) return fail("相手を確かめられない");
        if (!sent) return fail("相手が読まない");
        if (state != Handshake::State::Done) return;
        if (creator_ && !region_) return offer();
        if (const auto message = handshake_.open()) {
            if (creator_)
                on_taken(*message);
            else
                on_offer(*message);
        } else if (handshake_.advance({}) == Handshake::State::Failed) {
            // つながれた側に断られたときは、handshake の後に知らされる
            fail("相手に断られた");
        }
    }
    bool send_output() {
        const auto bytes = handshake_.take_output();
        return bytes.empty() || pipe_->write(bytes);
    }

    void offer() {
        region_ = SharedRegion::create(RegionLayout::size(host_.ring_bytes_));
        if (!region_) return fail("共有メモリを作れない");
        const auto token = pipe_->hand_over(*region_);
        if (!token) return fail("共有メモリを渡せない");
        const auto nonce = portus::random_bytes(RegionLayout::kNonceBytes);
        prepare_region(*region_, nonce);
        const auto message =
            encode_offer({.ring_bytes = static_cast<std::uint32_t>(host_.ring_bytes_),
                          .token = *token,
                          .nonce = nonce});
        if (!handshake_.seal(message) || !send_output()) fail("共有メモリを渡せない");
    }
    void on_offer(std::string_view message) {
        const auto offer = decode_offer(message);
        if (!offer) return fail("共有メモリの知らせが読めない");
        region_ = pipe_->take_over(offer->token, RegionLayout::size(offer->ring_bytes));
        if (!region_ || !region_matches(*region_, offer->nonce))
            return fail("共有メモリを開けない");
        if (!handshake_.seal(kTaken) || !send_output()) return fail("相手が読まない");
        finish(offer->ring_bytes);
    }
    void on_taken(std::string_view message) {
        if (message != kTaken) return fail("相手の答えが読めない");
        finish(host_.ring_bytes_);
    }
    void finish(std::size_t ring_bytes) {
        const auto self = shared_from_this();
        const auto done = std::exchange(done_, nullptr);
        host_.drop(self);
        const auto& peer = handshake_.peer();
        auto route = std::make_shared<RingRoute>(host_.reactor_, pipe_, std::move(*region_),
                                                 ring_bytes, creator_, host_.limits_.max_buffered);
        done(std::make_shared<Link>(
                 std::move(route),
                 PeerIdentity{.service = peer.name, .key = {.sha256 = peer.key_sha256}},
                 host_.limits_),
             {});
    }

    LocalHost& host_;
    const std::shared_ptr<Pipe> pipe_;
    const bool creator_;
    Handshake handshake_;
    std::optional<SharedRegion> region_;
    Done done_;
};

LocalHost::LocalHost(Reactor& reactor, TlsContexts tls, const ConnectionLimits& limits,
                     std::size_t ring_bytes, std::size_t max_handshakes,
                     std::function<void(const std::string&)> log)
    : reactor_(reactor),
      tls_(std::move(tls)),
      limits_(limits),
      ring_bytes_(ring_bytes),
      max_handshakes_(max_handshakes),
      log_(std::move(log)) {}

LocalHost::~LocalHost() = default;

bool LocalHost::listen(const std::string& name, Accepted accepted) {
    accepted_ = std::move(accepted);
    return reactor_.poller().listen(name, [this](std::shared_ptr<Pipe> pipe) {
        if (accepting_ >= max_handshakes_) {
            log_("celeritas: 接続を断った (確かめる途中の数の上限)");
            return pipe->close();
        }
        ++accepting_;
        const auto entry =
            std::make_shared<Entry>(*this, std::move(pipe), true,
                                    [this](std::shared_ptr<Link> link, const std::string& reason) {
                                        --accepting_;
                                        if (link)
                                            accepted_(std::move(link));
                                        else
                                            log_("celeritas: 接続を断った (" + reason + ")");
                                    });
        entries_.insert(entry);
        entry->start();
    });
}

void LocalHost::dial(const std::string& name, Dialed done) {
    auto dialed = reactor_.poller().dial(name);
    switch (dialed.failure) {
        case DialFailure::None: break;
        case DialFailure::Absent:
            return done(nullptr, {.reason = "同じ PC に居ない", .absent = true});
        // 名前を先に取られている。ほかの経路へ黙って逃げない
        case DialFailure::Stranger:
            return done(nullptr, {.reason = "ほかの利用者が待ち受けている", .absent = false});
        case DialFailure::Failed:
            return done(nullptr, {.reason = "同じ PC の相手につなげない", .absent = false});
    }
    const auto entry = std::make_shared<Entry>(
        *this, std::move(dialed.pipe), false,
        [done = std::move(done)](std::shared_ptr<Link> link, const std::string& reason) {
            done(std::move(link), {.reason = reason, .absent = false});
        });
    entries_.insert(entry);
    entry->start();
}

void LocalHost::shut_down() {
    reactor_.poller().stop_listening();
    for (const auto& entry : std::set(entries_)) entry->fail("停止した");
}

} // namespace celeritas::detail
