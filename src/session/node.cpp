// Domain: session
#include "node_core.hpp"

#ifdef CELERITAS_TEST_OBSERVE_CONNECTIONS
#include "connection_observer.hpp"
#include "../local/pipe_route.hpp"
#include "../local/ring_route.hpp"
#endif

#include <algorithm>
#include <array>
#include <future>
#include <utility>

namespace celeritas {

namespace detail {

namespace {

/** 運ぶ物の版。wire v4。 */
constexpr std::string_view kAlpn = portus::kServiceAlpn;
constexpr std::size_t kMaxNameBytes = 64;
constexpr std::size_t kWorkerQueue = 4096;

/** 管とソケットの名前にも使うので、path の区切りになる文字を許さない。 */
bool usable_name(const std::string& name) {
    const auto allowed = [](char c) {
        return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') ||
               c == '-' || c == '_' || c == '.';
    };
    return !name.empty() && name.size() <= kMaxNameBytes && name.front() != '.' &&
           std::ranges::all_of(name, allowed);
}

SetupError check(const NodeOptions& options) {
    if (!usable_name(options.service) ||
        (!options.local_name.empty() && !usable_name(options.local_name)))
        return SetupError::Service;
    if (!options.peer_check) return SetupError::PeerCheck;
    const std::array counts{options.max_connections, options.max_handshakes, options.max_unanswered,
                            options.max_pending,     options.max_calls,      options.workers};
    if (!valid(options.connection) || !valid(options.tuning) ||
        std::ranges::contains(counts, std::size_t{0}) ||
        options.connect_timeout <= std::chrono::milliseconds(0) ||
        options.connect_timeout > std::chrono::hours(1) ||
        options.stop_drain < std::chrono::milliseconds(0) ||
        options.stop_drain > std::chrono::minutes(1)) {
        return SetupError::Limits;
    }
    if (!options.operations.empty() && !options.verify) return SetupError::Verifier;
    std::set<std::uint16_t> numbers;
    for (const auto& operation : options.operations) {
        const std::array codes{operation.errors.version_unsupported,
                               operation.errors.unauthenticated, operation.errors.busy,
                               operation.errors.unavailable};
        const bool complete = operation.handle && !operation.contract_versions.empty() &&
                              !std::ranges::contains(codes, 0);
        if (!complete || !numbers.insert(operation.number).second) return SetupError::Operations;
    }
    return SetupError::None;
}

} // namespace

NodeCore::NodeCore(NodeOptions options)
    : options_(std::move(options)),
      services_(std::make_shared<Services>()),
      reactor_(options_.tuning.spin, [this](const std::string& message) { log(message); }) {}

void NodeCore::log(const std::string& message) const noexcept {
    try {
        if (options_.log) options_.log(message);
    } catch (...) {
        // 記録できないことを、接続の失敗にしない
        return;
    }
}

TlsContexts NodeCore::make_tls(std::string& problem) const {
    const auto make = [&](portus::TlsRole role) {
        auto created = portus::TlsMutualContext::create(
            role, {.certificate_chain_pem = options_.identity.certificate_pem,
                   .private_key_pem = options_.identity.private_key_pem,
                   .alpn = std::string(kAlpn),
                   .verify_peer = [check = options_.peer_check](const portus::TlsPeerView& view) {
                       return check(PeerKey{.sha256 = std::string(view.key_sha256)});
                   }});
        if (!created.context) problem = created.problem;
        return created.context;
    };
    TlsContexts out{.server = make(portus::TlsRole::server),
                    .client = make(portus::TlsRole::client)};
    return out;
}

SetupError NodeCore::start(std::string& detail) {
    if (const auto error = check(options_); error != SetupError::None) return error;
    for (const auto& operation : options_.operations)
        services_->operations.emplace(operation.number, operation);
    services_->verify = options_.verify;
    services_->max_unanswered = options_.max_unanswered;
    services_->max_pending = options_.max_pending;
    services_->workers =
        std::make_unique<Workers>(options_.workers, kWorkerQueue, options_.tuning.spin);
    services_->log = [weak = weak_from_this()](const std::string& message) {
        if (const auto self = weak.lock()) self->log(message);
    };

    tls_ = make_tls(detail);
    if (!tls_.server || !tls_.client) return SetupError::Identity;
    const auto log_to = [this](const std::string& message) { log(message); };
    local_ = std::make_unique<LocalHost>(reactor_, tls_, options_.connection,
                                         options_.tuning.shared_memory, options_.tuning.ring_bytes,
                                         options_.max_handshakes, log_to);
    if (!reactor_.start()) return SetupError::Local;
    if (options_.local) {
        std::promise<bool> listening;
        const auto name = options_.local_name.empty() ? options_.service : options_.local_name;
        reactor_.post([&] {
            listening.set_value(local_->listen(
                name, [this](std::shared_ptr<Link> link) { arrived(link, nullptr); }));
        });
        if (!listening.get_future().get()) return SetupError::Local;
    }
    if (options_.remote) {
        const std::lock_guard lock(mutex_);
        const auto port =
            remote().listen(options_.remote->address, options_.remote->port,
                            [this](std::shared_ptr<Link> link) { arrived(link, nullptr); });
        if (!port) return SetupError::Remote;
        remote_port_ = *port;
    }
    return SetupError::None;
}

/** mutex_ の中で呼ぶ。 */
RemoteHost& NodeCore::remote() {
    if (!remote_) {
        remote_ = std::make_unique<RemoteHost>(
            tls_, options_.connection, options_.connect_timeout, options_.max_handshakes,
            [this](const std::string& message) { log(message); });
    }
    return *remote_;
}

/** 待ち受けをやめ、受けた要求に答え終えるまで、上限の間だけ待つ。 */
void NodeCore::wind_down() {
    std::set<SessionPtr> sessions;
    std::map<std::string, std::shared_ptr<Peer::State>> peers;
    RemoteHost* remote = nullptr;
    {
        const std::lock_guard lock(mutex_);
        if (std::exchange(leaving_, true)) return;
        sessions = sessions_;
        peers = peers_;
        remote = remote_.get();
    }
    // この後に載る接続は、Outbound が載せたときに畳み始める
    for (const auto& [service, peer] : peers) peer->outbound->shut_down();
    if (local_) reactor_.post([this] { local_->stop_listening(); });
    if (remote != nullptr) remote->stop_listening();
    for (const auto& session : sessions)
        session->peer->outbound->wind_down(*session->link,
                                           portus::ServiceGoawayReason::planned_stop);
    std::unique_lock lock(mutex_);
    none_left_.wait_for(lock, options_.stop_drain, [this] { return sessions_.empty(); });
}

void NodeCore::stop() {
    if (options_.stop_drain > std::chrono::milliseconds(0)) wind_down();
    std::set<SessionPtr> sessions;
    std::map<std::string, std::shared_ptr<Peer::State>> peers;
    RemoteHost* remote = nullptr;
    {
        const std::lock_guard lock(mutex_);
        if (std::exchange(stopping_, true)) return;
        sessions = sessions_;
        peers = peers_;
        remote = remote_.get();
    }
    for (const auto& [service, peer] : peers) peer->outbound->shut_down();
    for (const auto& session : sessions) session->link->close("停止した");
    if (remote != nullptr) remote->stop({});
    reactor_.stop([this] {
        if (local_) local_->shut_down();
    });
    // 動いているハンドラが戻るのを待つ。submit する側はもう止まっている
    if (services_->workers) services_->workers->stop();
    deadlines_.stop();
}

std::shared_ptr<Peer::State> NodeCore::peer(const PeerAddress& address) {
    const std::lock_guard lock(mutex_);
    const auto state = known_peer(address.service);
    const bool only_name = address.local_name.empty() && address.url.empty() && address.local;
    if (!only_name) state->address = address;
    return state;
}

/** mutex_ の中で呼ぶ。 */
std::shared_ptr<Peer::State> NodeCore::known_peer(const std::string& service) {
    auto& state = peers_[service];
    if (state) return state;
    state = std::make_shared<Peer::State>();
    state->address.service = service;
    state->core = weak_from_this();
    state->spin = options_.tuning.spin;
    state->outbound = std::make_shared<Outbound>(deadlines_, options_.max_calls,
                                                 options_.connection.max_frame_length,
                                                 [weak = weak_from_this(), service] {
                                                     if (const auto self = weak.lock())
                                                         self->dial(service);
                                                 });
    if (leaving_ || stopping_) state->outbound->shut_down();
    return state;
}

void NodeCore::dial(const std::string& service) {
    std::shared_ptr<Peer::State> peer;
    PeerAddress address;
    {
        const std::lock_guard lock(mutex_);
        peer = known_peer(service);
        address = peer->address;
        if (stopping_) return;
    }
    const auto name = address.local_name.empty() ? address.service : address.local_name;
    if (!usable_name(name)) return peer->outbound->dial_failed("相手の名前が使えない");
    if (!address.local) return dial_remote(peer, address, "同じ PC を探さない設定");
    reactor_.post([this, peer, address, name] {
        local_->dial(name, [this, peer, address](const std::shared_ptr<Link>& link,
                                                 const LocalHost::Failure& failure) {
            if (link) return arrived(link, &address.service);
            if (failure.absent) return dial_remote(peer, address, failure.reason);
            log("celeritas: 同じ PC の " + address.service + " につながらない (" + failure.reason +
                ")");
            peer->outbound->dial_failed(failure.reason);
        });
    });
}

void NodeCore::dial_remote(const std::shared_ptr<Peer::State>& peer, const PeerAddress& address,
                           const std::string& local_reason) {
    if (address.url.empty()) return peer->outbound->dial_failed(local_reason);
    const auto target = parse_target(address.url);
    if (!target) return peer->outbound->dial_failed("宛先が wss の URL でない");
    const std::lock_guard lock(mutex_);
    if (stopping_) return;
    remote().dial(*target, [this, peer, service = address.service](
                               const std::shared_ptr<Link>& link, const std::string& reason) {
        if (link) return arrived(link, &service);
        peer->outbound->dial_failed(reason);
    });
}

/** wanted は、つなぎに行った相手。つながれたときは空。 */
void NodeCore::arrived(const std::shared_ptr<Link>& link, const std::string* wanted) {
    if (wanted == nullptr) return open(link, true);
    if (link->peer().service == *wanted) return open(link, false);
    link->close("違う相手");
    std::shared_ptr<Peer::State> peer;
    {
        const std::lock_guard lock(mutex_);
        peer = known_peer(*wanted);
    }
    peer->outbound->dial_failed("つないだ先が違うサービス");
}

/** 接続の I/O の糸。 */
void NodeCore::open(const std::shared_ptr<Link>& link, bool accepted) {
    const auto session = std::make_shared<Session>();
    session->link = link;
    session->accepted = accepted;
    session->inbound = std::make_shared<Inbound>(services_, link);
    bool refused = false;
    {
        const std::lock_guard lock(mutex_);
        refused = stopping_ || (accepted && accepted_ >= options_.max_connections);
        session->peer = known_peer(link->peer().service);
        if (!refused) {
            sessions_.insert(session);
            accepted_ += accepted ? 1 : 0;
        }
    }
    if (refused) {
        log("celeritas: 接続を断った (接続数の上限か、停止の途中)");
        link->close("接続数の上限");
        return;
    }
    const auto outbound = session->peer->outbound;
    link->open({.frame =
                    [link = link.get(), inbound = session->inbound,
                     outbound](portus::ServiceFrame&& frame) {
                        if (frame.kind == portus::ServiceFrameKind::request)
                            return inbound->on_request(std::move(frame));
                        outbound->on_frame(*link, frame);
                    },
                // 相手からはこちらへつなげないことがあるので、つないだ側が張り直す
                .goaway = [link = link.get(), outbound,
                           accepted] { outbound->on_goaway(*link, !accepted); },
                .quiet = [inbound = session->inbound] { inbound->on_quiet(); },
                .drained = [inbound = session->inbound] { inbound->on_drained(); },
                .closed = [this, session](const std::string& reason) { closed(session, reason); }});
    // 確かめてから表に載せるまでの間に失効した鍵は、recheck_peers には見えていない
    recheck(*link);
#ifdef CELERITAS_TEST_OBSERVE_CONNECTIONS
    if (auto* observer = connection_observer.load(); observer && link->generation()->open() &&
        link->route() == Route::Local) {
        const auto& route = link->byte_route();
        const auto* ring = dynamic_cast<const RingRoute*>(&route);
        const auto transport = ring ? ObservedTransport::ring :
            (dynamic_cast<const PipeRoute*>(&route) ? ObservedTransport::pipe :
                                                     ObservedTransport::unknown);
        observer->opened(accepted, link->generation(), transport,
                         ring ? ring->region_nonce() : std::string_view{});
    }
#endif
    outbound->attach(link);
}

void NodeCore::closed(const SessionPtr& session, const std::string& reason) {
    log("celeritas: 接続が閉じた (" + session->link->peer().service + "): " + reason);
    {
        const std::lock_guard lock(mutex_);
        if (sessions_.erase(session) > 0 && session->accepted) --accepted_;
    }
    session->inbound->on_closed();
    session->peer->outbound->detach(*session->link, reason);
    none_left_.notify_all();
}

/** 認めなくなった相手なら切る。確かめられない相手も認めない。 */
void NodeCore::recheck(Link& link) const {
    std::optional<std::string> service;
    try {
        service = options_.peer_check(link.peer().key);
    } catch (...) {
        log("celeritas: PeerCheck が例外で終わった");
    }
    if (service != link.peer().service) link.close("相手を認めなくなった");
}

void NodeCore::recheck_peers() {
    std::set<SessionPtr> sessions;
    {
        const std::lock_guard lock(mutex_);
        sessions = sessions_;
    }
    for (const auto& session : sessions) recheck(*session->link);
}

} // namespace detail

struct Node::Impl {
    std::shared_ptr<detail::NodeCore> core;
};

Node::Node(std::unique_ptr<Impl> impl) : impl_(std::move(impl)) {}
Node::~Node() { stop(); }

Node::Started Node::start(NodeOptions options) {
    auto core = std::make_shared<detail::NodeCore>(std::move(options));
    std::string detail;
    const auto error = core->start(detail);
    if (error != SetupError::None) {
        core->stop();
        return {.node = nullptr, .error = error, .detail = std::move(detail)};
    }
    auto impl = std::make_unique<Impl>();
    impl->core = std::move(core);
    auto node = std::make_unique<Node>(std::move(impl));
    return {.node = std::move(node), .error = error, .detail = {}};
}

Peer Node::peer(const PeerAddress& address) { return Peer(impl_->core->peer(address)); }
std::uint16_t Node::remote_port() const { return impl_->core->remote_port(); }
void Node::recheck_peers() { impl_->core->recheck_peers(); }
void Node::stop() { impl_->core->stop(); }

} // namespace celeritas
