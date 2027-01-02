// Domain: verification
#include "testkit/certificate.hpp"
#include "testkit/station.hpp"

#include <celeritas/node.hpp>
#include <portus/cbor.hpp>
#include <portus/service_frame.hpp>

#include <atomic>
#include "subject_transport.hpp"
#include <chrono>
#include <future>
#include <iostream>
#include <mutex>
#include <thread>

namespace {
using namespace celeritas;
using celeritas::test::SubjectTransport;
using celeritas::test::use_subject_shared_memory;
using namespace std::chrono_literals;
constexpr std::uint16_t bind_owner = 0x7f01, read_owner = 0x7f02, legacy = 0x7f03, denied = 0x7f04;
constexpr std::uint16_t other = 0x7f08;
const auto ok = portus::cbor_encode(portus::Json::object()).bytes.value();

void check(bool pass, const char* label) {
    if (!pass) throw std::runtime_error(label);
    std::cout << "PASS " << label << std::endl;
}

// Test barriers are bounded. Production authorizers must not block the I/O thread.
struct Barrier {
    std::promise<void> reached, resume;
    std::shared_future<void> go = resume.get_future().share();
    std::atomic<bool> entered{false};
    void pause() {
        if (entered.exchange(true)) return;
        reached.set_value();
        if (go.wait_for(4s) != std::future_status::ready) throw std::runtime_error("barrier");
    }
    void wait() { CHECK(reached.get_future().wait_for(4s) == std::future_status::ready); }
};

struct Grant {
    std::weak_ptr<const ConnectionState> generation;
    std::atomic<bool> active{true};
    std::atomic<int> deadline{500};
};

struct Fixture {
    const test::Pem server = test::make_self_signed();
    const test::Pem client = test::make_self_signed();
    const std::string server_key = public_key_sha256(server.certificate).value();
    const std::string client_key = public_key_sha256(client.certificate).value();
    std::mutex mutex;
    std::shared_ptr<Grant> grant;
    std::optional<Reply> delivery, sibling;
    std::weak_ptr<int> retained;
    std::atomic<int> time{100}, calls{0}, mode{0}, produced{0}, logged{0};
    std::atomic<int> executions{0}, queued{0}, writes{0};
    std::atomic<int> deny_chunk{0};
    std::atomic<bool> unavailable{false}, leak{false};
    std::atomic<std::shared_ptr<Barrier>> verify_gate, execute_gate, push_gate, response_gate, after_commit;
    const Route route;
    SubjectTransport transport{route == Route::Local};

    bool shared_memory() const { return route == Route::Local && use_subject_shared_memory(); }

    void check_transport() const {
        if (route != Route::Local) return;
        CHECK(transport.matches(shared_memory()));
    }
    const std::string name = test::local_name_of("subject-host");
    std::unique_ptr<Node> host;

    std::shared_ptr<Grant> current() {
        const std::lock_guard lock(mutex);
        return grant;
    }

    std::optional<Caller> verify(const Credentials& c) {
        if (c.connected_service != "client" || c.connected_key != client_key ||
            c.service_auth != "fixture-service") return {};
        if (c.operation != read_owner) {
            if (!c.subject_auth.empty()) return {};
            if (c.operation == bind_owner) {
                const std::lock_guard lock(mutex);
                grant = std::make_shared<Grant>();
                grant->generation = c.connection;
            }
            return Caller{.service = "client"};
        }
        const auto bound = current();
        if (!bound || !bound->active || time >= bound->deadline || !c.connection_open() ||
            bound->generation.lock() != c.connection.lock() || c.contract_version != 1) return {};
        if (auto gate = verify_gate.exchange(nullptr)) gate->pause();
        if (c.subject_auth == "missing") return Caller{"client", "first"};
        if (c.subject_auth != "first" && c.subject_auth != "second" &&
            c.subject_auth != "expired") return {};
        auto token = std::make_shared<int>(0);
        {
            const std::lock_guard lock(mutex);
            retained = token;
        }
        const int original = bound->deadline;
        auto check_use = [this, bound, original, token](SubjectUse use) {
            (void)token;
            if (use == SubjectUse::Execute) {
                ++executions;
                if (auto gate = execute_gate.load()) gate->pause();
            }
            if (use == SubjectUse::Queue) ++queued;
            if (use == SubjectUse::WritePush) {
                if (++writes == deny_chunk) bound->active = false;
                if (auto gate = push_gate.load()) gate->pause();
            }
            if (use == SubjectUse::WriteResponse) {
                if (auto gate = response_gate.load()) gate->pause();
            }
            if (unavailable) throw std::runtime_error("fixture-private-error");
            bool valid;
            {
                const std::lock_guard lock(mutex);
                valid = grant == bound && time < original && time < bound->deadline && bound->active;
            }
            if (use == SubjectUse::WritePush && valid) {
                if (auto gate = after_commit.load()) gate->pause();
            }
            return valid;
        };
        return Caller{"client", c.subject_auth, std::move(check_use),
                      std::chrono::steady_clock::now() + (c.subject_auth == "expired" ? -1s : 1min)};
    }

    void handle(Request&& req, Reply reply) {
        if (req.operation == other) {
            const std::lock_guard lock(mutex);
            sibling = reply;
            reply.pending(ok, [] { return std::optional<Push>{}; });
            return;
        }
        if (req.operation == read_owner) {
            if (req.caller.subject != "first") {
                reply.refuse({.code = denied});
                return;
            }
            if (!req.params.find("watch")) {
                ++calls;
            } else {
                const std::lock_guard lock(mutex);
                delivery = reply;
                reply.pending(ok, [this]() -> std::optional<Push> {
                    const int kind = mode.exchange(0);
                    if (!kind) return {};
                    ++produced;
                    if (kind == 2) current()->active = false;
                    if (kind == 3) {
                        auto body = portus::Json::object({{"data", std::string(50000, 'x')}});
                        return Push{portus::cbor_encode(body).bytes.value(), true};
                    }
                    return Push{ok, true};
                });
                return;
            }
        }
        reply.finish(ok);
    }

    explicit Fixture(Route selected, std::chrono::milliseconds drain = NodeOptions{}.stop_drain) : route(selected) {
        NodeOptions s;
        s.workers = 2;
        s.connection.local_frame_budget = portus::kServiceBudgetTlsRecord;
        s.service = "server";
        s.stop_drain = drain;
        s.local = route == Route::Local;
        s.tuning.shared_memory = shared_memory();
        s.local_name = name;
        if (!s.local) s.remote = RemoteListener{"127.0.0.1", 0};
        s.identity = {server.certificate, server.private_key};
        s.peer_check = [this](const PeerKey& k) -> std::optional<std::string> {
            if (k.sha256 == client_key) return "client";
            return {};
        };
        s.log = [this](const std::string& line) {
            ++logged;
            if (line.contains("fixture-") || line.contains("first")) leak = true;
        };
        s.verify = [this](const Credentials& c) { return verify(c); };
        for (auto op : {bind_owner, read_owner, legacy, other}) {
            s.operations.push_back({
                .number = op, .contract_versions = {1, 2},
                .errors = {.version_unsupported = 0x7f05, .unauthenticated = denied,
                           .busy = 0x7f06, .unavailable = 0x7f07},
                .handle = [this](Request&& req, Reply reply) {
                    handle(std::move(req), std::move(reply));
                },
                .runs_on = op == legacy ? RunsOn::IoThread : RunsOn::Worker,
                .requires_subject = op == read_owner});
        }
        host = Node::start(std::move(s)).node;
        check(bool(host), "authenticated listener");
    }

    auto connect() const {
        NodeOptions c;
        c.stop_drain = 0ms;
        c.service = "client";
        c.local = false;
        c.tuning.shared_memory = shared_memory();
        c.identity = {client.certificate, client.private_key};
        c.peer_check = [this](const PeerKey& k) -> std::optional<std::string> {
            if (k.sha256 == server_key) return "server";
            return {};
        };
        auto node = Node::start(std::move(c)).node;
        CHECK(node);
        return node;
    }

    Peer peer(Node& n) const {
        if (route == Route::Local) return n.peer({.service = "server", .local_name = name});
        return n.peer({.service = "server",
                       .url = "wss://127.0.0.1:" + std::to_string(host->remote_port()),
                       .local = false});
    }
    Answer call(Node& n, std::uint16_t op, std::string proof = {}, std::uint16_t version = 1,
                std::string service = "fixture-service") const {
        auto answer = peer(n).call({.operation = op, .contract_version = version,
                             .service_auth = std::move(service), .subject_auth = std::move(proof),
                             .params = ok}, 4s);
        if (answer.body) check_transport();
        return answer;
    }
};

bool blocked(const Answer& a) { return !a.body && a.refused && a.refused->code == denied; }

namespace {
using Transport = celeritas::detail::ObservedTransport;

struct TransportProbe {
    SubjectTransport tracker{false};
    void add(bool side, std::string_view id, Transport route, std::string_view region = {},
             bool observe = true) {
        auto state = std::make_shared<ConnectionState>();
        tracker.negotiated(side, state, id);
        if (observe) tracker.opened(side, state, route, region);
    }
    void pair(std::string_view id, Transport route, std::string_view region = {}) {
        add(true, id, route, region);
        add(false, id, route, region);
    }
};
}

TEST_CASE("subject transport observation rejects fallback") {
    TransportProbe shm;
    CHECK(!shm.tracker.matches(true));
    shm.add(true, "A", Transport::ring, "one");
    CHECK(!shm.tracker.matches(true));
    shm.add(false, "A", Transport::ring, "one");
    CHECK(shm.tracker.matches(true));
    CHECK(!shm.tracker.matches(false));
    shm.add(true, "B", Transport::ring, "two");
    CHECK(!shm.tracker.matches(true));
    shm.add(false, "C", Transport::ring, "three");
    CHECK(!shm.tracker.matches(true));
    shm.add(true, "C", Transport::ring, "three");
    shm.add(false, "B", Transport::ring, "two");
    CHECK(shm.tracker.matches(true));
    shm.pair("D", Transport::ring, "three");
    CHECK(!shm.tracker.matches(true));
    TransportProbe empty;
    empty.pair("A", Transport::ring);
    CHECK(!empty.tracker.matches(true));
    TransportProbe pipe;
    pipe.pair("A", Transport::pipe);
    CHECK(pipe.tracker.matches(false));
    CHECK(!pipe.tracker.matches(true));
    pipe.add(true, "B", Transport::pipe);
    CHECK(!pipe.tracker.matches(false));
    pipe.add(false, "B", Transport::pipe);
    CHECK(pipe.tracker.matches(false));
    pipe.pair("C", Transport::ring, "mixed");
    CHECK(!pipe.tracker.matches(false));
    CHECK(!pipe.tracker.matches(true));
    TransportProbe unknown;
    unknown.pair("A", Transport::unknown);
    CHECK(!unknown.tracker.matches(false));
    auto state = std::make_shared<ConnectionState>();
    TransportProbe duplicate;
    duplicate.add(false, "A", Transport::pipe);
    duplicate.tracker.negotiated(true, state, "A");
    duplicate.tracker.opened(true, state, Transport::pipe, {});
    CHECK(duplicate.tracker.matches(false));
    duplicate.tracker.opened(true, state, Transport::pipe, {});
    CHECK(!duplicate.tracker.matches(false));
}

TEST_CASE("subject transport observation rejects balanced IPC omissions") {
    TransportProbe probe;
    probe.pair("A", Transport::pipe);
    probe.add(true, "B", Transport::pipe);
    probe.add(false, "B", Transport::pipe, {}, false);
    probe.add(true, "C", Transport::pipe, {}, false);
    probe.add(false, "C", Transport::pipe);
    CHECK(!probe.tracker.matches(false));
}

TEST_CASE("subject transport observation rejects unobserved SHM reconnect") {
    TransportProbe probe;
    probe.pair("A", Transport::ring, "one");
    CHECK(probe.tracker.matches(true));
    probe.add(true, "B", Transport::ring, "two", false);
    probe.add(false, "B", Transport::ring, "two", false);
    CHECK(!probe.tracker.matches(true));
}

ROUTE_CASE("bound subjects and concurrent workers", route) {
    Fixture f(route);
    auto first = f.connect();
    check(bool(f.call(*first, bind_owner).body), "fixture grant tied to live connection");
    check(f.call(*first, read_owner, "first").body && f.calls == 1, "verified owner through WSS");
    check(blocked(f.call(*first, read_owner, "second")), "same connection wrong owner");
    check(blocked(f.call(*first, read_owner)), "service credential alone rejected");
    check(blocked(f.call(*first, read_owner, "first", 1, "wrong")), "bad service credential rejected");
    check(blocked(f.call(*first, read_owner, "first", 2)), "wrong contract rejected");
    check(blocked(f.call(*first, legacy, "first")), "subject cannot enter legacy operation");
    check(bool(f.call(*first, legacy).body), "legacy service operation preserved");
    auto second = f.connect();
    check(blocked(f.call(*second, read_owner, "first")), "different connection same certificate");
    check(blocked(f.call(*first, read_owner, "missing")), "missing hook");
    check(blocked(f.call(*first, read_owner, "expired")), "expired monotonic deadline");
    f.current()->active = false;
    check(blocked(f.call(*first, read_owner, "first")), "revocation on active connection");
    CHECK(f.call(*first, bind_owner).body);
    f.time = 500;
    check(blocked(f.call(*first, read_owner, "first")), "expiry on active connection");
    f.time = 100;
    first->stop();
    auto fresh = f.connect();
    check(blocked(f.call(*fresh, read_owner, "first")), "reconnect cannot reuse old grant");
    check(f.call(*fresh, bind_owner).body && f.call(*fresh, read_owner, "first").body &&
          f.calls == 2, "new verified binding after reconnect");
    auto state = f.current()->generation.lock();
    check(state && state->open(), "test retains strong connection state");
    auto run = [&] { return f.call(*fresh, read_owner, "first"); };
    auto before = std::make_shared<Barrier>();
    f.execute_gate = before;
    auto job = std::async(std::launch::async, run);
    before->wait();
    f.current()->active = false;
    before->resume.set_value();
    check(blocked(job.get()) && f.calls == 2, "revoke before execution");
    CHECK(f.call(*fresh, bind_owner).body);
    auto a = std::make_shared<Barrier>(), b = std::make_shared<Barrier>();
    f.verify_gate = a;
    auto one = std::async(std::launch::async, run);
    a->wait();
    f.execute_gate = b;
    auto two = std::async(std::launch::async, run);
    b->wait();
    f.peer(*fresh).send({.operation = read_owner, .contract_version = 1,
                         .service_auth = "fixture-service", .subject_auth = "first", .params = ok},
                        4s, {});
    CHECK(f.call(*fresh, legacy).body);
    fresh->stop();
    for (int i = 0; i < 200 && state->open(); ++i) std::this_thread::sleep_for(10ms);
    const bool closed = !state->open();
    a->resume.set_value();
    b->resume.set_value();
    (void)one.get();
    (void)two.get();
    check(closed, "wire closes while verification and another request wait");
    f.host->stop();
    f.check_transport();
    check(f.calls == 2, "disconnected waiting and queued requests never reach owner handler");
}

struct Watch {
    std::promise<void> admitted;
    std::promise<int> terminal;
    std::promise<void> leaving;
    std::atomic<bool> leaving_seen{false};
    std::atomic<int> count{0};
    std::atomic<bool> reconstructed{false};
    void finish(int n) {
        if (count.fetch_add(1) == 0) terminal.set_value(n);
    }
};

auto watch(const Peer& peer, std::uint16_t op) {
    const auto state = std::make_shared<Watch>();
    auto ready = state->admitted.get_future();
    peer.send({.operation = op, .contract_version = 1, .service_auth = "fixture-service",
               .subject_auth = op == read_owner ? "first" : "",
               .params = portus::cbor_encode(portus::Json::object({{"watch", true}})).bytes.value()},
              4s, {.response = [state](const auto&) {
                       state->admitted.set_value();
                       return Next::Pending;
                   },
                   .push = [state](const auto& body) {
                       if (const auto* data = body.find("data"))
                           state->reconstructed = data->as_string() == std::string(50000, 'x');
                       state->finish(1);
                       return Next::Finished;
                   },
                   .lost = [state](Lost why, const auto&) {
                       state->finish(why == Lost::Interrupted ? 2 : 3);
                   },
                   .leaving = [state] {
                       if (!state->leaving_seen.exchange(true)) state->leaving.set_value();
                   }});
    CHECK(ready.wait_for(4s) == std::future_status::ready);
    return state;
}

int result(const std::shared_ptr<Watch>& w) {
    auto end = w->terminal.get_future();
    CHECK(end.wait_for(4s) == std::future_status::ready);
    return end.get();
}

enum class Timing { Valid, Before, During, Deadline, Writer, Expire, Unavailable, After };

void scenario(Fixture& f, Timing when, const char* label) {
    f.time = 100;
    f.unavailable = false;
    f.after_commit = nullptr;
    f.push_gate = nullptr;
    f.mode = 0;
    auto node = f.connect();
    check(bool(f.call(*node, bind_owner).body), "synthetic stream bound");
    const auto peer = f.peer(*node);
    const auto companion = when == Timing::Writer ? watch(peer, other) : nullptr;
    const auto stream = watch(peer, read_owner);
    CHECK(f.call(*node, legacy).body);
    const int created = f.produced, queued = f.queued, attempts = f.writes;
    const auto grant = f.current();
    const auto gate = std::make_shared<Barrier>();
    const bool delayed = when >= Timing::Writer;
    if (when == Timing::After) f.after_commit = gate;
    else if (delayed) f.push_gate = gate;
    std::optional<Reply> reply;
    std::weak_ptr<int> lifetime;
    {
        const std::lock_guard lock(f.mutex);
        reply = f.delivery;
        lifetime = f.retained;
        if (when == Timing::Before) grant->active = false;
        if (when == Timing::Deadline) {
            grant->deadline = 900;
            f.time = 500;
        }
        f.mode = when == Timing::Valid ? 3 : (when == Timing::During ? 2 : 1);
    }
    CHECK(reply);
    reply->wake();
    if (delayed) {
        gate->wait();
        if (when == Timing::Expire) {
            grant->deadline = 900;
            f.time = 500;
        } else if (when == Timing::Unavailable) {
            f.unavailable = true;
        } else {
            grant->active = false;
        }
        gate->resume.set_value();
        check(f.queued == queued + 1 && f.writes == attempts + 1,
              "one frame reached writer");
    }
    const bool sent = when == Timing::Valid || when == Timing::After;
    check(result(stream) == (sent ? 1 : 2), label);
    if (when == Timing::Valid) check(stream->reconstructed, "full authorized push reconstructed");
    check(f.produced - created == (when == Timing::Before || when == Timing::Deadline ? 0 : 1),
          "checked before producer and before writing push");
    if (companion) {
        check(result(companion) == 2, "unrelated pending request interrupted");
        check(f.call(*node, legacy).body && blocked(f.call(*node, read_owner, "first")),
              "service recovers without restoring old grant");
        check(f.call(*node, bind_owner).body && f.call(*node, read_owner, "first").body,
              "new binding permits fresh authorized request");
    }
    node->stop();
    for (int i = 0; i < 200 && !lifetime.expired(); ++i) std::this_thread::sleep_for(10ms);
    check(!reply->open() && lifetime.expired(), "retained Reply releases authorization");
    check(stream->count == 1 && (!companion || companion->count == 1), "single terminal event");
}

ROUTE_CASE("delayed push commits at the writer", route) {
    Fixture f(route);
    scenario(f, Timing::Valid, "current grant yields push");
    scenario(f, Timing::Before, "revoked grant blocks delayed push on open connection");
    scenario(f, Timing::During, "revoke during production discards yielded push");
    scenario(f, Timing::Deadline, "expired original grant blocks delayed push");
    scenario(f, Timing::Writer, "revoke before writer commit");
    scenario(f, Timing::Expire, "original deadline at writer");
    scenario(f, Timing::Unavailable, "unavailable grant fails closed");
    scenario(f, Timing::After, "revoke after commitment cannot retract frame");
    f.host->stop();
    f.check_transport();
    check(f.logged > 0 && !f.leak, "authorization exceptions and proof excluded from log");
}

ROUTE_CASE("revoke before initial response writer", route) {
    Fixture f(route);
    auto n = f.connect();
    CHECK(f.call(*n, bind_owner).body);
    auto gate = std::make_shared<Barrier>();
    f.response_gate = gate;
    auto pending = std::async(std::launch::async, [&] { return f.call(*n, read_owner, "first"); });
    gate->wait();
    f.current()->active = false;
    gate->resume.set_value();
    auto answer = pending.get();
    check(!answer.body && answer.lost == Lost::NoAnswer && f.calls == 1,
          "execution committed but no unauthorized response");
    n->stop();
    f.host->stop();
    f.check_transport();
}
ROUTE_CASE("later revoked chunks cannot complete a protected push", route) {
    Fixture f(route);
    auto n = f.connect();
    CHECK(f.call(*n, bind_owner).body);
    const auto stream = watch(f.peer(*n), read_owner);
    CHECK(f.call(*n, legacy).body);
    f.deny_chunk = 2;
    {
        const std::lock_guard lock(f.mutex);
        f.mode = 3;
        f.delivery->wake();
    }
    check(result(stream) == 2 && f.writes == 2, "revocation at second chunk interrupts stream");
    n->stop();
    f.host->stop();
    f.check_transport();
    CHECK(stream->count == 1);
}
ROUTE_CASE("authorized pending push drains after GOAWAY", route) {
    Fixture f(route, 8s);
    auto node = f.connect();
    CHECK(f.call(*node, bind_owner).body);
    const auto stream = watch(f.peer(*node), read_owner);
    auto stopping = std::async(std::launch::async, [&] { f.host->stop(); });
    CHECK(stream->leaving.get_future().wait_for(4s) == std::future_status::ready);
    {
        const std::lock_guard lock(f.mutex);
        f.mode = 3;
        f.delivery->wake();
    }
    CHECK(result(stream) == 1);
    CHECK(stream->reconstructed);
    CHECK(stopping.wait_for(4s) == std::future_status::ready);
    stopping.get();
    node->stop();
    f.check_transport();
    CHECK(stream->count == 1);
}
} // namespace
