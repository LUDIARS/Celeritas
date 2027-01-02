// Domain: verification
#include "station.hpp"

#include <portus/env.hpp>
#include <portus/id.hpp>

#include <algorithm>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <sstream>
#include <thread>

namespace celeritas::test {

using namespace std::chrono_literals;
using namespace std::string_literals;

namespace {

/** この実行の番号。子のプロセスへは環境変数で伝わる。 */
const std::string& run_id() {
    static const std::string id = [] {
        if (auto given = portus::get_env("CELERITAS_TEST_RUN"); !given.empty()) return given;
        auto made = portus::uuidv4();
#ifdef _WIN32
        _putenv_s("CELERITAS_TEST_RUN", made.c_str());
#else
        setenv("CELERITAS_TEST_RUN", made.c_str(), 1);
#endif
        return made;
    }();
    return id;
}
/** 使い捨ての鍵を置く所。作った側が、終わるときに消す。 */
const std::filesystem::path& key_folder() {
    struct Folder {
        std::filesystem::path path =
            std::filesystem::temp_directory_path() / ("celeritas-test-" + run_id());
        bool made = std::filesystem::create_directory(path);
        Folder() = default;
        ~Folder() {
            std::error_code ignored;
            if (made) std::filesystem::remove_all(path, ignored);
        }
        Folder(const Folder&) = delete;
        Folder& operator=(const Folder&) = delete;
    };
    static const Folder folder;
    return folder.path;
}
std::string read_file(const std::filesystem::path& path) {
    std::ostringstream text;
    text << std::ifstream(path, std::ios::binary).rdbuf();
    return text.str();
}
void write_file(const std::filesystem::path& path, const std::string& text) {
    std::ofstream(path, std::ios::binary) << text;
}

} // namespace

const Identity& identity_of(const std::string& service) {
    static std::mutex mutex;
    static std::map<std::string, Identity> all;
    const std::lock_guard lock(mutex);
    auto& identity = all[service];
    if (!identity.certificate_pem.empty()) return identity;
    const auto certificate = key_folder() / (service + ".crt");
    const auto key = key_folder() / (service + ".key");
    if (std::filesystem::exists(certificate)) {
        identity = {.certificate_pem = read_file(certificate), .private_key_pem = read_file(key)};
        return identity;
    }
    auto pem = make_self_signed(service.c_str());
    write_file(key, pem.private_key);
    write_file(certificate, pem.certificate);
    identity = {.certificate_pem = std::move(pem.certificate),
                .private_key_pem = std::move(pem.private_key)};
    return identity;
}
std::string key_of(const std::string& service) {
    return public_key_sha256(identity_of(service).certificate_pem).value();
}
std::string local_name_of(const std::string& service) { return service + "-" + run_id(); }

void Notes::add(std::string line) const {
    const std::lock_guard lock(state_->mutex);
    state_->lines.push_back(std::move(line));
    state_->changed.notify_all();
}
std::string Notes::next() const {
    std::unique_lock lock(state_->mutex);
    if (!state_->changed.wait_for(lock, kUntilItComes, [this] { return !state_->lines.empty(); }))
        return "nothing";
    auto out = std::move(state_->lines.front());
    state_->lines.pop_front();
    return out;
}
std::string Notes::until(const std::string& start) const {
    for (;;) {
        auto line = next();
        if (line == "nothing" || line.starts_with(start)) return line;
    }
}
bool Notes::quiet() const {
    const std::lock_guard lock(state_->mutex);
    return state_->lines.empty();
}

Station::Station(const std::string& service, std::vector<std::string> known) {
    options.service = service;
    options.identity = identity_of(service);
    options.local_name = local_name_of(service);
    // 時間切れを確かめる試験だけが、自分で短くする
    options.connect_timeout = kUntilItComes;
    options.connection.handshake_timeout = kUntilItComes;
    options.connection.pong_timeout = kUntilItComes;
    // 答えない要求や、終わらないチェーンを残して閉じる試験が多い
    options.stop_drain = 100ms;
    std::map<std::string, std::string> keys;
    for (const auto& name : known) keys.emplace(key_of(name), name);
    options.peer_check = [this, keys](const PeerKey& key) -> std::optional<std::string> {
        const auto found = keys.find(key.sha256);
        return accepts && found != keys.end() ? std::optional(found->second) : std::nullopt;
    };
    options.verify = [](const Credentials& credentials) -> std::optional<Caller> {
        if (credentials.connected_key != key_of(credentials.connected_service))
            throw std::runtime_error("wrong key");
        if (credentials.service_auth == "throw") throw std::runtime_error(kServiceSecret);
        if (credentials.service_auth != kServiceSecret) return std::nullopt;
        Caller caller{.service = credentials.connected_service, .subject = std::nullopt};
        if (credentials.subject_auth == kPersonSecret) {
            caller.subject = "person-1";
            // Synthetic person proof. ChainHost separately checks subject_valid.
            caller.authorized_until = std::chrono::steady_clock::now() + kUntilItComes;
            caller.authorize = [](SubjectUse) { return true; };
        }
        return caller;
    };
    options.log = [this](const std::string& line) {
        const std::lock_guard lock(mutex);
        log += line + "\n";
    };
    on(kEcho, [](Request&& request, const Reply& reply) { reply.finish(cbor(request.params)); });
}
Station::~Station() { close(); }

void Station::on(std::uint16_t number, std::function<void(Request&&, Reply)> handle,
                 RunsOn runs_on) {
    options.operations.push_back(
        {.number = number,
         .contract_versions = {1},
         .errors = kErrors,
         .handle =
             [this, handle = std::move(handle)](Request&& request, Reply reply) {
                 handled += 1;
                 handle(std::move(request), std::move(reply));
             },
         .runs_on = runs_on});
}
void Station::open(Route chosen) {
    route = chosen;
    options.local = route == Route::Local;
    if (route == Route::Remote)
        options.remote = RemoteListener{.address = "127.0.0.1", .port = port};
    auto started = Node::start(options);
    if (!started.node)
        throw std::runtime_error("cannot start: " + std::string(to_string(started.error)) + " " +
                                 started.detail);
    node = std::move(started.node);
    port = node->remote_port();
}
void Station::close() {
    if (node) node->stop();
    node = nullptr;
}
Peer Station::to(const Station& other) const {
    PeerAddress address{
        .service = other.options.service, .local_name = other.options.local_name, .url = {}};
    if (other.route == Route::Remote) {
        address.local = false;
        address.url = "wss://127.0.0.1:" + std::to_string(other.port);
    }
    return node->peer(address);
}
std::string Station::log_text() {
    const std::lock_guard lock(mutex);
    return log;
}

SilentPeer::SilentPeer() : listener_(portus::listen_tcp("127.0.0.1", 0)) {}
SilentPeer::~SilentPeer() { portus::close_socket(listener_.fd); }

Peer SilentPeer::seen_from(Node& node) const {
    return node.peer({.service = "beta",
                      .local_name = {},
                      .url = "wss://127.0.0.1:" + std::to_string(listener_.port)});
}

Outgoing outgoing(std::uint16_t operation, const Json& params, std::string subject) {
    return {.operation = operation,
            .contract_version = 1,
            .service_auth = kServiceSecret,
            .subject_auth = std::move(subject),
            .params = cbor(params)};
}
std::string line_of(const Answer& answer) {
    if (answer.body) return answer.body->dump();
    if (answer.refused)
        return "refused " + std::to_string(answer.refused->code) +
               (answer.refused->retryable ? " retryable" : "");
    return std::string(to_string(answer.lost));
}
Events told(const Notes& notes, std::string name) {
    if (!name.empty()) name += " ";
    // 中身の last が真なら終わり
    const auto read = [](const Json& body) {
        return body.at("last").is_bool() && body.at("last").as_bool() ? Next::Finished
                                                                      : Next::Pending;
    };
    return {.response =
                [notes, name, read](const Json& body) {
                    notes.add(name + "response " + body.dump());
                    return read(body);
                },
            .error =
                [notes, name](const Refused& refused) {
                    notes.add(name + "refused " + std::to_string(refused.code));
                },
            .push =
                [notes, name, read](const Json& body) {
                    notes.add(name + "push " + body.dump());
                    return read(body);
                },
            .lost =
                [notes, name](Lost lost, const std::string&) {
                    notes.add(name + "lost " + std::string(to_string(lost)));
                }};
}
bool eventually(const std::function<bool()>& condition) {
    const auto until = std::chrono::steady_clock::now() + kUntilItComes;
    while (!condition()) {
        if (std::chrono::steady_clock::now() > until) return false;
        std::this_thread::sleep_for(1ms);
    }
    return true;
}

} // namespace celeritas::test
