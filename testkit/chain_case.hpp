// Domain: verification
// チェーンの受ける側と呼ぶ側。チェーンの試験が共有する。
#pragma once

#include "station.hpp"

#include <celeritas/chain_client.hpp>
#include <celeritas/chain_relay.hpp>
#include <celeritas/chain_service.hpp>

#include <span>

namespace celeritas::test::chain_case {

using portus::ChainChange;
using portus::ChainKey;
using portus::ChainTree;

inline constexpr std::uint16_t kScene = 0x7f10;
inline const ChainKey kKey{.service = "alpha", .chain = "c-81", .call = "1"};

inline portus::ChainOperation declared() {
    portus::ChainOperation out;
    out.operation = kScene;
    out.root_name = "scene-structure";
    out.wait_ms = 100;
    out.timeout_ms = kUntilItComes.count();
    out.cancellable = true;
    out.read_only = true;
    return out;
}

inline portus::UnitSpec running(std::string name) {
    portus::UnitSpec out;
    out.name = std::move(name);
    out.start = true;
    return out;
}

/** Thread-safety: thread-compatible。subject_valid と notes は、動いている間も使える。
 * 受け側ひとそろい。begin は根を始めて、単位 1.1 を動かすだけ。残りは試験が advance で進める。 */
struct Provider {
    Notes notes;
    std::atomic<bool> subject_valid = true;
    ChainServiceOptions options;
    portus::ChainOperation declaration = declared();
    std::function<std::optional<Refusal>(const Request&)> check;
    std::function<void(const ChainKey&, const Request&)> begin;
    std::unique_ptr<ChainService> chains;
    const Route route;
    Station station{"beta"};

    explicit Provider(Route chosen) : route(chosen) {
        station.options.connection.max_frame_length = 65536;
        options.max_frame_length = 65536;
        options.stop = [this](const ChainKey& key, std::span<const std::string> units) {
            for (const auto& unit : units) notes.add("stop " + key.chain + " " + unit);
        };
        begin = [this](const ChainKey& key, const Request&) {
            chains->advance(key, [&key](ChainTree& tree, std::int64_t now) {
                CHECK(tree.start(key.call, now) == ChainChange::ok);
                CHECK(tree.add(key.call, running("work"), now).change == ChainChange::ok);
            });
            notes.add("begin " + key.chain);
        };
    }
    /** 口を開ける前の用意。保存した記録を戻すなら、この後で戻してから open を呼ぶ。 */
    void prepare() {
        chains = std::make_unique<ChainService>(options);
        for (auto& operation : chains->operations({{.declaration = declaration,
                                                    .errors = kErrors,
                                                    .not_compared = {},
                                                    .check = check,
                                                    .begin = begin}}))
            station.options.operations.push_back(std::move(operation));
    }
    /** 口を開けて、呼ぶ側を待つ。 */
    void open() {
        if (!chains) prepare();
        station.open(route);
    }
    /** 張ってある接続を切り、また受け付ける。 */
    void cut() {
        station.accepts = false;
        station.node->recheck_peers();
        CHECK(eventually([this] { return !station.to("alpha").route(); }));
        station.accepts = true;
    }
    void add(const std::string& name, const ChainKey& key = kKey) {
        CHECK(chains->advance(key, [&](ChainTree& tree, std::int64_t now) {
            CHECK(tree.add(key.call, running(name), now).change == ChainChange::ok);
        }));
    }
    void done(const std::string& unit, const ChainKey& key = kKey) {
        CHECK(chains->advance(key, [&](ChainTree& tree, std::int64_t now) {
            CHECK(tree.set_result(unit, Json::object({{"by", unit}})) == ChainChange::ok);
            CHECK(tree.finish(unit, now) == ChainChange::ok);
        }));
    }
    void finish(const ChainKey& key = kKey, const Json& data = Json::object({{"scenes", 5}})) {
        CHECK(chains->advance(key, [&](ChainTree& tree, std::int64_t now) {
            CHECK(tree.set_data(data, now) == ChainChange::ok);
            CHECK(tree.finish(key.call, now) == ChainChange::ok);
        }));
    }
    ~Provider() { station.close(); }
    Provider(const Provider&) = delete;
    Provider& operator=(const Provider&) = delete;
};

/** 呼ぶ側。待ち受けない。 */
struct Consumer {
    explicit Consumer(const Provider& provider) : peer(open().to(provider.station)) {}
    Station station{"alpha"};
    Peer peer;

private:
    Station& open() {
        station.options.local = false;
        station.options.connection.max_frame_length = 65536;
        station.node = Node::start(station.options).node;
        return station;
    }
};

inline ChainRequest scene_request(std::string subject = {}) {
    ChainRequest out;
    out.operation = kScene;
    out.params = Json::object({{"scene", "s1"}});
    out.context.chain = kKey.chain;
    out.timing = {
        .wait_ms = 100, .timeout_ms = kUntilItComes.count(), .margin_ms = kUntilItComes.count()};
    out.credentials = [subject](std::uint16_t) {
        return ChainCredentials{.service_auth = kServiceSecret, .subject_auth = subject};
    };
    return out;
}

inline std::string line_of(const portus::ChainCall& call) {
    std::string out;
    for (const auto& [unit, row] : call.units())
        out += " " + unit + "=" + portus::to_string(row.status);
    return out;
}
inline ChainEvents watch(const Notes& notes) {
    return {
        .advanced = [notes](
                        const portus::ChainCall& call,
                        const portus::ChainEnvelope&) { notes.add("advanced" + line_of(call)); },
        .ended =
            [notes](const portus::ChainCall& call, ChainEnd end,
                    const std::optional<Refused>& refused) {
                notes.add("ended " + std::string(to_string(end)) + " " +
                          portus::to_string(call.state()) +
                          (refused ? " " + std::to_string(refused->code) : "") +
                          (call.data() ? " " + call.data()->dump() : ""));
            },
        .cancel_answered =
            [notes](const std::optional<portus::CancelChainReply>& reply,
                    const std::optional<Refused>& refused) {
                notes.add("cancel " + (reply ? std::string(portus::to_string(reply->disposition))
                                             : "refused " + std::to_string(refused->code)));
            }};
}
/** 最初の知らせ。begin が進む前に規定時間が過ぎると、受け付けただけの封筒が先に来る。 */
inline std::string started(const Notes& notes) {
    for (;;) {
        auto line = notes.next();
        if (line != "advanced 1=accepted") return line;
    }
}
inline ChainClientOptions quick() {
    return {.first_retry_ms = 20,
            .longest_retry_ms = 200,
            .give_up_ms = kUntilItComes.count(),
            .now_ms = {}};
}

} // namespace celeritas::test::chain_case
