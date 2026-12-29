// Domain: verification
// wire v4 の決まりを、相手の居ない経路で 1 フレームずつ確かめる道具。接続 1 本の両方の側と、
// 相手から届くフレーム。
// Thread-safety: 試験の糸だけが使う
#pragma once

#include "session/inbound.hpp"
#include "session/outbound.hpp"
#include "testkit/paper_route.hpp"
#include "testkit/station.hpp"

#include <chrono>
#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <vector>

namespace celeritas::test::paper {

using Kind = portus::ServiceFrameKind;

inline const std::string kEmptyMap = "\xa0";
inline const std::string kFolded = "goaway を返し合い、両方向を終えた";

/** 相手から届くメッセージ。 */
inline std::string message(Kind kind, std::uint16_t id, bool last,
                           const std::string& body = kEmptyMap) {
    return *portus::encode_service_frame(kind, id, body, last);
}
inline std::vector<std::string> split(Kind kind, std::uint16_t id, std::size_t size) {
    return *portus::encode_service_message(kind, id, std::string(size, 'x'), true,
                                           portus::kServiceBudgetIpv6Min);
}
inline std::string goaway(std::uint16_t reason) {
    return *portus::encode_service_frame(
        Kind::goaway, 0,
        portus::encode_service_goaway({.last_accepted_id = 0, .reason_code = reason}), true);
}
inline std::string request(std::uint16_t id) {
    return message(Kind::request, id, true,
                   *portus::encode_service_request({.operation = 1,
                                                    .contract_version = 1,
                                                    .service_auth = "x",
                                                    .subject_auth = {},
                                                    .params = kEmptyMap}));
}
/** 送ったものを「種類 番号 最後か」の列にする。 */
inline std::string told_by(PaperRoute& route) {
    std::string out;
    for (const auto& frame : frames_of(route.sent())) {
        switch (frame.kind) {
            case Kind::request: out += " request"; break;
            case Kind::response: out += " response"; break;
            case Kind::error: out += " error"; break;
            case Kind::push: out += " push"; break;
            case Kind::goaway: out += " goaway"; continue;
            default: out += " other"; break;
        }
        out += std::to_string(frame.request_id) + (frame.end_stream ? "." : "");
    }
    return out;
}

/** 接続 1 本の両方の側。要求を出す側 (outbound) は、何本かで共有できる。 */
struct Line {
    explicit Line(std::shared_ptr<detail::Outbound> shared) : outbound(std::move(shared)) {
        auto services = std::make_shared<detail::Services>();
        services->operations.emplace(
            1, Operation{.number = 1,
                         .contract_versions = {1},
                         .errors = kErrors,
                         .handle = [this](Request&&, Reply reply) { asked.push_back(reply); },
                         .runs_on = RunsOn::IoThread});
        services->verify = [](const Credentials&) {
            return std::optional(Caller{.service = "peer", .subject = std::nullopt});
        };
        services->max_unanswered = 16;
        services->max_pending = 16;
        services->log = [](const std::string&) {};
        link = std::make_shared<detail::Link>(
            route, detail::PeerIdentity{.service = "peer", .key = {}},
            ConnectionLimits{.local_frame_budget = portus::kServiceBudgetIpv6Min,
                             .ping_interval = std::chrono::hours(1),
                             .pong_timeout = std::chrono::hours(1)});
        inbound = std::make_shared<detail::Inbound>(services, link);
        link->open({.frame =
                        [this](portus::ServiceFrame&& frame) {
                            if (frame.kind == Kind::request)
                                return inbound->on_request(std::move(frame));
                            outbound->on_frame(*link, frame);
                        },
                    .goaway = [this] { outbound->on_goaway(*link, false); },
                    .quiet = [this] { inbound->on_quiet(); },
                    .drained = [this] { inbound->on_drained(); },
                    .closed =
                        [this](const std::string& reason) {
                            inbound->on_closed();
                            outbound->detach(*link, reason);
                        }});
        outbound->attach(link);
    }
    ~Line() { route->end(); }
    Line(const Line&) = delete;
    Line& operator=(const Line&) = delete;

    const std::shared_ptr<PaperRoute> route = std::make_shared<PaperRoute>();
    const std::shared_ptr<detail::Outbound> outbound;
    std::vector<Reply> asked; // 相手の要求。答えは試験が返す
    std::shared_ptr<detail::Link> link;
    std::shared_ptr<detail::Inbound> inbound;
};

struct Asking {
    detail::Deadlines deadlines;
    int dialed = 0;
    int leaving = 0;
    const std::shared_ptr<detail::Outbound> outbound = std::make_shared<detail::Outbound>(
        deadlines, 65535, std::size_t{1024} * 1024, [this] { ++dialed; });

    /** 続きを待つ要求を出す。 */
    detail::Outbound::Ticket ask(std::vector<detail::Outbound::Ticket> replaces = {}) {
        return outbound->submit({.operation = 1,
                                 .contract_version = 1,
                                 .service_auth = "x",
                                 .subject_auth = {},
                                 .params = kEmptyMap},
                                std::chrono::hours(1),
                                {.response = [](const Json&) { return Next::Pending; },
                                 .error = {},
                                 .push = [](const Json&) { return Next::Pending; },
                                 .lost = {},
                                 .leaving = [this] { ++leaving; }},
                                std::move(replaces));
    }
};

} // namespace celeritas::test::paper
