// Domain: verification
// 確かめ終えた相手が送る、どんなバイト列でも落ちないこと。要求を受ける側と、答えを待つ側の両方に同じものを流す。
#include "fake_route.hpp"
#include "session/inbound.hpp"
#include "session/outbound.hpp"

#include <algorithm>
#include <cstdint>
#include <cstdlib>

using namespace celeritas;
using namespace celeritas::detail;

namespace {

constexpr ContractErrors kErrors{.version_unsupported = 0x7f01,
                                 .unauthenticated = 0x7f02,
                                 .busy = 0x7f03,
                                 .unavailable = 0x7f04};
const std::string kEmptyMap = "\xa0";

std::shared_ptr<Services> make_services() {
    auto out = std::make_shared<Services>();
    const auto add = [&out](std::uint16_t number, std::function<void(Request&&, Reply)> handle) {
        out->operations.emplace(number, Operation{.number = number,
                                                  .contract_versions = {1},
                                                  .errors = kErrors,
                                                  .handle = std::move(handle),
                                                  .runs_on = RunsOn::IoThread});
    };
    add(1, [](Request&&, const Reply& reply) { reply.finish(kEmptyMap); });
    add(2, [](Request&&, const Reply& reply) {
        const auto left = std::make_shared<int>(3);
        reply.pending(kEmptyMap, [left]() -> std::optional<Push> {
            if (*left == 0) return std::nullopt;
            return Push{.body = kEmptyMap, .last = --*left == 0};
        });
    });
    add(3, [](Request&&, const Reply&) {});
    out->verify = [](const Credentials& credentials) -> std::optional<Caller> {
        return Caller{.service = "peer",
                      .subject = credentials.subject_auth.empty()
                                     ? std::nullopt
                                     : std::optional(credentials.subject_auth)};
    };
    out->max_unanswered = 4;
    out->max_pending = 4;
    out->log = [](const std::string&) {};
    return out;
}

} // namespace

extern "C" int LLVMFuzzerTestOneInput(const std::uint8_t* data, std::size_t size) {
    static const auto services = make_services();
    static Deadlines deadlines;
    const ConnectionLimits limits{.max_frame_length = 4096, .max_buffered = 65536};
    const auto route = std::make_shared<celeritas::fuzz::FakeRoute>();
    const auto link = std::make_shared<Link>(
        route, PeerIdentity{.service = "peer", .key = {.sha256 = "00"}}, limits);
    const auto inbound = std::make_shared<Inbound>(services, link);
    const auto outbound = std::make_shared<Outbound>(deadlines, 16, limits.max_frame_length, [] {});
    int ended = 0;
    link->open({.frame =
                    [&](portus::ServiceFrame&& frame) {
                        if (frame.kind == portus::ServiceFrameKind::request)
                            return inbound->on_request(std::move(frame));
                        outbound->on_frame(*link, frame);
                    },
                .goaway = [&] { outbound->on_goaway(*link, false); },
                .quiet = [&] { inbound->on_quiet(); },
                .drained = [&] { inbound->on_drained(); },
                .closed =
                    [&](const std::string& reason) {
                        inbound->on_closed();
                        outbound->detach(*link, reason);
                    }});
    outbound->attach(link);
    for (int n = 0; n < 3; ++n) {
        const auto next = n == 0 ? Next::Finished : Next::Pending;
        outbound->submit({.operation = 1,
                          .contract_version = 1,
                          .service_auth = "x",
                          .subject_auth = {},
                          .params = kEmptyMap},
                         std::chrono::hours(1),
                         {.response = [next](const portus::Json&) { return next; },
                          .error = [&ended](const Refused&) { ++ended; },
                          .push = [](const portus::Json&) { return Next::Pending; },
                          .lost = [&ended](Lost, const std::string&) { ++ended; }});
    }
    // 先頭の 1 バイトで、届く区切りを変える
    std::size_t at = 0;
    const std::size_t step = size > 0 ? std::size_t{1} + data[0] : 1;
    while (at < size) {
        const auto part = std::min(step, size - at);
        // NOLINTNEXTLINE(cppcoreguidelines-pro-type-reinterpret-cast): 読み替え (§C2.5)
        route->deliver({reinterpret_cast<const char*>(data) + at, part});
        at += part;
    }
    route->end();
    outbound->shut_down();
    if (ended > 3) std::abort(); // 1 つの要求に、終わりは 1 つ
    return 0;
}
