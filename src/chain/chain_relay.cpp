// Domain: chain
#include <celeritas/chain_relay.hpp>

#include <memory>
#include <utility>

namespace celeritas {

namespace {

/** 相手の終わり方が封筒で分からなかったときに、単位を終える。もう終わっていれば何も変わらない。 */
void close_unit(portus::ChainTree& tree, const std::string& unit, ChainEnd end,
                const std::optional<Refused>& refused, std::int64_t now) {
    switch (end) {
        case ChainEnd::Finished: return; // observe が写した
        case ChainEnd::Refused:
            if (refused) {
                (void)tree.refuse(unit, refused->code, refused->retryable, now);
                return;
            }
            [[fallthrough]];
        case ChainEnd::Unknown:
            (void)tree.fail(unit, {.kind = "interrupted", .retryable = false, .retry_after_ms = {}},
                            portus::UnitEffect::unknown, now);
            return;
        case ChainEnd::NotSent:
            (void)tree.fail(unit, {.kind = "unreachable", .retryable = true, .retry_after_ms = {}},
                            portus::UnitEffect::none, now);
            return;
    }
}

} // namespace

std::optional<ChainClient::Id> relay_chain(const ChainService& service, const portus::ChainKey& key,
                                           ChainClient& client, ChainRelay relay) {
    auto context = service.child_context(key, relay.unit);
    if (!context || !relay.filter) return std::nullopt;
    auto request = std::move(relay.request);
    request.context = std::move(*context);
    const auto shared = std::make_shared<const ChainRelay>(std::move(relay));
    const auto advance = service.advancer();
    return client.start(std::move(request),
                        {.advanced =
                             [key, shared, advance](const portus::ChainCall&,
                                                    const portus::ChainEnvelope& envelope) {
                                 advance(key, [&](portus::ChainTree& tree, std::int64_t now) {
                                     (void)tree.observe(shared->unit, envelope, shared->filter,
                                                        now);
                                     if (shared->after) shared->after(tree, now);
                                 });
                             },
                         .ended =
                             [key, shared, advance](const portus::ChainCall&, ChainEnd end,
                                                    const std::optional<Refused>& refused) {
                                 if (end == ChainEnd::Finished) return;
                                 advance(key, [&](portus::ChainTree& tree, std::int64_t now) {
                                     close_unit(tree, shared->unit, end, refused, now);
                                     if (shared->after) shared->after(tree, now);
                                 });
                             },
                         .cancel_answered = {}});
}

} // namespace celeritas
