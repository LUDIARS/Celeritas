// Domain: chain
#include "service_core.hpp"

#include <celeritas/chain_service.hpp>
#include <portus/util.hpp>

#include <utility>

namespace celeritas {

using portus::ChainError;
using portus::ChainKey;

namespace {

constexpr ContractErrors kChainErrors{
    .version_unsupported = static_cast<std::uint16_t>(ChainError::version_unsupported),
    .unauthenticated = static_cast<std::uint16_t>(ChainError::unauthenticated),
    .busy = static_cast<std::uint16_t>(ChainError::busy),
    .unavailable = static_cast<std::uint16_t>(ChainError::unavailable)};

/** 画面の台帳の行に、サービスから触らせない。断ったら true。 */
bool poses_as_screens(const Request& request, const Reply& reply, std::uint16_t unauthenticated) {
    if (request.caller.service != kScreenService) return false;
    reply.refuse({.code = unauthenticated, .message = "code reserved for screens"});
    return true;
}

} // namespace

ChainService::ChainService(ChainServiceOptions options) {
    if (!options.now_ms) options.now_ms = portus::now_ms;
    core_ = std::make_shared<detail::ServiceCore>(std::move(options));
    core_->run();
}
ChainService::~ChainService() { stop(); }

void ChainService::stop() { core_->stop(); }

std::vector<Operation> ChainService::operations(std::vector<ChainEntrance> entrances) {
    std::vector<Operation> out;
    for (auto& given : entrances) {
        const auto entrance = std::make_shared<const ChainEntrance>(std::move(given));
        const bool complete =
            entrance->begin && (!entrance->declaration.durable || core_->has_store());
        if (complete && entrance->open_to != OpenTo::Services) core_->open_to_screens(entrance);
        // 足りない操作は、画面だけのものも Node::start で気付けるように、空のまま渡す
        if (complete && entrance->open_to == OpenTo::Screens) continue;
        Operation operation{.number = entrance->declaration.operation,
                            .contract_versions = {entrance->declaration.contract_version},
                            .errors = entrance->errors,
                            .handle = {},
                            .runs_on = entrance->runs_on};
        if (complete)
            operation.handle = [core = core_, entrance](Request&& request, const Reply& reply) {
                if (poses_as_screens(request, reply, entrance->errors.unauthenticated)) return;
                core->enter(*entrance, request, reply);
            };
        out.push_back(std::move(operation));
    }
    out.push_back({.number = portus::kReadChainOperation,
                   .contract_versions = {portus::kChainContractVersion},
                   .errors = kChainErrors,
                   .handle = [core = core_](Request&& request, const Reply& reply) {
                       if (poses_as_screens(request, reply, kChainErrors.unauthenticated)) return;
                       core->read(request, reply);
                   }});
    out.push_back({.number = portus::kCancelChainOperation,
                   .contract_versions = {portus::kChainContractVersion},
                   .errors = kChainErrors,
                   .handle = [core = core_](Request&& request, const Reply& reply) {
                       if (poses_as_screens(request, reply, kChainErrors.unauthenticated)) return;
                       core->cancel(request, reply);
                   }});
    return out;
}

void ChainService::start_from_screen(std::uint16_t operation, std::string_view body,
                                     std::string subject, ScreenAnswer answer) {
    core_->start_from_screen(operation, body, std::move(subject), std::move(answer));
}

void ChainService::read_from_screen(std::string_view chain, std::string_view call,
                                    std::string_view query, std::string subject,
                                    ScreenAnswer answer) {
    core_->read_from_screen(portus::parse_chain_http_read(chain, call, query), std::move(subject),
                            std::move(answer));
}

void ChainService::cancel_from_screen(std::string_view chain, std::string_view call,
                                      std::string_view body, std::string subject,
                                      ScreenAnswer answer) {
    core_->cancel_from_screen(portus::parse_chain_http_cancel(chain, call, body),
                              std::move(subject), std::move(answer));
}

ScreenConnection ChainService::connect_screen(std::string subject, ScreenSink sink) {
    return {core_, core_->connect_screen(std::move(subject), std::move(sink))};
}

bool ChainService::restore(const portus::ChainRecord& record,
                           const portus::ChainOperation& declaration, portus::ChainRestore how) {
    return core_->restore(record, declaration, how);
}

bool ChainService::rebuild(const portus::ChainRecord& record,
                           const portus::ChainOperation& declaration,
                           const std::function<void(portus::ChainTree&, std::int64_t)>& build) {
    return core_->rebuild(record, declaration, build);
}

bool ChainService::advance(const ChainKey& key,
                           const std::function<void(portus::ChainTree&, std::int64_t)>& act) {
    return core_->advance(key, act);
}

ChainService::Advance ChainService::advancer() const {
    return
        [weak = std::weak_ptr(core_)](
            const ChainKey& key, const std::function<void(portus::ChainTree&, std::int64_t)>& act) {
            const auto core = weak.lock();
            return core && core->advance(key, act);
        };
}

std::optional<portus::ChainContext> ChainService::child_context(const ChainKey& key,
                                                                const std::string& unit) const {
    return core_->child_context(key, unit);
}

bool ChainService::has_work_for(const std::string& subject) const {
    return core_->has_work_for(subject);
}
void ChainService::revoke_subject(const std::string& subject) { core_->revoke_subject(subject); }

void ChainService::revoke_all_subjects() { core_->revoke_all_subjects(); }

} // namespace celeritas
