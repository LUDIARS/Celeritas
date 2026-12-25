// Domain: chain
// 画面からの要求を、サービスからの要求と同じ台帳へ入れる。
#include "service_core.hpp"

#include <algorithm>
#include <array>
#include <utility>

namespace celeritas::detail {

using portus::ChainDestination;
using portus::ChainError;

namespace {

constexpr std::array kChainErrors{ChainError::version_unsupported,
                                  ChainError::unauthenticated,
                                  ChainError::invalid_argument,
                                  ChainError::forbidden,
                                  ChainError::conflict,
                                  ChainError::limit_exceeded,
                                  ChainError::not_found,
                                  ChainError::gone,
                                  ChainError::cancel_unsupported,
                                  ChainError::busy,
                                  ChainError::unavailable};

portus::ChainPeer screen_peer(std::string subject) {
    return {.service = std::string(kScreenService), .subject = std::move(subject)};
}

/** 契約の error を、宣言された名前と状態にする。宣言に無い番号なら空。 */
std::optional<portus::ChainHttpAnswer> refusal_for_screen(const ChainEntrance& entrance,
                                                          const Refusal& refused) {
    const auto declared =
        std::ranges::find(entrance.screen_errors, refused.code, &ScreenError::code);
    if (declared != entrance.screen_errors.end())
        return portus::chain_http_refusal(
            declared->status,
            {.code = declared->name, .retryable = refused.retryable, .message = refused.message});
    const auto known = std::ranges::find_if(kChainErrors, [&refused](ChainError error) {
        return static_cast<std::uint16_t>(error) == refused.code;
    });
    if (known == kChainErrors.end()) return std::nullopt;
    return portus::chain_http_refusal(portus::chain_http_status(*known),
                                      {.code = portus::to_string(*known),
                                       .retryable = portus::chain_error_retryable(*known),
                                       .message = refused.message});
}

} // namespace

void ServiceCore::open_to_screens(std::shared_ptr<const ChainEntrance> entrance) {
    const std::lock_guard lock(mutex_);
    const auto number = entrance->declaration.operation;
    for_screens_.insert_or_assign(number, std::move(entrance));
}

void ServiceCore::ask_from_screen(
    ScreenAnswer answer, const std::function<void(const ChainDestination&, Output&)>& act) {
    {
        const std::lock_guard lock(mutex_);
        const auto to = ScreenDesk::http(++last_number_);
        desk_.wait(to.connection, std::move(answer));
        Output out;
        if (stopped_)
            desk_.refuse(to, ChainError::unavailable);
        else
            act(to, out);
        settle(out);
    }
    after_screens();
}

/** 止めた後は ticker の糸が無いので、呼んだ糸で答える。 */
void ServiceCore::after_screens() {
    Lock lock(mutex_);
    if (stopped_) return answer_screens(lock);
    lock.unlock();
    poke();
}

void ServiceCore::start_from_screen(std::uint16_t operation, std::string_view body,
                                    std::string subject, ScreenAnswer answer) {
    std::shared_ptr<const ChainEntrance> entrance;
    {
        const std::lock_guard lock(mutex_);
        const auto found = for_screens_.find(operation);
        if (found != for_screens_.end()) entrance = found->second;
    }
    if (!entrance) {
        log("celeritas: 画面に開いていない操作 " + std::to_string(operation));
        return answer(portus::chain_http_refusal(ChainError::unavailable));
    }
    auto parsed = portus::parse_chain_start(body);
    if (!parsed.value) return answer(portus::chain_http_refusal(ChainError::invalid_argument));
    const auto& context = parsed.value->context;
    const Request request{
        .caller = {.service = std::string(kScreenService),
                   .subject = subject.empty() ? std::nullopt : std::optional(std::move(subject))},
        .operation = operation,
        .contract_version = entrance->declaration.contract_version,
        .params = std::move(parsed.value->params),
        .received_at = std::chrono::steady_clock::now()};
    const auto checked = check(*entrance, request);
    if (checked.failed) return answer(portus::chain_http_refusal(ChainError::unavailable));
    if (checked.refused) {
        auto told = refusal_for_screen(*entrance, *checked.refused);
        if (!told)
            log("celeritas: screen_errors に無い error " + std::to_string(checked.refused->code) +
                " (操作 " + std::to_string(operation) + ")");
        return answer(told ? std::move(*told)
                           : portus::chain_http_refusal(ChainError::unavailable));
    }
    auto kind = portus::ChainAdmission::Kind::refused;
    ask_from_screen(std::move(answer), [&](const ChainDestination& to, Output& out) {
        const auto admission = admit(*entrance, request, context, to, out);
        kind = admission.kind;
        if (kind == portus::ChainAdmission::Kind::refused) desk_.refuse(to, admission.error);
    });
    if (kind == portus::ChainAdmission::Kind::started) begin(*entrance, request, context);
}

void ServiceCore::read_from_screen(const portus::ChainParsed<portus::ReadChainRequest>& request,
                                   std::string subject, ScreenAnswer answer) {
    if (!request.value) return answer(portus::chain_http_refusal(ChainError::invalid_argument));
    ask_from_screen(std::move(answer), [&](const ChainDestination& to, Output& out) {
        read_for_screen(screen_peer(std::move(subject)), *request.value, to, out);
    });
}

void ServiceCore::cancel_from_screen(const portus::ChainParsed<portus::CancelChainRequest>& request,
                                     std::string subject, ScreenAnswer answer) {
    if (!request.value) return answer(portus::chain_http_refusal(ChainError::invalid_argument));
    ask_from_screen(std::move(answer), [&](const ChainDestination& to, Output& out) {
        cancel_for_screen(screen_peer(std::move(subject)), *request.value, to, out);
    });
}

void ServiceCore::read_for_screen(const portus::ChainPeer& peer,
                                  const portus::ReadChainRequest& request,
                                  const ChainDestination& to, Output& out) {
    if (const auto error = host_.read(peer, request, to, now(), out)) desk_.refuse(to, *error);
}

void ServiceCore::cancel_for_screen(const portus::ChainPeer& peer,
                                    const portus::CancelChainRequest& request,
                                    const ChainDestination& to, Output& out) {
    const auto result = host_.cancel(peer, request, now(), out);
    settle(out);
    if (result.error) return desk_.refuse(to, *result.error);
    after_saving({.service = peer.service, .chain = request.chain, .call = request.call},
                 [this, to, reply = result.reply] { desk_.cancelled(to, reply); });
}

//---- WebSocket

/** 何も流れない接続でも、利用者の証明が切れたら切る。ticker の糸、錠の中。 */
void ServiceCore::check_screens(Output& out) {
    const auto subjects = subject_valid_ ? desk_.subjects() : std::set<std::string>();
    if (subjects.empty()) return screens_due_.reset();
    const auto next = now() + options_.screen_check_ms;
    if (!screens_due_) screens_due_ = next; // つないだ直後。認証はもう済んでいる
    if (*screens_due_ > now()) return;
    screens_due_ = next;
    for (const auto& subject : subjects) {
        if (!still_valid(subject)) host_.revoke_subject(subject, now(), out);
    }
}

std::uint64_t ServiceCore::connect_screen(std::string subject, ScreenSink sink) {
    std::uint64_t number = 0;
    {
        const std::lock_guard lock(mutex_);
        number = ++last_number_;
        desk_.join(number, std::move(subject), std::move(sink));
        if (stopped_) desk_.hang_up(number, "停止した");
    }
    after_screens();
    return number;
}

bool ServiceCore::receive(std::uint64_t number, std::string_view text) {
    const auto message = portus::parse_chain_screen_message(text);
    if (message.kind == portus::ChainScreenMessage::Kind::other) return false;
    {
        const std::lock_guard lock(mutex_);
        Output out;
        receive_from(number, message, out);
        settle(out);
    }
    poke();
    return true;
}

void ServiceCore::receive_from(std::uint64_t number, const portus::ChainScreenMessage& message,
                               Output& out) {
    using MessageKind = portus::ChainScreenMessage::Kind;
    const auto* known = desk_.subject_of(number);
    if (known == nullptr) return; // もう切った
    const std::string subject = *known;
    if (!subject.empty() && subject_valid_ && !still_valid(subject)) {
        host_.revoke_subject(subject, now(), out);
        return;
    }
    const auto to = ScreenDesk::socket(number, message.request_id);
    const bool broken = message.kind == MessageKind::broken;
    if (broken || !desk_.claim(to)) {
        desk_.hang_up(number, broken ? message.problem : "requestId: in use");
        host_.drop_connection(number);
        return;
    }
    if (const auto* read = std::get_if<portus::ReadChainRequest>(&message.request))
        read_for_screen(screen_peer(subject), *read, to, out);
    else if (const auto* cancel = std::get_if<portus::CancelChainRequest>(&message.request))
        cancel_for_screen(screen_peer(subject), *cancel, to, out);
    else
        desk_.refuse(to, ChainError::invalid_argument);
}

void ServiceCore::leave(std::uint64_t number) {
    const std::lock_guard lock(mutex_);
    desk_.leave(number);
    host_.drop_connection(number);
}

} // namespace celeritas::detail

namespace celeritas {

ScreenConnection& ScreenConnection::operator=(ScreenConnection&& other) noexcept {
    if (this != &other) {
        leave();
        core_ = std::move(other.core_);
        number_ = other.number_;
    }
    return *this;
}

bool ScreenConnection::receive(std::string_view message) const {
    if (const auto core = core_.lock()) return core->receive(number_, message);
    return portus::parse_chain_screen_message(message).kind !=
           portus::ChainScreenMessage::Kind::other;
}

void ScreenConnection::leave() noexcept {
    if (const auto core = std::exchange(core_, {}).lock()) core->leave(number_);
}

} // namespace celeritas
