// Domain: session
#include "reply.hpp"

namespace celeritas {

Reply::State::~State() {
    try {
        const auto to = target();
        if (!to) return;
        if (exchange->answered.exchange(true))
            to->release(exchange);
        else
            to->refuse(exchange, {.code = exchange->errors.unavailable, .message = "not answered"});
    } catch (...) {
        // メモリが無いとき。相手は待ち上限で気づき、番号は接続が切れるときに片付く
        exchange->open = false;
    }
}

bool Reply::finish(std::string body) const {
    if (!state_->claim()) return false;
    if (const auto to = state_->target()) to->respond(state_->exchange, body, nullptr);
    return true;
}

bool Reply::refuse(Refusal refusal) const {
    if (!state_->claim()) return false;
    if (const auto to = state_->target()) to->refuse(state_->exchange, std::move(refusal));
    return true;
}

bool Reply::pending(std::string body, PushSource source) const {
    if (!source || !state_->claim()) return false;
    if (const auto to = state_->target()) to->respond(state_->exchange, body, std::move(source));
    return true;
}

void Reply::wake() const {
    if (const auto to = state_->target()) to->wake(state_->exchange);
}

void Reply::release() const {
    if (const auto to = state_->target()) to->hand_off(state_->exchange);
}

bool Reply::open() const { return state_->exchange->open; }

} // namespace celeritas
