// Domain: chain
#include "screen_desk.hpp"

#include <algorithm>
#include <utility>

namespace celeritas::detail {

using portus::ChainDestination;
using portus::ChainEncoding;
using portus::ChainError;

ChainDestination ScreenDesk::http(Number number) {
    return {.connection = number,
            .request_id = 0,
            .encoding = ChainEncoding::json,
            .answer_only = true};
}

ChainDestination ScreenDesk::socket(Number number, std::uint32_t request_id) {
    return {.connection = number,
            .request_id = request_id,
            .encoding = ChainEncoding::json,
            .answer_only = false};
}

void ScreenDesk::wait(Number number, ScreenAnswer answer) {
    answers_.emplace(number, std::move(answer));
}

void ScreenDesk::join(Number number, std::string subject, ScreenSink sink) {
    sockets_.emplace(number, Socket{.subject = std::move(subject),
                                    .sink = std::make_shared<const ScreenSink>(std::move(sink)),
                                    .in_use = {}});
}

void ScreenDesk::leave(Number number) { sockets_.erase(number); }

bool ScreenDesk::holds(Number number) const {
    return answers_.contains(number) || sockets_.contains(number);
}

const std::string* ScreenDesk::subject_of(Number number) const {
    const auto found = sockets_.find(number);
    return found == sockets_.end() ? nullptr : &found->second.subject;
}

bool ScreenDesk::claim(const ChainDestination& to) {
    const auto found = sockets_.find(to.connection);
    return found != sockets_.end() && found->second.in_use.insert(to.request_id).second;
}

void ScreenDesk::answer(Number number, portus::ChainHttpAnswer what) {
    auto found = answers_.extract(number);
    if (found.empty() || !found.mapped()) return;
    calls_.emplace_back([exit = std::move(found.mapped()), what = std::move(what)]() mutable {
        exit(std::move(what));
    });
}

void ScreenDesk::send(Number number, std::string message) {
    const auto found = sockets_.find(number);
    if (found == sockets_.end() || !found->second.sink->send) return;
    calls_.emplace_back([sink = found->second.sink, message = std::move(message)]() mutable {
        sink->send(std::move(message));
    });
}

void ScreenDesk::close(Sockets::iterator at, std::string reason) {
    if (at->second.sink->close) {
        calls_.emplace_back(
            [sink = at->second.sink, reason = std::move(reason)] { sink->close(reason); });
    }
    sockets_.erase(at);
}

void ScreenDesk::deliver(const portus::ChainOutgoing& frame) {
    const auto number = frame.to.connection;
    if (sockets_.contains(number))
        send(number, portus::chain_screen_message(frame));
    else if (frame.kind != portus::ServiceFrameKind::push)
        answer(number, portus::chain_http_answer(frame));
}

void ScreenDesk::release(const ChainDestination& to) {
    const auto found = sockets_.find(to.connection);
    if (found != sockets_.end()) found->second.in_use.erase(to.request_id);
}

void ScreenDesk::refuse(const ChainDestination& to, ChainError error) {
    deliver({.to = to, .kind = portus::ServiceFrameKind::error, .body = {}, .error = error});
    release(to);
}

void ScreenDesk::cancelled(const ChainDestination& to, const portus::CancelChainReply& reply) {
    if (sockets_.contains(to.connection))
        send(to.connection, portus::chain_screen_cancel_answer(to.request_id, reply));
    else
        answer(to.connection, portus::chain_http_cancel_answer(reply));
    release(to);
}

void ScreenDesk::hang_up(Number number, std::string reason) {
    const auto found = sockets_.find(number);
    if (found != sockets_.end()) close(found, std::move(reason));
}

std::vector<ScreenDesk::Number> ScreenDesk::discard(const std::string& subject) {
    std::vector<Number> out;
    for (auto at = sockets_.begin(); at != sockets_.end();) {
        const auto here = at++;
        if (here->second.subject != subject) continue;
        out.push_back(here->first);
        close(here, "利用者の証明が失効した");
    }
    return out;
}

std::set<std::string> ScreenDesk::subjects() const {
    std::set<std::string> out;
    for (const auto& [number, socket] : sockets_) out.insert(socket.subject);
    out.erase(std::string());
    return out;
}

void ScreenDesk::shut() {
    while (!answers_.empty())
        answer(answers_.begin()->first, portus::chain_http_refusal(ChainError::unavailable));
    while (!sockets_.empty()) close(sockets_.begin(), "停止した");
}

std::vector<ScreenDesk::Call> ScreenDesk::take_calls() { return std::exchange(calls_, {}); }

} // namespace celeritas::detail
