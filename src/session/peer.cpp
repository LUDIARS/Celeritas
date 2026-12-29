// Domain: session
#include "../link/pause.hpp"
#include "node_core.hpp"

#include <atomic>
#include <future>
#include <utility>

namespace celeritas {

namespace {

/** 答えを 1 つ待つ場所。すぐ来るなら、眠らずに受け取る。 */
struct Waiter {
    std::atomic<bool> ready{false};
    std::promise<Answer> promise;
    void give(Answer answer) {
        promise.set_value(std::move(answer));
        ready.store(true, std::memory_order_release);
    }
};

} // namespace

Peer::Peer(std::shared_ptr<State> state) : state_(std::move(state)) {}

Peer::Ticket Peer::send(Outgoing request, std::chrono::milliseconds wait, Events events,
                        std::vector<Ticket> replaces) const {
    // 動かしている間、Node の中身を生かす
    const auto core = state_->core.lock();
    if (!core) {
        if (events.lost) events.lost(Lost::NotSent, "停止した");
        return 0;
    }
    return state_->outbound->submit(request, wait, std::move(events), std::move(replaces));
}

Forgotten Peer::forget(Ticket ticket) const {
    const auto core = state_->core.lock();
    return core ? state_->outbound->forget(ticket) : Forgotten::Settled;
}

std::optional<Route> Peer::route() const {
    const auto core = state_->core.lock();
    return core ? state_->outbound->route() : std::nullopt;
}

Answer Peer::call(Outgoing request, std::chrono::milliseconds wait,
                  std::function<bool(const portus::Json&)> accept) const {
    const auto waiter = std::make_shared<Waiter>();
    auto answer = waiter->promise.get_future();
    send(std::move(request), wait,
         {.response =
              [waiter, accept = std::move(accept)](const portus::Json& body) {
                  if (accept && !accept(body)) return Next::Broken;
                  waiter->give({.body = body});
                  return Next::Finished;
              },
          .error = [waiter](const Refused& refused) { waiter->give({.refused = refused}); },
          .push = {},
          .lost =
              [waiter](Lost lost, const std::string& reason) {
                  waiter->give({.lost = lost, .reason = reason});
              }});
    const auto until = std::chrono::steady_clock::now() + state_->spin;
    while (!waiter->ready.load(std::memory_order_acquire) &&
           std::chrono::steady_clock::now() < until)
        detail::pause_cpu();
    return answer.get();
}

} // namespace celeritas
