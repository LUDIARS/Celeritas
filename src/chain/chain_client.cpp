// Domain: chain
#include "ticker.hpp"

#include <celeritas/chain_client.hpp>
#include <portus/cbor.hpp>
#include <portus/id.hpp>
#include <portus/util.hpp>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <map>
#include <mutex>
#include <utility>
#include <vector>

namespace celeritas {

using portus::ChainCall;
using portus::ChainError;
using portus::ChainState;
using portus::Json;

namespace {

/** 契約に合わない封筒を続けて送る相手に、確かめ直しを続けない。 */
constexpr int kMaxBroken = 3;

bool is_code(const Refused& refused, ChainError error) {
    return refused.code == static_cast<std::uint16_t>(error);
}

/** 失敗の後の間の取り方。 */
class Backoff {
public:
    Backoff(std::int64_t first, std::int64_t longest)
        : first_(first), longest_(longest), next_(first) {}
    std::int64_t take() { return std::exchange(next_, std::min(next_ * 2, longest_)); }
    void reset() { next_ = first_; }

private:
    std::int64_t first_;
    std::int64_t longest_;
    std::int64_t next_;
};

/** 次に送るもの。 */
enum class Ask : std::uint8_t { None, Begin, Read };

/**
 * 待っているチェーン 1 つ。mutex が forgotten のほかの全部を守り、ChainEvents もこの錠の中で呼ぶ。
 * Peer の send と forget は、この錠を持ったまま呼ばない (止まった Node は、その場で lost
 * を返すため)。
 */
struct Waiting {
    Waiting(ChainRequest given, ChainEvents told, std::int64_t now,
            const ChainClientOptions& options)
        : request(std::move(given)),
          events(std::move(told)),
          call(request.context, request.timing, now),
          started_ms(now),
          give_up_ms(
              std::min(now + request.timing.timeout_ms,
                       request.context.deadline_ms.value_or(now + request.timing.timeout_ms)) +
              request.timing.margin_ms + options.give_up_ms),
          retry(options.first_retry_ms, options.longest_retry_ms),
          cancel_retry(options.first_retry_ms, options.longest_retry_ms),
          ask_ms(now) {}

    std::mutex mutex;
    std::atomic<bool> forgotten{false};
    const ChainRequest request;
    const ChainEvents events;
    ChainCall call;
    const std::int64_t started_ms;
    const std::int64_t give_up_ms;
    Backoff retry;
    Backoff cancel_retry;

    Ask ask = Ask::Begin;
    std::int64_t ask_ms;    // ask を送る時刻
    std::uint64_t turn = 0; // 送った回。古い回の lost と error を見分ける
    bool asking = false;    // 送って、答えを待っている
    bool arrived = false;   // 相手に届いたかもしれない
    bool answered = false;  // 封筒を一度でも受け取った
    int broken = 0;
    std::uint64_t answered_turn = 0;                             // 答えが来た、一番新しい回
    std::vector<std::pair<std::uint64_t, Peer::Ticket>> tickets; // 送った回と、その控え
    bool ended = false;

    std::string cancel_id; // 空なら、取消を頼んでいない
    std::string cancel_reason;
    std::optional<std::int64_t> cancel_ms; // CancelChain を送る時刻
};
using WaitingPtr = std::shared_ptr<Waiting>;

} // namespace

std::string_view to_string(ChainEnd end) {
    switch (end) {
        case ChainEnd::Finished: return "finished";
        case ChainEnd::Refused: return "refused";
        case ChainEnd::NotSent: return "not_sent";
        case ChainEnd::Unknown: return "unknown";
    }
    return "unknown";
}

/** mutex は chains・cancels・last_id を守る。Waiting の錠を持ったまま取ってよいが、逆はしない。 */
struct ChainClient::Core : std::enable_shared_from_this<ChainClient::Core> {
    const Peer peer;
    ChainClientOptions options;
    std::mutex mutex;
    std::map<Id, WaitingPtr> chains;
    std::vector<std::pair<Id, std::string>>
        cancels; // 頼まれた取消。ChainEvents の中からも頼めるように、ticker の糸で Waiting へ移す
    Id last_id = 0;
    std::unique_ptr<detail::Ticker> ticker;

    Core(Peer given, ChainClientOptions chosen)
        : peer(std::move(given)), options(std::move(chosen)) {}
    [[nodiscard]] std::int64_t now() const { return options.now_ms(); }

    WaitingPtr find(Id id) {
        const std::lock_guard lock(mutex);
        const auto found = chains.find(id);
        return found == chains.end() ? nullptr : found->second;
    }
    void remove(Id id) {
        const std::lock_guard lock(mutex);
        chains.erase(id);
    }

    //---- 知らせ (Waiting の錠の中)

    template <std::invocable Act>
    static void tell(const Waiting& chain, Act act) noexcept {
        if (chain.forgotten) return;
        try {
            act();
        } catch (...) {
            // 呼び出し側の例外で、ほかのチェーンを止めない
            return;
        }
    }
    void end(Id id, Waiting& chain, ChainEnd why,
             const std::optional<Refused>& refused = std::nullopt) {
        if (std::exchange(chain.ended, true)) return;
        chain.ask = Ask::None;
        chain.cancel_ms.reset();
        tell(chain, [&] {
            if (chain.events.ended) chain.events.ended(chain.call, why, refused);
        });
        remove(id);
    }

    //---- 時計 (ticker の糸)

    std::optional<std::int64_t> step() noexcept {
        try {
            std::map<Id, WaitingPtr> all;
            std::vector<std::pair<Id, std::string>> asked;
            {
                const std::lock_guard lock(mutex);
                all = chains;
                asked = std::exchange(cancels, {});
            }
            for (const auto& [id, reason] : asked) {
                if (const auto found = all.find(id); found != all.end())
                    want_cancel(*found->second, reason);
            }
            std::optional<std::int64_t> due;
            for (const auto& [id, chain] : all) {
                if (const auto next = visit(id, chain)) due = std::min(*next, due.value_or(*next));
            }
            return due;
        } catch (...) {
            // 数え直せば続けられる
            return now() + options.first_retry_ms;
        }
    }
    void want_cancel(Waiting& chain, const std::string& reason) {
        const std::lock_guard lock(chain.mutex);
        if (chain.ended || !chain.cancel_id.empty()) return;
        chain.cancel_id = portus::uuidv4();
        chain.cancel_reason = reason;
        chain.cancel_ms = now();
    }
    /** 時刻の来たものを送り、次に見る時刻を返す。 */
    std::optional<std::int64_t> visit(Id id, const WaitingPtr& chain) {
        std::optional<Outgoing> main;
        std::optional<Outgoing> cancel;
        std::uint64_t turn = 0;
        Ask asked = Ask::None;
        std::int64_t due = 0;
        std::vector<Peer::Ticket> replaces; // 今までに送った要求。答えが来たら、届け先が移る
        std::optional<Peer::Ticket> last;
        bool given_up = false;
        {
            const std::lock_guard lock(chain->mutex);
            if (chain->ended || chain->forgotten) return std::nullopt;
            const auto at = now();
            if (at >= chain->give_up_ms) {
                last = chain->tickets.empty() ? std::nullopt
                                              : std::optional(chain->tickets.back().second);
                given_up = true;
            }
        }
        if (given_up) {
            give_up(id, *chain, last);
            return std::nullopt;
        }
        {
            const std::lock_guard lock(chain->mutex);
            if (chain->ended || chain->forgotten) return std::nullopt;
            const auto at = now();
            // 応答も push も来ない
            if (const auto check = chain->call.check_due();
                chain->ask == Ask::None && !chain->asking && check && *check <= at)
                plan(*chain, Ask::Read, at);
            if (chain->ask != Ask::None && chain->ask_ms <= at) {
                asked = chain->ask;
                main = asked == Ask::Begin ? begin_request(*chain) : read_request(*chain);
                if (main) {
                    turn = ++chain->turn;
                    for (const auto& item : chain->tickets) replaces.push_back(item.second);
                    chain->ask = Ask::None;
                    chain->asking = true;
                    if (asked == Ask::Read) chain->call.read_sent(at);
                } else {
                    chain->ask_ms = at + chain->retry.take();
                }
            }
            if (chain->cancel_ms && *chain->cancel_ms <= at) {
                cancel = cancel_request(*chain);
                if (cancel)
                    chain->cancel_ms.reset();
                else
                    chain->cancel_ms = at + chain->cancel_retry.take();
            }
            due = chain->give_up_ms;
            if (chain->ask != Ask::None)
                due = std::min(due, chain->ask_ms);
            else if (!chain->asking)
                due = std::min(due, chain->call.check_due().value_or(due));
            if (chain->cancel_ms) due = std::min(due, *chain->cancel_ms);
        }
        if (main) send(id, chain, std::move(*main), asked, turn, std::move(replaces));
        if (cancel) send_cancel(chain, std::move(*cancel));
        return due;
    }
    /** 期限が過ぎた。つなぐのを待つ間の要求は、取り下げれば届いていないと言い切れる。 */
    void give_up(Id id, Waiting& chain, const std::optional<Peer::Ticket>& last) {
        const auto state = last ? peer.forget(*last) : Forgotten::Settled;
        const std::lock_guard lock(chain.mutex);
        // 結果が、別の糸からこちらへ向かっている。受け取ると ticker が起きて、またここへ来る
        if (chain.asking && state == Forgotten::Settled) return;
        const bool may_have_left =
            chain.arrived || (chain.asking && state == Forgotten::MayHaveLeft);
        end(id, chain, may_have_left ? ChainEnd::Unknown : ChainEnd::NotSent);
    }
    static void plan(Waiting& chain, Ask ask, std::int64_t at) {
        chain.ask = ask;
        chain.ask_ms = at;
    }

    //---- 送るもの (Waiting の錠の中)

    static std::optional<Outgoing> outgoing(const Waiting& chain, std::uint16_t operation,
                                            std::uint16_t version, const Json& params) {
        ChainCredentials credentials;
        tell(chain, [&] { credentials = chain.request.credentials(operation); });
        auto body = portus::cbor_encode(params).bytes;
        if (credentials.service_auth.empty() || !body) return std::nullopt;
        return Outgoing{.operation = operation,
                        .contract_version = version,
                        .service_auth = std::move(credentials.service_auth),
                        .subject_auth = std::move(credentials.subject_auth),
                        .params = std::move(*body)};
    }
    static std::optional<Outgoing> begin_request(const Waiting& chain) {
        auto params = chain.request.params.is_object() ? chain.request.params : Json::object();
        params.set("ctx", portus::to_json(chain.request.context));
        return outgoing(chain, chain.request.operation, chain.request.contract_version, params);
    }
    static std::optional<Outgoing> read_request(const Waiting& chain) {
        return outgoing(chain, portus::kReadChainOperation, portus::kChainContractVersion,
                        portus::to_json(chain.call.read_request()));
    }
    static std::optional<Outgoing> cancel_request(const Waiting& chain) {
        const portus::CancelChainRequest request{.chain = chain.request.context.chain,
                                                 .call = chain.request.context.call,
                                                 .cancel_id = chain.cancel_id,
                                                 .reason = chain.cancel_reason};
        return outgoing(chain, portus::kCancelChainOperation, portus::kChainContractVersion,
                        portus::to_json(request));
    }

    //---- 送って、答えを受ける

    void send(Id id, const WaitingPtr& chain, Outgoing request, Ask asked, std::uint64_t turn,
              std::vector<Peer::Ticket> replaces) {
        const auto& timing = chain->request.timing;
        const auto wait =
            std::min(timing.wait_ms, chain->request.context.wait_ms.value_or(timing.wait_ms)) +
            timing.margin_ms;
        const auto core = shared_from_this();
        const auto ticket = peer.send(
            std::move(request), std::chrono::milliseconds(wait),
            {.response = [core, id, chain, turn](
                             const Json& body) { return core->on_envelope(id, chain, body, turn); },
             .error =
                 [core, id, chain, asked, turn](const Refused& refused) {
                     core->on_refused(id, chain, refused, asked, turn);
                 },
             .push =
                 [core, id, chain](const Json& body) {
                     return core->on_envelope(id, chain, body, std::nullopt);
                 },
             .lost = [core, chain, asked, turn](
                         Lost lost,
                         const std::string&) { core->on_lost(chain, lost, asked, turn); },
             .leaving = [core, chain] { core->on_leaving(*chain); }},
            std::move(replaces));
        const std::lock_guard lock(chain->mutex);
        chain->tickets.emplace_back(turn, ticket);
        drop_replaced(*chain);
    }
    /** 届け先が後の要求へ移ったので、続きの来ない控えを捨てる。待つのは Peer がもうやめている。 */
    static void drop_replaced(Waiting& chain) {
        std::erase_if(chain.tickets,
                      [&](const auto& item) { return item.first < chain.answered_turn; });
    }
    /** 続きを待っている接続が畳まれる。長く続きうるので、新しい接続で受け取り直す。 */
    void on_leaving(Waiting& chain) {
        {
            const std::lock_guard lock(chain.mutex);
            if (chain.ended || chain.asking || chain.ask != Ask::None) return;
            plan(chain, Ask::Read, now());
        }
        ticker->poke();
    }

    /** turn は応答なら送った回、push なら空。 */
    Next on_envelope(Id id, const WaitingPtr& chain, const Json& body,
                     std::optional<std::uint64_t> turn) {
        auto next = Next::Pending;
        {
            const std::lock_guard lock(chain->mutex);
            if (chain->ended || chain->forgotten) return Next::Finished;
            const auto envelope = portus::parse_chain_envelope(body);
            const auto applied = envelope.value ? chain->call.apply(*envelope.value, now())
                                                : ChainCall::Applied::broken;
            if (applied == ChainCall::Applied::other_chain && !turn) return Next::Pending;
            if (applied == ChainCall::Applied::broken ||
                applied == ChainCall::Applied::other_chain) {
                if (++chain->broken >= kMaxBroken) end(id, *chain, ChainEnd::Unknown);
                return Next::Broken;
            }
            chain->arrived = true;
            chain->answered = true;
            chain->retry.reset();
            if (turn) {
                if (*turn == chain->turn) chain->asking = false;
                chain->answered_turn = std::max(chain->answered_turn, *turn);
                drop_replaced(*chain);
            }
            if (applied == ChainCall::Applied::advanced) {
                tell(*chain, [&] {
                    if (chain->events.advanced)
                        chain->events.advanced(chain->call, *envelope.value);
                });
            }
            if (chain->call.finished()) {
                end(id, *chain, ChainEnd::Finished);
                next = Next::Finished;
            } else if (envelope.value->state != ChainState::pending) {
                next = Next::Finished;
            }
        }
        ticker->poke();
        return next;
    }
    void on_refused(Id id, const WaitingPtr& chain, const Refused& refused, Ask asked,
                    std::uint64_t turn) {
        {
            const std::lock_guard lock(chain->mutex);
            if (chain->ended || turn != chain->turn) return;
            chain->asking = false;
            if (asked == Ask::Begin) return end(id, *chain, ChainEnd::Refused, refused);
            // ReadChain が断られた。元の仕事が断られたとは限らない
            const auto at = now();
            const bool may_begin_again = is_code(refused, ChainError::not_found) &&
                                         chain->request.durable && !chain->answered &&
                                         at < chain->started_ms + chain->request.retain_ms;
            if (may_begin_again)
                plan(*chain, Ask::Begin, at);
            else if (refused.retryable)
                plan(*chain, Ask::Read, at + chain->retry.take());
            else
                return end(id, *chain, ChainEnd::Unknown, refused);
        }
        ticker->poke();
    }
    void on_lost(const WaitingPtr& chain, Lost lost, Ask asked, std::uint64_t turn) {
        {
            const std::lock_guard lock(chain->mutex);
            if (chain->ended || turn != chain->turn) return;
            chain->asking = false;
            if (lost != Lost::NotSent) chain->arrived = true;
            // 確かに送っていない最初の要求だけは、そのまま出し直せる
            const bool again = lost == Lost::NotSent && asked == Ask::Begin;
            // 続きを待つ間の切断は、すぐに確かめる
            const std::int64_t delay = lost == Lost::Interrupted ? 0 : chain->retry.take();
            plan(*chain, again ? Ask::Begin : Ask::Read, now() + delay);
        }
        ticker->poke();
    }

    void send_cancel(const WaitingPtr& chain, Outgoing request) {
        const auto wait = std::chrono::milliseconds(chain->request.timing.wait_ms +
                                                    chain->request.timing.margin_ms);
        const auto core = shared_from_this();
        peer.send(
            std::move(request), wait,
            {.response =
                 [chain](const Json& body) {
                     const auto reply = portus::parse_cancel_chain_reply(body);
                     if (!reply.value) return Next::Broken;
                     answer_cancel(*chain, reply.value, std::nullopt);
                     return Next::Finished;
                 },
             .error =
                 [core, chain](const Refused& refused) {
                     if (refused.retryable || core->overtook(*chain, refused))
                         return core->cancel_later(*chain);
                     answer_cancel(*chain, std::nullopt, refused);
                 },
             .push = {},
             .lost = [core, chain](Lost, const std::string&) { core->cancel_later(*chain); }});
    }
    /** 取消が、元の要求の受付より先に着いた。元の要求はまだ始まりうるので、取消を送り直す。 */
    static bool overtook(Waiting& chain, const Refused& refused) {
        const std::lock_guard lock(chain.mutex);
        return !chain.ended && !chain.answered && is_code(refused, ChainError::not_found);
    }
    static void answer_cancel(Waiting& chain, const std::optional<portus::CancelChainReply>& reply,
                              const std::optional<Refused>& refused) {
        const std::lock_guard lock(chain.mutex);
        if (chain.ended) return;
        tell(chain, [&] {
            if (chain.events.cancel_answered) chain.events.cancel_answered(reply, refused);
        });
    }
    void cancel_later(Waiting& chain) {
        {
            const std::lock_guard lock(chain.mutex);
            if (chain.ended) return;
            chain.cancel_ms = now() + chain.cancel_retry.take();
        }
        ticker->poke();
    }
};

ChainClient::ChainClient(Peer peer, ChainClientOptions options) {
    if (!options.now_ms) options.now_ms = portus::now_ms;
    core_ = std::make_shared<Core>(std::move(peer), std::move(options));
    core_->ticker = std::make_unique<detail::Ticker>(core_->options.now_ms,
                                                     [core = core_.get()] { return core->step(); });
}
ChainClient::~ChainClient() { stop(); }

ChainClient::Id ChainClient::start(ChainRequest request, ChainEvents events) {
    if (!request.credentials)
        request.credentials = [](std::uint16_t) { return ChainCredentials{}; };
    const auto chain = std::make_shared<Waiting>(std::move(request), std::move(events),
                                                 core_->now(), core_->options);
    Id id = 0;
    {
        const std::lock_guard lock(core_->mutex);
        id = ++core_->last_id;
        core_->chains.emplace(id, chain);
    }
    core_->ticker->poke();
    return id;
}

void ChainClient::cancel(Id id, const std::string& reason) {
    {
        const std::lock_guard lock(core_->mutex);
        core_->cancels.emplace_back(id, reason);
    }
    core_->ticker->poke();
}

void ChainClient::forget(Id id) {
    const auto chain = core_->find(id);
    if (!chain) return;
    // 錠を待たない。ChainEvents の中から呼ばれてもよいように
    chain->forgotten = true;
    core_->remove(id);
}

void ChainClient::stop() {
    core_->ticker->stop();
    const std::lock_guard lock(core_->mutex);
    for (const auto& [id, chain] : core_->chains) chain->forgotten = true;
    core_->chains.clear();
}

} // namespace celeritas
