// Domain: session
#include "inbound.hpp"

#include "../link/pause.hpp"
#include "reply.hpp"

#include <portus/cbor.hpp>

#include <algorithm>
#include <utility>
#include <vector>

namespace celeritas::detail {

using Kind = portus::ServiceFrameKind;

namespace {

constexpr std::uint16_t kTransportMalformed = 0x0001;
constexpr std::uint16_t kTransportOperationUnknown = 0x0002;
/** 送信待ちがこれより少ない間だけ push を取り出す。溜めずに source へ残すほど、古い行がまとまる。
 */
constexpr std::size_t kPushLowWater = std::size_t{64} * 1024;

std::string error_body(const Refusal& refusal) {
    return portus::encode_service_error({.code = refusal.code,
                                         .retryable = refusal.retryable,
                                         .message = refusal.message,
                                         .diagnostics = refusal.diagnostics});
}

} // namespace

void Inbound::on_request(portus::ServiceFrame&& frame) {
    const auto received_at = std::chrono::steady_clock::now();
    const auto view = portus::decode_service_request(frame.body);
    const Operation* operation = nullptr;
    auto refusal = view ? admit(*view, operation)
                        : Refusal{.code = kTransportMalformed, .message = "bad request"};
    ExchangePtr exchange;
    {
        const auto lock = brief_lock(mutex_);
        if (exchanges_.contains(frame.request_id)) return link_->close("使用中の requestId の重複");
        // goaway と行き違いに届いた要求も、いつもどおりに答える。黙って捨てない
        if (!refusal &&
            (unanswered_ >= services_->max_unanswered || pending_ >= services_->max_pending)) {
            refusal = Refusal{
                .code = operation->errors.busy, .retryable = true, .message = "too many requests"};
        }
        if (!refusal) {
            exchange = std::make_shared<Exchange>(frame.request_id, operation->errors);
            exchanges_.emplace(exchange->id, exchange);
            ++unanswered_;
        }
    }
    if (refusal) {
        link_->send(Kind::error, frame.request_id, error_body(*refusal), true);
        return;
    }
    Job job{.operation = operation,
            .credentials = {.operation = view->operation,
                            .contract_version = view->contract_version,
                            .route = link_->route(),
                            .connected_service = link_->peer().service,
                            .connected_key = link_->peer().key.sha256,
                            .service_auth = std::string(view->service_auth),
                            .subject_auth = std::string(view->subject_auth)},
            .params_at = frame.body.size() - view->params.size(),
            .received_at = received_at,
            .reply = Reply(std::make_shared<Reply::State>(weak_from_this(), exchange))};
    // view は、この後は読まない
    job.body = std::move(frame.body);
    if (operation->runs_on == RunsOn::IoThread) return run(job);
    const auto shared = std::make_shared<Job>(std::move(job));
    const Reply reply = shared->reply;
    if (!services_->workers->submit([self = shared_from_this(), shared] { self->run(*shared); })) {
        reply.refuse(
            {.code = operation->errors.busy, .retryable = true, .message = "too many requests"});
    }
}

void Inbound::on_quiet() {
    const auto lock = brief_lock(mutex_);
    check_over();
}

/** mutex_ の中で、最後の答えを送った後に呼ぶ。畳む間に、相手の要求にどれも答え終えたか。 */
void Inbound::check_over() const {
    if (exchanges_.empty() && link_->peer_requests_over()) link_->peer_side_done();
}

std::optional<Refusal> Inbound::admit(const portus::ServiceRequestView& view,
                                      const Operation*& operation) const {
    const auto found = services_->operations.find(view.operation);
    if (found == services_->operations.end())
        return Refusal{.code = kTransportOperationUnknown, .message = "unknown operation"};
    operation = &found->second;
    if (!std::ranges::contains(operation->contract_versions, view.contract_version)) {
        return Refusal{.code = operation->errors.version_unsupported,
                       .message = "unsupported contract version"};
    }
    if (view.service_auth.empty())
        return Refusal{.code = operation->errors.unauthenticated,
                       .message = "service credential required"};
    return std::nullopt;
}

void Inbound::run(Job& job) const noexcept {
    const Operation& operation = *job.operation;
    try {
        auto caller = verified(job.credentials);
        if (!caller)
            return void(job.reply.refuse(
                {.code = operation.errors.unauthenticated, .message = "credential rejected"}));
        auto decoded = portus::cbor_decode(std::string_view(job.body).substr(job.params_at),
                                           {.max_bytes = portus::kServiceFrameMaxLogicalBody});
        if (!decoded.value || !decoded.value->is_object())
            return void(job.reply.refuse({.code = kTransportMalformed, .message = "bad params"}));
        // ハンドラの例外は unavailable にする。写しを残すのは、ハンドラが受け取った Reply
        // を手放していても答えるため
        const Reply fallback = job.reply;
        try {
            operation.handle({.caller = std::move(*caller),
                              .operation = job.credentials.operation,
                              .contract_version = job.credentials.contract_version,
                              .params = std::move(*decoded.value),
                              .received_at = job.received_at},
                             std::move(job.reply));
        } catch (...) {
            // 例外の文には params が入りうるので出さない
            services_->log("celeritas: ハンドラが例外で終わった (操作 " +
                           std::to_string(operation.number) + ")");
            fallback.refuse({.code = operation.errors.unavailable, .message = "internal error"});
        }
    } catch (...) {
        // 残った Reply が無くなるときに unavailable を返す
        services_->log("celeritas: 要求を処理できなかった");
    }
}

std::optional<Caller> Inbound::verified(const Credentials& credentials) const noexcept {
    std::optional<Caller> caller;
    try {
        caller = services_->verify(credentials);
    } catch (...) {
        services_->log("celeritas: 資格の検証が例外で終わった");
        return std::nullopt;
    }
    // 接続の相手と資格の主体が違う
    if (!caller || caller->service != credentials.connected_service) return std::nullopt;
    // 証明の付いた要求を、利用者のいない要求に読み替えない。その逆も
    if (caller->subject.has_value() == credentials.subject_auth.empty()) return std::nullopt;
    return caller;
}

/** mutex_ の中で呼ぶ。source は壊すときに呼び出し側の物を動かすので、錠を放してから手放せるよう
 * freed に移す。 */
void Inbound::retire(const ExchangePtr& exchange,
                     std::vector<std::shared_ptr<const PushSource>>& freed) {
    exchange->stage = Stage::Closed;
    exchange->open = false;
    if (exchange->source) freed.push_back(std::exchange(exchange->source, nullptr));
    exchanges_.erase(exchange->id);
}

void Inbound::respond(const ExchangePtr& exchange, std::string_view body, PushSource source) {
    if (body.size() > link_->max_body()) {
        services_->log("celeritas: 応答がフレームの上限を超えた");
        return refuse(exchange,
                      {.code = exchange->errors.unavailable, .message = "reply too large"});
    }
    std::vector<std::shared_ptr<const PushSource>> freed;
    const auto lock = brief_lock(mutex_);
    if (exchange->stage != Stage::Unanswered) return;
    --unanswered_;
    const bool more = static_cast<bool>(source);
    if (more) {
        exchange->stage = Stage::Pending;
        exchange->source = std::make_shared<const PushSource>(std::move(source));
        ++pending_;
    } else {
        retire(exchange, freed);
    }
    link_->send(Kind::response, exchange->id, body, !more);
    if (more) queue_push(exchange);
    check_over();
}

void Inbound::refuse(const ExchangePtr& exchange, Refusal refusal) {
    // 0x0000 は使わない番号
    if (refusal.code == 0) refusal.code = exchange->errors.unavailable;
    auto body = error_body(refusal);
    if (body.size() > link_->max_body()) {
        services_->log("celeritas: diagnostics がフレームの上限を超えたので省いた");
        refusal.diagnostics.clear();
        body = error_body(refusal);
    }
    std::vector<std::shared_ptr<const PushSource>> freed;
    const auto lock = brief_lock(mutex_);
    if (exchange->stage != Stage::Unanswered) return;
    --unanswered_;
    retire(exchange, freed);
    link_->send(Kind::error, exchange->id, body, true);
    check_over();
}

/**
 * 取り出した続きは mutex_
 * の中で送るので、ここまでに始めたものは送り切ってある。取り出しの最中の物は、 もう送らない
 * (移った先の応答に入っている)。
 */
void Inbound::hand_off(const ExchangePtr& exchange) {
    std::vector<std::shared_ptr<const PushSource>> freed;
    const auto lock = brief_lock(mutex_);
    if (exchange->stage != Stage::Pending) return;
    --pending_;
    retire(exchange, freed);
    check_over();
}

void Inbound::release(const ExchangePtr& exchange) {
    std::vector<std::shared_ptr<const PushSource>> freed;
    const auto lock = brief_lock(mutex_);
    if (exchange->stage != Stage::Pending) return;
    // source が最後の続きを返すと同時に Reply を手放すことがある
    if (exchange->taking) return void(exchange->released = true);
    --pending_;
    retire(exchange, freed);
    check_over();
}

void Inbound::wake(const ExchangePtr& exchange) {
    const auto lock = brief_lock(mutex_);
    if (exchange->stage == Stage::Pending) queue_push(exchange);
}

/** mutex_ の中で呼ぶ。source は呼び出し側の錠を取りうるので、ここでは呼ばず、I/O の糸に任せる。 */
void Inbound::queue_push(const ExchangePtr& exchange) {
    if (exchange->queued) return;
    exchange->queued = true;
    woken_.push_back(exchange);
    if (std::exchange(pump_posted_, true)) return;
    link_->post([weak = weak_from_this()] {
        if (const auto self = weak.lock()) self->pump();
    });
}

std::optional<Inbound::Taken> Inbound::next_woken() {
    const auto lock = brief_lock(mutex_);
    pump_posted_ = false;
    while (!woken_.empty() && link_->buffered() < kPushLowWater) {
        const auto exchange = woken_.front();
        woken_.pop_front();
        exchange->queued = false;
        if (exchange->stage != Stage::Pending) continue;
        exchange->taking = true;
        return Taken{.exchange = exchange, .source = exchange->source};
    }
    return std::nullopt;
}

/** I/O の糸。送信待ちに余裕がある間、続きのある要求から 1
 * つずつ順に送る。残りは、はけたときに呼ばれて続ける。 */
void Inbound::pump() {
    while (const auto taken = next_woken()) {
        const auto& [exchange, source] = *taken;
        std::optional<Push> push;
        try {
            push = (*source)();
        } catch (...) {
            // 相手は ReadChain で受け取り直せる
            services_->log("celeritas: 続きの取り出しが例外で終わった");
            return link_->close("続きを取り出せない");
        }
        if (push && push->body.size() > link_->max_body()) {
            services_->log("celeritas: 続きがフレームの上限を超えた");
            return link_->close("続きがフレームの上限を超えた");
        }
        std::vector<std::shared_ptr<const PushSource>> freed;
        const auto lock = brief_lock(mutex_);
        exchange->taking = false;
        if (exchange->stage != Stage::Pending) continue;
        const bool finished = (push && push->last) || exchange->released;
        if (push) link_->send(Kind::push, exchange->id, push->body, finished);
        if (finished) {
            --pending_;
            retire(exchange, freed);
            check_over();
        } else if (push && !exchange->queued) {
            exchange->queued = true;
            woken_.push_back(exchange);
        }
    }
}

void Inbound::on_closed() {
    std::vector<std::shared_ptr<const PushSource>> freed;
    const auto lock = brief_lock(mutex_);
    woken_.clear();
    for (const auto& [id, exchange] : std::exchange(exchanges_, {})) retire(exchange, freed);
    unanswered_ = 0;
    pending_ = 0;
}

} // namespace celeritas::detail
