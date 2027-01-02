// Domain: session
// 接続 1 本の、要求を受ける側 (内部)。判定の順と、答えの対応付けを受け持つ。
//
// Thread-safety: on_request・on_quiet・on_drained・on_closed は I/O
// の糸から、ほかはどの糸からでも呼べる。 mutex_ を持ったまま、ハンドラと PushSource を呼ばない
#pragma once

#include "../link/link.hpp"
#include "workers.hpp"

#include <celeritas/operation.hpp>
#include <portus/service_frame.hpp>

#include <atomic>
#include <chrono>
#include <concepts>
#include <cstdint>
#include <deque>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>
#include <vector>

namespace celeritas::detail {

/** 全部の接続が共通に使う物。Node が持ち、始めた後は変えない。 */
struct Services {
    std::unordered_map<std::uint16_t, Operation> operations;
    Verifier verify;
    std::size_t max_unanswered = 0;
    std::size_t max_pending = 0;
    std::unique_ptr<Workers> workers;
    std::function<void(const std::string&)> log; // 例外を出さない
};

class Inbound : public std::enable_shared_from_this<Inbound> {
public:
    Inbound(std::shared_ptr<const Services> services, std::shared_ptr<Link> link)
        : services_(std::move(services)), link_(std::move(link)) {}

    enum class Stage : std::uint8_t { Unanswered, Pending, Closed };
    /** 一つの要求。atomic の 2 つのほかは mutex_ が守る。 */
    struct Exchange {
        Exchange(std::uint16_t request_id, const ContractErrors& contract_errors)
            : id(request_id), errors(contract_errors) {}
        const std::uint16_t id;
        const ContractErrors errors;
        std::atomic<bool> answered{false}; // Reply の答えを受け付けた
        std::atomic<bool> open{true};
        Stage stage = Stage::Unanswered;
        std::shared_ptr<const PushSource> source;
        std::shared_ptr<const Authorize> grant;
        bool queued = false;   // woken_ に入っている
        bool taking = false;   // source を呼んでいる
        bool released = false; // 取り出しの間に手放された。取り出した物は送る
    };
    using ExchangePtr = std::shared_ptr<Exchange>;

    void on_request(portus::ServiceFrame&& frame);
    /** 相手の goaway の後で、組み立て途中の要求が無くなった。 */
    void on_quiet();
    void on_drained() { pump(); }
    void on_closed();

    /** source があれば pending の応答。 */
    void respond(const ExchangePtr& exchange, std::string_view body, PushSource source);
    void refuse(const ExchangePtr& exchange, Refusal refusal);
    /** 届け先がほかの要求へ移った。戻った後は、この番号では何も始めない。 */
    void hand_off(const ExchangePtr& exchange);
    /** もう続きが無い。取り出しの最中の物は送る。 */
    void release(const ExchangePtr& exchange);
    void wake(const ExchangePtr& exchange);

private:
    struct Job {
        const Operation* operation;
        Credentials credentials;
        std::size_t params_at; // body の中の、params の始まり (最後まで続く)
        std::chrono::steady_clock::time_point received_at;
        Reply reply;
        ExchangePtr exchange;
        std::string body{}; // 要求のフレーム。大きい params を写さないよう、そのまま持つ
    };

    std::optional<Refusal> admit(const portus::ServiceRequestView& view,
                                 const Operation*& operation) const;
    void run(Job& job) noexcept;
    [[nodiscard]] std::optional<Caller> verified(const Credentials& credentials) const noexcept;
    void queue_push(const ExchangePtr& exchange);
    void pump();
    /** 続きを取り出す相手。source は、取り出しの間に exchange から外されてもよいように写しておく。
     */
    struct Taken {
        ExchangePtr exchange;
        std::shared_ptr<const PushSource> source;
        std::shared_ptr<const Authorize> grant;
    };
    [[nodiscard]] std::optional<Taken> next_woken();
    void retire(const ExchangePtr& exchange, std::vector<std::shared_ptr<const void>>& freed);
    void check_over() const;

    const std::shared_ptr<const Services> services_;
    const std::shared_ptr<Link> link_;
    const std::shared_ptr<const ConnectionState> connection_ = link_->generation();
    std::mutex mutex_; // 下の全部を守る
    std::unordered_map<std::uint16_t, ExchangePtr> exchanges_;
    std::deque<ExchangePtr> woken_;
    std::size_t unanswered_ = 0;
    std::size_t pending_ = 0;
    bool pump_posted_ = false;
};

} // namespace celeritas::detail
