// Domain: chain
// 画面へ答えを返す窓口 (内部)。どの要求に、どの形で、どこへ返すかだけを持つ。
// 受付の決まりは ChainHost、錠と時計は ServiceCore が持つ。
// Thread-safety: not thread-safe。ServiceCore の錠の中から使う。
#pragma once

#include <celeritas/chain_screen.hpp>

#include <functional>
#include <map>
#include <memory>
#include <set>
#include <string>
#include <vector>

namespace celeritas::detail {

class ScreenDesk {
public:
    using Number = std::uint64_t; // ChainDestination::connection
    using Call = std::function<void()>;

    /** HTTPS の要求 1 つ。答えは一度だけなので、番号も要求ごとに新しくする。 */
    static portus::ChainDestination http(Number number);
    static portus::ChainDestination socket(Number number, std::uint32_t request_id);

    void wait(Number number, ScreenAnswer answer);
    void join(Number number, std::string subject, ScreenSink sink);
    void leave(Number number);

    /** この番号は画面のものか。 */
    [[nodiscard]] bool holds(Number number) const;
    /** つながっている WebSocket の利用者。もう無ければ nullptr。 */
    [[nodiscard]] const std::string* subject_of(Number number) const;
    /** requestId を使い始める。応答か push を待っている番号と重なれば偽。 */
    [[nodiscard]] bool claim(const portus::ChainDestination& to);

    //---- 答え。exit を呼ぶ仕事を calls に積むだけで、ここでは呼ばない

    void deliver(const portus::ChainOutgoing& frame);
    void release(const portus::ChainDestination& to);
    void refuse(const portus::ChainDestination& to, portus::ChainError error);
    void cancelled(const portus::ChainDestination& to, const portus::CancelChainReply& reply);
    void hang_up(Number number, std::string reason);
    /** その利用者の WebSocket を切る。切った番号を返す。 */
    [[nodiscard]] std::vector<Number> discard(const std::string& subject);
    [[nodiscard]] std::set<std::string> subjects() const;
    /** 待っている全員に、もう続けられないと答える。 */
    void shut();

    /** 錠の外で、1 本の糸から順に呼ぶもの。 */
    [[nodiscard]] std::vector<Call> take_calls();
    [[nodiscard]] bool has_calls() const { return !calls_.empty(); }

private:
    struct Socket {
        Socket(std::string person, ScreenSink exits)
            : subject(std::move(person)), sink(std::make_shared<const ScreenSink>(std::move(exits))) {}
        std::string subject;
        std::shared_ptr<const ScreenSink> sink;
        std::set<std::uint32_t> in_use;
    };
    using Sockets = std::map<Number, Socket>;

    void answer(Number number, portus::ChainHttpAnswer what);
    void send(Number number, std::string message);
    void close(Sockets::iterator at, std::string reason);

    std::map<Number, ScreenAnswer> answers_;
    Sockets sockets_;
    std::vector<Call> calls_;
};

} // namespace celeritas::detail
