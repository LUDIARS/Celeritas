// Domain: chain
// ChainService の中身 (内部)。受付台帳 (ChainHost) に、錠、時計、送り出し、保存の順を足す。
// サービスから来た要求は Reply へ、画面から来た要求は ScreenDesk
// へ答える。それより奥は同じ道を通る。 Thread-safety: thread-safe。mutex_ が ticker_
// のほかの全部を守る
#pragma once

#include "screen_desk.hpp"
#include "ticker.hpp"

#include <celeritas/chain_service.hpp>

#include <deque>
#include <map>
#include <mutex>
#include <set>

namespace celeritas::detail {

class ServiceCore : public std::enable_shared_from_this<ServiceCore> {
public:
    using Key = portus::ChainKey;
    using Act = std::function<void(portus::ChainTree& tree, std::int64_t now_ms)>;

    explicit ServiceCore(ChainServiceOptions options);
    ServiceCore(const ServiceCore&) = delete;
    ServiceCore& operator=(const ServiceCore&) = delete;

    void run();
    void stop();
    [[nodiscard]] bool has_store() const { return static_cast<bool>(options_.save); }

    //---- サービスからの要求 (働き手の糸か I/O の糸)

    void enter(const ChainEntrance& entrance, const Request& request, const Reply& reply);
    void read(const Request& request, const Reply& reply);
    void cancel(const Request& request, const Reply& reply);

    //---- 画面からの要求 (サービスの HTTP の口の糸)

    void open_to_screens(std::shared_ptr<const ChainEntrance> entrance);
    void start_from_screen(std::uint16_t operation, std::string_view body, std::string subject,
                           ScreenAnswer answer);
    void read_from_screen(const portus::ChainParsed<portus::ReadChainRequest>& request,
                          std::string subject, ScreenAnswer answer);
    void cancel_from_screen(const portus::ChainParsed<portus::CancelChainRequest>& request,
                            std::string subject, ScreenAnswer answer);
    std::uint64_t connect_screen(std::string subject, ScreenSink sink);
    bool receive(std::uint64_t number, std::string_view text);
    void leave(std::uint64_t number);

    //---- 木と失効

    bool advance(const Key& key, const Act& act);
    /** 保存した記録から戻す。偽なら記録が使えない。 */
    bool restore(const portus::ChainRecord& record, const portus::ChainOperation& declaration,
                 portus::ChainRestore how);
    /** 途中だったチェーンの木を build で作り直して続ける。偽なら何も残らない。 */
    bool rebuild(const portus::ChainRecord& record, const portus::ChainOperation& declaration,
                 const Act& build);
    std::optional<portus::ChainContext> child_context(const Key& key, const std::string& unit);
    /** 利用者の仕事が残っているか。残っている間は、失効を見張ってもらう。 */
    bool has_work_for(const std::string& subject);
    void revoke_subject(const std::string& subject);
    void revoke_all_subjects();

private:
    /** 要求 1 つの送り先。ChainDestination::connection
     * には、接続の番号ではなくこの要求だけの番号を使う (送信待ちと切断を、要求ごとに扱うため)。 */
    struct Slot {
        Slot(Reply given, std::string who, Key of)
            : reply(std::move(given)), subject(std::move(who)), chain(std::move(of)) {}
        Reply reply;
        std::string subject;
        Key chain;
        std::deque<Push> queue;
        bool closing = false; // queue を送り終えたら、source が壊れて表から消える
        bool revoked = false; // 失効を知った。この後に積むのは、終わりの知らせだけ
    };
    using Output = portus::ChainHostOutput;
    using Lock = std::unique_lock<std::mutex>;

    portus::ChainHostOptions host_options();
    void finish();
    [[nodiscard]] std::int64_t now() const { return options_.now_ms(); }
    void log(const std::string& message) const noexcept;
    void poke() const;

    // ここから admit まで、錠の中で呼ぶ
    bool still_valid(const std::string& subject);
    void discard(const std::string& subject);
    std::uint64_t open_slot(const Reply& reply, const Request& request, Key chain);
    void close_slot(std::uint64_t number);
    void settle(Output& out);
    void deliver(portus::ChainOutgoing& frame, bool ends);
    void hand_off(std::uint64_t number);
    void replace_ending(const Key& chain);
    void finish_sending(const portus::ChainDestination& to);
    void note_stops(const Key& key);
    void after_saving(const Key& key, std::function<void()> answer);
    void read_for_screen(const portus::ChainPeer& peer, const portus::ReadChainRequest& request,
                         const portus::ChainDestination& to, Output& out);
    void cancel_for_screen(const portus::ChainPeer& peer, const portus::CancelChainRequest& request,
                           const portus::ChainDestination& to, Output& out);
    void receive_from(std::uint64_t number, const portus::ChainScreenMessage& message, Output& out);

    void check_screens(Output& out);

    /** 錠の外。check を呼ぶ。例外で終わったら failed。 */
    struct Checked {
        bool failed = false;
        std::optional<Refusal> refused;
    };
    [[nodiscard]] Checked check(const ChainEntrance& entrance, const Request& request) const;
    portus::ChainAdmission admit(const ChainEntrance& entrance, const Request& request,
                                 const portus::ChainContext& context,
                                 const portus::ChainDestination& from, Output& out);
    void begin(const ChainEntrance& entrance, const Request& request,
               const portus::ChainContext& context);
    void abandon(const Key& key);
    /** 画面の HTTPS の要求 1 つを、錠の中で act に渡す。 */
    void ask_from_screen(
        ScreenAnswer answer,
        const std::function<void(const portus::ChainDestination& to, Output& out)>& act);

    void after_screens();

    PushSource source(std::uint64_t number);
    std::optional<Push> next_push(std::uint64_t number);
    void drop_later(std::uint64_t number) noexcept;

    // ticker の糸
    std::optional<std::int64_t> step() noexcept;
    std::optional<std::int64_t> work();
    std::vector<std::uint64_t> take_dropped();
    template <std::invocable Call>
    void tell(const char* name, Call call) const noexcept;
    void answer_screens(Lock& lock);
    void write_due(Lock& lock);
    bool write(const Key& key, Lock& lock);

    ChainServiceOptions options_;
    std::function<bool(const std::string&)> subject_valid_; // 呼び出し側のもの
    std::mutex mutex_;
    portus::ChainHost host_;
    ScreenDesk desk_;
    std::map<std::uint16_t, std::shared_ptr<const ChainEntrance>> for_screens_;
    std::map<std::uint64_t, Slot> slots_;
    /** 終わりの続きを送り切っていない送り先 (closing)。台帳は、もう覚えていない。 */
    std::map<Key, std::uint64_t> endings_;
    std::uint64_t last_number_ = 0;
    std::optional<std::int64_t> screens_due_; // 画面の利用者を次に確かめる時刻。居なければ空
    bool stopped_ = false;
    std::map<Key, std::vector<std::string>> stops_;
    std::map<Key, std::int64_t> saves_; // 書く時刻
    std::set<Key> writing_;
    std::map<Key, std::vector<std::function<void()>>> held_; // 保存を待つ答え (CancelChain)
    std::vector<Key> forgets_;
    std::vector<std::uint64_t> unblocked_; // 送信待ちを捨てたので、また積んでよい

    std::mutex dropped_mutex_; // Source はどの錠の下でも壊れうるので、別に持つ
    std::vector<std::uint64_t> dropped_;

    std::once_flag stop_once_;
    std::unique_ptr<Ticker> ticker_;
};

} // namespace celeritas::detail
