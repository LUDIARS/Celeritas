// Domain: chain
// 呼ぶ側のチェーンを Peer に載せる (AIFormat protocol/stateful-process-chain.md)。
// 応答と push を重ねて今の姿を持ち、切断・無応答・期限の後は ReadChain で確かめ直す。封筒の決まりは
// Portus の ChainCall が持つ。
//
// 要求を出し直すのは、次の二つだけ。同じ chain と call を使うので、二度実行されない。
//   - 相手へ送っていないと分かっているとき
//   - ReadChain に CHAIN_NOT_FOUND が返り、操作が durable で、出してから retainMs
//   を過ぎていないとき
//
// Thread-safety: thread-safe。ChainEvents は、一つのチェーンについて重ならずに、接続の I/O
// の糸か、ここの糸から呼ばれる。 その中から start・cancel・forget は呼んでよいが、stop は呼ばない
// (終わらなくなる)。
#pragma once

#include <celeritas/node.hpp>
#include <portus/chain_call.hpp>

#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <string_view>

namespace celeritas {

/** 要求ごとの資格。秘匿値。ログに出さない。 */
struct ChainCredentials {
    std::string service_auth{};
    std::string subject_auth{}; // 空なら利用者のいない要求
};

struct ChainRequest {
    std::uint16_t operation = 0;
    std::uint16_t contract_version = 1;
    portus::Json params{}; // ctx を除いた map
    portus::ChainContext context{};
    portus::ChainCallTiming timing{}; // 相手の操作の宣言
    bool durable = false;             // 相手の操作の宣言
    std::int64_t retain_ms = 3600000; // 相手の操作の宣言
    /** 要求を送るたびに呼ぶ (ReadChain と CancelChain でも)。空の service_auth
     * を返すと、その回は送らず、間を置いてやり直す。 */
    std::function<ChainCredentials(std::uint16_t operation)> credentials{};
};

/** チェーンを待ち終えた理由。 */
enum class ChainEnd : std::uint8_t {
    Finished, // 根が終端になった。ChainCall::state を見る
    Refused,  // 相手が受け付けなかった。副作用は無い
    NotSent,  // 相手へ届けられなかった。副作用は無い
    Unknown,  // 結果が分からない。副作用のある操作なら、対象を確かめる
};
std::string_view to_string(ChainEnd end);

struct ChainEvents {
    /** 新しい行が入った。終わりの封筒でも、ended の前に呼ぶ。call は重ねた今の姿、envelope
     * は今届いたもの。 */
    std::function<void(const portus::ChainCall& call, const portus::ChainEnvelope& envelope)>
        advanced{};
    /** ちょうど一度だけ、最後に呼ぶ。refused には、相手が error で断ったときの中身が入る。 */
    std::function<void(const portus::ChainCall& call, ChainEnd end,
                       const std::optional<Refused>& refused)>
        ended{};
    /** CancelChain への答え。断られたら reply が空で、refused に中身が入る。止まったことは ended
     * で確かめる。 */
    std::function<void(const std::optional<portus::CancelChainReply>& reply,
                       const std::optional<Refused>& refused)>
        cancel_answered{};
};

struct ChainClientOptions {
    std::int64_t first_retry_ms = 500; // 失敗の後にやり直すまで。続けて失敗すると倍にする
    std::int64_t longest_retry_ms = 30000;
    std::int64_t give_up_ms =
        60000; // 完了の期限に通信の分を足した時刻から、これを過ぎても分からなければ unknown にする
    std::function<std::int64_t()> now_ms{}; // UNIX エポックのミリ秒。空なら OS の時計
};

class ChainClient {
public:
    explicit ChainClient(Peer peer, ChainClientOptions options = {});
    ~ChainClient();
    ChainClient(const ChainClient&) = delete;
    ChainClient& operator=(const ChainClient&) = delete;

    using Id = std::uint64_t;
    Id start(ChainRequest request, ChainEvents events);
    /** 取消を頼む。届くか、チェーンが終わるまで送り直す。reason は Name の形
     * (小文字の英数字とハイフン)。 */
    void cancel(Id id, const std::string& reason);
    /** 待つのをやめる。相手の仕事は止めない。ChainEvents
     * は、呼ばれている最中のものを除いて、もう呼ばれない。 */
    void forget(Id id);
    /** 待つのをすべてやめて、糸を止める。ended は呼ばない。重ねて呼んでよい。 */
    void stop();

private:
    struct Core;
    std::shared_ptr<Core> core_;
};

} // namespace celeritas
