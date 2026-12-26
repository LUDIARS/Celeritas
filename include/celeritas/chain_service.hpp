// Domain: chain
// 呼ばれた側のチェーンを Node に載せる (AIFormat protocol/stateful-process-chain.md)。
// 木と受付台帳の決まりは Portus の ChainHost
// が持つ。ここは、時計・排他・送り出し・保存の順だけを受け持つ。
//
// 使い方
//   1. ChainEntrance に操作の宣言と、権限と params の確かめ、始め方を書く
//   2. operations() の結果を NodeOptions::operations に足す (ReadChain と CancelChain も入る)
//   3. begin が呼ばれたら、advance で根を始めて単位を足す。作業が進むたびに advance を呼ぶ
//   4. 画面からも始められる操作は open_to を Both (画面だけなら Screens) にし、サービスの HTTP
//   の口から
//      start_from_screen などを呼ぶ。同じ台帳に入り、check・begin・advance はそのまま使える
//   規定時間での pending、push、期限、保持、ReadChain、CancelChain は、ここが行う
//
// Thread-safety: thread-safe。
//   - check と begin は働き手の糸 (runs_on が IoThread なら接続の I/O の糸) から呼ばれる
//   - stop・save・forget と、画面への answer と sink は、ここの糸 1
//   本から順に呼ばれる。長く待つと、期限と push が遅れる
//   - 止めるときだけは、save と画面への answer を、stop を呼んだ糸から呼ぶ
//   - ChainHostOptions::subject_valid と、advance と rebuild に渡した関数は、錠を持ったまま
//     呼ばれる。その中からこの部品を呼ばない
#pragma once

#include <celeritas/chain_screen.hpp>
#include <celeritas/node.hpp>
#include <portus/chain_host.hpp>

#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <vector>

namespace celeritas {

/** 操作を始めてよい相手。 */
enum class OpenTo : std::uint8_t { Services, Screens, Both };

/** チェーンの操作 1 つ。 */
struct ChainEntrance {
    portus::ChainOperation declaration{};    // API の定義に書いた宣言
    ContractErrors errors{};                 // その契約の番号
    std::vector<std::string> not_compared{}; // 同じ要求かを比べないときの、ctx のほかの key
                                             // (契約が外に置いた waitMs など)
    /** 権限と params を確かめる。断るなら error の中身。ctx
     * の形はもう確かめてある。空なら何も断らない。 */
    // 例外で終わったら、まだ何も始めていないので「やり直してよい」unavailable で断る。
    std::function<std::optional<Refusal>(const Request& request)> check{};
    /** 新しく受け付けた。例外で終わったら、根を failed (interrupted) にする。 */
    std::function<void(const portus::ChainKey& key, const Request& request)> begin{};
    /** check と begin を動かす場所。どちらも待たないなら IoThread が速い。 */
    RunsOn runs_on = RunsOn::Worker;
    /** 画面から来た要求は、request.caller.service が kScreenService になる。check
     * で権限を見分ける。 */
    OpenTo open_to = OpenTo::Services;
    std::vector<ScreenError> screen_errors{}; // check が返す契約の error の、画面での形
};

struct ChainServiceOptions {
    portus::ChainHostOptions host{}; // max_body_bytes は max_frame_length と JSON の上限から決める
    std::size_t max_frame_length =
        ConnectionLimits{}.max_frame_length; // NodeOptions::connection と同じ値
    /** 止めるべき単位。止まったら advance で confirm_cancelled
     * を呼ぶ。空なら、作業が終わるのを待つ。 */
    std::function<void(const portus::ChainKey& key, std::span<const std::string> units)> stop{};
    /** durable なチェーンの記録を書く。書けなければ false (1 秒後にやり直す)。durable
     * の操作があるなら必須。 */
    std::function<bool(const portus::ChainRecord& record)> save{};
    /** 保存した記録が要らなくなった。 */
    std::function<void(const portus::ChainKey& key)> forget{};
    std::function<void(const std::string&)> log{}; // 資格と params は渡さない
    /** つながっている画面の利用者を、host.subject_valid で確かめ直す間隔。何も流れない WebSocket
     * も、証明が切れたら切る。 */
    std::int64_t screen_check_ms = 30000;
    std::function<std::int64_t()> now_ms{}; // UNIX エポックのミリ秒。空なら OS の時計
};

class ChainService {
public:
    explicit ChainService(ChainServiceOptions options);
    ~ChainService();
    ChainService(const ChainService&) = delete;
    ChainService& operator=(const ChainService&) = delete;

    /**
     * Node に渡す操作。ReadChain と CancelChain を足して返すので、一つの Node には一度だけ使う。
     * 宣言が足りない操作 (begin が無い、durable なのに save が無い) は handle
     * を空にするので、Node::start が operations で断る。
     */
    [[nodiscard]] std::vector<Operation> operations(std::vector<ChainEntrance> entrances);

    //---- 画面 (chain_screen.hpp)。Origin と CSRF と利用者は、呼ぶ前に確かめる。subject
    // は確かめた利用者で、
    //     いない画面では空。answer
    //     は、呼んだ糸からその場で呼ばれることも、ここの糸から後で呼ばれることもある

    /** チェーンの操作の POST。path から決めた操作の番号と、本文を渡す。check と begin
     * は呼んだ糸で動く (runs_on は使わない)。 */
    void start_from_screen(std::uint16_t operation, std::string_view body, std::string subject,
                           ScreenAnswer answer);
    /** GET /api/chains/{chain}/{call}?afterSeq=N。query は ? より後の、復号していない文字列。 */
    void read_from_screen(std::string_view chain, std::string_view call, std::string_view query,
                          std::string subject, ScreenAnswer answer);
    /** POST /api/chains/{chain}/{call}/cancel。 */
    void cancel_from_screen(std::string_view chain, std::string_view call, std::string_view body,
                            std::string subject, ScreenAnswer answer);
    /** 画面の WebSocket がつながった。利用者が失効したら、sink.close を呼ぶ。 */
    [[nodiscard]] ScreenConnection connect_screen(std::string subject, ScreenSink sink);

    /**
     * 起動時に、Node を始める前に呼ぶ。偽なら記録が使えない。
     * 途中だったチェーンは interrupted で終える。how が resume
     * なら、続けられるものは動いたまま戻る。 続いたかは advance で木の finished()
     * を見て分かる。begin は呼ばれないので、残りは advance で進めて終える。続けられない場合は
     * portus::ChainHost::restore にある。
     */
    [[nodiscard]] bool restore(const portus::ChainRecord& record,
                               const portus::ChainOperation& declaration,
                               portus::ChainRestore how = portus::ChainRestore::interrupt);
    /**
     * 途中だったチェーンの木を、サービスの記録から作り直して続ける。restore と同じ頃に呼ぶ。
     * 後から単位を足す仕事と、必須でない単位がある仕事は、resume では続かないので、こちらを使う。
     *
     * build は、根が accepted だけの木を、止まる前と同じ順に組み立てる。
     * 止まっている間に終わっていれば、終わりまで進めてよい。begin は呼ばれない。残りは advance で。
     *
     * 偽なら何も残っていないので、restore で終える。続かない場合は portus::ChainHost にある。
     */
    [[nodiscard]] bool rebuild(
        const portus::ChainRecord& record, const portus::ChainOperation& declaration,
        const std::function<void(portus::ChainTree& tree, std::int64_t now_ms)>& build);

    /** 木を進め、送れるものを送る。知らない key と stop の後は、act を呼ばずに false。 */
    bool advance(const portus::ChainKey& key,
                 const std::function<void(portus::ChainTree& tree, std::int64_t now_ms)>& act);
    using Advance = std::function<bool(
        const portus::ChainKey& key,
        const std::function<void(portus::ChainTree& tree, std::int64_t now_ms)>& act)>;
    /** この部品より長く持ってよい advance。この部品が無くなった後は false を返す。 */
    [[nodiscard]] Advance advancer() const;
    /** ほかのサービスを呼ぶ単位 (req を付けて足したもの) に渡す ctx。 */
    [[nodiscard]] std::optional<portus::ChainContext> child_context(const portus::ChainKey& key,
                                                                    const std::string& unit) const;

    /**
     * その利用者の、終わっていないか、まだ送り終えていないチェーンがあるか。
     * 偽なら、失効を見張らなくてよい (portus::ServiceSessionOptions::subject_busy に渡す)。
     */
    [[nodiscard]] bool has_work_for(const std::string& subject) const;
    /** 利用者の証明が失効した。 */
    void revoke_subject(const std::string& subject);
    /** Cernere とのセッションが切れた。 */
    void revoke_all_subjects();

    /**
     * まだ書いていない記録を save に渡し終えてから止まる。stop の前に advance が真を返した変化は、
     * どれも一度は save に渡る。save が false を返したら、やり直さずに log に残す。
     * この後は期限も push も進まない。Node を止めた後に呼ぶ。重ねて呼んでよい。
     * save が使う台帳は、この後で閉じる。呼ばずに片付けると、デストラクタが同じことをする。
     */
    void stop();

private:
    std::shared_ptr<detail::ServiceCore> core_;
};

} // namespace celeritas
