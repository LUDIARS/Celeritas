// Domain: session
// サービス 1 つにつき 1 つ置く、通信の入口。待ち受けと接続の両方を持つ。
//
//   - 同じ PC の相手とは管 (両端が選べば共有メモリ)、別の PC の相手とは TLS の上の WebSocket
//   でつなぐ。呼ぶ側は選ばない
//   - 1 本の接続を両端が使う。つないだ側に関係なく、どちらからも要求と push を出せる
//   -
//   相手への最初の要求でつなぎ、切れたら次の要求でつなぎ直す。相手からつながっていれば、それを使う
//
// Thread-safety: thread-safe。検証器とハンドラは働き手の複数の糸 (RunsOn::IoThread の操作では I/O
// の糸) から、 PeerCheck・PushSource・Events は I/O の糸 (Events の lost は時計の糸からも)、log
// はどの糸からも呼ばれる。 これらの中から stop() と、待つ call() を呼ばない。
#pragma once

#include <celeritas/identity.hpp>
#include <celeritas/limits.hpp>
#include <celeritas/operation.hpp>
#include <celeritas/outgoing.hpp>

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

namespace celeritas {

/** 始められなかった理由。 */
enum class SetupError : std::uint8_t {
    None,
    Service,    // 自分のサービスの code が空か、使えない文字を含む
    PeerCheck,  // PeerCheck が空
    Identity,   // 証明書か秘密鍵を読めない、対でない
    Limits,     // 上限や時間が範囲の外
    Operations, // 操作の番号かハンドラが無い、重なっている
    Verifier,   // 操作があるのに、資格の検証器が無い
    Local,      // 同じ PC の待ち受けを始められない (同じ名前が使用中など)
    Remote,     // 別の PC からの待ち受けを始められない
};
[[nodiscard]] std::string_view to_string(SetupError error);

/** 相手の居場所。まず同じ PC を探し、居なければ url へつなぐ。 */
struct PeerAddress {
    std::string service{};    // 相手の code。PeerCheck がほかの code を返した相手へは送らない
    std::string local_name{}; // 同じ PC での名前。空なら service と同じ
    std::string url{};        // wss://host[:port][/path]。空なら別の PC へはつながない
    bool local = true;        // false なら、同じ PC を探さない
};

struct RemoteListener {
    std::string address{};  // 待ち受ける IP
    std::uint16_t port = 0; // 0 なら空いている port
};

struct NodeOptions {
    std::string service{}; // 自分の code。英数字と - _ . の 64 文字まで
    Identity identity{};
    PeerCheck peer_check{};
    Verifier verify{};
    std::vector<Operation> operations{};
    bool local = true;        // 同じ PC からの接続を受ける
    std::string local_name{}; // 空なら service と同じ
    std::optional<RemoteListener> remote{};
    ConnectionLimits connection{};
    LocalTuning tuning{};
    std::size_t max_connections = 256; // 受けた接続
    std::size_t max_handshakes = 32;   // 受けた接続のうち、相手を確かめる途中のもの
    std::size_t max_unanswered = 64;   // 1 接続の、まだ答えていない要求。超えたら busy
    std::size_t max_pending = 1024;    // 1 接続の、続きを送っている要求。超えたら busy
    std::size_t max_calls = 4096;      // 1 つの相手への、終わっていない自分の要求
    std::chrono::milliseconds connect_timeout{5000}; // 別の PC の名前を引き、TCP をつなぎ終えるまで
    /** stop が、相手と goaway を返し合い、両方向の応答と push が終わるのを待つ上限。過ぎたら切る。0
     * なら待たずに切る。1 分まで。 */
    std::chrono::milliseconds stop_drain{1000};
    std::size_t workers = 4;                       // 検証とハンドラの糸
    std::function<void(const std::string&)> log{}; // 資格と params は渡さない
};

/** 相手 1 つへの口。写しは同じ相手を指す。Node より長く持ってよい (要求は not_sent になる)。 */
class Peer {
public:
    struct State;
    explicit Peer(std::shared_ptr<State> state);

    /** 要求の控え。forget に使う。 */
    using Ticket = std::uint64_t;

    /** 要求を出す。wait は応答までの上限で、つなぐ時間を含む (pending の後の push
     * は待ち続ける)。結果は Events だけで返す。
     *
     * replaces は、同じチェーンの前の要求。この要求が応答を受けたら、続きの届け先はこちらへ移る。
     * 前の要求の Events は、その後は呼ばれない。 */
    Ticket send(Outgoing request, std::chrono::milliseconds wait, Events events,
                std::vector<Ticket> replaces = {}) const;
    /** その要求を待つのをやめる。Settled でなければ、Events は、呼ばれている最中のものを除いて、
     * もう呼ばれない。 */
    Forgotten forget(Ticket ticket) const;
    /** 一度だけ答える操作を呼んで待つ。accept が false
     * を返した応答は契約に合わないものとして、接続を切る。 */
    Answer call(Outgoing request, std::chrono::milliseconds wait,
                std::function<bool(const portus::Json& body)> accept = {}) const;

    /** 今つながっている経路。つながっていなければ空。 */
    [[nodiscard]] std::optional<Route> route() const;

private:
    std::shared_ptr<State> state_;
};

class Node {
    struct Impl;

public:
    struct Started {
        std::unique_ptr<Node> node{}; // 失敗なら空
        SetupError error = SetupError::None;
        std::string detail{}; // 表示用
    };
    [[nodiscard]] static Started start(NodeOptions options);
    /** start だけが使う。Impl は外から作れない。 */
    explicit Node(std::unique_ptr<Impl> impl);
    ~Node();
    Node(const Node&) = delete;
    Node& operator=(const Node&) = delete;

    /** 相手への口。同じ service には同じものを返す。後から渡した居場所が新しい接続から効く。service
     * だけなら居場所を変えない。 */
    [[nodiscard]] Peer peer(const PeerAddress& address);
    /** RemoteListener の、実際の port。待ち受けていなければ 0。 */
    [[nodiscard]] std::uint16_t remote_port() const;
    /** 張ってある接続の相手を PeerCheck で見直し、認めないものを切る。鍵の失効の後に呼ぶ。 */
    void recheck_peers();
    /** 待ち受けをやめ、受けた要求に答え終えて接続を畳み (stop_drain まで)、動いているハンドラが戻る
     * のを待つ。戻ると、待ち受けていた名前と port が空く。重ねて呼んでよい。
     *
     * Windows では、張った接続が残る間、同じ名前で次の Node を始められない
     * (名前付きパイプの決まり)。 続きを待つチェーンは、stop_drain の後に、次の Node で続く。 */
    void stop();

private:
    std::unique_ptr<Impl> impl_;
};

} // namespace celeritas
