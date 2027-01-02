// Domain: session
// 要求を受ける側の口。1 つの要求を次の順に見て、最初に当たった理由だけを返す。資格が通るまで params
// を CBOR として読まない。
//   配置 → 操作 → 契約の版 → serviceAuth の有無 → 混雑 → 資格の検証 (要求ごと) → CBOR → ハンドラ
//
// ハンドラは Reply を受け取り、後から、どの糸からでも答えられる。
//   - finish / refuse: 一つだけ返して終わり
//   - pending: 「続きがある」と答え、終わるまで push を送る。続きは PushSource から取り出す
// 送る速さに合わせて取り出すので、相手が読むのを待つ間に起きた変化は、次の取り出しで一つにまとめられる。
// 一つも答えずに Reply が無くなったら、その契約の unavailable を返す。
// 切断後もサービス仕事と実行確定済みの仕事は継続する。未確定の本人付き要求は止める。
#pragma once

#include <celeritas/identity.hpp>
#include <portus/json.hpp>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <vector>

namespace celeritas {

// Execute and each Write are independent authorization decisions.
enum class SubjectUse { Execute, Produce, Queue, WriteResponse, WritePush };
using Authorize = std::function<bool(SubjectUse)>;

/** 検証した呼び出し元。 */
struct Caller {
    std::string service{};                // サービスの code
    std::optional<std::string> subject{}; // 利用者の ID。利用者のいない要求では空
    // Mandatory for a subject. Nonblocking linearizable decision against the
    // current local grant, original deadline and revocation state. No Ct reentry.
    Authorize authorize{};
    // Upper bound derived from the original proof, never extended by refresh.
    std::chrono::steady_clock::time_point authorized_until{};
};

namespace detail { class Link; }

/** Receiver-local connection generation. References can outlive the wire. */
class ConnectionState {
public:
    [[nodiscard]] bool open() const noexcept { return open_.load(); }
private:
    friend class detail::Link;
    std::atomic_bool open_{true};
};

struct Credentials {
    std::uint16_t operation = 0;
    std::uint16_t contract_version = 0;
    Route route = Route::Local;
    std::string connected_service{}; // 接続の相手 (TLS で確かめたもの)
    std::string connected_key{};     // その公開鍵の SHA-256。資格が接続の鍵に結び付いているかを見る
    std::string service_auth{};      // 秘匿値。ログに出さない
    std::string subject_auth{};      // 秘匿値。ログに出さない。空なら利用者のいない要求
    // Server-local identity of this inbound connection, never sent on the wire.
    std::weak_ptr<const ConnectionState> connection{};
    [[nodiscard]] bool connection_open() const noexcept {
        const auto state = connection.lock();
        return state && state->open();
    }
};

/**
 * 要求ごとに呼ぶ。検証できない・確かめられないなら空。例外も「検証できない」と扱う。
 * 接続の相手と違うサービスを返したもの、subject_auth の有無と subject
 * の有無が食い違うものは、接続部が拒む。
 */
using Verifier = std::function<std::optional<Caller>(const Credentials& credentials)>;

struct Request {
    Caller caller{};
    std::uint16_t operation = 0;
    std::uint16_t contract_version = 0;
    portus::Json params{};                               // map
    std::chrono::steady_clock::time_point received_at{}; // 規定時間 (waitMs) の起点
};

/** error フレームの中身。 */
struct Refusal {
    std::uint16_t code = 0;
    bool retryable = false;
    std::string message{};     // 人が読む説明。1024 bytes までに切り詰める
    std::string diagnostics{}; // CBOR の配列。空なら空の配列
};

/** pending の続き 1 つ。 */
struct Push {
    std::string body{}; // CBOR の map (portus::cbor_encode の結果)
    bool last = false;  // chainState が pending でない封筒。この後は何も送らない
};
/**
 * 今送る続きを返す。無ければ空。待たない。送る直前の認可の確かめもここで行い、送ってはいけないなら空を返す。
 * 接続の I/O の糸から呼ばれる。
 */
using PushSource = std::function<std::optional<Push>()>;

/** 一つの要求への答え。写しは同じ要求を指す。答えは最初の一つだけが有効で、後のものは false
 * を返す。 */
// Thread-safety: thread-safe
class Reply {
public:
    struct State;
    explicit Reply(std::shared_ptr<State> state) : state_(std::move(state)) {}

    /** 応答を返して終わる。body は CBOR の map。 */
    bool finish(std::string body) const;
    /** エラーを返して終わる。 */
    bool refuse(Refusal refusal) const;
    /** chainState が pending の応答を返し、続きを source から送る。応答の後に、一度は source
     * を呼ぶ。 */
    bool pending(std::string body, PushSource source) const;
    /** source に続きができた。どの糸から何度呼んでもよい。 */
    void wake() const;
    /** 届け先がほかの要求へ移ったので、続きを送るのをやめる。始めた続きは送り切ってあり、まだ
     * 始めていない続きは送らない。移った先への答えは、これが戻ってから出す。 */
    void release() const;
    /** まだ、この要求の相手へ何かを送れるか。false になったら戻らない。 */
    [[nodiscard]] bool open() const;

private:
    std::shared_ptr<State> state_;
};

/** 接続部がその契約の代わりに返すエラーの番号 (AIFormat protocol/README.md「番号の割り当て」)。 */
struct ContractErrors {
    std::uint16_t version_unsupported = 0;
    std::uint16_t unauthenticated = 0;
    std::uint16_t busy = 0;
    std::uint16_t unavailable = 0;
};

/** ハンドラと、その要求の資格の検証を動かす場所。 */
enum class RunsOn : std::uint8_t {
    Worker,   // 働き手の糸。待ってよい
    IoThread, // 接続の I/O の糸。糸の受け渡しが無いぶん速い。待つと、ほかの接続も止まる
};

struct Operation {
    std::uint16_t number = 0;
    std::vector<std::uint16_t> contract_versions{}; // 受ける版
    ContractErrors errors{};
    /** 例外で終わったら unavailable を返す (retryable は立てない)。 */
    std::function<void(Request&& request, Reply reply)> handle{};
    RunsOn runs_on = RunsOn::Worker;
    bool requires_subject = false; // do not admit even verified service-only requests
};

} // namespace celeritas
