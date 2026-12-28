// Domain: session
// 要求を出す側の値。接続の仕組みは要求を出し直さない。再送と ReadChain の判断は呼び出し側
// (操作の状態契約) が持つ。
//
// 一つの要求について、Events は次のどれかの順で呼ばれ、finished / error / lost
// の後は何も呼ばれない。
//   response(finished) | error | lost | response(pending) → push(pending)* → push(finished) か lost
// leaving だけは終わりではなく、response(pending) の後に、多くて一度呼ばれる。
#pragma once

#include <portus/json.hpp>

#include <cstdint>
#include <functional>
#include <optional>
#include <string>
#include <string_view>

namespace celeritas {

struct Outgoing {
    std::uint16_t operation = 0;
    std::uint16_t contract_version = 0;
    std::string service_auth{}; // 秘匿値。ログに出さない
    std::string subject_auth{}; // 秘匿値。ログに出さない。空なら利用者のいない要求
    std::string params{};       // CBOR の map (portus::cbor_encode の結果)
};

/** 応答か push を読んだ呼び出し側の判断。 */
enum class Next : std::uint8_t {
    Finished, // 終わり
    Pending,  // chainState が pending。続きの push を待つ
    Broken,   // 契約の形に合わない。接続を切る (この要求の lost も呼ばれる)
};

/** error フレームの中身。 */
struct Refused {
    std::uint16_t code = 0;
    bool retryable = false;
    std::string message{};      // 人が読む説明。処理の分岐に使わない
    portus::Json diagnostics{}; // 配列
};

enum class Lost : std::uint8_t {
    NotSent,     // 送っていない。相手には届いていない
    NoAnswer,    // 送ったが応答が無い。届いたかどうかは分からない
    Interrupted, // pending の応答の後に接続が切れた。続きは ReadChain で受け取り直す
};
[[nodiscard]] std::string_view to_string(Lost lost);

/** 待つのをやめたときに、要求がどこまで進んでいたか。 */
enum class Forgotten {
    NeverLeft,   // まだ送っていなかった。この後も送らない
    MayHaveLeft, // 送ってある。相手に届いたかもしれない
    Settled // もう終わっている。結果は Events が受け取る (別の糸で、これから呼ばれることもある)
};

/** 接続の I/O の糸か、時計の糸から呼ばれる。中で待たない。 */
struct Events {
    std::function<Next(const portus::Json& body)> response{};
    std::function<void(const Refused& refused)> error{};
    /** 空なら、pending と答えた後の push を読まずに捨てる。 */
    std::function<Next(const portus::Json& body)> push{};
    /** reason は表示用。 */
    std::function<void(Lost lost, const std::string& reason)> lost{};
    /**
     * 続きを待っている接続を、両端が畳み始めた。続きはこの接続でも届くが、長く続くものは、新しい要求
     * (ReadChain) の replaces にこの要求を入れて、新しい接続へ移す。移さなくてもよい。
     */
    std::function<void()> leaving{};
};

struct Answer {
    std::optional<portus::Json> body{}; // 成功の応答
    std::optional<Refused> refused{};   // error フレーム
    Lost lost = Lost::NotSent;          // 上の二つが空のとき
    std::string reason{};               // 上の二つが空のとき。表示用
};

} // namespace celeritas
