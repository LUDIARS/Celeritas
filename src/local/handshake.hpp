// Domain: local-route
// 管の上で行う、相手の確かめ (内部)。TLS 1.3 の相互認証をそのまま使い、入出力は持たない。
//
// 使うのは確かめが済むまでで、その後の中身は共有メモリを通る。共有メモリの在りかは、確かめた相手にだけ読めるよう、
// この TLS の中で渡す。間に入って中継する者には、管に流れる物が見えても、共有メモリは開けない。
//
// Thread-safety: not thread-safe
#pragma once

#include "../link/link.hpp"

#include <portus/tcp_conn.hpp>
#include <portus/tls_mutual.hpp>

#include <memory>
#include <optional>
#include <string>
#include <string_view>

struct ssl_st;

namespace celeritas::detail {

class Handshake {
public:
    explicit Handshake(std::shared_ptr<const portus::TlsMutualContext> context);

    enum class State : std::uint8_t { Going, Done, Failed };
    /** 届いた分を渡して進める。出た物は take_output で取り出して送る (failed
     * でも、断りの知らせが入ることがある)。 */
    State advance(std::string_view received);
    [[nodiscard]] std::string take_output();
    /** done の後に、短い中身を 1 つずつやり取りする。 */
    [[nodiscard]] bool seal(std::string_view plain);
    [[nodiscard]] std::optional<std::string> open();
    /** TLS レコードの後ろに残った未読バイトを取り出す (IPC 経路切替時の取りこぼし防止)。 */
    [[nodiscard]] std::string take_leftover();

    [[nodiscard]] std::string test_connection_id() const;

    [[nodiscard]] const portus::TlsPeer& peer() const { return *peer_; }

private:
    struct Free {
        void operator()(ssl_st* ssl) const noexcept;
    };
    const std::shared_ptr<const portus::TlsMutualContext> context_;
    const std::unique_ptr<portus::TlsPeer> peer_; // 検証の関数が書き込む。場所を動かさない
    std::unique_ptr<ssl_st, Free> ssl_;
    State state_ = State::Going;
};

} // namespace celeritas::detail
