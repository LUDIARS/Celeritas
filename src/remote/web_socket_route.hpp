// Domain: remote-route
// 別の PC との経路 1 本 (内部)。相互認証の TLS 1.3 の上の WebSocket (RFC 6455)。
//   フレーム 1 つを binary のメッセージ 1 つで送る。拡張 (圧縮)
//   は使わない。サブプロトコルで版を合わせる
//
// Thread-safety: ByteRoute と同じ。start の前 (handshake) は、ループの糸だけが触る
#pragma once

#include "../link/route.hpp"

#include <portus/event_loop.hpp>
#include <portus/service_frame.hpp>
#include <portus/tcp_conn.hpp>
#include <portus/ws.hpp>

#include <atomic>
#include <cstddef>
#include <functional>
#include <memory>
#include <string>
#include <string_view>

namespace celeritas::detail {

inline constexpr std::string_view kSubprotocol = portus::kServiceSubprotocol;

class WebSocketRoute final : public ByteRoute, public std::enable_shared_from_this<WebSocketRoute> {
public:
    /** reason が空なら成功。相手は conn.tls_peer() にある。 */
    using Shaken = std::function<void(const std::string& reason)>;

    WebSocketRoute(portus::EventLoop& loop, std::shared_ptr<portus::TcpConn> conn, bool dialer,
                   std::size_t max_frame, std::size_t max_buffered);

    /** TLS と WebSocket の handshake を進める。shaken は一度だけ呼ぶ。失敗したら閉じてある。 */
    void shake(std::string host_header, std::string target, Shaken shaken);
    [[nodiscard]] const portus::TlsPeer& peer() const { return conn_->tls_peer(); }

    void start(std::shared_ptr<RouteSink> sink) override;
    bool write(std::string_view head, std::string_view body) override;
    bool write_guarded(std::string_view frame, const WritePermit& permit) override;
    void shut(const std::string& reason) override;
    void leave(const std::string& reason) override;
    [[nodiscard]] std::size_t buffered() const override { return posted_.load() + unsent_.load(); }
    void post(std::function<void()> task) override { loop_.post(std::move(task)); }
    void after(std::chrono::milliseconds delay, std::function<void()> task) override;
    [[nodiscard]] Route route() const override { return Route::Remote; }

private:
    enum class Stage : std::uint8_t { Tls, Upgrade, Open, Closed };

    bool enqueue(std::string_view head, std::string_view body, WritePermit permit);
    void on_secure(const std::string& host_header, const std::string& target);
    void on_data(std::string_view data);
    bool on_request(std::size_t& consumed);
    bool on_response(std::size_t& consumed);
    void on_frames(std::string_view data);
    bool on_frame(portus::Frame& frame);
    void on_message(std::string_view message);
    void on_conn_closed();
    void upgraded();
    void fail(const std::string& reason);
    void hang_up();
    void leave_if_sent();
    void send_frame(portus::Opcode opcode, std::string_view payload);

    portus::EventLoop& loop_;
    const std::shared_ptr<portus::TcpConn> conn_;
    const bool dialer_;
    const std::size_t max_frame_;
    const std::size_t max_buffered_;
    std::atomic<std::size_t> posted_{0}; // ループの糸へ渡した途中の量
    std::atomic<std::size_t> unsent_{0}; // conn_ に溜まっている量
    std::atomic<bool> shut_{false};
    std::atomic<bool> leaving_{false};

    // ここから下はループの糸だけが触る
    Stage stage_ = Stage::Tls;
    Shaken shaken_;
    std::string head_; // upgrade のやり取り
    std::string key_;
    portus::FrameParser parser_;
    std::string message_; // 分けて届いたメッセージ
    bool in_message_ = false;
    std::string early_; // start の前に届いた分
    std::string reason_;
    std::string leave_reason_; // 空でなければ、送り終えたら閉じる
    std::chrono::milliseconds hang_up_after_;
    std::shared_ptr<RouteSink> sink_;
};

} // namespace celeritas::detail
