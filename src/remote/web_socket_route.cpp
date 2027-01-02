// Domain: remote-route
#include "web_socket_route.hpp"

#include <lorica/byte_reader.hpp>
#include <portus/http_message.hpp>
#include <portus/service_frame.hpp>

#include <cstdint>
#include <span>
#include <utility>

namespace celeritas::detail {

using portus::Opcode;
using portus::ParseResult;

namespace {

constexpr std::size_t kMaxHeadBytes = std::size_t{8} * 1024;
constexpr int kNormalClose = 1000;
/** 閉じると伝えてから、相手が閉じるのを待つ長さ。 */
constexpr std::chrono::milliseconds kHangUp{1000};
/** 送り終えてから閉じるとき。遅い回線では、OS に渡した分が届くまでにかかる。 */
constexpr std::chrono::milliseconds kHangUpAfterLeave{10000};

/** メッセージが、wire v4 物理フレームちょうど 1 つか。 */
bool holds_one_frame(std::string_view message) {
    const auto peek = portus::peek_service_frame_wire_size(message);
    return peek.status == portus::ServiceFramePeekStatus::ok && peek.wire_bytes == message.size();
}

} // namespace

WebSocketRoute::WebSocketRoute(portus::EventLoop& loop, std::shared_ptr<portus::TcpConn> conn,
                               bool dialer, std::size_t max_frame, std::size_t max_buffered)
    : loop_(loop),
      conn_(std::move(conn)),
      dialer_(dialer),
      max_frame_(max_frame),
      max_buffered_(max_buffered),
      parser_(!dialer, max_frame),
      hang_up_after_(kHangUp) {}

void WebSocketRoute::shake(std::string host_header, std::string target, Shaken shaken) {
    shaken_ = std::move(shaken);
    // conn_ は this が持つ。this への参照は、on_conn_closed が手放させる
    const auto self = shared_from_this();
    conn_->set_on_secure([self, host_header = std::move(host_header), target = std::move(target)] {
        self->on_secure(host_header, target);
    });
    conn_->set_on_data([self](const char* data, std::size_t size) {
        self->on_data(std::string_view(data, size));
    });
    conn_->set_on_drain([self] {
        self->unsent_.store(self->conn_->buffered());
        if (const auto sink = self->sink_) sink->on_drained();
        self->leave_if_sent();
    });
    conn_->set_on_close([self] { self->on_conn_closed(); });
    conn_->start();
}

void WebSocketRoute::on_secure(const std::string& host_header, const std::string& target) {
    stage_ = Stage::Upgrade;
    if (!dialer_) return;
    key_ = portus::generate_key();
    conn_->write("GET " + target + " HTTP/1.1\r\nHost: " + host_header +
                 "\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Version: "
                 "13\r\nSec-WebSocket-Key: " +
                 key_ + "\r\nSec-WebSocket-Protocol: " + std::string(kSubprotocol) + "\r\n\r\n");
}

void WebSocketRoute::on_data(std::string_view data) {
    if (stage_ == Stage::Open) return on_frames(data);
    if (stage_ != Stage::Upgrade) return;
    head_.append(data);
    std::size_t consumed = 0;
    if (!(dialer_ ? on_response(consumed) : on_request(consumed))) return;
    const std::string rest = head_.substr(consumed);
    head_.clear();
    head_.shrink_to_fit();
    upgraded();
    if (!rest.empty() && stage_ == Stage::Open) on_frames(rest);
}

/** つながれた側。揃って、受け入れたら true。 */
bool WebSocketRoute::on_request(std::size_t& consumed) {
    portus::RequestHead head;
    const auto result = portus::parse_request_head(head_, kMaxHeadBytes, head, consumed);
    if (result == ParseResult::Incomplete) return false;
    const bool wanted =
        result == ParseResult::Ok && !portus::validate_upgrade(head.method, head.headers) &&
        portus::header_has_token(head.headers.get("sec-websocket-protocol"), kSubprotocol);
    // browser からは受けない。画面の経路は、サービスが自分の HTTP の口で持つ
    if (!wanted || head.headers.find("origin") != nullptr) {
        conn_->write("HTTP/1.1 400 Bad Request\r\nConnection: close\r\nContent-Length: 0\r\n\r\n");
        fail("WebSocket の要求が違う");
        return false;
    }
    conn_->write(
        "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: "
        "Upgrade\r\nSec-WebSocket-Accept: " +
        portus::accept_key(head.headers.get("sec-websocket-key")) +
        "\r\nSec-WebSocket-Protocol: " + std::string(kSubprotocol) + "\r\n\r\n");
    return true;
}

/** つないだ側。揃って、受け入れられたら true。 */
bool WebSocketRoute::on_response(std::size_t& consumed) {
    portus::ResponseHead head;
    const auto result = portus::parse_response_head(head_, kMaxHeadBytes, head, consumed);
    if (result == ParseResult::Incomplete) return false;
    const bool accepted = result == ParseResult::Ok && head.status == 101 &&
                          head.headers.get("sec-websocket-accept") == portus::accept_key(key_) &&
                          head.headers.get("sec-websocket-protocol") == kSubprotocol &&
                          portus::header_has_token(head.headers.get("upgrade"), "websocket") &&
                          portus::header_has_token(head.headers.get("connection"), "upgrade") &&
                          head.headers.find("sec-websocket-extensions") == nullptr;
    if (!accepted) fail("WebSocket の応答が違う");
    return accepted;
}

void WebSocketRoute::upgraded() {
    stage_ = Stage::Open;
    conn_->set_max_buffered(max_buffered_);
    if (const auto shaken = std::exchange(shaken_, nullptr)) shaken({});
}

void WebSocketRoute::start(std::shared_ptr<RouteSink> sink) { sink_ = std::move(sink); }

void WebSocketRoute::on_frames(std::string_view data) {
    try {
        parser_.append(data);
        portus::Frame frame;
        while (stage_ == Stage::Open && parser_.next(frame)) {
            if (!on_frame(frame)) return;
        }
    } catch (const portus::ProtocolError&) {
        fail("WebSocket の違反");
    }
}

bool WebSocketRoute::on_frame(portus::Frame& frame) {
    switch (frame.opcode) {
        case Opcode::Binary:
            if (in_message_) break;
            if (frame.fin) {
                on_message(frame.payload);
                return true;
            }
            in_message_ = true;
            message_ = std::move(frame.payload);
            return true;
        case Opcode::Continuation:
            if (!in_message_ || message_.size() + frame.payload.size() > max_frame_) break;
            message_ += frame.payload;
            if (frame.fin) {
                in_message_ = false;
                on_message(std::exchange(message_, {}));
            }
            return true;
        case Opcode::Ping: send_frame(Opcode::Pong, frame.payload); return true;
        case Opcode::Pong: return true;
        case Opcode::Close: fail("相手が閉じた"); return false;
        case Opcode::Text: break;
    }
    fail("WebSocket の違反");
    return false;
}

void WebSocketRoute::on_message(std::string_view message) {
    if (!holds_one_frame(message)) return fail("フレームとメッセージの大きさが違う");
    if (const auto sink = sink_) sink->on_bytes(message);
}

void WebSocketRoute::send_frame(Opcode opcode, std::string_view payload) {
    if (conn_->closed()) return;
    // つないだ側は必ずマスクする (RFC 6455)
    conn_->write(portus::encode_frame(opcode, payload, dialer_));
    unsent_.store(conn_->buffered());
}

bool WebSocketRoute::write(std::string_view head, std::string_view body) {
    return enqueue(head, body, {});
}

bool WebSocketRoute::write_guarded(std::string_view frame, const WritePermit& permit) {
    return enqueue(frame, {}, permit);
}

bool WebSocketRoute::enqueue(std::string_view head, std::string_view body, WritePermit permit) {
    if (shut_.load() || leaving_.load()) return false;
    std::string message;
    message.reserve(head.size() + body.size());
    message.append(head).append(body);
    if (buffered() + message.size() > max_buffered_) {
        shut("相手が読まない");
        return false;
    }
    posted_.fetch_add(message.size());
    loop_.post([self = shared_from_this(), message = std::move(message), permit = std::move(permit)] {
        self->posted_.fetch_sub(message.size());
        if (self->stage_ != Stage::Open || self->conn_->closed()) return;
        auto wire = portus::encode_frame(Opcode::Binary, message, self->dialer_);
        // Commit one frame on this I/O loop. A denied frame and all following
        // writes are discarded before any of their bytes reach TcpConn.
        if (permit && !permit()) return self->fail("authorization ended");
        self->conn_->write(std::move(wire));
        self->unsent_.store(self->conn_->buffered());
        // write の中で送り切ると、TcpConn
        // は知らせない。積んだ分を見て送るのを控えた者がいるかもしれない
        if (const auto sink = self->sink_; sink && self->buffered() == 0) sink->on_drained();
    });
    return true;
}

void WebSocketRoute::shut(const std::string& reason) {
    if (shut_.exchange(true)) return;
    // 先に積んだ write を送ってから閉じる
    loop_.post([self = shared_from_this(), reason] {
        if (self->stage_ == Stage::Closed) return;
        if (self->reason_.empty()) self->reason_ = reason;
        const std::string code{static_cast<char>(kNormalClose >> 8),
                               static_cast<char>(kNormalClose & 0xff)};
        self->send_frame(Opcode::Close, code);
        self->on_conn_closed();
        self->hang_up();
    });
}

void WebSocketRoute::leave(const std::string& reason) {
    if (leaving_.exchange(true)) return;
    // 先に積んだ write の後に動く
    loop_.post([self = shared_from_this(), reason] {
        self->leave_reason_ = reason;
        self->leave_if_sent();
    });
}

void WebSocketRoute::leave_if_sent() {
    if (leave_reason_.empty() || conn_->buffered() > 0) return;
    hang_up_after_ = kHangUpAfterLeave;
    shut(leave_reason_);
}

void WebSocketRoute::after(std::chrono::milliseconds delay, std::function<void()> task) {
    loop_.set_timer(static_cast<int>(delay.count()), std::move(task));
}

void WebSocketRoute::fail(const std::string& reason) {
    if (reason_.empty()) reason_ = reason;
    on_conn_closed();
    hang_up();
}

/** 送り切ってから閉じる。閉じない相手は、待って切る。 */
void WebSocketRoute::hang_up() {
    conn_->end();
    if (!conn_->closed()) after(hang_up_after_, [conn = conn_] { conn->close(); });
}

void WebSocketRoute::on_conn_closed() {
    if (std::exchange(stage_, Stage::Closed) == Stage::Closed) return;
    shut_.store(true);
    // conn_ と互いに持ち合うのをやめる。相手が閉じるのを待つ間にループが無くなっても、残らない
    conn_->set_on_data({});
    conn_->set_on_drain({});
    conn_->set_on_secure({});
    conn_->set_on_close({});
    if (reason_.empty())
        reason_ = conn_->tls_failure().empty() ? "接続が切れた" : "相手を確かめられない";
    if (const auto shaken = std::exchange(shaken_, nullptr)) shaken(reason_);
    if (const auto sink = std::exchange(sink_, nullptr)) sink->on_closed(reason_);
}

} // namespace celeritas::detail
