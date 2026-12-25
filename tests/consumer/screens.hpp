// Domain: verification
// Lapilli の HTTP サーバーから、ChainService の画面の口へつなぐ見本。サービスは、これを自分の path
// と認証に合わせて書く。
#pragma once

#include <lapilli/http/server.hpp>

#include <celeritas/chain_service.hpp>

#include <functional>
#include <memory>
#include <string>
#include <string_view>
#include <utility>

namespace consumer {

struct Screens {
    celeritas::ChainService& chains;
    /** Origin と CSRF と利用者を確かめる。断るなら空。利用者のいない画面では空文字列。 */
    std::function<std::optional<std::string>(const lapilli::http::ServerRequest&)> who;

    /** チェーンの操作の POST。operation は path から決めた番号。 */
    void start(std::uint16_t operation, const lapilli::http::ServerRequest& request,
               const lapilli::http::Responder& responder) const {
        if (const auto user = allowed(request, responder))
            chains.start_from_screen(operation, request.body, *user, to(responder));
    }

    /** /api/chains/{chain}/{call} と /api/chains/{chain}/{call}/cancel。当てはまらなければ false。
     */
    bool follow(const lapilli::http::ServerRequest& request,
                const lapilli::http::Responder& responder) const {
        constexpr std::string_view kPrefix = "/api/chains/";
        constexpr std::string_view kCancel = "/cancel";
        std::string_view rest = request.path;
        if (!rest.starts_with(kPrefix)) return false;
        rest.remove_prefix(kPrefix.size());
        const bool cancel = request.method == "POST" && rest.ends_with(kCancel);
        if (cancel) rest.remove_suffix(kCancel.size());
        const auto slash = rest.find('/');
        if (slash == std::string_view::npos || (!cancel && request.method != "GET")) return false;
        const auto chain = rest.substr(0, slash);
        const auto call = rest.substr(slash + 1);
        const auto user = allowed(request, responder);
        if (!user) return true;
        if (cancel)
            chains.cancel_from_screen(chain, call, request.body, *user, to(responder));
        else
            chains.read_from_screen(chain, call, request.query, *user, to(responder));
        return true;
    }

    /** WebSocket の upgrade。other には、チェーンのものではないメッセージが来る。 */
    void connect(const lapilli::http::ServerRequest& request,
                 const lapilli::http::Responder& responder,
                 std::function<void(std::string&&)> other) const {
        const auto user = allowed(request, responder);
        if (!user) return;
        const auto connection = std::make_shared<celeritas::ScreenConnection>();
        // ハンドラの中で呼ぶ upgrade は、ハンドラが戻るまで events を呼ばない。その間に connection
        // を入れる
        const auto socket = responder.upgrade(
            {}, {.on_open = {},
                 .on_message =
                     [connection, other = std::move(other)](std::string&& message) {
                         if (!connection->receive(message) && other) other(std::move(message));
                     },
                 .on_close = [connection] { connection->leave(); }});
        if (!socket) return;
        *connection = chains.connect_screen(
            *user, {.send = [socket](std::string message) { socket.send(std::move(message)); },
                    .close = [socket](const std::string& reason) { socket.close(1008, reason); }});
    }

private:
    std::optional<std::string> allowed(const lapilli::http::ServerRequest& request,
                                       const lapilli::http::Responder& responder) const {
        auto user = who(request);
        if (!user)
            responder.send(answer(portus::chain_http_refusal(portus::ChainError::unauthenticated)));
        return user;
    }
    static lapilli::http::ServerResponse answer(portus::ChainHttpAnswer&& from) {
        return lapilli::http::ServerResponse::json(from.status, std::move(from.body));
    }
    static celeritas::ScreenAnswer to(const lapilli::http::Responder& responder) {
        return [responder](portus::ChainHttpAnswer&& from) {
            responder.send(answer(std::move(from)));
        };
    }
};

} // namespace consumer
