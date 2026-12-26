// Domain: verification
// 取り込んで、リンクして、動くことだけを見る。鍵が無いので、始められないのが正しい。
#include <celeritas/chain_client.hpp>
#include <celeritas/chain_relay.hpp>
#include <celeritas/chain_service.hpp>

#ifdef WITH_LAPILLI
#include "screens.hpp"

#include <lapilli/http/client.hpp>

#include <boost/asio/ip/tcp.hpp>
#include <boost/beast/core.hpp>
#include <boost/beast/websocket.hpp>

#include <iostream>
#include <stdexcept>
#endif

#ifdef WITH_LAPILLI
namespace {

constexpr std::uint16_t kScene = 0x7f10;

void expect(bool ok, const std::string& what) {
    if (!ok) throw std::runtime_error(what);
}

/** 本物の HTTP と WebSocket で、画面がチェーンを始めて続きを受ける。 */
void screens_work() {
    namespace http = lapilli::http;
    namespace asio = boost::asio;
    namespace beast = boost::beast;
    celeritas::ChainService chains({});
    celeritas::ChainEntrance scene;
    scene.declaration.operation = kScene;
    scene.declaration.root_name = "scene";
    scene.declaration.wait_ms = 50;
    scene.declaration.timeout_ms = 60000;
    scene.declaration.read_only = true;
    scene.open_to = celeritas::OpenTo::Screens;
    scene.begin = [&chains](const portus::ChainKey& key, const celeritas::Request&) {
        chains.advance(key, [&key](portus::ChainTree& tree, std::int64_t now) {
            (void)tree.start(key.call, now);
        });
    };
    (void)chains.operations({scene});
    const consumer::Screens screens{
        .chains = chains,
        .who = [](const http::ServerRequest& request) { return request.header("x-user"); }};
    http::Server server({}, [&screens](http::ServerRequest&& request, const http::Responder& to) {
        if (request.upgrade) return screens.connect(request, to, {});
        if (request.path == "/api/scenes") return screens.start(kScene, request, to);
        if (!screens.follow(request, to)) to.send(http::ServerResponse::json(404, "{}"));
    });
    const auto port = server.listen();
    server.start();
    const auto ask = [port](const std::string& method, const std::string& path,
                            const std::string& body, const std::string& user = "u") {
        http::ClientRequest request;
        request.method = method;
        request.url = "http://127.0.0.1:" + std::to_string(port) + path;
        request.body = body;
        if (!user.empty()) request.headers.emplace_back("x-user", user);
        const auto answer = http::fetch(request);
        return std::to_string(answer.status) + " " + answer.body;
    };
    const auto has = [](const std::string& text, std::string_view part) {
        return text.find(part) != std::string::npos;
    };

    const std::string start = R"({"ctx":{"chain":"s-1","call":"1","unitLimit":256}})";
    expect(ask("POST", "/api/scenes", start, "").starts_with("401 "), "認証の無い画面を断る");
    const auto first = ask("POST", "/api/scenes", start);
    expect(first.starts_with("200 ") && has(first, "pending"), "始める: " + first);

    asio::io_context io;
    beast::websocket::stream<asio::ip::tcp::socket> socket(io);
    socket.next_layer().connect({asio::ip::make_address("127.0.0.1"), port});
    socket.set_option(beast::websocket::stream_base::decorator(
        [](beast::websocket::request_type& request) { request.set("x-user", "u"); }));
    socket.handshake("127.0.0.1", "/ws");
    const auto next = [&socket] {
        beast::flat_buffer buffer;
        socket.read(buffer);
        return beast::buffers_to_string(buffer.data());
    };
    socket.write(asio::buffer(std::string(
        R"({"type":"chain.read","requestId":1,"chain":"s-1","call":"1","afterSeq":0})")));
    const auto answered = next();
    expect(has(answered, "chain.response"), "WebSocket で読む: " + answered);
    chains.advance({.service = "browser", .chain = "s-1", .call = "1"},
                   [](portus::ChainTree& tree, std::int64_t now) {
                       (void)tree.set_data(portus::Json::object({{"scenes", 5}}), now);
                       (void)tree.finish("1", now);
                   });
    const auto pushed = next();
    expect(has(pushed, "chain.push") && has(pushed, "succeeded"), "push: " + pushed);
    const auto read = ask("GET", "/api/chains/s-1/1?afterSeq=0", "");
    expect(read.starts_with("200 ") && has(read, "succeeded"), "GET で読む: " + read);
    const auto cancelled =
        ask("POST", "/api/chains/s-1/1/cancel", R"({"cancelId":"x","reason":"user-request"})");
    expect(has(cancelled, "already-terminal"), "取り消す: " + cancelled);

    socket.write(asio::buffer(std::string(R"({"type":"chain.start","requestId":2})")));
    beast::flat_buffer rest;
    beast::error_code closed;
    socket.read(rest, closed);
    expect(closed == beast::websocket::error::closed, "決まりに反した接続を切る");
    server.stop();
    server.wait();
    chains.stop();
}

} // namespace
#endif

int main() {
#ifdef WITH_LAPILLI
    try {
        screens_work();
    } catch (const std::exception& error) {
        std::cerr << error.what() << "\n";
        return 1;
    }
#endif
    celeritas::ChainService chains({});
    celeritas::NodeOptions options;
    options.service = "alpha";
    options.operations = chains.operations({});
    options.peer_check = [](const celeritas::PeerKey&) { return std::nullopt; };
    options.verify = [](const celeritas::Credentials&) { return std::nullopt; };
    return celeritas::Node::start(std::move(options)).error == celeritas::SetupError::Identity ? 0
                                                                                               : 1;
}
