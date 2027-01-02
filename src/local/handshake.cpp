// Domain: local-route
#include "handshake.hpp"

#include <openssl/bio.h>
#include <openssl/err.h>
#include <openssl/ssl.h>

#include <array>
#include <new>
#include <utility>

namespace celeritas::detail {

namespace {
constexpr std::size_t kLongestMessage = 256;
constexpr std::size_t kMaxReceived = std::size_t{64} * 1024; // 確かめる前の相手から溜める量
} // namespace

#ifdef CELERITAS_TEST_OBSERVE_CONNECTIONS
std::string Handshake::test_connection_id() const {
    std::array<unsigned char, SSL3_RANDOM_SIZE> random{};
    if (SSL_get_client_random(ssl_.get(), random.data(), random.size()) != random.size())
        return {};
    return {reinterpret_cast<const char*>(random.data()), random.size()};
}
#endif

void Handshake::Free::operator()(ssl_st* ssl) const noexcept { SSL_free(ssl); }

Handshake::Handshake(std::shared_ptr<const portus::TlsMutualContext> context)
    : context_(std::move(context)),
      peer_(std::make_unique<portus::TlsPeer>()),
      ssl_(SSL_new(context_->native_handle())) {
    BIO* in = BIO_new(BIO_s_mem());
    BIO* out = BIO_new(BIO_s_mem());
    if (!ssl_ || in == nullptr || out == nullptr) {
        BIO_free(in);
        BIO_free(out);
        throw std::bad_alloc();
    }
    SSL_set_bio(ssl_.get(), in, out);
    // TlsMutualContext の検証は、認めた相手をここへ書く
    SSL_set_app_data(ssl_.get(), peer_.get());
    if (context_->role() == portus::TlsRole::server)
        SSL_set_accept_state(ssl_.get());
    else
        SSL_set_connect_state(ssl_.get());
}

Handshake::State Handshake::advance(std::string_view received) {
    BIO* in = SSL_get_rbio(ssl_.get());
    if (state_ == State::Failed || received.size() > kMaxReceived ||
        BIO_ctrl_pending(in) > kMaxReceived)
        return state_ = State::Failed;
    std::size_t size = 0;
    if (!received.empty() &&
        (BIO_write_ex(in, received.data(), received.size(), &size) != 1 || size != received.size()))
        return state_ = State::Failed;
    if (state_ == State::Done) return state_;
    ERR_clear_error();
    const int result = SSL_do_handshake(ssl_.get());
    if (result == 1) return state_ = State::Done;
    if (SSL_get_error(ssl_.get(), result) == SSL_ERROR_WANT_READ) return state_;
    ERR_clear_error();
    return state_ = State::Failed;
}

std::string Handshake::take_output() {
    BIO* out = SSL_get_wbio(ssl_.get());
    std::string bytes(BIO_ctrl_pending(out), '\0');
    std::size_t size = 0;
    if (!bytes.empty() && BIO_read_ex(out, bytes.data(), bytes.size(), &size) != 1) size = 0;
    bytes.resize(size);
    return bytes;
}

bool Handshake::seal(std::string_view plain) {
    std::size_t size = 0;
    ERR_clear_error();
    return state_ == State::Done &&
           SSL_write_ex(ssl_.get(), plain.data(), plain.size(), &size) == 1 && size == plain.size();
}

std::optional<std::string> Handshake::open() {
    if (state_ != State::Done) return std::nullopt;
    std::array<char, kLongestMessage> buffer{};
    std::size_t size = 0;
    ERR_clear_error();
    if (SSL_read_ex(ssl_.get(), buffer.data(), buffer.size(), &size) == 1)
        return std::string(buffer.data(), size);
    if (SSL_get_error(ssl_.get(), 0) != SSL_ERROR_WANT_READ) state_ = State::Failed;
    ERR_clear_error();
    return std::nullopt;
}

std::string Handshake::take_leftover() {
    BIO* in = SSL_get_rbio(ssl_.get());
    std::string bytes(BIO_ctrl_pending(in), '\0');
    std::size_t size = 0;
    if (!bytes.empty() && BIO_read_ex(in, bytes.data(), bytes.size(), &size) != 1) size = 0;
    bytes.resize(size);
    return bytes;
}

} // namespace celeritas::detail
